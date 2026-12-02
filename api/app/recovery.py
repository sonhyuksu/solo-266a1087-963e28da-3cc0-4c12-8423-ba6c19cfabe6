"""Per-stripe fetch / verify / XOR-recover logic.

Flow for one covered stripe:

1. Fetch only the *data slices* that intersect the requested interval and
   verify each whole slice against the manifest SHA-256.
2. If every needed data slice verifies, cut the requested bytes out and
   return -- the parity slice is never touched on the happy path.
3. If a needed slice times out, returns an HTTP error, has the wrong length
   or fails SHA-256 verification, fetch the stripe's remaining slices and
   reconstruct the bad/missing slice with XOR from the other two, then
   re-check the reconstructed slice's manifest digest.
4. The stripe is successful only when every *needed* data slice is
   manifest-verified (directly or via a digest-checked reconstruction).
   Otherwise it is reported as a blocked stripe with per-slice diagnostics.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from .manifest import Manifest
from .source_client import ShardSourceClient, SliceFetchError
from .stripe import (
    DATA_SLICE_IDS,
    SLICE_IDS,
    StripeSpan,
    extract_segment,
    needed_data_slices,
    sha256_hex,
    xor_bytes,
)

STATE_VERIFIED = "verified"      # fetched bytes match manifest digest
STATE_RECOVERED = "recovered"    # reconstructed via XOR and digest-checked
STATE_FAILED = "failed"          # could not obtain a trustworthy slice


@dataclass
class SliceReport:
    slice: str
    state: str
    via: str  # "direct" | "xor-reconstruction" | "none"
    sha256: str | None = None
    expected_sha256: str | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return {
            "slice": self.slice,
            "state": self.state,
            "via": self.via,
            "sha256": self.sha256,
            "expected_sha256": self.expected_sha256,
            "error": self.error,
        }


@dataclass
class StripeRecovery:
    stripe: int
    ok: bool
    segment: bytes | None = None
    recovered_slices: list[str] = field(default_factory=list)
    slices: list[SliceReport] = field(default_factory=list)
    blocked_reason: str | None = None

    def to_blocked_dict(self) -> dict:
        return {
            "stripe": self.stripe,
            "reason": self.blocked_reason,
            "slices": [s.to_dict() for s in self.slices],
        }


async def recover_stripe(
    source: ShardSourceClient,
    manifest: Manifest,
    span: StripeSpan,
) -> StripeRecovery:
    stripe = span.stripe
    k = manifest.slice_bytes
    expected = {sid: manifest.expected_sha(stripe, sid) for sid in SLICE_IDS}

    # bytes fetched from the source, keyed by slice id (including corrupted
    # payloads -- they are retained so every XOR pair can be attempted).
    fetched: dict[str, bytes] = {}
    reports: dict[str, SliceReport] = {}
    reconstructed: dict[str, bytes] = {}
    attempted: set[str] = set()

    async def fetch_slice(slice_id: str) -> None:
        if slice_id in attempted:
            return
        attempted.add(slice_id)
        try:
            data = await source.fetch_slice(manifest.object_id, stripe, slice_id)
        except SliceFetchError as exc:
            reports[slice_id] = SliceReport(
                slice=slice_id,
                state=STATE_FAILED,
                via="direct",
                expected_sha256=expected[slice_id],
                error=f"{exc.category}: {exc.message}",
            )
            return

        if len(data) != k:
            reports[slice_id] = SliceReport(
                slice=slice_id,
                state=STATE_FAILED,
                via="direct",
                sha256=sha256_hex(data),
                expected_sha256=expected[slice_id],
                error=(
                    f"length mismatch: received {len(data)} bytes, "
                    f"manifest slice_bytes={k}"
                ),
            )
            return

        fetched[slice_id] = data
        digest = sha256_hex(data)
        if digest == expected[slice_id]:
            reports[slice_id] = SliceReport(
                slice=slice_id,
                state=STATE_VERIFIED,
                via="direct",
                sha256=digest,
                expected_sha256=expected[slice_id],
            )
        else:
            reports[slice_id] = SliceReport(
                slice=slice_id,
                state=STATE_FAILED,
                via="direct",
                sha256=digest,
                expected_sha256=expected[slice_id],
                error=(
                    "sha256 mismatch: received "
                    f"{digest[:16]}... expected {expected[slice_id][:16]}..."
                ),
            )

    needed = needed_data_slices(span, k)

    # Phase 1 -- the data slices the interval actually needs.
    await asyncio.gather(*(fetch_slice(sid) for sid in needed))

    def is_trustworthy(slice_id: str) -> bool:
        report = reports.get(slice_id)
        return report is not None and report.state in (
            STATE_VERIFIED,
            STATE_RECOVERED,
        )

    # Happy path: every needed data slice arrived and passed its digest.
    if all(is_trustworthy(sid) for sid in needed):
        a_bytes = fetched.get("a") if "a" in needed else None
        b_bytes = fetched.get("b") if "b" in needed else None
        segment = extract_segment(span, a_bytes, b_bytes, k)
        return StripeRecovery(
            stripe=stripe,
            ok=True,
            segment=segment,
            recovered_slices=[],
            slices=[reports[sid] for sid in SLICE_IDS if sid in reports],
        )

    # Phase 2 -- a needed slice is bad/missing: pull the whole stripe's
    # remaining slices so we can reconstruct from "the other two".
    await asyncio.gather(
        *(fetch_slice(sid) for sid in SLICE_IDS if sid not in attempted)
    )

    # Reconstruct every data slice that is not directly verified, using the
    # other two slices of the stripe.  The reconstructed bytes are accepted
    # only when their SHA-256 matches the manifest.
    for target in DATA_SLICE_IDS:
        if reports.get(target) is not None and reports[target].state == STATE_VERIFIED:
            continue
        others = [sid for sid in SLICE_IDS if sid != target]  # e.g. [b, p]
        if any(sid not in fetched for sid in others):
            continue
        try:
            candidate = xor_bytes(fetched[others[0]], fetched[others[1]])
        except ValueError:
            continue
        digest = sha256_hex(candidate)
        if digest == expected[target]:
            reconstructed[target] = candidate
            reports[target] = SliceReport(
                slice=target,
                state=STATE_RECOVERED,
                via=f"xor({others[0]},{others[1]})+sha256",
                sha256=digest,
                expected_sha256=expected[target],
            )

    if all(is_trustworthy(sid) for sid in needed):
        a_bytes = reconstructed.get("a")
        if a_bytes is None and reports.get("a") and reports["a"].state == STATE_VERIFIED:
            a_bytes = fetched.get("a")
        b_bytes = reconstructed.get("b")
        if b_bytes is None and reports.get("b") and reports["b"].state == STATE_VERIFIED:
            b_bytes = fetched.get("b")
        segment = extract_segment(span, a_bytes, b_bytes, k)
        recovered = [
            sid
            for sid in DATA_SLICE_IDS
            if reports.get(sid) and reports[sid].state == STATE_RECOVERED
        ]
        return StripeRecovery(
            stripe=stripe,
            ok=True,
            segment=segment,
            recovered_slices=recovered,
            slices=[reports[sid] for sid in SLICE_IDS if sid in reports],
        )

    # Unrecoverable: collect a human-readable blocking reason.
    unresolved = [sid for sid in needed if not is_trustworthy(sid)]
    details = []
    for sid in unresolved:
        report = reports.get(sid)
        if report is None:
            details.append(f"needed slice {sid} was never fetched")
        else:
            details.append(
                f"needed slice {sid} not trustworthy "
                f"({report.error or report.state})"
            )
    available = [sid for sid in SLICE_IDS if sid in fetched]
    details.append(
        f"slices received: {','.join(available) or 'none'}; "
        f"required for reconstruction of {unresolved}: the other two slices "
        "plus a matching manifest digest"
    )
    return StripeRecovery(
        stripe=stripe,
        ok=False,
        blocked_reason="; ".join(details),
        slices=[reports[sid] for sid in SLICE_IDS if sid in reports],
    )
