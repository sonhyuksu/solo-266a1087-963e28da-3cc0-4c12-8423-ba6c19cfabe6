"""On-disk slice repair for the 2+1 XOR stripe store.

Range reads can *temporarily* reconstruct a broken slice in memory, but the
redundancy on the shard source's disk stays degraded until the slice is
rewritten.  This module implements that repair:

1. Inspect the **on-disk** digest of the target slice (the shard source
   exposes a fault-injection-bypassing digest endpoint, so a response-level
   ``corrupt`` fault never makes a healthy stored slice look broken).
2. If the stored slice already matches the manifest, report
   ``no_repair_needed`` and do not touch it.
3. Otherwise fetch the stripe's other two slices through the ordinary HTTP
   shard endpoint, verify each one's length and SHA-256 against the manifest,
   XOR them into the missing slice, and verify the reconstructed slice's
   digest as well.
4. Write the reconstructed bytes back with a conditional (compare-and-swap)
   PUT whose expected *current* digest was captured in step 1.  The shard
   source atomically replaces the file only when the current on-disk bytes
   still match that expectation, so concurrent repairs of the same slice
   cannot both replace the original; the loser gets HTTP 412 and is re-checked
   (reporting ``no_repair_needed`` when the winner already fixed it).
5. Re-inspect the on-disk digest after the write to confirm it now matches
   the manifest.

Any fetch / verification / write error is surfaced with its cause.  Nothing
is written unless the reconstructed bytes match the manifest, and a failed
repair never modifies the stored original.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from .manifest import Manifest
from .source_client import ShardSourceClient, SliceFetchError, SliceWriteError
from .stripe import (
    SLICE_IDS,
    xor_bytes,
    sha256_hex,
)

STATUS_REPAIRED = "repaired"
STATUS_NO_REPAIR = "no_repair_needed"


class RepairError(Exception):
    """A repair attempt failed and did not complete a replacement.

    ``code`` is a stable machine-readable error code, ``message`` a
    human-readable reason and ``details`` optional structured context.
    Failures before the write stage cannot have touched the stored slice.
    """

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        *,
        on_disk_sha256: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}
        self.on_disk_sha256 = on_disk_sha256

    def to_dict(self, object_id: str, stripe: int, slice_id: str) -> dict[str, Any]:
        # Stages that never attempt a write (inspect / sibling fetch /
        # reconstruction) cannot have touched the original.  For write errors
        # the repair layer best-effort re-reads the on-disk digest and reports
        # whether it still equals the pre-repair value.
        if self.code.startswith("repair_write"):
            unchanged = self.details.get("on_disk_unchanged")
        else:
            unchanged = True
        body: dict[str, Any] = {
            "error": self.code,
            "status": "failed",
            "object_id": object_id,
            "stripe": stripe,
            "slice": slice_id,
            "message": self.message,
            "original_unchanged": unchanged,
            "details": self.details,
        }
        if self.on_disk_sha256 is not None:
            body["on_disk_sha256"] = self.on_disk_sha256
        return body


@dataclass
class RepairResult:
    object_id: str
    stripe: int
    slice_id: str
    status: str
    manifest_sha256: str
    previous_on_disk_sha256: str | None
    on_disk_sha256: str | None = None
    bytes_written: int = 0
    sources: list[dict[str, Any]] = field(default_factory=list)
    reconstructed_from: list[str] = field(default_factory=list)
    verified_after_write: bool | None = None
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "object_id": self.object_id,
            "stripe": self.stripe,
            "slice": self.slice_id,
            "status": self.status,
            "manifest_sha256": self.manifest_sha256,
            "previous_on_disk_sha256": self.previous_on_disk_sha256,
            "on_disk_sha256": self.on_disk_sha256,
            "bytes_written": self.bytes_written,
            "sources": self.sources,
            "reconstructed_from": self.reconstructed_from,
            "verified_after_write": self.verified_after_write,
            "verification": "sha256-slice-manifest",
            "message": self.message,
        }


@dataclass
class _StoredDigest:
    exists: bool
    sha256: str | None
    size: int | None = None


ABSENT_TOKEN = "absent"


async def _inspect_on_disk(
    source: ShardSourceClient, object_id: str, stripe: int, slice_id: str
) -> _StoredDigest:
    """Return the *stored* digest, treating a missing file as absent."""
    try:
        payload = await source.fetch_slice_digest(object_id, stripe, slice_id)
    except SliceFetchError as exc:
        if exc.status_code == 404:
            raise RepairError(
                404,
                "slice_not_found",
                f"stored slice {stripe}/{slice_id} does not exist at the shard "
                "source, so there is no original to repair",
                {
                    "stage": "inspect",
                    "stripe": stripe,
                    "slice": slice_id,
                    "category": exc.category,
                },
            ) from exc
        raise RepairError(
            502,
            "repair_inspect_failed",
            f"could not inspect on-disk slice {stripe}/{slice_id}: "
            f"{exc.category}: {exc.message}",
            {
                "stage": "inspect",
                "stripe": stripe,
                "slice": slice_id,
                "category": exc.category,
            },
        ) from exc

    digest = payload.get("sha256")
    size = payload.get("size")
    if not isinstance(digest, str) or len(digest) != 64:
        raise RepairError(
            502,
            "repair_inspect_failed",
            f"shard source returned an unusable digest for {stripe}/{slice_id}: "
            f"{payload!r}",
            {"stage": "inspect", "stripe": stripe, "slice": slice_id},
        )
    return _StoredDigest(exists=True, sha256=digest, size=size)


async def _fetch_siblings(
    source: ShardSourceClient,
    manifest: Manifest,
    stripe: int,
    slice_id: str,
) -> tuple[dict[str, bytes], list[dict[str, Any]]]:
    """Fetch and manifest-verify the two other slices of the stripe."""
    siblings = [sid for sid in SLICE_IDS if sid != slice_id]
    expected = {sid: manifest.expected_sha(stripe, sid) for sid in siblings}
    k = manifest.slice_bytes

    async def fetch_one(sid: str) -> tuple[str, bytes | None, dict[str, Any]]:
        try:
            data = await source.fetch_slice(manifest.object_id, stripe, sid)
        except SliceFetchError as exc:
            return (
                sid,
                None,
                {
                    "slice": sid,
                    "state": "failed",
                    "via": "direct",
                    "expected_sha256": expected[sid],
                    "error": f"{exc.category}: {exc.message}",
                },
            )
        digest = sha256_hex(data)
        base = {
            "slice": sid,
            "via": "direct",
            "sha256": digest,
            "expected_sha256": expected[sid],
        }
        if len(data) != k:
            return (
                sid,
                None,
                {
                    **base,
                    "state": "failed",
                    "error": (
                        f"length mismatch: received {len(data)} bytes, "
                        f"manifest slice_bytes={k}"
                    ),
                },
            )
        if digest != expected[sid]:
            return (
                sid,
                None,
                {
                    **base,
                    "state": "failed",
                    "error": (
                        "sha256 mismatch: received "
                        f"{digest[:16]}... expected {expected[sid][:16]}..."
                    ),
                },
            )
        return sid, data, {**base, "state": "verified"}

    results = await asyncio.gather(*(fetch_one(sid) for sid in siblings))
    sourced: dict[str, bytes] = {}
    reports: list[dict[str, Any]] = []
    for sid, data, report in results:
        if data is not None:
            sourced[sid] = data
        reports.append(report)

    bad = [r for r in reports if r["state"] != "verified"]
    if bad:
        raise RepairError(
            502,
            "repair_verification_failed",
            "cannot repair "
            f"{stripe}/{slice_id}: the other two slices did not both match the "
            f"manifest ({'; '.join(r['slice'] + ': ' + str(r['error']) for r in bad)})",
            {
                "stage": "fetch-siblings",
                "stripe": stripe,
                "slice": slice_id,
                "slices": reports,
            },
        )
    return sourced, reports


async def _write_and_verify(
    source: ShardSourceClient,
    manifest: Manifest,
    stripe: int,
    slice_id: str,
    candidate: bytes,
    expected_sha: str,
    previous: _StoredDigest,
    reports: list[dict[str, Any]],
    reconstructed_from: list[str],
) -> RepairResult:
    expected_current = (
        previous.sha256 if previous.exists else ABSENT_TOKEN
    )
    try:
        write_response = await source.write_slice(
            manifest.object_id,
            stripe,
            slice_id,
            candidate,
            expected_sha256=expected_sha,
            expected_current_sha256=expected_current,
        )
    except SliceWriteError as exc:
        # Best effort: report the current on-disk digest so the caller can
        # see whether the stored original changed.  A failed conditional
        # write never replaces the file, but a timeout/network failure leaves
        # the client unable to confirm that without asking.
        observed: str | None = None
        try:
            stored = await source.fetch_slice_digest(
                manifest.object_id, stripe, slice_id
            )
            observed = stored.get("sha256")
        except SliceFetchError:
            observed = None
        if exc.category == "precondition":
            # Another writer changed the slice between inspect and write.
            # If it now matches the manifest, the repair is effectively done.
            if observed == expected_sha:
                return RepairResult(
                    object_id=manifest.object_id,
                    stripe=stripe,
                    slice_id=slice_id,
                    status=STATUS_NO_REPAIR,
                    manifest_sha256=expected_sha,
                    previous_on_disk_sha256=previous.sha256,
                    on_disk_sha256=observed,
                    sources=reports,
                    reconstructed_from=reconstructed_from,
                    verified_after_write=True,
                    message=(
                        "the on-disk slice was already repaired by a concurrent "
                        "request; no replacement was made by this request"
                    ),
                )
            raise RepairError(
                409,
                "repair_conflict",
                f"conditional write of {stripe}/{slice_id} lost a race and the "
                "on-disk slice still does not match the manifest",
                {
                    "stage": "write",
                    "stripe": stripe,
                    "slice": slice_id,
                    "category": exc.category,
                    "observed_sha256": observed,
                },
                on_disk_sha256=observed,
            ) from exc
        raise RepairError(
            502,
            "repair_write_failed",
            f"could not write repaired slice {stripe}/{slice_id} back to the "
            f"shard source: {exc.category}: {exc.message}; this repair did not "
            "complete the replacement"
            + (
                " and the stored original is unchanged"
                if observed is not None and observed == previous.sha256
                else " (current stored digest could not be confirmed unchanged)"
                if observed is None
                else f" (stored digest is now {observed[:16]}...)"
            ),
            {
                "stage": "write",
                "stripe": stripe,
                "slice": slice_id,
                "category": exc.category,
                "status_code": exc.status_code,
                "on_disk_unchanged": (
                    observed == previous.sha256
                    if observed is not None
                    else None
                ),
                "observed_sha256": observed,
            },
            on_disk_sha256=observed,
        ) from exc

    # Confirm what is now actually stored, independently of the write reply.
    try:
        after = await source.fetch_slice_digest(
            manifest.object_id, stripe, slice_id
        )
    except SliceFetchError as exc:
        raise RepairError(
            502,
            "repair_write_verification_failed",
            f"wrote repaired slice {stripe}/{slice_id} but could not re-read "
            f"its on-disk digest: {exc.category}: {exc.message}",
            {
                "stage": "verify-after-write",
                "stripe": stripe,
                "slice": slice_id,
                "write_response": write_response,
            },
        ) from exc

    after_sha = after.get("sha256")
    if after_sha != expected_sha:
        raise RepairError(
            502,
            "repair_write_verification_failed",
            f"after writing, on-disk slice {stripe}/{slice_id} still has digest "
            f"{str(after_sha)[:16]}..., expected {expected_sha[:16]}...",
            {
                "stage": "verify-after-write",
                "stripe": stripe,
                "slice": slice_id,
                "on_disk_sha256": after_sha,
                "write_response": write_response,
            },
            on_disk_sha256=after_sha,
        )

    written = write_response.get("written", True)
    return RepairResult(
        object_id=manifest.object_id,
        stripe=stripe,
        slice_id=slice_id,
        status=STATUS_REPAIRED if written else STATUS_NO_REPAIR,
        manifest_sha256=expected_sha,
        previous_on_disk_sha256=previous.sha256,
        on_disk_sha256=after_sha,
        bytes_written=len(candidate) if written else 0,
        sources=reports,
        reconstructed_from=reconstructed_from,
        verified_after_write=True,
        message=(
            "reconstructed from the stripe's other two slices, verified "
            "against the manifest and written back to the shard source"
            if written
            else "on-disk slice already matched the manifest; nothing written"
        ),
    )


async def repair_slice(
    source: ShardSourceClient,
    manifest: Manifest,
    stripe: int,
    slice_id: str,
    lock: asyncio.Lock,
) -> RepairResult:
    """Repair one stored slice; serialised per (object, stripe, slice)."""
    if slice_id not in SLICE_IDS:
        raise RepairError(
            422,
            "invalid_slice",
            f"slice must be one of {SLICE_IDS}, got {slice_id!r}",
        )
    if stripe < 0 or stripe >= manifest.stripe_count:
        raise RepairError(
            422,
            "stripe_out_of_range",
            f"stripe {stripe} is outside 0..{manifest.stripe_count - 1}",
            {"stripe": stripe, "stripe_count": manifest.stripe_count},
        )

    expected_sha = manifest.expected_sha(stripe, slice_id)

    # Serialise repairs of the same slice inside this process.  The source's
    # conditional PUT is the cross-process guard; this lock avoids a
    # thundering herd re-fetching/rewriting the same bytes.
    async with lock:
        previous = await _inspect_on_disk(
            source, manifest.object_id, stripe, slice_id
        )

        if previous.exists and previous.sha256 == expected_sha:
            return RepairResult(
                object_id=manifest.object_id,
                stripe=stripe,
                slice_id=slice_id,
                status=STATUS_NO_REPAIR,
                manifest_sha256=expected_sha,
                previous_on_disk_sha256=previous.sha256,
                on_disk_sha256=previous.sha256,
                verified_after_write=True,
                message=(
                    "on-disk slice already matches the manifest; no repair "
                    "was needed"
                ),
            )

        implemented, reports = await _fetch_siblings(
            source, manifest, stripe, slice_id
        )
        # The two verified siblings; any two of a/b/p rebuild the third.
        other_one, other_two = sorted(implemented)
        candidate = xor_bytes(implemented[other_one], implemented[other_two])
        reconstructed_from = [other_one, other_two]

        if len(candidate) != manifest.slice_bytes:
            raise RepairError(
                502,
                "repair_verification_failed",
                f"reconstructed slice {stripe}/{slice_id} has length "
                f"{len(candidate)}, expected {manifest.slice_bytes}",
                {"stage": "reconstruct", "stripe": stripe, "slice": slice_id},
            )
        candidate_sha = sha256_hex(candidate)
        if candidate_sha != expected_sha:
            raise RepairError(
                502,
                "repair_verification_failed",
                f"reconstructed slice {stripe}/{slice_id} does not match the "
                f"manifest digest: got {candidate_sha[:16]}..., expected "
                f"{expected_sha[:16]}...",
                {
                    "stage": "reconstruct",
                    "stripe": stripe,
                    "slice": slice_id,
                    "reconstructed_sha256": candidate_sha,
                    "expected_sha256": expected_sha,
                    "slices": reports,
                },
            )

        return await _write_and_verify(
            source,
            manifest,
            stripe,
            slice_id,
            candidate,
            expected_sha,
            previous,
            reports,
            reconstructed_from,
        )
