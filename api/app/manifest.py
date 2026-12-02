"""Manifest model and loading.

The manifest is the trust anchor for slice integrity: it records the SHA-256
of every slice of every stripe plus the logical object geometry.  The shard
source serves the manifest as JSON at ``GET /manifest/{object_id}``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import httpx

from .stripe import ENCODING_NAME, SLICE_IDS


class ManifestError(ValueError):
    pass


@dataclass(frozen=True)
class Manifest:
    object_id: str
    object_size: int
    stripe_data_bytes: int
    slice_bytes: int
    stripe_count: int
    encoding: str
    # stripe index -> (slice id -> expected sha256 hex)
    slice_hashes: dict[int, dict[str, str]] = field(default_factory=dict)
    object_sha256: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    def expected_sha(self, stripe: int, slice_id: str) -> str:
        try:
            return self.slice_hashes[stripe][slice_id]
        except KeyError as exc:
            raise ManifestError(
                f"manifest has no digest for stripe {stripe} slice {slice_id!r}"
            ) from exc

    def validate(self) -> None:
        if self.encoding != ENCODING_NAME:
            raise ManifestError(
                f"unsupported encoding {self.encoding!r}; expected {ENCODING_NAME!r}"
            )
        if self.slice_bytes <= 0 or self.stripe_data_bytes <= 0:
            raise ManifestError("slice/stripe sizes must be positive")
        if self.stripe_data_bytes != 2 * self.slice_bytes:
            raise ManifestError(
                "stripe_data_bytes must equal 2 * slice_bytes "
                f"({self.stripe_data_bytes} != 2*{self.slice_bytes})"
            )
        expected_count = (
            self.object_size + self.stripe_data_bytes - 1
        ) // self.stripe_data_bytes
        if self.stripe_count != expected_count:
            raise ManifestError(
                f"stripe_count {self.stripe_count} does not match object_size "
                f"{self.object_size} / stripe width {self.stripe_data_bytes} "
                f"(expected {expected_count})"
            )
        if set(self.slice_hashes.keys()) != set(range(self.stripe_count)):
            raise ManifestError("manifest stripe indexes must be 0..stripe_count-1")
        for stripe, slices in self.slice_hashes.items():
            missing = [s for s in SLICE_IDS if s not in slices]
            if missing:
                raise ManifestError(
                    f"stripe {stripe} manifest missing slices: {missing}"
                )
            for slice_id in SLICE_IDS:
                digest = slices[slice_id]
                if not (isinstance(digest, str) and len(digest) == 64):
                    raise ManifestError(
                        f"stripe {stripe} slice {slice_id} has bad sha256 entry"
                    )


def _extract_digest(entry: Any) -> str:
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict) and isinstance(entry.get("sha256"), str):
        return entry["sha256"]
    raise ManifestError(f"unrecognised slice digest entry: {entry!r}")


def parse_manifest(payload: dict[str, Any]) -> Manifest:
    try:
        manifest = Manifest(
            object_id=str(payload["object_id"]),
            object_size=int(payload["object_size"]),
            stripe_data_bytes=int(payload["stripe_data_bytes"]),
            slice_bytes=int(payload["slice_bytes"]),
            stripe_count=int(payload["stripe_count"]),
            encoding=str(payload.get("encoding", ENCODING_NAME)),
            object_sha256=payload.get("object_sha256"),
            raw=payload,
        )
    except KeyError as exc:
        raise ManifestError(f"manifest missing required field {exc}") from exc

    hashes: dict[int, dict[str, str]] = {}
    for entry in payload.get("stripes", []):
        stripe = int(entry["stripe"])
        slices = entry.get("slices", {})
        hashes[stripe] = {
            slice_id: _extract_digest(slices[slice_id]) for slice_id in SLICE_IDS
        }
    manifest = Manifest(
        object_id=manifest.object_id,
        object_size=manifest.object_size,
        stripe_data_bytes=manifest.stripe_data_bytes,
        slice_bytes=manifest.slice_bytes,
        stripe_count=manifest.stripe_count,
        encoding=manifest.encoding,
        slice_hashes=hashes,
        object_sha256=manifest.object_sha256,
        raw=payload,
    )
    manifest.validate()
    return manifest


async def fetch_manifest(url: str, client: httpx.AsyncClient) -> Manifest:
    response = await client.get(url)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ManifestError("manifest response is not a JSON object")
    return parse_manifest(payload)
