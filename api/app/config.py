"""Configuration for the recovery API, all overridable via environment."""

from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import urlsplit


def _origin(url: str) -> str:
    parts = urlsplit(url)
    if not parts.scheme or not parts.netloc:
        raise ValueError(f"invalid URL: {url!r}")
    return f"{parts.scheme}://{parts.netloc}"


@dataclass(frozen=True)
class Settings:
    manifest_url: str
    shard_base_url: str
    shard_timeout_seconds: float
    max_range_bytes: int
    manifest_retries: int
    host: str
    port: int

    @classmethod
    def from_env(cls) -> "Settings":
        manifest_url = os.environ.get(
            "MANIFEST_URL",
            "http://shard-source:8081/manifest/demo-archive-001",
        )
        shard_base_url = os.environ.get("SHARD_SOURCE_BASE_URL") or _origin(
            manifest_url
        )
        return cls(
            manifest_url=manifest_url.rstrip("/"),
            shard_base_url=shard_base_url.rstrip("/"),
            shard_timeout_seconds=float(
                os.environ.get("SHARD_TIMEOUT_SECONDS", "5")
            ),
            max_range_bytes=int(os.environ.get("MAX_RANGE_BYTES", str(64 * 1024 * 1024))),
            manifest_retries=int(os.environ.get("MANIFEST_RETRIES", "60")),
            host=os.environ.get("HOST", "0.0.0.0"),
            port=int(os.environ.get("PORT", "8000")),
        )
