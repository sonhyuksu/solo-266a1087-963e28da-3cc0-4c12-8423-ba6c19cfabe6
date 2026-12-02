#!/usr/bin/env python3
"""Generate the demo archive object, 2+1 XOR stripe slices and manifest.

Layout on disk (under ``--data-dir``)::

    objects/<object-id>/
        object.bin                 # the original object (verification only)
        manifest.json              # geometry + per-slice SHA-256
        stripes/<stripe>/a.bin     # first data half  (slice_bytes)
        stripes/<stripe>/b.bin     # second data half (slice_bytes)
        stripes/<stripe>/p.bin     # XOR parity      (slice_bytes)

Generation is deterministic (fixed PRNG seed), so regenerating after
``docker compose down -v`` or deleting ``data/`` reproduces byte-identical
shards and digests.

Only the Python standard library is used, so the shard-source image can run
this before starting uvicorn.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
from pathlib import Path

WORDS = (
    "archive recovery stripe parity xor shard manifest sha256 offset length "
    "range fastapi docker compose fault injection timeout corrupt reconstruct "
    "checksum bytes segment boundary demo resilient"
).split()

# Explicit marker written across the first stripe boundary (offset 65536) so
# a cross-stripe demo response visibly contains one continuous marker.
BOUNDARY_OFFSET = 65520
BOUNDARY_MARKER = b"<<<CROSS-STRIPE-MARKER@65536>>>"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def xor_bytes(left: bytes, right: bytes) -> bytes:
    if len(left) != len(right):
        raise ValueError("slice lengths differ")
    return bytes(x ^ y for x, y in zip(left, right))


def build_object(size: int) -> bytes:
    """Build a deterministic, mostly-ASCII archive payload of exactly ``size``."""
    header_text = (
        "ARCHIVE RECOVERY DEMO OBJECT\n"
        "format: arc-range-v1 (2 data slices + 1 xor parity per stripe)\n"
        "stripe_data_bytes: 65536 | slice_bytes: 32768\n"
        "producer: shard_source/seed.py (deterministic, fixed seed)\n"
        "cross-stripe marker is planted at offset 65520\n"
    ).encode("utf-8")
    header = header_text + b"." * (512 - len(header_text))
    if len(header) != 512:
        raise RuntimeError("header template too long")

    rng = random.Random(0x5EED_2026_1202)
    buf = bytearray(header)
    record_index = 0
    while len(buf) < size:
        rec = bytearray(256)
        prefix = f"REC={record_index:06d} ".encode("ascii")
        rec[: len(prefix)] = prefix
        pos = len(prefix)
        while pos < 256:
            chunk = f"{WORDS[rng.randrange(len(WORDS))]}:{rng.getrandbits(32):08x} ".encode(
                "ascii"
            )
            if pos + len(chunk) > 256:
                rec[pos:] = b"~" * (256 - pos)
                pos = 256
            else:
                rec[pos : pos + len(chunk)] = chunk
                pos += len(chunk)
        buf.extend(rec)
        record_index += 1

    obj = bytearray(bytes(buf[:size]))

    # Plant the boundary marker (only when the object is large enough).
    end = BOUNDARY_OFFSET + len(BOUNDARY_MARKER)
    if end <= size:
        obj[BOUNDARY_OFFSET:end] = BOUNDARY_MARKER

    return bytes(obj)


def seed(
    data_dir: Path,
    object_id: str,
    size: int,
    stripe_data_bytes: int,
    force: bool,
) -> Path:
    if stripe_data_bytes % 2 != 0:
        raise SystemExit("stripe-data-bytes must be even (two equal data slices)")
    slice_bytes = stripe_data_bytes // 2
    if size <= 0:
        raise SystemExit("size must be positive")

    root = data_dir / "objects" / object_id
    manifest_path = root / "manifest.json"
    if manifest_path.is_file() and not force:
        print(f"[seed] {manifest_path} already exists; skipping (use --force to rebuild)")
        return manifest_path

    root.mkdir(parents=True, exist_ok=True)
    obj = build_object(size)
    (root / "object.bin").write_bytes(obj)

    stripe_count = (size + stripe_data_bytes - 1) // stripe_data_bytes
    stripes_manifest = []
    total_shard_bytes = 0
    for stripe in range(stripe_count):
        start = stripe * stripe_data_bytes
        region = obj[start : start + stripe_data_bytes]
        # Zero-pad the final partial stripe to full width so a/b/p stay equal.
        if len(region) < stripe_data_bytes:
            region = region + b"\x00" * (stripe_data_bytes - len(region))
        a = region[:slice_bytes]
        b = region[slice_bytes:]
        p = xor_bytes(a, b)

        shard_dir = root / "stripes" / str(stripe)
        shard_dir.mkdir(parents=True, exist_ok=True)
        for slice_id, payload in (("a", a), ("b", b), ("p", p)):
            (shard_dir / f"{slice_id}.bin").write_bytes(payload)
            total_shard_bytes += len(payload)

        stripes_manifest.append(
            {
                "stripe": stripe,
                "slices": {
                    "a": {"sha256": sha256_hex(a)},
                    "b": {"sha256": sha256_hex(b)},
                    "p": {"sha256": sha256_hex(p)},
                },
            }
        )

    manifest = {
        "version": 1,
        "encoding": "xor-2data+1parity",
        "object_id": object_id,
        "object_size": size,
        "object_sha256": sha256_hex(obj),
        "stripe_data_bytes": stripe_data_bytes,
        "slice_bytes": slice_bytes,
        "stripe_count": stripe_count,
        "created_by": "shard_source/seed.py",
        "stripes": stripes_manifest,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(
        f"[seed] object={object_id} size={size} stripes={stripe_count} "
        f"stripe_data_bytes={stripe_data_bytes} slice_bytes={slice_bytes} "
        f"shard_bytes={total_shard_bytes}"
    )
    print(f"[seed] wrote {manifest_path}")
    print(f"[seed] original object: {root / 'object.bin'}")
    return manifest_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", default="/data", help="shard data root")
    parser.add_argument("--object-id", default="demo-archive-001")
    parser.add_argument("--size", type=int, default=180_000)
    parser.add_argument("--stripe-data-bytes", type=int, default=65_536)
    parser.add_argument("--force", action="store_true", help="overwrite existing data")
    args = parser.parse_args()
    seed(
        Path(args.data_dir),
        args.object_id,
        args.size,
        args.stripe_data_bytes,
        args.force,
    )


if __name__ == "__main__":
    main()
