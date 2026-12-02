"""Stripe codec for the archive range-recovery service.

Encoding (``xor-2data+1parity``)
-------------------------------
Every *stripe* covers exactly ``stripe_data_bytes = 2 * slice_bytes`` bytes of
the logical object and is stored as three equally sized slices of
``slice_bytes``:

* ``a`` -- the first half of the stripe's object bytes,
* ``b`` -- the second half,
* ``p`` -- the XOR parity slice, ``p = a XOR b``.

Any one of the three slices can be reconstructed from the other two:

    a = b XOR p,  b = a XOR p,  p = a XOR b.

The final stripe of an object may contain fewer than ``stripe_data_bytes``
real bytes; the producer zero-pads it to the full stripe width so all three
slices stay equal length.  The manifest records the true ``object_size`` and
the API never returns padding bytes.

This module is deliberately free of HTTP / FastAPI dependencies so the
arithmetic and range mapping can be unit tested with the standard library.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

SLICE_IDS: tuple[str, ...] = ("a", "b", "p")
DATA_SLICE_IDS: tuple[str, ...] = ("a", "b")
PARITY_SLICE_ID = "p"

ENCODING_NAME = "xor-2data+1parity"


class RangeError(ValueError):
    """Raised when an offset/length request is outside the object."""


def xor_bytes(left: bytes, right: bytes) -> bytes:
    """Return ``left XOR right`` for two equally long byte strings."""
    if len(left) != len(right):
        raise ValueError(
            f"cannot XOR slices of different lengths: {len(left)} != {len(right)}"
        )
    return bytes(x ^ y for x, y in zip(left, right))


def sha256_hex(data: bytes) -> str:
    """Lower-case hex SHA-256 digest used by the manifest."""
    return hashlib.sha256(data).hexdigest()


def encode_stripe(data_region: bytes, slice_bytes: int) -> dict[str, bytes]:
    """Split a full-width stripe region into ``a`` / ``b`` / ``p`` slices."""
    if slice_bytes <= 0:
        raise ValueError("slice_bytes must be positive")
    width = 2 * slice_bytes
    if len(data_region) != width:
        raise ValueError(
            f"stripe region must be exactly {width} bytes, got {len(data_region)}"
        )
    a = data_region[:slice_bytes]
    b = data_region[slice_bytes:]
    return {"a": a, "b": b, "p": xor_bytes(a, b)}


@dataclass(frozen=True)
class StripeSpan:
    """The intersection of a byte range with one stripe.

    ``lo`` / ``hi`` are offsets *inside the stripe* (``0 <= lo < hi <=
    stripe_data_bytes``), half-open ``[lo, hi)``.
    """

    stripe: int
    lo: int
    hi: int

    @property
    def length(self) -> int:
        return self.hi - self.lo


def resolve_end(offset: int, length: int, object_size: int) -> int:
    """Validate a range request and return the clamped exclusive end."""
    if offset < 0:
        raise RangeError(f"offset must be >= 0, got {offset}")
    if length < 1:
        raise RangeError(f"length must be >= 1, got {length}")
    if object_size < 0:
        raise RangeError(f"object_size must be >= 0, got {object_size}")
    if offset >= object_size:
        raise RangeError(
            f"offset {offset} is at/beyond object size {object_size}"
        )
    return min(object_size, offset + length)


def stripe_spans(
    offset: int, end: int, stripe_data_bytes: int
) -> list[StripeSpan]:
    """Return exactly the stripes touched by ``[offset, end)``.

    Only these stripes (and their slices) are ever accessed.
    """
    if stripe_data_bytes <= 0:
        raise RangeError("stripe_data_bytes must be positive")
    if end <= offset:
        raise RangeError("empty range")

    first = offset // stripe_data_bytes
    last = (end - 1) // stripe_data_bytes
    spans: list[StripeSpan] = []
    for stripe in range(first, last + 1):
        base = stripe * stripe_data_bytes
        lo = max(offset, base) - base
        hi = min(end, base + stripe_data_bytes) - base
        spans.append(StripeSpan(stripe=stripe, lo=lo, hi=hi))
    return spans


def needed_data_slices(span: StripeSpan, slice_bytes: int) -> tuple[str, ...]:
    """Which data slices contain bytes of ``span``.

    The parity slice is never needed to *serve* a range; it is fetched only
    when a data slice has to be reconstructed.
    """
    needed: list[str] = []
    # a occupies stripe-local [0, slice_bytes)
    if span.lo < slice_bytes:
        needed.append("a")
    # b occupies stripe-local [slice_bytes, 2*slice_bytes)
    if span.hi > slice_bytes:
        needed.append("b")
    return tuple(needed)


def extract_segment(
    span: StripeSpan,
    a: bytes | None,
    b: bytes | None,
    slice_bytes: int,
) -> bytes:
    """Cut the requested stripe-local interval out of verified data slices."""
    out = bytearray()
    lo, hi = span.lo, span.hi
    if lo < slice_bytes:
        if a is None:
            raise RuntimeError(f"stripe {span.stripe}: slice a unavailable")
        out += a[lo : min(hi, slice_bytes)]
    if hi > slice_bytes:
        if b is None:
            raise RuntimeError(f"stripe {span.stripe}: slice b unavailable")
        start = max(lo, slice_bytes) - slice_bytes
        end = hi - slice_bytes
        out += b[start:end]
    return bytes(out)
