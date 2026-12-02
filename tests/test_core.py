"""Unit tests for the stripe codec and range/stripe mapping.

Run from the repository root:
    PYTHONPATH=api python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "api"))

from app.stripe import (  # noqa: E402
    StripeSpan,
    encode_stripe,
    extract_segment,
    needed_data_slices,
    resolve_end,
    sha256_hex,
    stripe_spans,
    xor_bytes,
)


class XorCodecTests(unittest.TestCase):
    def test_xor_roundtrip(self) -> None:
        a = bytes(range(256)) * 128  # 32768 bytes
        b = bytes((i * 7 + 3) & 0xFF for i in range(32768))
        p = xor_bytes(a, b)
        self.assertEqual(xor_bytes(b, p), a)
        self.assertEqual(xor_bytes(a, p), b)
        self.assertEqual(xor_bytes(a, a), b"\x00" * len(a))

    def test_xor_length_guard(self) -> None:
        with self.assertRaises(ValueError):
            xor_bytes(b"abc", b"ab")

    def test_encode_and_reconstruct_each_slice(self) -> None:
        k = 4096
        region = bytes((i * 13 + 1) & 0xFF for i in range(2 * k))
        slices = encode_stripe(region, k)
        self.assertEqual(set(slices), {"a", "b", "p"})
        self.assertEqual(len(slices["a"]), k)
        self.assertEqual(len(slices["b"]), k)
        self.assertEqual(len(slices["p"]), k)
        self.assertEqual(slices["a"] + slices["b"], region)
        # Any two pieces rebuild the third.
        self.assertEqual(xor_bytes(slices["b"], slices["p"]), slices["a"])
        self.assertEqual(xor_bytes(slices["a"], slices["p"]), slices["b"])
        self.assertEqual(xor_bytes(slices["a"], slices["b"]), slices["p"])

    def test_sha_detects_one_bit_flip(self) -> None:
        data = b"archive recovery" * 100
        digest = sha256_hex(data)
        flipped = data[:10] + bytes([data[10] ^ 0xFF]) + data[11:]
        self.assertNotEqual(sha256_hex(flipped), digest)


class RangeMappingTests(unittest.TestCase):
    S = 65536
    K = 32768
    SIZE = 180_000

    def test_cross_boundary_range_covers_exactly_two_stripes(self) -> None:
        end = resolve_end(65480, 160, self.SIZE)
        self.assertEqual(end, 65640)
        spans = stripe_spans(65480, end, self.S)
        self.assertEqual(
            spans,
            [StripeSpan(0, 65480, 65536), StripeSpan(1, 0, 104)],
        )

    def test_single_stripe_range(self) -> None:
        end = resolve_end(100, 100, self.SIZE)
        spans = stripe_spans(100, end, self.S)
        self.assertEqual(spans, [StripeSpan(0, 100, 200)])

    def test_range_spanning_three_stripes(self) -> None:
        # 1000 .. 140000 crosses stripe 0, 1 and 2.
        end = resolve_end(1000, 139_000, self.SIZE)
        spans = stripe_spans(1000, end, self.S)
        self.assertEqual([s.stripe for s in spans], [0, 1, 2])
        self.assertEqual(spans[0], StripeSpan(0, 1000, 65536))
        self.assertEqual(spans[1], StripeSpan(1, 0, 65536))
        self.assertEqual(spans[2], StripeSpan(2, 0, 140_000 - 2 * self.S))

    def test_final_partial_stripe_mapping(self) -> None:
        size = 100_000
        end = resolve_end(99_990, 10, size)
        spans = stripe_spans(99_990, end, self.S)
        self.assertEqual(len(spans), 1)
        # stripe 1 base 65536 -> local [34454, 34464), inside slice b.
        self.assertEqual(spans[0], StripeSpan(1, 34454, 34464))
        self.assertEqual(needed_data_slices(spans[0], self.K), ("b",))

    def test_offset_at_or_beyond_size_rejected(self) -> None:
        from app.stripe import RangeError

        with self.assertRaises(RangeError):
            resolve_end(self.SIZE, 10, self.SIZE)
        with self.assertRaises(RangeError):
            resolve_end(0, 0, self.SIZE)
        with self.assertRaises(RangeError):
            resolve_end(-1, 10, self.SIZE)

    def test_long_range_clamped_to_object_end(self) -> None:
        end = resolve_end(self.SIZE - 10, 1_000_000, self.SIZE)
        self.assertEqual(end, self.SIZE)


class NeededSlicesTests(unittest.TestCase):
    K = 32768

    def test_intersections(self) -> None:
        self.assertEqual(needed_data_slices(StripeSpan(0, 0, 100), self.K), ("a",))
        self.assertEqual(
            needed_data_slices(StripeSpan(0, 30_000, 40_000), self.K),
            ("a", "b"),
        )
        self.assertEqual(
            needed_data_slices(StripeSpan(0, 65_480, 65_536), self.K), ("b",)
        )
        # Exactly at the a/b boundary.
        self.assertEqual(
            needed_data_slices(StripeSpan(0, self.K, self.K + 10), self.K), ("b",)
        )
        self.assertEqual(
            needed_data_slices(StripeSpan(0, self.K - 10, self.K), self.K), ("a",)
        )


class ExtractSegmentTests(unittest.TestCase):
    K = 64

    def setUp(self) -> None:
        self.region = bytes(range(128))
        slices = encode_stripe(self.region, self.K)
        self.a, self.b = slices["a"], slices["b"]

    def test_extract_from_a_only(self) -> None:
        span = StripeSpan(0, 10, 20)
        self.assertEqual(
            extract_segment(span, self.a, None, self.K), self.region[10:20]
        )

    def test_extract_from_b_only(self) -> None:
        span = StripeSpan(0, self.K + 5, self.K + 15)
        self.assertEqual(
            extract_segment(span, None, self.b, self.K),
            self.region[self.K + 5 : self.K + 15],
        )

    def test_extract_across_ab_boundary(self) -> None:
        span = StripeSpan(0, self.K - 4, self.K + 4)
        self.assertEqual(
            extract_segment(span, self.a, self.b, self.K),
            self.region[self.K - 4 : self.K + 4],
        )

    def test_extract_matches_requested_object_bytes(self) -> None:
        # Simulate the selftest cross-boundary geometry at small scale.
        s = 2 * self.K
        obj = bytes((i * 3 + 1) & 0xFF for i in range(3 * s + 42))
        # stripe 0 tail + stripe 1 head, mirroring scripts/selftest geometry
        off, length = s - 16, 40
        end = resolve_end(off, length, len(obj))
        spans = stripe_spans(off, end, s)
        assembled = b""
        for span in spans:
            base = span.stripe * s
            region = obj[base : base + s]
            region = region + b"\x00" * (s - len(region)) if len(region) < s else region
            slices = encode_stripe(region, self.K)
            needed = needed_data_slices(span, self.K)
            seg = extract_segment(
                span,
                slices["a"] if "a" in needed else None,
                slices["b"] if "b" in needed else None,
                self.K,
            )
            assembled += seg
        self.assertEqual(assembled, obj[off:end])


if __name__ == "__main__":
    unittest.main(verbosity=2)
