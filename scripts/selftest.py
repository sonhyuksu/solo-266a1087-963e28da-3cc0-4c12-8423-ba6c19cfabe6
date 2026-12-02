#!/usr/bin/env python3
"""End-to-end self-test for the archive range-recovery stack.

Runs against a live stack started either by Docker Compose
(``http://localhost:8000`` / ``http://localhost:8081``) or by the local
uvicorn commands in README.md.  It drives the fault-injection control API
and verifies, against the original object bytes produced by seed.py:

  1. baseline cross-stripe read is byte-identical to the object,
  2. a *corrupt* needed data slice is reconstructed from the other two
     slices and the digest is re-checked (single-slice recovery),
  3. a *timed-out* needed data slice is likewise recovered,
  4. a stripe with two broken slices is reported as blocked and the whole
     segment request is rejected (HTTP 502, structured blocked stripe),
  5. healthy stripes are still served while another stripe is blocked and
     untouched stripes are not accessed,
  6. range validation behaves (416 / 422),
  7. clearing faults restores the happy path.

Exit code is 0 only if every check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

import httpx

# A range that straddles the stripe boundary at 65536:
#   [65480, 65640) -> stripe 0 tail (slice b, 56 bytes)
#                    + stripe 1 head (slice a, 104 bytes)
OFFSET = 65480
LENGTH = 160
BOUNDARY = 65536


class Reporter:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed += 1
            print(f"  PASS  {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  FAIL  {name} -- {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def wait_healthy(client: httpx.Client, path: str, tries: int = 90) -> None:
    for _ in range(tries):
        try:
            r = client.get(path)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"service did not become healthy at {path}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--source", default="http://127.0.0.1:8081")
    parser.add_argument("--object-id", default="demo-archive-001")
    parser.add_argument(
        "--original",
        default=str(
            Path(__file__).resolve().parents[1]
            / "data"
            / "objects"
            / "demo-archive-001"
            / "object.bin"
        ),
    )
    args = parser.parse_args()

    original_path = Path(args.original)
    if not original_path.is_file():
        print(f"original object not found: {original_path}", file=sys.stderr)
        print("Run: python3 shard_source/seed.py --data-dir data", file=sys.stderr)
        return 2
    original = original_path.read_bytes()
    expected_cross = original[OFFSET : OFFSET + LENGTH]
    if len(expected_cross) != LENGTH:
        print("test range exceeds object size", file=sys.stderr)
        return 2

    rep = Reporter()
    api = httpx.Client(base_url=args.api, timeout=45.0)
    src = httpx.Client(base_url=args.source, timeout=15.0)
    oid = args.object_id

    print(f"API    : {args.api}")
    print(f"Source : {args.source}")
    print(f"Object : {oid} ({len(original)} bytes) at {original_path}")
    print(f"Cross range: offset={OFFSET} length={LENGTH} (boundary={BOUNDARY})")

    try:
        rep.section("0. service health and fault reset")
        wait_healthy(api, "/healthz")
        wait_healthy(src, "/health")
        rep.check("api /healthz 200", api.get("/healthz").status_code == 200)
        rep.check("source /health 200", src.get("/health").status_code == 200)
        r = src.post("/faults/reset")
        rep.check("faults reset", r.status_code == 200 and r.json().get("ok") is True, r.text)

        rep.section("1. manifest/meta")
        r = api.get(f"/api/v1/objects/{oid}/meta")
        rep.check("meta status 200", r.status_code == 200, r.text[:300])
        meta = r.json() if r.status_code == 200 else {}
        rep.check("meta object_size matches original", meta.get("object_size") == len(original), str(meta.get("object_size")))
        rep.check(
            "meta stripe_count",
            meta.get("stripe_count") == (len(original) + 65536 - 1) // 65536,
            str(meta.get("stripe_count")),
        )
        rep.check(
            "meta object_sha256 matches object.bin",
            meta.get("object_sha256") == hashlib.sha256(original).hexdigest(),
            str(meta.get("object_sha256")),
        )

        def cross_read():
            return api.get(
                f"/api/v1/objects/{oid}/range",
                params={"offset": OFFSET, "length": LENGTH},
            )

        rep.section("2. baseline cross-stripe read (no faults)")
        r = cross_read()
        rep.check("status 200", r.status_code == 200, f"status={r.status_code} body={r.text[:300]}")
        rep.check("body equals original[offset:offset+length]", r.content == expected_cross,
                  f"got {len(r.content)} bytes sha={hashlib.sha256(r.content).hexdigest()[:16]}")
        rep.check("accessed stripes are 0,1", r.headers.get("x-stripes-accessed") == "0,1",
                  r.headers.get("x-stripes-accessed", ""))
        rep.check("no recovery reported", r.headers.get("x-recovered-stripes") == "none",
                  r.headers.get("x-recovered-stripes", ""))
        rep.check("cross-boundary marker present", b"CROSS-STRIPE-MARKER@65536" in r.content)
        rep.check("content-type octet-stream", r.headers.get("content-type", "").startswith("application/octet-stream"),
                  r.headers.get("content-type", ""))

        rep.section("3. stripe scoping: fault on unread stripe 2 is harmless")
        r = src.post("/faults", json={"object_id": oid, "stripe": 2, "slice": "a", "mode": "corrupt"})
        rep.check("inject corrupt on stripe 2/a", r.status_code == 200, r.text[:200])
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": 100, "length": 100})
        expected_small = original[100:200]
        rep.check("small stripe-0 read still 200", r.status_code == 200, f"status={r.status_code}")
        rep.check("small body correct", r.content == expected_small)
        rep.check("only stripe 0 accessed", r.headers.get("x-stripes-accessed") == "0",
                  r.headers.get("x-stripes-accessed", ""))
        src.post("/faults/reset")

        rep.section("4. single-slice recovery: corrupt needed stripe-1/a")
        r = src.post("/faults", json={"object_id": oid, "stripe": 1, "slice": "a", "mode": "corrupt"})
        rep.check("inject corrupt (1,a)", r.status_code == 200, r.text[:200])
        raw = src.get(f"/shards/{oid}/1/a")
        rep.check(
            "faulty source slice is actually corrupted vs manifest",
            raw.status_code == 200
            and raw.headers.get("x-fault-injected", "").startswith("corrupt")
            and hashlib.sha256(raw.content).hexdigest()
            != meta["stripes"][1]["slices"]["a"],
            f"fault header={raw.headers.get('x-fault-injected')}",
        )
        t0 = time.monotonic()
        r = cross_read()
        elapsed = time.monotonic() - t0
        rep.check("recovered read status 200", r.status_code == 200,
                  f"status={r.status_code} in {elapsed:.1f}s body={r.text[:400]}")
        rep.check("recovered body equals original cross range", r.content == expected_cross,
                  f"sha got {hashlib.sha256(r.content).hexdigest()[:16]}")
        rep.check("header flags stripe 1 as recovered", r.headers.get("x-recovered-stripes") == "1",
                  r.headers.get("x-recovered-stripes", ""))
        rep.check("read stayed fast (<25s)", elapsed < 25, f"{elapsed:.1f}s")
        src.post("/faults/reset")

        rep.section("5. single-slice recovery: timeout on needed stripe-0/b")
        r = src.post(
            "/faults",
            json={"object_id": oid, "stripe": 0, "slice": "b", "mode": "timeout", "sleep_ms": 8000},
        )
        rep.check("inject timeout (0,b)", r.status_code == 200, r.text[:200])
        t0 = time.monotonic()
        r = cross_read()
        elapsed = time.monotonic() - t0
        rep.check("timeout-recovery read status 200", r.status_code == 200,
                  f"status={r.status_code} in {elapsed:.1f}s body={r.text[:400]}")
        rep.check("timeout-recovered body equals original", r.content == expected_cross)
        rep.check("header flags stripe 0 as recovered", "0" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))
        rep.check("timeout path bounded (<25s)", elapsed < 25, f"{elapsed:.1f}s")
        src.post("/faults/reset")

        rep.section("5b. intra-stripe a/b boundary: range needs BOTH data slices")
        # [32700, 32828) crosses the a|b split at slice_bytes=32768 inside
        # stripe 0: 68 bytes from a's tail + 60 bytes from b's head.
        intra_off, intra_len = 32700, 128
        expected_intra = original[intra_off : intra_off + intra_len]
        r = src.post(
            "/faults",
            json={"object_id": oid, "stripe": 0, "slice": "a", "mode": "corrupt"},
        )
        rep.check("inject corrupt (0,a) on intra-boundary range", r.status_code == 200, r.text[:200])
        r = api.get(
            f"/api/v1/objects/{oid}/range",
            params={"offset": intra_off, "length": intra_len},
        )
        rep.check("intra-boundary corrupt-a read 200", r.status_code == 200,
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("intra-boundary body equals original", r.content == expected_intra,
                  f"got {len(r.content)} bytes")
        rep.check("only stripe 0 accessed", r.headers.get("x-stripes-accessed") == "0",
                  r.headers.get("x-stripes-accessed", ""))
        rep.check("stripe 0 flagged recovered", r.headers.get("x-recovered-stripes") == "0",
                  r.headers.get("x-recovered-stripes", ""))
        src.post("/faults/reset")

        r = src.post(
            "/faults",
            json={"object_id": oid, "stripe": 0, "slice": "b", "mode": "timeout", "sleep_ms": 8000},
        )
        rep.check("inject timeout (0,b) on intra-boundary range", r.status_code == 200, r.text[:200])
        t0 = time.monotonic()
        r = api.get(
            f"/api/v1/objects/{oid}/range",
            params={"offset": intra_off, "length": intra_len},
        )
        elapsed = time.monotonic() - t0
        rep.check("intra-boundary timeout-b read 200", r.status_code == 200,
                  f"status={r.status_code} in {elapsed:.1f}s body={r.text[:300]}")
        rep.check("intra-boundary timeout body equals original", r.content == expected_intra)
        rep.check("stripe 0 recovered while both slices needed",
                  "0" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))
        rep.check("intra-boundary timeout bounded (<25s)", elapsed < 25, f"{elapsed:.1f}s")
        src.post("/faults/reset")

        rep.section("6. whole-segment rejection: stripe 1 has corrupt a + timeout p")
        r1 = src.post("/faults", json={"object_id": oid, "stripe": 1, "slice": "a", "mode": "corrupt"})
        r2 = src.post(
            "/faults",
            json={"object_id": oid, "stripe": 1, "slice": "p", "mode": "timeout", "sleep_ms": 8000},
        )
        rep.check("inject two fatal faults on stripe 1", r1.status_code == 200 and r2.status_code == 200)
        t0 = time.monotonic()
        r = cross_read()
        elapsed = time.monotonic() - t0
        rep.check("cross read rejected with 502", r.status_code == 502,
                  f"status={r.status_code} in {elapsed:.1f}s body={r.text[:500]}")
        ctype = r.headers.get("content-type", "")
        rep.check("error response is JSON (not object bytes)", ctype.startswith("application/json"), ctype)
        try:
            err = r.json()
        except json.JSONDecodeError:
            err = {}
        rep.check("error code stripe_blocked", err.get("error") == "stripe_blocked", str(err.get("error")))
        blocked = err.get("blocked_stripes", [])
        rep.check("exactly one blocked stripe reported", len(blocked) == 1, json.dumps(err, indent=2)[:600])
        if blocked:
            b0 = blocked[0]
            rep.check("blocked stripe index is 1", b0.get("stripe") == 1, str(b0.get("stripe")))
            states = {s["slice"]: s for s in b0.get("slices", [])}
            rep.check("block report mentions slice a failure",
                      states.get("a", {}).get("state") == "failed", json.dumps(b0, indent=2)[:800])
            rep.check("block report mentions slice p failure/timeout",
                      states.get("p", {}).get("state") == "failed"
                      and "timeout" in (states.get("p", {}).get("error") or ""),
                      json.dumps(states.get("p"), indent=2))
            rep.check("block report includes reason text", bool(b0.get("reason")), str(b0.get("reason"))[:200])
        rep.check("no octet-stream payload leaked", not ctype.startswith("application/octet-stream"), ctype)

        rep.section("7. healthy stripe still served while another is blocked")
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": 100, "length": 100})
        rep.check("stripe-0-only read 200 despite stripe-1 block", r.status_code == 200,
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("stripe-0 body correct", r.content == original[100:200])
        rep.check("accessed only stripe 0", r.headers.get("x-stripes-accessed") == "0",
                  r.headers.get("x-stripes-accessed", ""))
        src.post("/faults/reset")

        rep.section("8. recovery after clearing faults")
        r = cross_read()
        rep.check("post-reset cross read 200", r.status_code == 200, r.text[:300])
        rep.check("post-reset body correct", r.content == expected_cross)
        rep.check("post-reset no recovered stripes", r.headers.get("x-recovered-stripes") == "none",
                  r.headers.get("x-recovered-stripes", ""))

        rep.section("9. range validation")
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": len(original), "length": 10})
        rep.check("offset at object size -> 416", r.status_code == 416, f"status={r.status_code}")
        rep.check("416 body is range_not_satisfiable", r.json().get("error") == "range_not_satisfiable", r.text[:200])
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": 0})
        rep.check("missing length -> 422", r.status_code == 422, f"status={r.status_code}")
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": -1, "length": 10})
        rep.check("negative offset -> 422", r.status_code == 422, f"status={r.status_code}")
        r = api.get(f"/api/v1/objects/does-not-exist/range", params={"offset": 0, "length": 10})
        rep.check("unknown object -> 404", r.status_code == 404, f"status={r.status_code}")

    finally:
        api.close()
        src.close()

    print(f"\n{'='*60}")
    print(f"SELF-TEST RESULT: {rep.passed} passed, {rep.failed} failed")
    if rep.failures:
        print("Failures:")
        for f in rep.failures:
            print(f"  - {f}")
        return 1
    print("All recovery and rejection checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
