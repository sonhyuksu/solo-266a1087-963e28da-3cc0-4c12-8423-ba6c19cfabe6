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
  7. clearing faults restores the happy path,
  8. repair API: healthy slice -> ``no_repair_needed``; damaged on-disk
     slice (data or parity) -> reconstructed, manifest-verified, written
     back, byte-identical to the pristine reference; reads keep working
     during a repair; a failed write (injected source outage) leaves the
     stored original untouched and reports the cause; concurrent repairs of
     the same slice produce exactly one replacement, the other reports
     ``no_repair_needed``; the repaired slice is usable by later range
     reads without any in-memory recovery; and a source restart preserves
     the repaired slice.

``--data-dir`` points at the shard source's data directory (mounted volume)
so the self-test can damage the stored originals and compare them with the
pristine reference files shipped in the repository.  ``--restart-source``
optionally names a shell command that restarts the shard source, enabling
the persistence check.

Exit code is 0 only if every check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx

# A range that straddles the stripe boundary at 65536:
#   [65480, 65640) -> stripe 0 tail (slice b, 56 bytes)
#                    + stripe 1 head (slice a, 104 bytes)
OFFSET = 65480
LENGTH = 160
BOUNDARY = 65536

SLICES = ("a", "b", "p")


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


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def damage_on_disk(path: Path) -> str:
    """Flip one byte of a stored slice; return the damaged digest."""
    data = bytearray(path.read_bytes())
    data[11] ^= 0xFF
    path.write_bytes(bytes(data))
    return sha256_hex(bytes(data))


def slice_path(data_dir: Path, oid: str, stripe: int, sid: str) -> Path:
    return data_dir / "objects" / oid / "stripes" / str(stripe) / f"{sid}.bin"


def repair_url(api_url: str, oid: str, stripe: int, sid: str) -> str:
    return (
        f"{api_url}/api/v1/objects/{oid}/stripes/{stripe}/slices/{sid}/repair"
    )


def on_disk_digest(src: httpx.Client, oid: str, stripe: int, sid: str) -> dict:
    resp = src.get(f"/shards/{oid}/{stripe}/{sid}/digest")
    try:
        return resp.json()
    except ValueError:
        return {"status_code": resp.status_code, "text": resp.text[:200]}


def manifest_digest(meta: dict, stripe: int, sid: str) -> str:
    return meta["stripes"][stripe]["slices"][sid]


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
    parser.add_argument(
        "--data-dir",
        default=None,
        help=(
            "shard source data directory (the mounted ./data volume); enables "
            "the on-disk repair scenarios"
        ),
    )
    parser.add_argument(
        "--pristine-dir",
        default=str(Path(__file__).resolve().parents[1] / "data"),
        help="pristine reference data tree for byte-identical comparisons",
    )
    parser.add_argument(
        "--restart-source",
        default=None,
        help=(
            "shell command that restarts the shard source (enables the "
            "post-restart persistence repair check)"
        ),
    )
    args = parser.parse_args()

    data_dir = Path(args.data_dir) if args.data_dir else None
    pristine_dir = Path(args.pristine_dir)
    restart_source = args.restart_source

    original_path = Path(args.original)
    if not original_path.is_file():
        print(f"original object not found: {original_path}", file=sys.stderr)
        print("Run: python3 shard_source/seed.py --data-dir data", file=sys.stderr)
        return 2
    restore_data = data_dir is not None
    backup_dir = Path(tempfile.mkdtemp(prefix="arc-repair-backup.")) if restore_data else None

    original = original_path.read_bytes()
    expected_cross = original[OFFSET : OFFSET + LENGTH]
    if len(expected_cross) != LENGTH:
        print("test range exceeds object size", file=sys.stderr)
        return 2

    rep = Reporter()
    api = httpx.Client(base_url=args.api, timeout=45.0)
    src = httpx.Client(base_url=args.source, timeout=15.0)
    oid = args.object_id
    manifest_meta: dict = {}

    print(f"API    : {args.api}")
    print(f"Source : {args.source}")
    print(f"Object : {oid} ({len(original)} bytes) at {original_path}")
    print(f"Cross range: offset={OFFSET} length={LENGTH} (boundary={BOUNDARY})")
    if data_dir is not None:
        print(f"Data   : {data_dir} (repair scenarios enabled)")
        if backup_dir is not None:
            shutil.copytree(
                data_dir / "objects" / args.object_id,
                backup_dir / "objects" / args.object_id,
            )
            print(f"Backup : {backup_dir} (pristine bytes to restore afterwards)")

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
        manifest_meta = meta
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

        rep.section("10. repair API: invalid identifiers / unknown object")
        r = api.post(repair_url(args.api, oid, 3, "a"))
        rep.check("stripe outside manifest -> 422", r.status_code == 422,
                  f"status={r.status_code} body={r.text[:300]}")
        r = api.post(repair_url(args.api, oid, 0, "q"))
        rep.check("unknown slice id -> 422", r.status_code == 422,
                  f"status={r.status_code} body={r.text[:300]}")
        r = api.post(repair_url(args.api, "does-not-exist", 0, "a"))
        rep.check("repair unknown object -> 404", r.status_code == 404,
                  f"status={r.status_code} body={r.text[:300]}")
        r = api.post(
            f"/api/v1/objects/{oid}/repair", params={"stripe": 0, "slice": "p"}
        )
        rep.check("query-parameter alias works", r.status_code == 200
                  and r.json().get("status") == "no_repair_needed", r.text[:300])

        if data_dir is None:
            rep.check("repair scenarios need --data-dir", False,
                      "run with --data-dir pointing at the shard source volume")
        else:
            rep.section("11. repair API: healthy on-disk slices -> no_repair_needed")
            healthy = []
            for stripe in range(manifest_meta["stripe_count"]):
                for sid in SLICES:
                    r = api.post(repair_url(args.api, oid, stripe, sid))
                    healthy.append((stripe, sid, r))
            rep.check(
                "all initially healthy slices report no_repair_needed",
                all(r.status_code == 200 and r.json().get("status") == "no_repair_needed" for _, _, r in healthy),
                str([(s, sid, r.status_code, r.json().get("status")) for s, sid, r in healthy]),
            )
            r0 = next(r for s, sid, r in healthy if s == 0 and sid == "a").json()
            rep.check("no_repair_needed wrote zero bytes", r0.get("bytes_written") == 0,
                      str(r0.get("bytes_written")))
            rep.check("no_repair_needed digest equals manifest",
                      r0.get("on_disk_sha256") == manifest_digest(manifest_meta, 0, "a"),
                      str(r0.get("on_disk_sha256")))

            # Reference bytes must come from a copy taken *before* any damage.
            # When --data-dir is the repository data/ tree, --pristine-dir
            # defaults to that same (soon-to-be-damaged) path, so use the
            # backup made at start whenever one exists.
            pristine = backup_dir if backup_dir is not None else pristine_dir
            rep.section("12. repair API: damaged DATA slice is reconstructed and written back")
            target = slice_path(data_dir, oid, 2, "b")
            damaged_sha = damage_on_disk(target)
            ref_b = pristine / "objects" / oid / "stripes" / "2" / "b.bin"
            rep.check("stripe 2/b damaged on disk",
                      damaged_sha != manifest_digest(manifest_meta, 2, "b"))
            r = api.post(repair_url(args.api, oid, 2, "b"))
            body = r.json()
            rep.check("repair damaged data slice -> 200", r.status_code == 200, r.text[:400])
            rep.check("status repaired", body.get("status") == "repaired", str(body.get("status")))
            rep.check("reconstructed from a,p",
                      sorted(body.get("reconstructed_from") or []) == ["a", "p"],
                      str(body.get("reconstructed_from")))
            rep.check("both sibling slices manifest-verified",
                      all(s.get("state") == "verified" for s in body.get("sources", [])),
                      json.dumps(body.get("sources"), indent=2)[:400])
            rep.check("previous digest is the damaged one",
                      body.get("previous_on_disk_sha256") == damaged_sha,
                      str(body.get("previous_on_disk_sha256")))
            fresh = on_disk_digest(src, oid, 2, "b")
            rep.check("on-disk digest matches manifest after write",
                      fresh.get("sha256") == manifest_digest(manifest_meta, 2, "b"),
                      str(fresh.get("sha256")))
            rep.check("written file byte-identical to pristine reference",
                      ref_b.is_file() and target.read_bytes() == ref_b.read_bytes(),
                      str(ref_b))
            r = api.post(repair_url(args.api, oid, 2, "b"))
            rep.check("second repair -> no_repair_needed",
                      r.status_code == 200 and r.json().get("status") == "no_repair_needed",
                      r.text[:300])

            rep.section("13. repair API: damaged PARITY slice is reconstructed and written back")
            target_p = slice_path(data_dir, oid, 1, "p")
            damage_on_disk(target_p)
            r = api.post(repair_url(args.api, oid, 1, "p"))
            body = r.json()
            rep.check("repair damaged parity slice -> 200", r.status_code == 200, r.text[:300])
            rep.check("parity repair status repaired", body.get("status") == "repaired",
                      str(body.get("status")))
            rep.check("parity reconstructed from a,b",
                      sorted(body.get("reconstructed_from") or []) == ["a", "b"],
                      str(body.get("reconstructed_from")))
            rep.check("parity digest restored",
                      on_disk_digest(src, oid, 1, "p").get("sha256")
                      == manifest_digest(manifest_meta, 1, "p"))

            rep.section("14. repair API: sibling fetch failure aborts without touching the original")
            target_f = slice_path(data_dir, oid, 0, "a")
            untouched_sha = damage_on_disk(target_f)
            src.post(
                "/faults",
                json={"object_id": oid, "stripe": 0, "slice": "p", "mode": "corrupt"},
            )
            r = api.post(repair_url(args.api, oid, 0, "a"))
            body = r.json()
            rep.check("corrupt sibling -> repair fails 502", r.status_code == 502, r.text[:300])
            rep.check("failure code repair_verification_failed",
                      body.get("error") == "repair_verification_failed",
                      str(body.get("error")))
            rep.check("failed repair reports sibling diagnostics",
                      any(s.get("slice") == "p" and s.get("state") == "failed"
                          for s in body.get("details", {}).get("slices", [])),
                      json.dumps(body.get("details"), indent=2)[:500])
            rep.check("original untouched after failed fetch",
                      on_disk_digest(src, oid, 0, "a").get("sha256") == untouched_sha,
                      str(on_disk_digest(src, oid, 0, "a").get("sha256")))
            src.post("/faults/reset")
            r = api.post(repair_url(args.api, oid, 0, "a"))
            rep.check("repair succeeds after clearing the fault",
                      r.status_code == 200 and r.json().get("status") == "repaired",
                      r.text[:300])

            rep.section("14b. repair API: write-back failure leaves the original untouched")
            target_w = slice_path(data_dir, oid, 0, "a")
            damaged_sha_w = damage_on_disk(target_w)
            src.post(
                "/faults",
                json={
                    "object_id": oid,
                    "stripe": 0,
                    "slice": "a",
                    "mode": "ok",
                    "write_mode": "error",
                },
            )
            r = api.post(repair_url(args.api, oid, 0, "a"))
            body = r.json()
            rep.check("PUT rejected by source -> repair fails 502",
                      r.status_code == 502, r.text[:300])
            rep.check("write failure code repair_write_failed",
                      body.get("error") == "repair_write_failed", str(body.get("error")))
            rep.check("write failure names the write stage",
                      body.get("details", {}).get("stage") == "write",
                      json.dumps(body.get("details"), indent=2)[:400])
            rep.check("write failure carries the source HTTP status",
                      body.get("details", {}).get("status_code") == 500,
                      str(body.get("details", {}).get("status_code")))
            rep.check("write failure text mentions the source and cause",
                      "500" in body.get("message", "")
                      and "shard source" in body.get("message", ""),
                      body.get("message", "")[:200])
            rep.check("write failure states the original is unchanged",
                      body.get("original_unchanged") is True,
                      str(body.get("original_unchanged")))
            rep.check("original untouched after failed write",
                      on_disk_digest(src, oid, 0, "a").get("sha256") == damaged_sha_w,
                      str(on_disk_digest(src, oid, 0, "a").get("sha256")))
            rep.check("stored bytes unchanged after failed write",
                      sha256_hex(target_w.read_bytes()) == damaged_sha_w)
            src.post("/faults/reset")
            r = api.post(repair_url(args.api, oid, 0, "a"))
            rep.check("repair succeeds after clearing the write fault",
                      r.status_code == 200 and r.json().get("status") == "repaired",
                      r.text[:300])

            rep.section("14c. repair API: timeout on write-back reports the cause")
            target_t = slice_path(data_dir, oid, 1, "a")
            damaged_sha_t = damage_on_disk(target_t)
            src.post(
                "/faults",
                json={
                    "object_id": oid,
                    "stripe": 1,
                    "slice": "a",
                    "mode": "ok",
                    "write_mode": "timeout",
                    "write_sleep_ms": 6000,
                },
            )
            r = api.post(repair_url(args.api, oid, 1, "a"))
            body = r.json()
            rep.check("PUT timeout -> repair fails 502", r.status_code == 502,
                      r.text[:300])
            rep.check("timeout failure code repair_write_failed",
                      body.get("error") == "repair_write_failed", str(body.get("error")))
            rep.check("timeout failure classified as timeout",
                      body.get("details", {}).get("category") == "timeout",
                      str(body.get("details", {}).get("category")))
            rep.check("timeout failure reports original unchanged",
                      body.get("original_unchanged") is True,
                      str(body.get("original_unchanged")))
            rep.check("original untouched after write timeout",
                      on_disk_digest(src, oid, 1, "a").get("sha256") == damaged_sha_t)
            src.post("/faults/reset")
            r = api.post(repair_url(args.api, oid, 1, "a"))
            rep.check("repair succeeds after clearing the timeout fault",
                      r.status_code == 200 and r.json().get("status") == "repaired",
                      r.text[:300])

            rep.section("15. repair API: reads proceed while a repair is in flight")
            # Damage parity of stripe 1 and slow the *write* leg of the repair
            # (the PUT handler sleeps 1.2s, below the API's 2s slice timeout,
            # before replacing the file).  Range reads of stripe 1's data
            # slices must not wait for the repair.
            damage_on_disk(slice_path(data_dir, oid, 1, "p"))
            src.post(
                "/faults",
                json={
                    "object_id": oid,
                    "stripe": 1,
                    "slice": "p",
                    "mode": "ok",
                    "write_mode": "delay",
                    "write_sleep_ms": 1200,
                },
            )
            repair_result: list[httpx.Response] = []

            def run_repair() -> None:
                repair_result.append(
                    httpx.post(repair_url(args.api, oid, 1, "p"), timeout=30)
                )

            started = time.monotonic()
            repair_thread = threading.Thread(target=run_repair, daemon=True)
            repair_thread.start()
            time.sleep(0.4)  # let the repair get into its (delayed) write
            observed = []
            read_started = time.monotonic()
            for offset, length in ((66000, 100), (70000, 100), (65480, 160)):
                rr = api.get(
                    f"/api/v1/objects/{oid}/range",
                    params={"offset": offset, "length": length},
                )
                observed.append(
                    (rr.status_code, rr.content == original[offset : offset + length])
                )
            read_elapsed = time.monotonic() - read_started
            repair_thread.join(timeout=30)
            repair_elapsed = time.monotonic() - started
            rep.check("3 reads during a slowed repair all 200 and byte-exact",
                      all(sc == 200 and ok for sc, ok in observed), str(observed))
            rep.check("reads did not wait for the repair", read_elapsed < 1.5,
                      f"{read_elapsed:.2f}s (repair took {repair_elapsed:.2f}s)")
            rep.check("in-flight repair completed",
                      bool(repair_result)
                      and repair_result[0].status_code == 200
                      and repair_result[0].json().get("status") == "repaired",
                      repair_result[0].text[:300] if repair_result else "no response")
            rep.check("in-flight repair restored the slice",
                      on_disk_digest(src, oid, 1, "p").get("sha256")
                      == manifest_digest(manifest_meta, 1, "p"))
            src.post("/faults/reset")
            rr = api.get(
                f"/api/v1/objects/{oid}/range", params={"offset": 65480, "length": 160}
            )
            rep.check("read after repair is 200 and byte-exact",
                      rr.status_code == 200 and rr.content == expected_cross,
                      str(rr.status_code))
            rep.check("repaired slices are used directly (no recovery flag)",
                      rr.headers.get("x-recovered-stripes") == "none",
                      rr.headers.get("x-recovered-stripes", ""))

            rep.section("16. concurrent repairs of the SAME slice -> exactly one replacement")
            target_c = slice_path(data_dir, oid, 1, "b")
            damage_on_disk(target_c)
            expected_b = manifest_digest(manifest_meta, 1, "b")
            results: list[tuple[int, dict]] = []
            results_lock = threading.Lock()
            barrier = threading.Barrier(6)

            def one_repair() -> None:
                barrier.wait()
                resp = httpx.post(repair_url(args.api, oid, 1, "b"), timeout=30)
                with results_lock:
                    results.append((resp.status_code, resp.json()))

            threads = [threading.Thread(target=one_repair) for _ in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=40)
            statuses = [b.get("status") for _, b in results]
            rep.check("all 6 concurrent repair calls returned 200",
                      all(sc == 200 for sc, _ in results)
                      and len(results) == 6,
                      str([sc for sc, _ in results]))
            rep.check("exactly one request replaced the slice",
                      statuses.count("repaired") == 1, str(statuses))
            rep.check("the other five report no_repair_needed",
                      statuses.count("no_repair_needed") == 5, str(statuses))
            winners = [b for _, b in results if b.get("status") == "repaired"]
            rep.check("winner wrote exactly one slice worth of bytes",
                      bool(winners) and winners[0].get("bytes_written") == 32768,
                      str(winners[0].get("bytes_written")) if winners else "no repaired winner")
            rep.check("final on-disk digest matches manifest",
                      on_disk_digest(src, oid, 1, "b").get("sha256") == expected_b)

            rep.section("16b. shard source CAS: two writers, one winner, one HTTP 412")
            cas_target = slice_path(data_dir, oid, 2, "a")
            cas_damaged = damage_on_disk(cas_target)
            pristine_a = (pristine / "objects" / oid / "stripes" / "2" / "a.bin").read_bytes()
            cas_sha = manifest_digest(manifest_meta, 2, "a")
            cas_results: list[int] = []
            cas_barrier = threading.Barrier(2)

            def raw_put() -> None:
                cas_barrier.wait()
                resp = httpx.put(
                    f"{args.source}/shards/{oid}/2/a",
                    content=pristine_a,
                    headers={
                        "X-Expected-Sha256": cas_sha,
                        "X-Expected-Current-Sha256": cas_damaged,
                        "Content-Type": "application/octet-stream",
                    },
                    timeout=15,
                )
                with results_lock:
                    cas_results.append(resp.status_code)

            cas_threads = [threading.Thread(target=raw_put) for _ in range(2)]
            for t in cas_threads:
                t.start()
            for t in cas_threads:
                t.join(timeout=20)
            rep.check("CAS: one write 200, one rejected 412",
                      sorted(cas_results) == [200, 412], str(cas_results))
            rep.check("CAS: stored slice matches manifest",
                      on_disk_digest(src, oid, 2, "a").get("sha256") == cas_sha)

            rep.section("17. repaired slices survive a shard-source restart")
            if restart_source is None:
                rep.check("restart check skipped (no --restart-source given)", True)
            else:
                subprocess.run(restart_source, shell=True, check=True, timeout=180)
                wait_healthy(src, "/health")
                src.post("/faults/reset")
                stripe_b_before = on_disk_digest(src, oid, 1, "b").get("sha256")
                stripe_p_before = on_disk_digest(src, oid, 1, "p").get("sha256")
                rep.check("repaired 1/b still on disk after restart",
                          stripe_b_before == expected_b, str(stripe_b_before))
                rep.check("repaired 1/p still on disk after restart",
                          stripe_p_before == manifest_digest(manifest_meta, 1, "p"),
                          str(stripe_p_before))
                rr = api.get(
                    f"/api/v1/objects/{oid}/range",
                    params={"offset": 70000, "length": 100},
                )
                rep.check("stripe-1 read after restart 200 and byte-exact",
                          rr.status_code == 200 and rr.content == original[70000:70100],
                          str(rr.status_code))
                rep.check("no in-memory recovery needed after restart",
                          rr.headers.get("x-recovered-stripes") == "none",
                          rr.headers.get("x-recovered-stripes", ""))
                # Now use the previously repaired b and p as the TWO sources
                # for the next repair in the same stripe after restart.
                damage_on_disk(slice_path(data_dir, oid, 1, "a"))
                r = api.post(repair_url(args.api, oid, 1, "a"))
                body = r.json()
                rep.check("post-restart repair of 1/a succeeds", r.status_code == 200
                          and body.get("status") == "repaired", r.text[:300])
                rep.check("post-restart repair used the repaired b and p",
                          sorted(body.get("reconstructed_from") or []) == ["b", "p"],
                          str(body.get("reconstructed_from")))
                rep.check("post-restart repair verified both repaired siblings",
                          all(s.get("state") == "verified" for s in body.get("sources", [])),
                          json.dumps(body.get("sources"), indent=2)[:400])



    finally:
        src.post("/faults/reset")
        api.close()
        src.close()
        if backup_dir is not None and data_dir is not None:
            shutil.rmtree(data_dir / "objects" / args.object_id)
            shutil.copytree(
                backup_dir / "objects" / args.object_id,
                data_dir / "objects" / args.object_id,
            )
            shutil.rmtree(backup_dir)
            print(f"[selftest] restored original data tree under {data_dir}")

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
