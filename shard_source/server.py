"""Local HTTP shard source with programmable fault injection.

Serves the on-disk layout produced by ``seed.py``:

    GET  /health
    GET  /manifest/{object_id}
    GET  /shards/{object_id}/{stripe}/{slice_id}          (raw slice bytes)
    GET  /shards/{object_id}/{stripe}/{slice_id}/digest   (on-disk digest,
                                                          bypasses faults)
    PUT  /shards/{object_id}/{stripe}/{slice_id}          (atomic, conditional
                                                          repair write-back)
    GET  /faults                                  list active faults
    POST /faults                                  set/replace a fault
    POST /faults/reset                            clear all faults
    DELETE /faults/{object_id}/{stripe}/{slice_id} clear one fault

Fault modes for one ``(object, stripe, slice)`` target:

* ``ok``       -- serve the stored slice normally (also removes the fault)
* ``corrupt``  -- flip one byte of the response (default: byte 0 XOR 0xFF);
                  the on-disk file is untouched, so the manifest digest of
                  the served payload no longer matches
* ``timeout``  -- sleep past the client timeout before answering
* ``delay``    -- sleep ``sleep_ms`` then serve normally (latency testing)
* ``error``    -- answer HTTP 500

Faults are in-memory and disappear on restart; the seeded files are never
modified by fault injection, which keeps demo scenarios repeatable.  The
repair write-back below is the only path that changes the stored slices; it
is manifest-checked and atomically replaces the file (or leaves it alone),
which is what lets range readers proceed without reading a half-written slice.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DEFAULT_OBJECT_ID = os.environ.get("OBJECT_ID", "demo-archive-001")
DEFAULT_TIMEOUT_SLEEP_SECONDS = float(
    os.environ.get("FAULT_TIMEOUT_SECONDS", "30")
)

SLICE_IDS = ("a", "b", "p")
FAULT_MODES = ("ok", "corrupt", "timeout", "delay", "error")
ABSENT_TOKEN = "absent"

app = FastAPI(
    title="Fault-Injecting Local Shard Source",
    version="1.1.0",
    description=(
        "Serves 2+1 XOR stripe slices, injects timeout/corruption, and "
        "accepts atomic conditional repair write-back."
    ),
)

FaultKey = tuple[str, int, str]
faults: dict[FaultKey, "FaultSpec"] = {}
faults_lock = asyncio.Lock()
# Per-slice write locks; os.replace is already atomic for readers, this
# serialises concurrent writers so the conditional check is coherent.
write_locks: dict[FaultKey, asyncio.Lock] = {}


class FaultSpec(BaseModel):
    object_id: str = DEFAULT_OBJECT_ID
    stripe: int = Field(ge=0)
    slice: str
    mode: Literal["ok", "corrupt", "timeout", "delay", "error"]
    sleep_ms: int | None = Field(default=None, ge=0, le=600_000)
    corrupt_offset: int | None = Field(default=None, ge=0)
    corrupt_mask: int = Field(default=0xFF, ge=0, le=0xFF)
    # Optional separate fault for repair write-back (PUT).  Left at "ok" by
    # default so GET-side demos are unchanged; "error"/"timeout"/"delay"
    # exercise the repair API's write-failure/latency reporting without
    # touching the stored file.
    write_mode: Literal["ok", "error", "timeout", "delay"] = "ok"
    write_sleep_ms: int | None = Field(default=None, ge=0, le=600_000)

    def key(self) -> FaultKey:
        return (self.object_id, self.stripe, self.slice)

    def validate_slice(self) -> None:
        if self.slice not in SLICE_IDS:
            raise ValueError(
                f"slice must be one of {SLICE_IDS}, got {self.slice!r}"
            )


def _validate_object_id(object_id: str) -> None:
    if (
        not object_id
        or "/" in object_id
        or "\\" in object_id
        or ".." in object_id
        or object_id.strip() != object_id
    ):
        raise HTTPException(status_code=400, detail="invalid object_id")


def _object_dir(object_id: str) -> Path:
    return DATA_DIR / "objects" / object_id


def _slice_path(object_id: str, stripe: int, slice_id: str) -> Path:
    return _object_dir(object_id) / "stripes" / str(stripe) / f"{slice_id}.bin"


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_manifest_payload(object_id: str) -> dict:
    path = _object_dir(object_id) / "manifest.json"
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=(
                f"manifest for object {object_id!r} not found at {path}; "
                "run seed.py first"
            ),
        )
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=500, detail=f"manifest unreadable: {exc}"
        ) from exc


def _fault_view(key: FaultKey, spec: FaultSpec) -> dict:
    return {"object_id": key[0], "stripe": key[1], "slice": key[2], **spec.model_dump(exclude={"object_id", "stripe", "slice"})}


@app.get("/")
async def root() -> dict:
    return {
        "service": "fault-injecting-shard-source",
        "data_dir": str(DATA_DIR),
        "object_id": DEFAULT_OBJECT_ID,
        "endpoints": [
            "/health",
            "/manifest/{object_id}",
            "/shards/{object_id}/{stripe}/{slice_id}",
            "GET /shards/{object_id}/{stripe}/{slice_id}/digest",
            "PUT /shards/{object_id}/{stripe}/{slice_id}",
            "GET /faults",
            "POST /faults",
            "POST /faults/reset",
            "DELETE /faults/{object_id}/{stripe}/{slice_id}",
        ],
        "active_faults": len(faults),
    }


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "service": "shard-source",
        "data_dir": str(DATA_DIR),
        "object_id": DEFAULT_OBJECT_ID,
        "active_faults": len(faults),
    }


@app.get("/manifest/{object_id}")
async def get_manifest(object_id: str) -> JSONResponse:
    _validate_object_id(object_id)
    return JSONResponse(content=_load_manifest_payload(object_id))


@app.get("/shards/{object_id}/{stripe}/{slice_id}/digest")
async def get_shard_digest(
    object_id: str, stripe: int, slice_id: str
) -> JSONResponse:
    """On-disk digest of a stored slice.

    Deliberately ignores fault injection: this describes what is actually
    stored, not what a (possibly corrupted) GET would return.  The repair
    API uses it to decide whether the original still needs fixing and as the
    compare-and-swap token for the conditional write.
    """
    _validate_object_id(object_id)
    if slice_id not in SLICE_IDS:
        raise HTTPException(
            status_code=400, detail=f"slice_id must be one of {SLICE_IDS}"
        )
    path = _slice_path(object_id, stripe, slice_id)
    if not path.is_file():
        return JSONResponse(
            status_code=404,
            content={
                "object_id": object_id,
                "stripe": stripe,
                "slice": slice_id,
                "exists": False,
                "path": str(path),
            },
        )
    try:
        digest = await asyncio.to_thread(_sha256_file, path)
        size = path.stat().st_size
    except OSError as exc:
        raise HTTPException(
            status_code=500, detail=f"cannot read digest of {path}: {exc}"
        ) from exc
    return JSONResponse(
        content={
            "object_id": object_id,
            "stripe": stripe,
            "slice": slice_id,
            "exists": True,
            "size": size,
            "sha256": digest,
            "path": str(path),
        }
    )


@app.put("/shards/{object_id}/{stripe}/{slice_id}")
async def put_shard(
    object_id: str,
    stripe: int,
    slice_id: str,
    request: Request,
    x_expected_sha256: str | None = Header(default=None),
    x_expected_current_sha256: str | None = Header(default=None),
) -> JSONResponse:
    """Atomically replace a stored slice after manifest-style validation.

    Safety properties required by the repair API:

    * the payload's SHA-256 must equal ``X-Expected-Sha256`` (the manifest
      digest), and its length must equal the manifest ``slice_bytes`` -- the
      source re-checks the manifest itself and rejects anything else with
      HTTP 422 *before* touching the file;
    * ``X-Expected-Current-Sha256`` is a compare-and-swap token: the write
      only happens if the current on-disk digest still equals it (use the
      literal ``absent`` to require the file not to exist).  Otherwise HTTP
      412 and the file is untouched;
    * the replacement is written to a temporary file in the same directory
      and ``os.replace``d into place, so a concurrent reader sees either the
      old or the new whole slice, never a half-written one.
    """
    _validate_object_id(object_id)
    if slice_id not in SLICE_IDS:
        raise HTTPException(
            status_code=400, detail=f"slice_id must be one of {SLICE_IDS}"
        )
    spec = faults.get((object_id, stripe, slice_id))
    write_mode = spec.write_mode if spec is not None else "ok"
    if write_mode == "timeout":
        delay = (
            spec.write_sleep_ms / 1000.0
            if spec is not None and spec.write_sleep_ms is not None
            else DEFAULT_TIMEOUT_SLEEP_SECONDS
        )
        await asyncio.sleep(delay)
    elif write_mode == "delay":
        delay_ms = (
            spec.write_sleep_ms
            if spec is not None and spec.write_sleep_ms is not None
            else 500
        )
        await asyncio.sleep(delay_ms / 1000.0)
    elif write_mode == "error":
        raise HTTPException(
            status_code=500,
            detail=(
                "injected write fault: HTTP 500 for "
                f"{object_id}/{stripe}/{slice_id}"
            ),
        )
    if not x_expected_sha256 or len(x_expected_sha256) != 64:
        raise HTTPException(
            status_code=422,
            detail="X-Expected-Sha256 header must be a 64-char hex digest",
        )
    if not x_expected_current_sha256:
        raise HTTPException(
            status_code=422,
            detail=(
                "X-Expected-Current-Sha256 header is required for "
                "compare-and-swap (use 'absent' when the file must not exist)"
            ),
        )
    expected_sha = x_expected_sha256.lower()

    manifest = _load_manifest_payload(object_id)
    try:
        entry = next(
            item for item in manifest["stripes"] if int(item["stripe"]) == stripe
        )
        raw_entry = entry["slices"][slice_id]
    except (StopIteration, KeyError, TypeError, ValueError):
        raise HTTPException(
            status_code=422,
            detail=(
                f"manifest has no entry for stripe {stripe} slice {slice_id!r}"
            ),
        )
    manifest_sha = (
        raw_entry["sha256"] if isinstance(raw_entry, dict) else raw_entry
    )
    if manifest_sha.lower() != expected_sha:
        raise HTTPException(
            status_code=422,
            detail=(
                "X-Expected-Sha256 does not match the manifest digest for "
                f"stripe {stripe} slice {slice_id}"
            ),
        )

    body = await request.body()
    if len(body) != int(manifest["slice_bytes"]):
        raise HTTPException(
            status_code=422,
            detail=(
                f"payload is {len(body)} bytes; manifest slice_bytes is "
                f"{manifest['slice_bytes']}"
            ),
        )
    actual_sha = hashlib.sha256(body).hexdigest()
    if actual_sha != expected_sha:
        raise HTTPException(
            status_code=422,
            detail=(
                f"payload sha256 {actual_sha[:16]}... does not match "
                f"X-Expected-Sha256 {expected_sha[:16]}..."
            ),
        )

    key = (object_id, stripe, slice_id)
    lock = write_locks.setdefault(key, asyncio.Lock())
    async with lock:
        path = _slice_path(object_id, stripe, slice_id)
        current_exists = path.is_file()
        current_sha = (
            await asyncio.to_thread(_sha256_file, path) if current_exists else None
        )
        token = x_expected_current_sha256.lower()
        current_matches_expected = (
            (token == ABSENT_TOKEN and not current_exists)
            or (
                current_exists
                and current_sha is not None
                and token == current_sha.lower()
            )
        )
        if not current_matches_expected:
            return JSONResponse(
                status_code=412,
                content={
                    "ok": False,
                    "error": "precondition_failed",
                    "message": (
                        "on-disk slice changed since it was inspected; "
                        "nothing was written"
                    ),
                    "object_id": object_id,
                    "stripe": stripe,
                    "slice": slice_id,
                    "expected_current_sha256": token,
                    "current_sha256": current_sha,
                    "exists": current_exists,
                },
            )

        if current_sha == expected_sha and current_exists:
            # Already correct: report without rewriting.
            return JSONResponse(
                status_code=200,
                content={
                    "ok": True,
                    "written": False,
                    "reason": "already_matches",
                    "object_id": object_id,
                    "stripe": stripe,
                    "slice": slice_id,
                    "sha256": expected_sha,
                    "size": len(body),
                },
            )

        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{slice_id}.repair-", suffix=".tmp", dir=str(path.parent)
            )
            tmp_path = Path(tmp_name)
            with os.fdopen(fd, "wb") as handle:
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
            # fsync the directory so the rename survives a crash/restart.
            dir_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
            tmp_path = None
        except OSError as exc:
            raise HTTPException(
                status_code=500,
                detail=f"write failed for {path}: {exc}; original untouched",
            ) from exc
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    return JSONResponse(
        status_code=200,
        content={
            "ok": True,
            "written": True,
            "object_id": object_id,
            "stripe": stripe,
            "slice": slice_id,
            "sha256": expected_sha,
            "size": len(body),
            "previous_sha256": current_sha,
        },
    )


@app.get("/shards/{object_id}/{stripe}/{slice_id}")
async def get_shard(object_id: str, stripe: int, slice_id: str) -> Response:
    if slice_id not in SLICE_IDS:
        raise HTTPException(
            status_code=400, detail=f"slice_id must be one of {SLICE_IDS}"
        )
    path = _object_dir(object_id) / "stripes" / str(stripe) / f"{slice_id}.bin"
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"slice {object_id}/{stripe}/{slice_id} not found at {path}",
        )

    spec = faults.get((object_id, stripe, slice_id))
    mode = spec.mode if spec is not None else "ok"

    if mode == "timeout":
        delay = (
            spec.sleep_ms / 1000.0
            if spec is not None and spec.sleep_ms is not None
            else DEFAULT_TIMEOUT_SLEEP_SECONDS
        )
        # Intentionally longer than the API client's timeout; the client
        # gives up and reconstructs from the other two slices.
        await asyncio.sleep(delay)

    elif mode == "delay":
        delay_ms = spec.sleep_ms if spec is not None and spec.sleep_ms is not None else 500
        await asyncio.sleep(delay_ms / 1000.0)

    elif mode == "error":
        raise HTTPException(
            status_code=500,
            detail=f"injected fault: HTTP 500 for {object_id}/{stripe}/{slice_id}",
        )

    data = await asyncio.to_thread(path.read_bytes)
    injected = "none"

    if mode == "corrupt":
        offset = (
            spec.corrupt_offset
            if spec is not None and spec.corrupt_offset is not None
            else 0
        ) % len(data)
        mask = spec.corrupt_mask if spec is not None else 0xFF
        corrupted = bytearray(data)
        corrupted[offset] ^= mask
        data = bytes(corrupted)
        injected = f"corrupt(offset={offset},mask=0x{mask:02x})"

    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "X-Shard-Id": f"{object_id}/{stripe}/{slice_id}",
            "X-Fault-Injected": injected,
        },
    )


@app.get("/faults")
async def list_faults() -> dict:
    async with faults_lock:
        return {
            "faults": [_fault_view(key, spec) for key, spec in sorted(faults.items())]
        }


@app.post("/faults")
async def set_fault(spec: FaultSpec) -> dict:
    try:
        spec.validate_slice()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    key = spec.key()
    async with faults_lock:
        # "ok" clears the GET-side fault, but a write-side fault on the same
        # target is independent and must not be silently dropped.
        if spec.mode == "ok":
            existing = faults.get(key)
            if spec.write_mode == "ok":
                faults.pop(key, None)
                action = "removed"
            elif existing is not None:
                existing.write_mode = spec.write_mode
                existing.write_sleep_ms = spec.write_sleep_ms
                action = "write_fault_updated"
            else:
                faults[key] = spec
                action = "write_fault_active"
        else:
            faults[key] = spec
            action = "active"
        views = [_fault_view(k, v) for k, v in sorted(faults.items())]
    return {"ok": True, "action": action, "fault": _fault_view(key, spec), "faults": views}


@app.post("/faults/reset")
async def reset_faults() -> dict:
    async with faults_lock:
        cleared = len(faults)
        faults.clear()
    return {"ok": True, "cleared": cleared}


@app.delete("/faults/{object_id}/{stripe}/{slice_id}")
async def delete_fault(object_id: str, stripe: int, slice_id: str) -> dict:
    if slice_id not in SLICE_IDS:
        raise HTTPException(status_code=400, detail=f"slice_id must be one of {SLICE_IDS}")
    key = (object_id, stripe, slice_id)
    async with faults_lock:
        existed = faults.pop(key, None) is not None
    return {"ok": True, "removed": existed}
