"""Local HTTP shard source with programmable fault injection.

Serves the on-disk layout produced by ``seed.py``:

    GET  /health
    GET  /manifest/{object_id}
    GET  /shards/{object_id}/{stripe}/{slice_id}   (raw slice bytes)
    GET  /faults                                   list active faults
    POST /faults                                   set/replace a fault
    POST /faults/reset                             clear all faults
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
modified, which keeps demo scenarios repeatable.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DEFAULT_OBJECT_ID = os.environ.get("OBJECT_ID", "demo-archive-001")
DEFAULT_TIMEOUT_SLEEP_SECONDS = float(
    os.environ.get("FAULT_TIMEOUT_SECONDS", "30")
)

SLICE_IDS = ("a", "b", "p")
FAULT_MODES = ("ok", "corrupt", "timeout", "delay", "error")

app = FastAPI(
    title="Fault-Injecting Local Shard Source",
    version="1.0.0",
    description="Serves 2+1 XOR stripe slices and can simulate timeout/corruption.",
)

FaultKey = tuple[str, int, str]
faults: dict[FaultKey, "FaultSpec"] = {}
faults_lock = asyncio.Lock()


class FaultSpec(BaseModel):
    object_id: str = DEFAULT_OBJECT_ID
    stripe: int = Field(ge=0)
    slice: str
    mode: Literal["ok", "corrupt", "timeout", "delay", "error"]
    sleep_ms: int | None = Field(default=None, ge=0, le=600_000)
    corrupt_offset: int | None = Field(default=None, ge=0)
    corrupt_mask: int = Field(default=0xFF, ge=0, le=0xFF)

    def key(self) -> FaultKey:
        return (self.object_id, self.stripe, self.slice)

    def validate_slice(self) -> None:
        if self.slice not in SLICE_IDS:
            raise ValueError(
                f"slice must be one of {SLICE_IDS}, got {self.slice!r}"
            )


def _object_dir(object_id: str) -> Path:
    return DATA_DIR / "objects" / object_id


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
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=500, detail=f"manifest unreadable: {exc}") from exc
    return JSONResponse(content=payload)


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
        if spec.mode == "ok":
            faults.pop(key, None)
            action = "removed"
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
