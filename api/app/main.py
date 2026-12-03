"""FastAPI service: serve object byte ranges from the 2+1 XOR stripe store.

Endpoints
---------
GET  /healthz                                         liveness / readiness hint
GET  /                                                service info
GET  /api/v1/objects/{object_id}/meta                 manifest geometry/hashes
GET  /api/v1/objects/{object_id}/range?offset=&length=  raw object bytes
GET  /range?offset=&length=                           alias for the configured
                                                      (single) object
POST /api/v1/objects/{object_id}/stripes/{stripe}/slices/{slice_id}/repair
                                                      repair one on-disk slice

The range endpoint touches only the stripes covered by ``[offset,
offset+length)``.  Every returned byte comes from a slice whose SHA-256
matches the manifest -- either fetched directly or reconstructed from the
other two slices and digest-checked.  If any covered stripe cannot be made
trustworthy the call fails with HTTP 502 and names the blocked stripes; no
partial object bytes are returned.

The repair endpoint fixes the *stored* redundancy: it reconstructs a
damaged ``a`` / ``b`` / ``p`` slice from the other two (manifest-verified)
slices and writes it back to the shard source atomically.  It is independent
of range reads: reads never wait for a repair and only ever observe the
whole old or whole new slice.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, Response

from .config import Settings
from .manifest import Manifest, fetch_manifest, ManifestError
from .recovery import StripeRecovery, recover_stripe
from .repair import RepairError, repair_slice
from .source_client import ShardSourceClient
from .stripe import SLICE_IDS, RangeError, resolve_end, stripe_spans

logger = logging.getLogger("archive-recovery")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def _error(status_code: int, body: dict[str, Any]) -> JSONResponse:
    return JSONResponse(status_code=status_code, content=body)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    app.state.settings = settings
    app.state.manifest = None
    source = ShardSourceClient(settings.shard_base_url, settings.shard_timeout_seconds)
    app.state.source = source
    # One repair lock per (object, stripe, slice); concurrent repairs of the
    # same slice are serialised in-process and the shard source's conditional
    # PUT is the cross-process guard.
    app.state.repair_locks: dict[tuple[str, int, str], asyncio.Lock] = {}

    # The shard source (and its seed step) may still be starting; wait for
    # the manifest instead of crashing the API container.
    async with httpx.AsyncClient(timeout=10.0) as manifest_client:
        for attempt in range(1, settings.manifest_retries + 1):
            try:
                manifest = await fetch_manifest(settings.manifest_url, manifest_client)
                app.state.manifest = manifest
                logger.info(
                    "manifest loaded for %s: %d stripes, slice_bytes=%d, "
                    "stripe_data_bytes=%d (source=%s)",
                    manifest.object_id,
                    manifest.stripe_count,
                    manifest.slice_bytes,
                    manifest.stripe_data_bytes,
                    settings.shard_base_url,
                )
                break
            except Exception as exc:  # noqa: BLE001 - startup retry boundary
                if attempt == 1 or attempt % 5 == 0:
                    logger.warning(
                        "manifest fetch attempt %d/%d failed: %s: %s",
                        attempt,
                        settings.manifest_retries,
                        type(exc).__name__,
                        exc,
                    )
                await asyncio.sleep(1.0)

    if app.state.manifest is None:
        logger.error(
            "could not load manifest from %s after %d attempts; "
            "range requests will return 503",
            settings.manifest_url,
            settings.manifest_retries,
        )

    try:
        yield
    finally:
        await source.aclose()


async def serve_range(
    app: FastAPI, object_id: str, offset: int, length: int
) -> Response:
    """Core range-serving logic shared by the canonical and alias routes."""
    settings: Settings = app.state.settings
    manifest: Manifest | None = app.state.manifest

    if manifest is None:
        return _error(
            503,
            {
                "error": "manifest_unavailable",
                "message": "The manifest could not be loaded from the shard source.",
            },
        )
    if object_id != manifest.object_id:
        return _error(
            404,
            {
                "error": "unknown_object",
                "object_id": object_id,
                "known_object_id": manifest.object_id,
            },
        )
    if length > settings.max_range_bytes:
        return _error(
            413,
            {
                "error": "range_too_large",
                "length": length,
                "max_length": settings.max_range_bytes,
            },
        )

    try:
        end = resolve_end(offset, length, manifest.object_size)
    except RangeError as exc:
        return _error(
            416,
            {
                "error": "range_not_satisfiable",
                "detail": str(exc),
                "object_id": object_id,
                "object_size": manifest.object_size,
                "offset": offset,
                "length": length,
            },
        )

    clamped = end < offset + length
    spans = stripe_spans(offset, end, manifest.stripe_data_bytes)

    logger.info(
        "range object=%s offset=%d length=%d end=%d stripes=%s",
        object_id,
        offset,
        length,
        end,
        [s.stripe for s in spans],
    )

    results: list[StripeRecovery] = await asyncio.gather(
        *(recover_stripe(app.state.source, manifest, span) for span in spans)
    )

    blocked = [r for r in results if not r.ok]
    if blocked:
        logger.warning(
            "range blocked object=%s offset=%d length=%d stripes=%s",
            object_id,
            offset,
            length,
            [r.stripe for r in blocked],
        )
        return _error(
            502,
            {
                "error": "stripe_blocked",
                "message": (
                    "The requested segment could not be fully verified and "
                    "recovered; no object bytes are returned."
                ),
                "object_id": object_id,
                "offset": offset,
                "requested_length": length,
                "served_end": end,
                "object_size": manifest.object_size,
                "stripes_accessed": [r.stripe for r in results],
                "blocked_stripes": [r.to_blocked_dict() for r in blocked],
                "recovered_stripes": [
                    r.stripe for r in results if r.recovered_slices
                ],
            },
        )

    body = b"".join(r.segment or b"" for r in results)
    recovered = [r.stripe for r in results if r.recovered_slices]
    headers = {
        "Content-Type": "application/octet-stream",
        "Content-Length": str(len(body)),
        "Cache-Control": "no-store",
        "X-Object-Id": object_id,
        "X-Offset": str(offset),
        "X-Length": str(len(body)),
        "X-Requested-Length": str(length),
        "X-Object-Size": str(manifest.object_size),
        "X-Stripes-Accessed": ",".join(str(r.stripe) for r in results),
        "X-Recovered-Stripes": ",".join(str(s) for s in recovered)
        if recovered
        else "none",
        "X-Verification": "sha256-slice-manifest",
    }
    if clamped:
        headers["X-Range-Clamped"] = "true"
    return Response(content=body, headers=headers)


async def serve_repair(
    app: FastAPI,
    object_id: str,
    stripe: int,
    slice_id: str,
) -> JSONResponse:
    """Reconstruct and write back one stored slice, or report it healthy.

    HTTP status:
    * 200 -- ``repaired`` or ``no_repair_needed``
    * 404 -- unknown object
    * 409 -- the conditional write lost a race to another writer that left
      the slice still broken (reported with the observed on-disk digest)
    * 422 -- invalid stripe / slice id
    * 502 -- fetch, verification or write failed; ``original_unchanged``
      reports whether the stored slice still has its pre-repair digest
    * 503 -- manifest unavailable
    """
    manifest: Manifest | None = app.state.manifest
    if manifest is None:
        return _error(
            503,
            {
                "error": "manifest_unavailable",
                "message": "The manifest could not be loaded from the shard source.",
            },
        )
    if object_id != manifest.object_id:
        return _error(
            404,
            {
                "error": "unknown_object",
                "object_id": object_id,
                "known_object_id": manifest.object_id,
            },
        )

    if slice_id not in SLICE_IDS:
        return _error(
            422,
            {
                "error": "invalid_slice",
                "object_id": object_id,
                "stripe": stripe,
                "slice": slice_id,
                "allowed_slices": list(SLICE_IDS),
            },
        )
    if stripe < 0 or stripe >= manifest.stripe_count:
        return _error(
            422,
            {
                "error": "stripe_out_of_range",
                "object_id": object_id,
                "stripe": stripe,
                "stripe_count": manifest.stripe_count,
            },
        )

    lock = app.state.repair_locks.setdefault(
        (object_id, stripe, slice_id), asyncio.Lock()
    )
    logger.info(
        "repair requested object=%s stripe=%d slice=%s",
        object_id,
        stripe,
        slice_id,
    )
    try:
        result = await repair_slice(
            app.state.source, manifest, stripe, slice_id, lock
        )
    except RepairError as exc:
        logger.warning(
            "repair failed object=%s stripe=%d slice=%s code=%s: %s",
            object_id,
            stripe,
            slice_id,
            exc.code,
            exc.message,
        )
        return _error(
            exc.status_code,
            exc.to_dict(object_id, stripe, slice_id),
        )
    except ManifestError as exc:
        return _error(
            500,
            {
                "error": "manifest_inconsistent",
                "object_id": object_id,
                "stripe": stripe,
                "slice": slice_id,
                "message": str(exc),
            },
        )
    except Exception as exc:  # noqa: BLE001 - never leave a repair unexplained
        logger.exception(
            "unexpected repair failure object=%s stripe=%d slice=%s",
            object_id,
            stripe,
            slice_id,
        )
        return _error(
            500,
            {
                "error": "repair_internal_error",
                "status": "failed",
                "object_id": object_id,
                "stripe": stripe,
                "slice": slice_id,
                "message": f"{type(exc).__name__}: {exc}",
                "original_unchanged": False,
                "details": {"stage": "unknown"},
            },
        )

    logger.info(
        "repair %s object=%s stripe=%d slice=%s on_disk_sha256=%s",
        result.status,
        object_id,
        stripe,
        slice_id,
        (result.on_disk_sha256 or "")[:16],
    )
    body = result.to_dict()
    body["error"] = None
    body["http_status"] = 200
    return JSONResponse(status_code=200, content=body)


def create_app() -> FastAPI:
    app = FastAPI(
        title="Archive Range Recovery API",
        version="1.0.0",
        description=(
            "Offset/length object reads over 2-data + 1-XOR-parity stripes "
            "with manifest SHA-256 verification and automatic reconstruction."
        ),
        lifespan=lifespan,
    )

    @app.get("/", tags=["meta"])
    async def root() -> dict[str, Any]:
        manifest: Manifest | None = app.state.manifest
        return {
            "service": "archive-range-recovery-api",
            "version": app.version,
            "docs": "/docs",
            "endpoints": [
                "/healthz",
                "/range?offset=0&length=1024",
                "/api/v1/objects/{object_id}/meta",
                "/api/v1/objects/{object_id}/range?offset=0&length=1024",
                "POST /api/v1/objects/{object_id}/stripes/{stripe}/slices/{a|b|p}/repair",
            ],
            "manifest_loaded": manifest is not None,
            "object_id": manifest.object_id if manifest else None,
        }

    @app.get("/healthz", tags=["meta"])
    async def healthz() -> dict[str, Any]:
        manifest: Manifest | None = app.state.manifest
        return {
            "status": "ok",
            "service": "archive-range-recovery-api",
            "manifest_loaded": manifest is not None,
            "object_id": manifest.object_id if manifest else None,
        }

    @app.get("/api/v1/objects/{object_id}/meta", tags=["objects"])
    async def object_meta(object_id: str) -> JSONResponse:
        manifest: Manifest | None = app.state.manifest
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        if object_id != manifest.object_id:
            return _error(
                404,
                {
                    "error": "unknown_object",
                    "object_id": object_id,
                    "known_object_id": manifest.object_id,
                },
            )
        return JSONResponse(
            content={
                "object_id": manifest.object_id,
                "encoding": manifest.encoding,
                "object_size": manifest.object_size,
                "object_sha256": manifest.object_sha256,
                "stripe_data_bytes": manifest.stripe_data_bytes,
                "slice_bytes": manifest.slice_bytes,
                "stripe_count": manifest.stripe_count,
                "stripes": [
                    {
                        "stripe": stripe,
                        "slices": {
                            sid: manifest.expected_sha(stripe, sid)
                            for sid in ("a", "b", "p")
                        },
                    }
                    for stripe in range(manifest.stripe_count)
                ],
            }
        )

    range_responses = {
        200: {
            "content": {
                "application/octet-stream": {
                    "schema": {"type": "string", "format": "binary"}
                }
            }
        },
        416: {"description": "Range outside the object"},
        502: {"description": "One or more covered stripes are unrecoverable"},
        503: {"description": "Manifest unavailable"},
    }

    @app.get(
        "/api/v1/objects/{object_id}/range",
        tags=["objects"],
        summary="Read a byte range of the object with stripe recovery",
        responses=range_responses,
    )
    async def read_object_range(
        object_id: str,
        offset: int = Query(0, ge=0, description="Byte offset into the object"),
        length: int = Query(..., ge=1, description="Number of bytes to read"),
    ) -> Response:
        return await serve_range(app, object_id, offset, length)

    @app.get(
        "/range",
        tags=["objects"],
        summary="Convenience alias: read a range of the configured object",
        responses=range_responses,
    )
    async def read_range_alias(
        offset: int = Query(0, ge=0),
        length: int = Query(..., ge=1),
    ) -> Response:
        manifest: Manifest | None = app.state.manifest
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        return await serve_range(app, manifest.object_id, offset, length)

    repair_responses = {
        200: {"description": "repaired, or the stored slice already matched"},
        404: {"description": "Unknown object"},
        409: {"description": "Conditional write lost a race; slice still broken"},
        422: {"description": "Invalid stripe/slice"},
        502: {"description": "Fetch/verify/write failed; original untouched"},
        503: {"description": "Manifest unavailable"},
    }

    @app.post(
        "/api/v1/objects/{object_id}/stripes/{stripe}/slices/{slice_id}/repair",
        tags=["repair"],
        summary=(
            "Repair one stored slice (a, b or p) from the stripe's other two, "
            "verify against the manifest, and write it back to the shard source"
        ),
        responses=repair_responses,
    )
    async def repair_object_slice(
        object_id: str,
        stripe: int,
        slice_id: str,
    ) -> JSONResponse:
        return await serve_repair(app, object_id, stripe, slice_id)

    @app.post(
        "/api/v1/objects/{object_id}/repair",
        tags=["repair"],
        summary=(
            "Convenience alias: repair one stored slice; pass stripe and "
            "slice as query parameters"
        ),
        responses=repair_responses,
    )
    async def repair_object_slice_alias(
        object_id: str,
        stripe: int = Query(..., ge=0, description="Stripe index"),
        slice_id: str = Query(..., alias="slice", description="a, b or p"),
    ) -> JSONResponse:
        return await serve_repair(app, object_id, stripe, slice_id)

    return app


app = create_app()
