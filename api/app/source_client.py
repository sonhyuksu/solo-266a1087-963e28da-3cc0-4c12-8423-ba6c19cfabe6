"""HTTP client for the local shard source."""

from __future__ import annotations

import httpx


class SliceFetchError(Exception):
    """A slice could not be fetched as verified raw bytes.

    ``category`` is one of ``timeout`` / ``network`` / ``http`` and is used
    in the blocked-stripe report.  Checksum / length failures are reported by
    the recovery layer after a successful HTTP response.
    """

    def __init__(
        self,
        category: str,
        message: str,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.category = category
        self.message = message
        self.status_code = status_code


class ShardSourceClient:
    def __init__(self, base_url: str, timeout_seconds: float) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        # Cap the connect timeout separately so a dead host fails fast even
        # when the overall per-request budget is generous.
        timeout = httpx.Timeout(
            timeout_seconds, connect=min(3.0, max(0.5, timeout_seconds))
        )
        self._client = httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": "archive-range-recovery/1.0"},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def slice_url(self, object_id: str, stripe: int, slice_id: str) -> str:
        return (
            f"{self.base_url}/shards/{object_id}/{stripe}/{slice_id}"
        )

    async def fetch_slice(
        self, object_id: str, stripe: int, slice_id: str
    ) -> bytes:
        url = self.slice_url(object_id, stripe, slice_id)
        try:
            response = await self._client.get(url)
        except httpx.TimeoutException as exc:
            raise SliceFetchError(
                "timeout",
                f"GET {url} timed out after {self.timeout_seconds:g}s: {exc}",
            ) from exc
        except httpx.HTTPError as exc:  # connection reset, DNS, etc.
            raise SliceFetchError(
                "network", f"GET {url} failed: {type(exc).__name__}: {exc}"
            ) from exc

        if response.status_code != 200:
            raise SliceFetchError(
                "http",
                f"GET {url} returned HTTP {response.status_code}: "
                f"{response.text[:200]}",
                status_code=response.status_code,
            )
        return response.content
