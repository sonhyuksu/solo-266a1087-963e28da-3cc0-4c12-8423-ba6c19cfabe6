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


class SliceWriteError(Exception):
    """A repaired slice could not be written back to the shard source.

    ``category`` is ``timeout`` / ``network`` / ``http`` for transport and
    server failures, or ``precondition`` when the source rejected the write
    because the slice changed since it was inspected (HTTP 412).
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

    async def fetch_slice_digest(
        self, object_id: str, stripe: int, slice_id: str
    ) -> dict:
        """Return the *on-disk* digest/size for a slice.

        The shard source's digest endpoint deliberately bypasses fault
        injection so the repair API can tell whether the stored original
        slice already matches the manifest (a ``corrupt`` response fault must
        not make a healthy on-disk slice look broken).
        """
        url = f"{self.slice_url(object_id, stripe, slice_id)}/digest"
        try:
            response = await self._client.get(url)
        except httpx.TimeoutException as exc:
            raise SliceFetchError(
                "timeout",
                f"GET {url} timed out after {self.timeout_seconds:g}s: {exc}",
            ) from exc
        except httpx.HTTPError as exc:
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
        try:
            payload = response.json()
        except ValueError as exc:
            raise SliceFetchError(
                "http", f"GET {url} returned non-JSON digest: {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise SliceFetchError(
                "http", f"GET {url} digest response is not a JSON object"
            )
        return payload

    async def write_slice(
        self,
        object_id: str,
        stripe: int,
        slice_id: str,
        data: bytes,
        *,
        expected_sha256: str,
        expected_current_sha256: str | None,
    ) -> dict:
        """Write a verified reconstructed slice back to the source disk.

        ``expected_current_sha256`` makes the write conditional: the source
        atomically compares the current on-disk digest before replacing the
        file.  Two concurrent repairs of the same slice therefore cannot both
        replace the original; the loser gets HTTP 412.
        """
        url = self.slice_url(object_id, stripe, slice_id)
        headers = {
            "Content-Type": "application/octet-stream",
            "X-Expected-Sha256": expected_sha256,
        }
        if expected_current_sha256 is not None:
            headers["X-Expected-Current-Sha256"] = expected_current_sha256
        try:
            response = await self._client.put(url, content=data, headers=headers)
        except httpx.TimeoutException as exc:
            raise SliceWriteError(
                "timeout",
                f"PUT {url} timed out after {self.timeout_seconds:g}s: {exc}",
            ) from exc
        except httpx.HTTPError as exc:
            raise SliceWriteError(
                "network", f"PUT {url} failed: {type(exc).__name__}: {exc}"
            ) from exc

        if response.status_code == 412:
            raise SliceWriteError(
                "precondition",
                f"PUT {url} rejected: on-disk slice changed concurrently "
                f"(HTTP 412): {response.text[:300]}",
                status_code=412,
            )
        if response.status_code != 200:
            raise SliceWriteError(
                "http",
                f"PUT {url} returned HTTP {response.status_code}: "
                f"{response.text[:300]}",
                status_code=response.status_code,
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise SliceWriteError(
                "http", f"PUT {url} returned non-JSON body: {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise SliceWriteError("http", f"PUT {url} response is not a JSON object")
        return payload
