"""In-sandbox filesystem operations mixin for `Sandbox`."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

from ._client_control import _STREAM_END, _iter_next_or_end
from .archive import pack_tar_source, safe_extract_tar_bytes
from .constants import (
    DEFAULT_EXEC_TIMEOUT_SECS,
    DEFAULT_FILE_READ_CHUNK_BYTES,
    DEFAULT_FILE_WRITE_CHUNK_BYTES,
    DEFAULT_TIMEOUT_GRACE_SECS,
    HEADER_AUTO_RESUMED,
    HEADER_TRANSFER_TICKET,
    ROUTE_EDGE_SANDBOX_FILE_RAW,
    ROUTE_EDGE_SANDBOX_TAR_STREAM,
    ROUTE_SANDBOX_DIFF_FILES,
    ROUTE_SANDBOX_FILES_BATCH_WRITE,
    ROUTE_SANDBOX_FILES_DOWNLOAD_TAR,
    ROUTE_SANDBOX_FILE_DELETE,
    ROUTE_SANDBOX_FILE_LIST,
    ROUTE_SANDBOX_FILE_RAW,
    ROUTE_SANDBOX_FILE_READ,
    ROUTE_SANDBOX_FILE_STAT,
    ROUTE_SANDBOX_FILE_WRITE,
    ROUTE_SANDBOX_TAR_STREAM,
    ROUTE_SANDBOX_TRANSFER_TICKET,
)
from .errors import (
    InternalError,
    InvalidArgumentError,
    TransportError,
    TransportTimeoutError,
    error_from_wire,
)
from .models import (
    BatchFileWriteResult,
    DownloadTarResult,
    FileDeleteResult,
    FileListResult,
    FileReadResult,
    FileStatResult,
    FileWriteResult,
    ModifiedFileEntry,
    RequestTelemetry,
    TransferTicketResult,
    encode_b64,
    timeout_secs_to_ms,
)

if TYPE_CHECKING:
    from .client import StrataBoxClient


def _fmt_sandbox_route(template: str, sandbox_id: str, **extra: str) -> str:
    params = {"id": quote(sandbox_id, safe="")}
    for k, v in extra.items():
        params[k] = quote(v, safe="")
    return template.format(**params)


def _header_auto_resumed(headers: httpx.Headers) -> bool | None:
    raw = headers.get(HEADER_AUTO_RESUMED)
    if raw is None:
        return None
    norm = raw.strip().lower()
    if norm in {"1", "true", "yes"}:
        return True
    if norm in {"0", "false", "no"}:
        return False
    return None


class _SandboxFilesMixin:
    """Filesystem read/write, raw binary streaming, tar transfer, and upperdir diff methods for `Sandbox`."""

    if TYPE_CHECKING:
        _client: StrataBoxClient
        _edge_id: str
        _cached_ticket: TransferTicketResult | None

        @property
        def id(self) -> str: ...

        def _note_active_data_op(self) -> None: ...

        def _note_data_op_telemetry(self, telemetry: RequestTelemetry | None) -> None: ...

    async def write_file(
        self,
        path: str,
        data: bytes | str,
        mode: int | None = None,
        create_dirs: bool = True,
        append: bool = False,
        chunk_size: int = DEFAULT_FILE_WRITE_CHUNK_BYTES,
        *,
        timeout: float | None = None,
    ) -> FileWriteResult:
        """Write raw bytes or UTF-8 text to `path` inside the sandbox (`/files/write`).

        Payloads larger than `chunk_size` are split into sequential chunks
        (`append=append` on the first chunk, `append=True` on subsequent chunks).
        """
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )
        if timeout is not None:
            timeout_secs_to_ms(timeout)
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILE_WRITE, self.id)

        if len(raw) <= chunk_size:
            payload: dict[str, Any] = {
                "path": path,
                "content_b64": encode_b64(raw),
                "create_dirs": bool(create_dirs),
                "append": bool(append),
            }
            if mode is not None:
                payload["mode"] = int(mode)
            resp, meta = await self._client._request_json_with_meta(
                "POST",
                route,
                json_body=payload,
                timeout=timeout,
                add_timeout_grace=timeout is not None,
                default_edge_id=self._edge_id,
            )
            self._note_data_op_telemetry(meta)
            return FileWriteResult.from_wire(resp)

        total_written = 0
        last_path = path
        for offset in range(0, len(raw), chunk_size):
            chunk = raw[offset : offset + chunk_size]
            payload = {
                "path": path,
                "content_b64": encode_b64(chunk),
                "create_dirs": bool(create_dirs),
                "append": bool(append) if offset == 0 else True,
            }
            if mode is not None:
                payload["mode"] = int(mode)
            resp, meta = await self._client._request_json_with_meta(
                "POST",
                route,
                json_body=payload,
                timeout=timeout,
                add_timeout_grace=timeout is not None,
                default_edge_id=self._edge_id,
            )
            self._note_data_op_telemetry(meta)
            res = FileWriteResult.from_wire(resp)
            last_path = res.path
            total_written += res.bytes_written
        return FileWriteResult(path=last_path, bytes_written=total_written)

    async def read_file_info(
        self,
        path: str,
        offset: int | None = None,
        max_bytes: int | None = None,
    ) -> FileReadResult:
        """Read `path` from the sandbox returning `FileReadResult` metadata and bytes."""
        payload: dict[str, Any] = {"path": path}
        if offset is not None:
            payload["offset"] = int(offset)
        if max_bytes is not None:
            payload["max_bytes"] = int(max_bytes)

        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILE_READ, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return FileReadResult.from_wire(resp)

    async def read_file(
        self,
        path: str,
        offset: int | None = None,
        max_bytes: int | None = None,
        chunk_size: int = DEFAULT_FILE_READ_CHUNK_BYTES,
    ) -> bytes:
        """Read raw `bytes` from `path` inside the sandbox (`/files/read`).

        Automatically paginates via `offset` when files exceed `chunk_size` or the server
        returns `truncated=True`.
        """
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )
        if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
            raise InvalidArgumentError(f"offset must be a non-negative integer, got {offset!r}")
        if max_bytes is not None:
            if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0:
                raise InvalidArgumentError(
                    f"max_bytes must be a non-negative integer, got {max_bytes!r}"
                )
            if max_bytes == 0:
                return b""

        cursor = offset or 0
        chunks: list[bytes] = []
        total_read = 0

        while True:
            if max_bytes is not None:
                remaining = max_bytes - total_read
                if remaining <= 0:
                    break
                req_max = min(remaining, chunk_size)
            else:
                req_max = chunk_size

            req_offset = cursor if (cursor > 0 or offset is not None) else None
            res = await self.read_file_info(path=path, offset=req_offset, max_bytes=req_max)
            if res.data:
                chunks.append(res.data)
                total_read += len(res.data)
                cursor += len(res.data)

            if max_bytes is not None and total_read >= max_bytes:
                break
            if not res.truncated or not res.data:
                break

        if not chunks:
            return b""
        if len(chunks) == 1:
            return chunks[0]
        return b"".join(chunks)

    async def create_transfer_ticket(
        self,
        *,
        ttl_secs: int | None = None,
        scope: str | None = None,
        timeout: float | None = None,
    ) -> TransferTicketResult:
        """Mint a short-lived HMAC-SHA256 direct-edge transfer ticket (`POST /v1/sandboxes/{id}/transfer_ticket`)."""
        payload: dict[str, Any] = {}
        if ttl_secs is not None:
            if isinstance(ttl_secs, bool) or not isinstance(ttl_secs, int) or ttl_secs < 1:
                raise InvalidArgumentError(
                    f"ttl_secs must be a positive integer, got {ttl_secs!r}"
                )
            payload["ttl_secs"] = int(ttl_secs)
        norm_scope: str | None = None
        if scope is not None:
            norm_scope = str(scope).strip().lower()
            if norm_scope not in {"read", "write", "read_write", "rw", "all", "exec", "download", "upload"}:
                raise InvalidArgumentError(
                    f"scope must be 'read', 'write', or 'read_write', got {scope!r}"
                )
            if norm_scope == "download":
                norm_scope = "read"
            elif norm_scope == "upload":
                norm_scope = "write"
            payload["scope"] = norm_scope
        if timeout is not None:
            timeout_secs_to_ms(timeout)

        route = _fmt_sandbox_route(ROUTE_SANDBOX_TRANSFER_TICKET, self.id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=timeout is not None,
            default_edge_id=self._edge_id,
        )
        ticket = TransferTicketResult.from_wire(resp)
        if norm_scope is None or norm_scope in {"read_write", "rw", "all"}:
            self._cached_ticket = ticket
        return ticket

    async def _resolve_stream_target(
        self,
        control_route: str,
        edge_route: str,
        *,
        direct_edge: bool,
        transfer_ticket: TransferTicketResult | None,
    ) -> tuple[str, dict[str, str]]:
        if transfer_ticket is not None:
            edge_base = transfer_ticket.edge_endpoint.rstrip("/")
            target = f"{edge_base}{_fmt_sandbox_route(edge_route, self.id)}"
            return target, {HEADER_TRANSFER_TICKET: transfer_ticket.ticket}

        if direct_edge:
            ticket = self._cached_ticket
            if ticket is None or ticket.is_expired(skew_ms=5000):
                ticket = await self.create_transfer_ticket()
            edge_base = ticket.edge_endpoint.rstrip("/")
            target = f"{edge_base}{_fmt_sandbox_route(edge_route, self.id)}"
            return target, {HEADER_TRANSFER_TICKET: ticket.ticket}

        return _fmt_sandbox_route(control_route, self.id), {}

    async def upload_file_stream(
        self,
        path: str,
        source: AsyncIterator[bytes] | Iterable[bytes] | bytes | bytearray | memoryview | str | Path | Any,
        *,
        mode: int | None = None,
        create_parents: bool = True,
        create_dirs: bool | None = None,
        append: bool = False,
        direct_edge: bool = False,
        transfer_ticket: TransferTicketResult | None = None,
        chunk_size: int = 65536,
        timeout: float | None = None,
    ) -> FileWriteResult:
        """Stream raw binary file bytes directly into `path` (`PUT /v1/sandboxes/{id}/files/raw`).

        When `direct_edge=True` (or `transfer_ticket` is provided), uploads directly to
        `{edge_endpoint}/v1/edge/sandboxes/{id}/files/raw` with `x-stratabox-transfer-ticket`,
        bypassing `ApiServer` data-plane bandwidth completely.
        """
        if not isinstance(path, str) or not path.strip():
            raise InvalidArgumentError("path must be a non-empty string")
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )
        if timeout is not None:
            timeout_secs_to_ms(timeout)

        effective_create_parents = (
            bool(create_dirs) if create_dirs is not None else bool(create_parents)
        )
        params: dict[str, str] = {
            "path": path,
            "create_parents": "true" if effective_create_parents else "false",
        }
        if append:
            params["append"] = "true"
        if mode is not None:
            if isinstance(mode, bool) or not isinstance(mode, int) or mode < 0:
                raise InvalidArgumentError(f"mode must be a non-negative integer, got {mode!r}")
            params["mode"] = str(int(mode))

        target_url, extra_headers = await self._resolve_stream_target(
            ROUTE_SANDBOX_FILE_RAW,
            ROUTE_EDGE_SANDBOX_FILE_RAW,
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
        )
        headers = {"Content-Type": "application/octet-stream", **extra_headers}

        content_factory: Callable[[], AsyncIterator[bytes]]
        max_retries: int | None

        if isinstance(source, Path):
            if not source.exists():
                raise FileNotFoundError(f"local file does not exist: {source}")
            if not source.is_file():
                raise InvalidArgumentError(f"source Path must be a regular file, got {source}")

            async def _iter_path() -> AsyncIterator[bytes]:
                fp = await asyncio.to_thread(source.open, "rb")
                try:
                    while True:
                        chunk = await asyncio.to_thread(fp.read, chunk_size)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    await asyncio.to_thread(fp.close)

            content_factory = _iter_path
            max_retries = None
        elif isinstance(source, (bytes, bytearray, memoryview, str)):
            raw_buf = source.encode("utf-8") if isinstance(source, str) else bytes(source)

            async def _iter_buf() -> AsyncIterator[bytes]:
                if not raw_buf:
                    return
                for idx in range(0, len(raw_buf), chunk_size):
                    yield raw_buf[idx : idx + chunk_size]

            content_factory = _iter_buf
            max_retries = None
        elif hasattr(source, "__aiter__"):
            async def _iter_async() -> AsyncIterator[bytes]:
                async for chunk in source:
                    if chunk:
                        yield chunk.encode("utf-8") if isinstance(chunk, str) else bytes(chunk)

            content_factory = _iter_async
            max_retries = 0
        elif hasattr(source, "read") and callable(source.read):
            async def _iter_reader() -> AsyncIterator[bytes]:
                while True:
                    chunk = await asyncio.to_thread(source.read, chunk_size)
                    if not chunk:
                        break
                    yield chunk.encode("utf-8") if isinstance(chunk, str) else bytes(chunk)

            content_factory = _iter_reader
            max_retries = 0
        elif isinstance(source, Iterable):
            async def _iter_sync() -> AsyncIterator[bytes]:
                it = iter(source)
                while True:
                    chunk = await asyncio.to_thread(_iter_next_or_end, it)
                    if chunk is _STREAM_END:
                        break
                    if chunk:
                        yield (
                            chunk.encode("utf-8")
                            if isinstance(chunk, str)
                            else bytes(chunk)  # type: ignore[arg-type]
                        )

            content_factory = _iter_sync
            max_retries = 0
        else:
            raise InvalidArgumentError(
                "source must be an AsyncIterator[bytes], Iterable[bytes], Path, bytes, str, or binary reader; "
                f"got {type(source).__name__}"
            )

        try:
            data, meta = await self._client._request_stream_json_with_meta(
                "PUT",
                target_url,
                content_factory=content_factory,
                headers=headers,
                params=params,
                timeout=timeout,
                add_timeout_grace=timeout is not None,
                default_edge_id=self._edge_id,
                max_retries=max_retries,
            )
        except Exception as exc:
            if direct_edge and transfer_ticket is None and getattr(exc, "status_code", None) == 401:
                self._cached_ticket = None
            raise
        self._note_data_op_telemetry(meta)
        return FileWriteResult.from_wire(data)

    async def _open_binary_download_stream(
        self,
        *,
        control_route: str,
        edge_route: str,
        path: str,
        accept: str,
        direct_edge: bool,
        transfer_ticket: TransferTicketResult | None,
        chunk_size: int,
        timeout: float | None,
        offset: int | None = None,
        max_bytes: int | None = None,
    ) -> AsyncIterator[bytes]:
        if not isinstance(path, str) or not path.strip():
            raise InvalidArgumentError("path must be a non-empty string")
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )
        if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
            raise InvalidArgumentError(f"offset must be a non-negative integer, got {offset!r}")
        if max_bytes is not None and (isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0):
            raise InvalidArgumentError(f"max_bytes must be a non-negative integer, got {max_bytes!r}")
        if timeout is not None:
            timeout_secs_to_ms(timeout)

        target_url, extra_headers = await self._resolve_stream_target(
            control_route,
            edge_route,
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
        )
        headers = {
            "Accept": accept,
            "Accept-Encoding": "identity",
            **extra_headers,
        }
        query_params: dict[str, str] = {"path": path}
        if offset is not None:
            query_params["offset"] = str(int(offset))
        if max_bytes is not None:
            query_params["max_bytes"] = str(int(max_bytes))
        req_kwargs: dict[str, Any] = {
            "params": query_params,
            "headers": headers,
        }
        if timeout is not None:
            req_kwargs["timeout"] = httpx.Timeout(timeout + DEFAULT_TIMEOUT_GRACE_SECS)

        http_client = await self._client._ensure_http()
        effective_max_retries = self._client.max_retries

        for attempt in range(effective_max_retries + 1):
            try:
                stream_ctx = http_client.stream("GET", target_url, **req_kwargs)
                resp = await stream_ctx.__aenter__()
            except httpx.PoolTimeout as exc:
                if attempt < effective_max_retries:
                    await asyncio.sleep(self._client._compute_backoff_delay(attempt))
                    http_client = await self._client._ensure_http()
                    continue
                self._client.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"GET {target_url} timed out acquiring connection from pool: {exc}",
                    status_code=504,
                    edge_id=self._edge_id,
                ) from exc
            except httpx.ConnectError as exc:
                if attempt < effective_max_retries:
                    await asyncio.sleep(self._client._compute_backoff_delay(attempt))
                    http_client = await self._client._ensure_http()
                    continue
                self._client.last_retry_count = attempt
                raise TransportError(
                    f"GET {target_url} transport error: {exc}",
                    status_code=503,
                    edge_id=self._edge_id,
                ) from exc
            except httpx.TimeoutException as exc:
                self._client.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"GET {target_url} timed out: {exc}",
                    status_code=504,
                    edge_id=self._edge_id,
                ) from exc
            except httpx.HTTPError as exc:
                self._client.last_retry_count = attempt
                raise TransportError(
                    f"GET {target_url} transport error: {exc}",
                    status_code=503,
                    edge_id=self._edge_id,
                ) from exc

            try:
                if resp.status_code in self._client.retry_statuses and attempt < effective_max_retries:
                    retry_after = resp.headers.get("Retry-After")
                    await stream_ctx.__aexit__(None, None, None)
                    await asyncio.sleep(
                        self._client._compute_backoff_delay(attempt, retry_after=retry_after)
                    )
                    continue

                self._client.last_retry_count = attempt
                if resp.status_code >= 400:
                    if resp.status_code == 401 and direct_edge and transfer_ticket is None:
                        self._cached_ticket = None
                    err_bytes = await resp.aread()
                    parsed_err: Any = None
                    if err_bytes:
                        try:
                            parsed_err = resp.json()
                        except ValueError:
                            parsed_err = None
                    fallback_text = err_bytes.decode("utf-8", errors="replace")
                    raise error_from_wire(
                        status_code=resp.status_code,
                        payload=parsed_err,
                        fallback_text=fallback_text,
                        default_edge_id=self._edge_id,
                    )

                auto_hdr = _header_auto_resumed(resp.headers)
                self._note_data_op_telemetry(
                    RequestTelemetry(
                        retry_count=attempt,
                        auto_resumed=bool(auto_hdr),
                        auto_resumed_header=auto_hdr,
                    )
                )

                try:
                    async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                        if chunk:
                            yield chunk
                except httpx.TimeoutException as exc:
                    raise TransportTimeoutError(
                        f"GET {target_url} timed out while streaming body: {exc}",
                        status_code=504,
                        edge_id=self._edge_id,
                    ) from exc
                except httpx.HTTPError as exc:
                    raise TransportError(
                        f"GET {target_url} transport error while streaming body: {exc}",
                        status_code=503,
                        edge_id=self._edge_id,
                    ) from exc
                return
            finally:
                await stream_ctx.__aexit__(None, None, None)

        raise InternalError(f"GET {target_url} exhausted retry loop unexpectedly")

    def download_file_stream(
        self,
        path: str,
        *,
        offset: int | None = None,
        max_bytes: int | None = None,
        direct_edge: bool = False,
        transfer_ticket: TransferTicketResult | None = None,
        chunk_size: int = 65536,
        timeout: float | None = None,
    ) -> AsyncIterator[bytes]:
        """Stream raw binary file bytes from `path` in O(1) memory (`GET /v1/sandboxes/{id}/files/raw`).

        When `direct_edge=True` (or `transfer_ticket` is provided), streams directly from
        `{edge_endpoint}/v1/edge/sandboxes/{id}/files/raw` with `x-stratabox-transfer-ticket`.
        """
        return self._open_binary_download_stream(
            control_route=ROUTE_SANDBOX_FILE_RAW,
            edge_route=ROUTE_EDGE_SANDBOX_FILE_RAW,
            path=path,
            accept="application/octet-stream",
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
            chunk_size=chunk_size,
            timeout=timeout,
            offset=offset,
            max_bytes=max_bytes,
        )

    def download_tar_stream(
        self,
        path: str,
        *,
        direct_edge: bool = False,
        transfer_ticket: TransferTicketResult | None = None,
        chunk_size: int = 65536,
        timeout: float | None = None,
    ) -> AsyncIterator[bytes]:
        """Stream `path` directory as raw `.tar.gz` bytes in O(1) memory (`GET /v1/sandboxes/{id}/files/tar_stream`).

        When `direct_edge=True` (or `transfer_ticket` is provided), streams directly from
        `{edge_endpoint}/v1/edge/sandboxes/{id}/files/tar_stream` with `x-stratabox-transfer-ticket`.
        """
        return self._open_binary_download_stream(
            control_route=ROUTE_SANDBOX_TAR_STREAM,
            edge_route=ROUTE_EDGE_SANDBOX_TAR_STREAM,
            path=path,
            accept="application/gzip",
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
            chunk_size=chunk_size,
            timeout=timeout,
        )

    async def upload_file_path(
        self,
        local_path: str | Path,
        remote_path: str,
        *,
        mode: int | None = None,
        create_dirs: bool = True,
        chunk_size: int = DEFAULT_FILE_WRITE_CHUNK_BYTES,
    ) -> FileWriteResult:
        """Stream a local file from disk into `remote_path` in O(`chunk_size`) memory."""
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )
        src = Path(local_path)
        fp = await asyncio.to_thread(src.open, "rb")
        total_written = 0
        last_path = remote_path
        chunk_index = 0
        try:
            while True:
                chunk = await asyncio.to_thread(fp.read, chunk_size)
                if not chunk:
                    if chunk_index == 0:
                        res = await self.write_file(
                            remote_path,
                            b"",
                            mode=mode,
                            create_dirs=create_dirs,
                            append=False,
                            chunk_size=chunk_size,
                        )
                        last_path = res.path
                        total_written += res.bytes_written
                    break
                res = await self.write_file(
                    remote_path,
                    chunk,
                    mode=mode,
                    create_dirs=create_dirs,
                    append=(chunk_index > 0),
                    chunk_size=chunk_size,
                )
                last_path = res.path
                total_written += res.bytes_written
                chunk_index += 1
        finally:
            await asyncio.to_thread(fp.close)
        return FileWriteResult(path=last_path, bytes_written=total_written)

    async def download_file_path(
        self,
        remote_path: str,
        local_path: str | Path,
        *,
        chunk_size: int = DEFAULT_FILE_READ_CHUNK_BYTES,
    ) -> int:
        """Stream `remote_path` from the sandbox directly to `local_path` in O(`chunk_size`) memory."""
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise InvalidArgumentError(
                f"chunk_size must be a positive integer, got {chunk_size!r}"
            )

        first = await self.read_file_info(path=remote_path, offset=None, max_bytes=chunk_size)
        dst = Path(local_path)

        def _open_dst() -> Any:
            dst.parent.mkdir(parents=True, exist_ok=True)
            return dst.open("wb")

        fp = await asyncio.to_thread(_open_dst)
        total_bytes = 0
        try:
            res = first
            cursor = 0
            while True:
                if res.data:
                    await asyncio.to_thread(fp.write, res.data)
                    total_bytes += len(res.data)
                    cursor += len(res.data)
                if not res.truncated or not res.data:
                    break
                res = await self.read_file_info(
                    path=remote_path,
                    offset=cursor,
                    max_bytes=chunk_size,
                )
        finally:
            await asyncio.to_thread(fp.close)
        return total_bytes

    async def read_text(
        self,
        path: str,
        encoding: str = "utf-8",
        errors: str = "strict",
    ) -> str:
        """Read and decode a text file from `path` inside the sandbox."""
        raw = await self.read_file(path)
        return raw.decode(encoding, errors=errors)

    async def list_dir(self, path: str) -> FileListResult:
        """List directory entries at `path` inside the sandbox (`/files/list`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILE_LIST, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body={"path": path},
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return FileListResult.from_wire(resp)

    async def stat_file(self, path: str) -> FileStatResult:
        """Stat `path` inside the sandbox (`/files/stat`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILE_STAT, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body={"path": path},
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return FileStatResult.from_wire(resp)

    async def delete_file(self, path: str, recursive: bool = False) -> FileDeleteResult:
        """Delete a file or directory inside the sandbox (`/files/delete`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILE_DELETE, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body={"path": path, "recursive": bool(recursive)},
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return FileDeleteResult.from_wire(resp)

    async def write_files(
        self,
        files: Mapping[str, str | bytes],
        *,
        mode: int | None = None,
        create_dirs: bool = True,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> BatchFileWriteResult:
        """Write multiple files in a single HTTP request (`POST /v1/sandboxes/{id}/files/batch_write`)."""
        timeout_secs_to_ms(timeout)
        file_entries: list[dict[str, Any]] = []
        for fpath, content in files.items():
            entry: dict[str, Any] = {
                "path": str(fpath),
                "content_b64": encode_b64(content),
                "create_dirs": bool(create_dirs),
            }
            if mode is not None:
                entry["mode"] = int(mode)
            file_entries.append(entry)

        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILES_BATCH_WRITE, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body={"files": file_entries},
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return BatchFileWriteResult.from_wire(resp)

    async def upload_tar(
        self,
        source: str | Path | bytes,
        dest_dir: str = "/workspace",
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> BatchFileWriteResult:
        """Upload a local directory, `.tar`/`.tar.gz` file, or raw archive bytes into `dest_dir`."""
        timeout_secs_to_ms(timeout)
        archive_bytes = pack_tar_source(source)
        payload: dict[str, Any] = {
            "files": [],
            "tar_b64": encode_b64(archive_bytes),
            "dest_dir": dest_dir,
        }
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILES_BATCH_WRITE, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return BatchFileWriteResult.from_wire(resp)

    async def download_tar(
        self,
        source_dir: str,
        dest_dir: str | Path | None = None,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> bytes:
        """Download `source_dir` from the sandbox as `.tar.gz` bytes (`POST /v1/sandboxes/{id}/files/download_tar`).

        If `dest_dir` is provided, safely extracts the archive into `dest_dir` and returns
        the raw `.tar.gz` bytes.
        """
        if not source_dir or not source_dir.strip():
            raise InvalidArgumentError("source_dir must not be empty")
        timeout_secs_to_ms(timeout)
        route = _fmt_sandbox_route(ROUTE_SANDBOX_FILES_DOWNLOAD_TAR, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "POST",
            route,
            json_body={"source_dir": source_dir},
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        raw_bytes = DownloadTarResult.from_wire(resp).tar_bytes()
        if dest_dir is not None:
            await asyncio.to_thread(safe_extract_tar_bytes, raw_bytes, dest_dir)
        return raw_bytes

    async def list_modified_files(
        self,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> list[ModifiedFileEntry]:
        """List files added, modified, or deleted in the sandbox upperdir (`GET /v1/sandboxes/{id}/diff_files`)."""
        timeout_secs_to_ms(timeout)
        route = _fmt_sandbox_route(ROUTE_SANDBOX_DIFF_FILES, self.id)
        resp, meta = await self._client._request_json_with_meta(
            "GET",
            route,
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_data_op_telemetry(meta)
        return [ModifiedFileEntry.from_wire(item) for item in (resp.get("files") or [])]
