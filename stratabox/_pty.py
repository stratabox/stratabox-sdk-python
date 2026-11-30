"""Zero-dependency RFC 6455 WebSocket PTY client, fork helpers, and preview URL builder."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import os
import ssl
import struct
from collections.abc import Coroutine, Generator, Iterator, Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, TypeVar
from urllib.parse import quote, urlencode, urlsplit

from .constants import (
    DEFAULT_EXEC_TIMEOUT_SECS,
    DEFAULT_PREVIEW_DOMAIN,
    MAX_RPC_FRAME_BYTES,
    ROUTE_SANDBOX_PTY_WS,
)
from .errors import (
    InvalidArgumentError,
    SandboxFailedError,
    TimeoutError,
    TransportError,
    TransportTimeoutError,
    error_from_wire,
)
from .models import SnapshotRestoreMode

if TYPE_CHECKING:
    from .sync_client import SyncStrataBoxClient

_ResourceT = TypeVar("_ResourceT")


class _AsyncResourceHandle(Generic[_ResourceT]):
    """Dual `Awaitable` and `AsyncContextManager` handle for sandbox, group, fork, and PTY creation."""

    __slots__ = ("_coro", "_resource")

    def __init__(self, coro: Coroutine[Any, Any, _ResourceT]) -> None:
        self._coro: Coroutine[Any, Any, _ResourceT] = coro
        self._resource: Any = None

    def __await__(self) -> Generator[Any, None, _ResourceT]:
        return self._coro.__await__()

    async def __aenter__(self) -> _ResourceT:
        resource = await self._coro
        self._resource = resource
        return await resource.__aenter__()  # type: ignore[no-any-return]

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._resource is not None:
            await self._resource.__aexit__(exc_type, exc_val, exc_tb)

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_MAX_HANDSHAKE_BYTES = 65_536

_OP_CONTINUATION = 0x0
_OP_TEXT = 0x1
_OP_BINARY = 0x2
_OP_CLOSE = 0x8
_OP_PING = 0x9
_OP_PONG = 0xA


def _xor_mask(data: bytes, mask: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return b""
    key_rep = (mask * ((n + 3) // 4))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(key_rep, "big")).to_bytes(n, "big")


def _validate_pty_dim(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > 65_535:
        raise InvalidArgumentError(f"{name} must be an integer in 1..=65535, got {value!r}")
    return int(value)


def build_fork_payload(
    count: int = 1,
    *,
    restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
    ttl_secs: int | None = None,
    auto_pause_idle_secs: int | None = None,
    labels: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Validate and serialize `ForkSandboxRequest` wire JSON (`POST /v1/sandboxes/{id}/fork`)."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 1 or count > 128:
        raise InvalidArgumentError(f"count must be an integer in 1..=128, got {count!r}")
    mode = SnapshotRestoreMode.normalize(restore_mode)
    payload: dict[str, Any] = {
        "count": int(count),
        "restore_mode": mode.value,
    }
    if ttl_secs is not None:
        if isinstance(ttl_secs, bool) or not isinstance(ttl_secs, int) or ttl_secs < 0:
            raise InvalidArgumentError(
                f"ttl_secs must be a non-negative integer, got {ttl_secs!r}"
            )
        payload["ttl_secs"] = int(ttl_secs)
    if auto_pause_idle_secs is not None:
        if (
            isinstance(auto_pause_idle_secs, bool)
            or not isinstance(auto_pause_idle_secs, int)
            or auto_pause_idle_secs < 0
        ):
            raise InvalidArgumentError(
                f"auto_pause_idle_secs must be a non-negative integer, got {auto_pause_idle_secs!r}"
            )
        payload["auto_pause_idle_secs"] = int(auto_pause_idle_secs)
    if labels is not None:
        if not isinstance(labels, Mapping):
            raise InvalidArgumentError(
                f"labels must be a Mapping[str, str] or None, got {type(labels).__name__}"
            )
        payload["labels"] = {str(k): str(v) for k, v in labels.items()}
    return payload


def format_preview_url(
    sandbox_id: str,
    port: int,
    *,
    endpoint: str,
    configured_domain: str | None = None,
    domain: str | None = None,
    scheme: str | None = None,
) -> str:
    """Format stateless wildcard subdomain preview URL (`{scheme}://{port}-{sandbox_id}.{domain}`)."""
    clean_id = sandbox_id.strip() if isinstance(sandbox_id, str) else ""
    if not clean_id:
        raise InvalidArgumentError("sandbox_id must not be empty")
    if isinstance(port, bool) or not isinstance(port, int) or port < 1 or port > 65_535:
        raise InvalidArgumentError(f"port must be an integer in 1..=65535, got {port!r}")

    ep = urlsplit(endpoint)
    ep_scheme = (ep.scheme or "http").lower()
    if ep_scheme == "ws":
        ep_scheme = "http"
    elif ep_scheme == "wss":
        ep_scheme = "https"
    ep_port = ep.port

    explicit_domain = domain is not None and bool(domain.strip())
    if explicit_domain:
        assert domain is not None
        raw_dom = domain.strip()
    elif configured_domain is not None and configured_domain.strip():
        raw_dom = configured_domain.strip()
    else:
        raw_dom = DEFAULT_PREVIEW_DOMAIN

    if "://" in raw_dom:
        dom_parsed = urlsplit(raw_dom)
        dom_scheme: str | None = dom_parsed.scheme.lower() or None
        dom_netloc = dom_parsed.netloc
    else:
        dom_scheme = None
        dom_netloc = raw_dom.split("/", 1)[0]

    dom_netloc = dom_netloc.lstrip(".").rstrip("/")
    if not dom_netloc:
        raise InvalidArgumentError("preview domain must not be empty")

    dom_has_port = ":" in dom_netloc
    dom_host = dom_netloc.split(":", 1)[0].lower()
    if not dom_host:
        raise InvalidArgumentError(f"invalid preview domain {domain!r}")
    is_localhost_dom = dom_host == "localhost" or dom_host.endswith(".localhost")

    if scheme is not None and scheme.strip():
        final_scheme = scheme.strip().lower().rstrip(":/")
    elif dom_scheme is not None:
        final_scheme = dom_scheme
    elif explicit_domain and not is_localhost_dom:
        final_scheme = "https"
    else:
        final_scheme = ep_scheme if ep_scheme in ("http", "https") else "http"

    if not dom_has_port and not (explicit_domain and not is_localhost_dom):
        if ep_port is not None and not (
            (final_scheme == "http" and ep_port == 80)
            or (final_scheme == "https" and ep_port == 443)
        ):
            dom_netloc = f"{dom_netloc}:{ep_port}"

    return f"{final_scheme}://{port}-{clean_id}.{dom_netloc}"


def _ws_accept_key(sec_key: str) -> str:
    digest = hashlib.sha1((sec_key + _WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


class PtySession:
    """Async interactive WebSocket PTY session (`GET /v1/sandboxes/{id}/pty`)."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        initial_buf: bytes,
        *,
        sandbox_id: str,
        edge_id: str | None = None,
        on_active: Any | None = None,
    ) -> None:
        self._reader: asyncio.StreamReader = reader
        self._writer: asyncio.StreamWriter = writer
        self._rx_buf: bytearray = bytearray(initial_buf)
        self._sandbox_id: str = sandbox_id
        self._edge_id: str | None = edge_id
        self._on_active: Any | None = on_active
        self._write_lock: asyncio.Lock = asyncio.Lock()
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._exit_code: int | None = None
        self._exit_event: asyncio.Event = asyncio.Event()
        self._reader_error: BaseException | None = None
        self._close_sent: bool = False
        self._closed: bool = False
        self._eof_delivered: bool = False
        self._reader_task: asyncio.Task[None] = asyncio.create_task(
            self._reader_loop(),
            name=f"stratabox-pty-{sandbox_id}",
        )

    @classmethod
    async def _connect(
        cls,
        *,
        endpoint: str,
        token: str | None,
        sandbox_id: str,
        cmd: str | None = "/bin/sh",
        cols: int = 80,
        rows: int = 24,
        cwd: str | None = None,
        pty: bool = True,
        user: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
        default_edge_id: str | None = None,
        on_active: Any | None = None,
    ) -> PtySession:
        clean_id = sandbox_id.strip() if isinstance(sandbox_id, str) else ""
        if not clean_id:
            raise InvalidArgumentError("sandbox_id must not be empty")
        norm_cols = _validate_pty_dim("cols", cols)
        norm_rows = _validate_pty_dim("rows", rows)

        parsed = urlsplit(endpoint)
        scheme = (parsed.scheme or "http").lower()
        if scheme in ("http", "ws"):
            use_tls = False
            default_port = 80
        elif scheme in ("https", "wss"):
            use_tls = True
            default_port = 443
        else:
            raise InvalidArgumentError(f"unsupported endpoint scheme {parsed.scheme!r}")

        host = parsed.hostname
        if not host:
            raise InvalidArgumentError(f"endpoint missing hostname: {endpoint!r}")
        port = parsed.port or default_port

        base_path = parsed.path.rstrip("/")
        ws_path = base_path + ROUTE_SANDBOX_PTY_WS.format(id=quote(clean_id, safe=""))
        query_items: list[tuple[str, str]] = []
        if cmd is not None:
            query_items.append(("cmd", str(cmd)))
        query_items.append(("cols", str(norm_cols)))
        query_items.append(("rows", str(norm_rows)))
        if cwd is not None:
            query_items.append(("cwd", str(cwd)))
        query_items.append(("pty", "true" if pty else "false"))
        if user is not None:
            query_items.append(("user", str(user)))
        if env:
            env_json = json.dumps(
                {str(k): str(v) for k, v in env.items()},
                separators=(",", ":"),
            ).encode("utf-8")
            env_b64 = base64.urlsafe_b64encode(env_json).rstrip(b"=").decode("ascii")
            query_items.append(("env_b64", env_b64))
        target = f"{ws_path}?{urlencode(query_items)}"

        host_hdr_name = f"[{host}]" if ":" in host else host
        host_header = host_hdr_name if port == default_port else f"{host_hdr_name}:{port}"

        sec_key = base64.b64encode(os.urandom(16)).decode("ascii")
        expected_accept = _ws_accept_key(sec_key)

        ssl_ctx = ssl.create_default_context() if use_tls else None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, ssl=ssl_ctx),
                timeout=timeout,
            )
        except asyncio.TimeoutError as exc:
            raise TransportTimeoutError(
                f"GET {ws_path} timed out connecting to {host}:{port}",
                status_code=504,
                edge_id=default_edge_id,
            ) from exc
        except OSError as exc:
            raise TransportError(
                f"GET {ws_path} connection failed: {exc}",
                status_code=503,
                edge_id=default_edge_id,
            ) from exc

        try:
            lines = [
                f"GET {target} HTTP/1.1",
                f"Host: {host_header}",
                "Upgrade: websocket",
                "Connection: Upgrade",
                f"Sec-WebSocket-Key: {sec_key}",
                "Sec-WebSocket-Version: 13",
            ]
            if token:
                lines.append(f"Authorization: Bearer {token}")
            raw_req = ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8")
            writer.write(raw_req)
            await asyncio.wait_for(writer.drain(), timeout=timeout)

            buf = bytearray()
            header_end = -1
            while header_end < 0:
                if len(buf) > _MAX_HANDSHAKE_BYTES:
                    raise TransportError(
                        "WebSocket upgrade response headers exceeded 64 KiB",
                        status_code=502,
                        edge_id=default_edge_id,
                    )
                chunk = await asyncio.wait_for(reader.read(4096), timeout=timeout)
                if not chunk:
                    raise TransportError(
                        "connection closed before completing WebSocket upgrade",
                        status_code=502,
                        edge_id=default_edge_id,
                    )
                buf.extend(chunk)
                idx = buf.find(b"\r\n\r\n")
                if idx >= 0:
                    header_end = idx + 4

            header_text = bytes(buf[: header_end - 4]).decode("latin-1")
            header_lines = header_text.split("\r\n")
            status_parts = header_lines[0].split(None, 2)
            if len(status_parts) < 2 or not status_parts[0].startswith("HTTP/"):
                raise TransportError(
                    f"malformed HTTP upgrade status line: {header_lines[0]!r}",
                    status_code=502,
                    edge_id=default_edge_id,
                )
            try:
                status_code = int(status_parts[1])
            except ValueError as exc:
                raise TransportError(
                    f"invalid HTTP status in WebSocket upgrade: {header_lines[0]!r}",
                    status_code=502,
                    edge_id=default_edge_id,
                ) from exc

            resp_headers: dict[str, str] = {}
            for line in header_lines[1:]:
                if ":" in line:
                    k, _, v = line.partition(":")
                    resp_headers[k.strip().lower()] = v.strip()

            leftover = bytes(buf[header_end:])
            if status_code != 101:
                body = bytearray(leftover)
                content_len_raw = resp_headers.get("content-length")
                if content_len_raw is not None:
                    with contextlib.suppress(ValueError, asyncio.TimeoutError, OSError):
                        need = max(0, int(content_len_raw) - len(body))
                        if need > 0:
                            body.extend(
                                await asyncio.wait_for(reader.readexactly(need), timeout=2.0)
                            )
                else:
                    with contextlib.suppress(asyncio.TimeoutError, OSError):
                        body.extend(await asyncio.wait_for(reader.read(8192), timeout=0.5))

                text = bytes(body).decode("utf-8", errors="replace")
                parsed_json: Any = None
                if body:
                    with contextlib.suppress(ValueError):
                        parsed_json = json.loads(text)
                if status_code >= 400:
                    raise error_from_wire(
                        status_code=status_code,
                        payload=parsed_json,
                        fallback_text=text,
                        default_edge_id=default_edge_id,
                    )
                raise TransportError(
                    f"expected HTTP 101 Switching Protocols, got {status_code}",
                    status_code=status_code,
                    edge_id=default_edge_id,
                )

            accept_hdr = resp_headers.get("sec-websocket-accept", "")
            if accept_hdr != expected_accept:
                raise TransportError(
                    "invalid Sec-WebSocket-Accept header in WebSocket upgrade",
                    status_code=502,
                    edge_id=default_edge_id,
                )
        except BaseException:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            raise

        if on_active is not None:
            on_active()

        return cls(
            reader,
            writer,
            leftover,
            sandbox_id=clean_id,
            edge_id=default_edge_id,
            on_active=on_active,
        )

    @property
    def sandbox_id(self) -> str:
        """Sandbox identifier bound to this PTY session."""
        return self._sandbox_id

    @property
    def exit_code(self) -> int | None:
        """Remote process exit code once `{"type":"exit","exit_code":...}` has been received."""
        return self._exit_code

    @property
    def closed(self) -> bool:
        """Whether the underlying WebSocket session has closed."""
        return self._closed

    async def __aenter__(self) -> PtySession:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()

    def __aiter__(self) -> PtySession:
        return self

    async def __anext__(self) -> bytes:
        chunk = await self.recv()
        if not chunk and self._eof_delivered:
            raise StopAsyncIteration
        return chunk

    async def _read_exact(self, n: int) -> bytes:
        while len(self._rx_buf) < n:
            chunk = await self._reader.read(max(4096, n - len(self._rx_buf)))
            if not chunk:
                raise EOFError("WebSocket stream closed")
            self._rx_buf.extend(chunk)
        out = bytes(self._rx_buf[:n])
        del self._rx_buf[:n]
        return out

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        length = len(payload)
        header = bytearray()
        header.append(0x80 | (opcode & 0x0F))
        if length < 126:
            header.append(0x80 | length)
        elif length <= 65_535:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))

        mask_key = os.urandom(4)
        header.extend(mask_key)
        masked_payload = _xor_mask(payload, mask_key)

        async with self._write_lock:
            if self._writer.is_closing():
                raise TransportError(
                    "WebSocket PTY session is already closed",
                    status_code=503,
                    edge_id=self._edge_id,
                )
            self._writer.write(bytes(header) + masked_payload)
            await self._writer.drain()

    async def _reader_loop(self) -> None:
        frag_opcode: int | None = None
        frag_buf = bytearray()
        try:
            while True:
                try:
                    hdr = await self._read_exact(2)
                except EOFError:
                    break

                b0, b1 = hdr[0], hdr[1]
                fin = bool(b0 & 0x80)
                opcode = b0 & 0x0F
                masked = bool(b1 & 0x80)
                length = b1 & 0x7F
                if length == 126:
                    length = struct.unpack("!H", await self._read_exact(2))[0]
                elif length == 127:
                    length = struct.unpack("!Q", await self._read_exact(8))[0]
                if length > MAX_RPC_FRAME_BYTES:
                    raise TransportError(
                        f"WebSocket PTY frame length {length} exceeds maximum ({MAX_RPC_FRAME_BYTES} bytes)",
                        status_code=502,
                        edge_id=self._edge_id,
                    )

                mask_key = await self._read_exact(4) if masked else b""
                payload = await self._read_exact(length) if length > 0 else b""
                if masked and payload:
                    payload = _xor_mask(payload, mask_key)

                if opcode == _OP_PING:
                    with contextlib.suppress(Exception):
                        await self._send_frame(_OP_PONG, payload)
                    continue
                if opcode == _OP_PONG:
                    continue
                if opcode == _OP_CLOSE:
                    if not self._close_sent:
                        self._close_sent = True
                        with contextlib.suppress(Exception):
                            await self._send_frame(_OP_CLOSE, b"")
                    break

                if opcode in (_OP_TEXT, _OP_BINARY):
                    if frag_opcode is not None:
                        raise TransportError(
                            "received interleaved non-control WebSocket frame during fragmentation",
                            status_code=502,
                            edge_id=self._edge_id,
                        )
                    if fin:
                        msg_opcode, msg_bytes = opcode, payload
                    else:
                        frag_opcode = opcode
                        frag_buf = bytearray(payload)
                        continue
                elif opcode == _OP_CONTINUATION:
                    if frag_opcode is None:
                        raise TransportError(
                            "received orphan WebSocket Continuation frame",
                            status_code=502,
                            edge_id=self._edge_id,
                        )
                    if len(frag_buf) + len(payload) > MAX_RPC_FRAME_BYTES:
                        raise TransportError(
                            f"fragmented WebSocket PTY message exceeds maximum ({MAX_RPC_FRAME_BYTES} bytes)",
                            status_code=502,
                            edge_id=self._edge_id,
                        )
                    frag_buf.extend(payload)
                    if not fin:
                        continue
                    msg_opcode = frag_opcode
                    msg_bytes = bytes(frag_buf)
                    frag_opcode = None
                    frag_buf.clear()
                else:
                    continue

                if msg_opcode == _OP_BINARY:
                    if msg_bytes:
                        self._queue.put_nowait(msg_bytes)
                elif msg_opcode == _OP_TEXT:
                    try:
                        doc = json.loads(msg_bytes.decode("utf-8", errors="replace"))
                    except ValueError:
                        continue
                    if not isinstance(doc, Mapping):
                        continue
                    msg_type = doc.get("type")
                    if msg_type == "exit":
                        raw_code = doc.get("exit_code", 0)
                        self._exit_code = int(raw_code) if raw_code is not None else 0
                        self._exit_event.set()
                        if not self._close_sent:
                            self._close_sent = True
                            with contextlib.suppress(Exception):
                                await self._send_frame(_OP_CLOSE, b"")
                        break
                    if msg_type == "error":
                        self._reader_error = SandboxFailedError(
                            str(doc.get("message", "remote PTY error")),
                            status_code=502,
                            edge_id=self._edge_id,
                        )
                        break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self._closed and not self._close_sent:
                self._reader_error = TransportError(
                    f"WebSocket PTY read failed: {exc}",
                    status_code=503,
                    edge_id=self._edge_id,
                )
        finally:
            self._closed = True
            self._exit_event.set()
            self._queue.put_nowait(None)

    async def send(self, data: bytes | str) -> None:
        """Send raw `stdin` bytes (or UTF-8 text) over a binary WebSocket frame."""
        if isinstance(data, str):
            raw = data.encode("utf-8")
        elif isinstance(data, (bytes, bytearray, memoryview)):
            raw = bytes(data)
        else:
            raise InvalidArgumentError(f"data must be bytes or str, got {type(data).__name__}")
        await self._send_frame(_OP_BINARY, raw)

    send_stdin = send

    async def resize(self, cols: int, rows: int) -> None:
        """Resize the remote PTY window (`{"type":"resize","cols":...,"rows":...}`)."""
        norm_cols = _validate_pty_dim("cols", cols)
        norm_rows = _validate_pty_dim("rows", rows)
        msg = json.dumps(
            {"type": "resize", "cols": norm_cols, "rows": norm_rows},
            separators=(",", ":"),
        ).encode("utf-8")
        await self._send_frame(_OP_TEXT, msg)

    async def send_signal(self, signal: int) -> None:
        """Send a POSIX signal to the remote PTY foreground process group (`{"type":"signal",...}`)."""
        if isinstance(signal, bool) or not isinstance(signal, int) or signal <= 0:
            raise InvalidArgumentError(f"signal must be a positive integer, got {signal!r}")
        msg = json.dumps(
            {"type": "signal", "signal": int(signal)},
            separators=(",", ":"),
        ).encode("utf-8")
        await self._send_frame(_OP_TEXT, msg)

    signal = send_signal

    async def send_eof(self) -> None:
        """Signal stdin EOF to the remote PTY/pipe (`{"type":"eof"}`)."""
        await self._send_frame(_OP_TEXT, b'{"type":"eof"}')

    async def recv(self, *, timeout: float | None = None) -> bytes:
        """Receive the next raw `stdout`/`stderr` byte chunk, or `b""` once the PTY exits/closes."""
        if self._eof_delivered:
            if self._reader_error is not None:
                raise self._reader_error
            return b""

        try:
            if timeout is not None:
                item = await asyncio.wait_for(self._queue.get(), timeout=timeout)
            else:
                item = await self._queue.get()
        except asyncio.TimeoutError as exc:
            raise TimeoutError(
                f"PTY recv timed out after {timeout}s",
                status_code=504,
                edge_id=self._edge_id,
            ) from exc

        if item is None:
            self._eof_delivered = True
            if self._reader_error is not None:
                raise self._reader_error
            return b""
        return item

    async def wait(self, *, timeout: float | None = None) -> int | None:
        """Wait for the remote PTY process to exit (or connection close) and return `exit_code`."""
        try:
            if timeout is not None:
                await asyncio.wait_for(self._exit_event.wait(), timeout=timeout)
            else:
                await self._exit_event.wait()
        except asyncio.TimeoutError as exc:
            raise TimeoutError(
                f"PTY wait timed out after {timeout}s",
                status_code=504,
                edge_id=self._edge_id,
            ) from exc
        if self._reader_error is not None:
            raise self._reader_error
        return self._exit_code

    async def close(self) -> None:
        """Send a WebSocket Close frame and tear down the underlying connection."""
        if not self._close_sent and not self._writer.is_closing():
            self._close_sent = True
            with contextlib.suppress(Exception):
                await self._send_frame(_OP_CLOSE, b"")

        if not self._reader_task.done() and self._exit_code is None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.shield(self._reader_task), timeout=0.05)

        self._closed = True
        if not self._writer.is_closing():
            self._writer.close()
        with contextlib.suppress(Exception):
            await self._writer.wait_closed()

        if not self._reader_task.done():
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader_task


class SyncPtySession:
    """Synchronous wrapper around an async `PtySession`."""

    def __init__(self, sync_client: SyncStrataBoxClient, pty: PtySession) -> None:
        self._sync_client: SyncStrataBoxClient = sync_client
        self._pty: PtySession = pty

    @property
    def sandbox_id(self) -> str:
        return self._pty.sandbox_id

    @property
    def exit_code(self) -> int | None:
        return self._pty.exit_code

    @property
    def closed(self) -> bool:
        return self._pty.closed

    def __enter__(self) -> SyncPtySession:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def __iter__(self) -> Iterator[bytes]:
        while True:
            chunk = self.recv()
            if not chunk and self._pty._eof_delivered:
                break
            yield chunk

    def send(self, data: bytes | str) -> None:
        self._sync_client._run(self._pty.send(data))

    send_stdin = send

    def resize(self, cols: int, rows: int) -> None:
        self._sync_client._run(self._pty.resize(cols=cols, rows=rows))

    def send_signal(self, signal: int) -> None:
        self._sync_client._run(self._pty.send_signal(signal=signal))

    signal = send_signal

    def send_eof(self) -> None:
        self._sync_client._run(self._pty.send_eof())

    def recv(self, *, timeout: float | None = None) -> bytes:
        return self._sync_client._run(self._pty.recv(timeout=timeout))

    def wait(self, *, timeout: float | None = None) -> int | None:
        return self._sync_client._run(self._pty.wait(timeout=timeout))

    def close(self) -> None:
        if not self._sync_client._closed:
            self._sync_client._run(self._pty.close())


PtySession.__module__ = "stratabox.sandbox"
SyncPtySession.__module__ = "stratabox.sync_client"
