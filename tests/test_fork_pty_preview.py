"""Tests for `sandbox.fork`, WebSocket `connect_pty`, and `preview_url` (async + sync)."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import struct
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from stratabox import (
    AsyncSandbox,
    InvalidArgumentError,
    NotFoundError,
    Sandbox,
    SandboxGroup,
    SandboxState,
    SnapshotRestoreMode,
    StrataBoxClient,
    StrataBoxMicroVmRunArgs,
    SyncSandbox,
    SyncSandboxGroup,
    SyncStrataBoxClient,
    UnauthorizedError,
)

from .conftest import MockApiState

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def _ws_encode_server_frame(opcode: int, payload: bytes, *, fin: bool = True) -> bytes:
    b0 = (0x80 if fin else 0x00) | (opcode & 0x0F)
    n = len(payload)
    out = bytearray([b0])
    if n < 126:
        out.append(n)
    elif n <= 65_535:
        out.append(126)
        out.extend(struct.pack("!H", n))
    else:
        out.append(127)
        out.extend(struct.pack("!Q", n))
    out.extend(payload)
    return bytes(out)


async def _ws_read_client_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    hdr = await reader.readexactly(2)
    b0, b1 = hdr[0], hdr[1]
    assert bool(b0 & 0x80), "client frames should have FIN=1"
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    assert masked, "RFC 6455 requires all client->server WebSocket frames to be masked"
    length = b1 & 0x7F
    if length == 126:
        length = struct.unpack("!H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4)
    raw = await reader.readexactly(length) if length > 0 else b""
    unmasked = bytes(raw[i] ^ mask[i & 3] for i in range(length))
    return opcode, unmasked


class _MockPtyWsServer:
    """Real RFC 6455 WebSocket + HTTP mock server on `127.0.0.1:0`."""

    def __init__(self, expected_token: str = "stratabox-root-token") -> None:
        self.expected_token = expected_token
        self.recorded_upgrades: list[dict[str, Any]] = []
        self.recorded_resizes: list[tuple[int, int]] = []
        self.recorded_signals: list[int] = []
        self.recorded_stdin: bytearray = bytearray()
        self.pong_payloads: list[bytes] = []
        self.known_sandboxes: set[str] = set()
        self.coalesce_banner: bytes | None = None
        self.exit_code_to_send: int = 0
        self._server: asyncio.AbstractServer | None = None
        self.endpoint: str = ""

    async def _handle_conn(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                chunk = await reader.read(4096)
                if not chunk:
                    return
                buf.extend(chunk)
            header_end = buf.index(b"\r\n\r\n") + 4
            header_str = bytes(buf[: header_end - 4]).decode("latin-1")
            lines = header_str.split("\r\n")
            method, target, _ = lines[0].split(" ", 2)
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, _, v = line.partition(":")
                    headers[k.strip().lower()] = v.strip()

            content_len = int(headers.get("content-length", "0"))
            body = bytes(buf[header_end:])
            if len(body) < content_len:
                body += await reader.readexactly(content_len - len(body))

            parsed = urlsplit(target)
            path = parsed.path
            query = parse_qs(parsed.query)

            auth = headers.get("authorization", "")
            if auth != f"Bearer {self.expected_token}":
                err_body = json.dumps(
                    {"code": "UNAUTHORIZED", "message": "invalid bearer token"}
                ).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 401 Unauthorized\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(err_body)}\r\n\r\n".encode("ascii")
                    + err_body
                )
                await writer.drain()
                return

            if method == "POST" and path == "/v1/sandboxes":
                sbx_id = "stratabox-edge-node-01-uvm-00000000000000000000000000000001"
                self.known_sandboxes.add(sbx_id)
                resp_doc = {
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-node-01",
                    "backend": "microvm",
                    "state": "RUNNING",
                    "project_id": "root",
                    "qos_class": "BE",
                    "memory_limit_mb": 4096,
                    "cpu_cores_limit": 4,
                    "ttl_running_stop": 300,
                    "ttl_max_lifetime": 14400,
                    "init_user": "root",
                    "created_at_ms": 1700000000000,
                    "last_active_at_ms": 1700000000000,
                }
                resp_bytes = json.dumps(resp_doc).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(resp_bytes)}\r\n\r\n".encode("ascii")
                    + resp_bytes
                )
                await writer.drain()
                return

            if method == "DELETE" and path.startswith("/v1/sandboxes/"):
                sbx_id = path.removeprefix("/v1/sandboxes/")
                resp_bytes = json.dumps({"sandbox_id": sbx_id, "state": "STOPPED"}).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(resp_bytes)}\r\n\r\n".encode("ascii")
                    + resp_bytes
                )
                await writer.drain()
                return

            if method == "GET" and path.startswith("/v1/sandboxes/") and path.endswith("/pty"):
                sbx_id = path.removeprefix("/v1/sandboxes/").removesuffix("/pty")
                if sbx_id not in self.known_sandboxes:
                    err_body = json.dumps(
                        {
                            "code": "NOT_FOUND",
                            "message": f"sandbox {sbx_id} not found",
                            "edge_id": "edge-node-01",
                        }
                    ).encode("utf-8")
                    writer.write(
                        b"HTTP/1.1 404 Not Found\r\n"
                        b"Content-Type: application/json\r\n"
                        + f"Content-Length: {len(err_body)}\r\n\r\n".encode("ascii")
                        + err_body
                    )
                    await writer.drain()
                    return

                assert headers.get("upgrade", "").lower() == "websocket"
                assert "upgrade" in headers.get("connection", "").lower()
                assert headers.get("sec-websocket-version") == "13"
                sec_key = headers["sec-websocket-key"]
                accept = base64.b64encode(
                    hashlib.sha1((sec_key + _WS_GUID).encode("ascii")).digest()
                ).decode("ascii")

                self.recorded_upgrades.append(
                    {"sandbox_id": sbx_id, "query": query, "headers": headers}
                )

                upgrade_resp = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                ).encode("ascii")
                if self.coalesce_banner is not None:
                    upgrade_resp += _ws_encode_server_frame(0x2, self.coalesce_banner)
                writer.write(upgrade_resp)
                await writer.drain()

                # Send a WebSocket Ping frame to verify automatic Pong response
                writer.write(_ws_encode_server_frame(0x9, b"hb-1"))
                await writer.drain()

                while True:
                    try:
                        opcode, payload = await _ws_read_client_frame(reader)
                    except asyncio.IncompleteReadError:
                        break
                    if opcode == 0x8:
                        break
                    if opcode == 0xA:
                        self.pong_payloads.append(payload)
                        continue
                    if opcode == 0x2:
                        self.recorded_stdin.extend(payload)
                        if b"echo hi" in payload:
                            # Send fragmented binary frames (`0x2` FIN=0 + `0x0` FIN=1)
                            writer.write(_ws_encode_server_frame(0x2, b"hi", fin=False))
                            writer.write(_ws_encode_server_frame(0x0, b"\r\n", fin=True))
                            await writer.drain()
                        if b"exit" in payload:
                            exit_frame = json.dumps(
                                {"type": "exit", "exit_code": self.exit_code_to_send}
                            ).encode("utf-8")
                            writer.write(_ws_encode_server_frame(0x1, exit_frame))
                            writer.write(_ws_encode_server_frame(0x8, b""))
                            await writer.drain()
                            break
                    elif opcode == 0x1:
                        doc = json.loads(payload.decode("utf-8"))
                        if doc.get("type") == "resize":
                            self.recorded_resizes.append((doc["cols"], doc["rows"]))
                            ack = f"resized:{doc['cols']}x{doc['rows']}\n".encode("utf-8")
                            writer.write(_ws_encode_server_frame(0x2, ack))
                            await writer.drain()
                        elif doc.get("type") == "signal":
                            self.recorded_signals.append(doc["signal"])
        finally:
            writer.close()
            await writer.wait_closed()


@asynccontextmanager
async def _run_pty_ws_server() -> AsyncIterator[_MockPtyWsServer]:
    mock_srv = _MockPtyWsServer()
    server = await asyncio.start_server(mock_srv._handle_conn, "127.0.0.1", 0)
    mock_srv._server = server
    sock = server.sockets[0]
    host, port = sock.getsockname()[:2]
    mock_srv.endpoint = f"http://{host}:{port}"
    try:
        yield mock_srv
    finally:
        server.close()
        await server.wait_closed()


async def test_async_sandbox_fork_parallel_universes(
    mock_api: tuple[MockApiState, Any],
) -> None:
    state, transport = mock_api
    async with StrataBoxClient(endpoint="http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_microvm(StrataBoxMicroVmRunArgs(task_id="fork-parent")) as parent:
            assert isinstance(parent, AsyncSandbox)
            await parent.write_file("/workspace/seed.txt", "universe-0")

            clones = await parent.fork(count=8)
            assert isinstance(clones, list)
            assert isinstance(clones, SandboxGroup)
            assert len(clones) == 8
            assert clones.parent_id == parent.id
            assert clones.snapshot_id is not None and clones.snapshot_id.startswith("snap-fork-")
            assert clones.duration_ms == 42
            assert isinstance(clones[0], Sandbox)
            assert clones[0].state == SandboxState.RUNNING
            assert clones[0].info.restore_mode == "uffd"
            assert clones[1].info.restore_mode == "file"

            # Verify wire payload omitted null optional fields
            fork_req = [r for r in state.recorded if r.path.endswith("/fork")][-1]
            assert fork_req.method == "POST"
            assert fork_req.path == f"/v1/sandboxes/{parent.id}/fork"
            assert fork_req.json_body == {"count": 8, "restore_mode": "auto"}

            # Verify CoW state inherited from parent and isolated across clones
            await clones[0].write_file("/workspace/seed.txt", "mutated-in-0")
            assert await clones[0].read_text("/workspace/seed.txt") == "mutated-in-0"
            assert await clones[1].read_text("/workspace/seed.txt") == "universe-0"
            assert await parent.read_text("/workspace/seed.txt") == "universe-0"

            results = await clones.run_shell_all("echo parallel")
            assert len(results) == 8
            await clones.stop_all()
            assert all(c.state == SandboxState.STOPPED for c in clones)

            # Context-manager form with full optional fields + client.fork_sandbox
            async with client.fork_sandbox(
                parent.id,
                count=3,
                restore_mode=SnapshotRestoreMode.UFFD,
                ttl_secs=180,
                auto_pause_idle_secs=45,
                labels={"exp": "mcts", "step": "4"},
            ) as scoped_clones:
                assert len(scoped_clones) == 3
                assert all(c.info.restore_mode == "uffd" for c in scoped_clones)
                scoped_req = [r for r in state.recorded if r.path.endswith("/fork")][-1]
                assert scoped_req.json_body == {
                    "count": 3,
                    "restore_mode": "uffd",
                    "ttl_secs": 180,
                    "auto_pause_idle_secs": 45,
                    "labels": {"exp": "mcts", "step": "4"},
                }
            assert all(c.state == SandboxState.STOPPED for c in scoped_clones)


def test_sync_sandbox_fork_and_validation(mock_api: tuple[MockApiState, Any]) -> None:
    _, transport = mock_api
    with SyncStrataBoxClient(endpoint="http://127.0.0.1:18080", transport=transport) as client:
        with client.run_container() as parent:
            assert isinstance(parent, SyncSandbox)
            with parent.fork(count=8) as clones:
                assert isinstance(clones, list)
                assert isinstance(clones, SyncSandboxGroup)
                assert len(clones) == 8
                assert isinstance(clones[0], SyncSandbox)
                assert clones.parent_id == parent.id
                assert clones.duration_ms == 42
            assert all(c.state == SandboxState.STOPPED for c in clones)

            with pytest.raises(InvalidArgumentError):
                parent.fork(count=0)
            with pytest.raises(InvalidArgumentError):
                parent.fork(count=129)
            with pytest.raises(InvalidArgumentError):
                parent.fork(count=True)  # type: ignore[arg-type]
            with pytest.raises(InvalidArgumentError):
                parent.fork(count=2, restore_mode="invalid")


async def test_connect_pty_websocket_binary_io_resize_and_exit() -> None:
    async with _run_pty_ws_server() as ws_srv:
        ws_srv.coalesce_banner = b"banner-ready\n"
        ws_srv.exit_code_to_send = 0

        async with StrataBoxClient(endpoint=ws_srv.endpoint) as client:
            async with client.run_microvm() as sbx:
                async with sbx.connect_pty(
                    cmd="/bin/sh",
                    cols=80,
                    rows=24,
                    cwd="/workspace",
                    env={"FOO": "bar", "NUM": "42"},
                ) as pty:
                    # Coalesced initial bytes right after HTTP 101 \r\n\r\n must not be lost
                    first = await pty.recv(timeout=5.0)
                    assert first == b"banner-ready\n"

                    await pty.send(b"echo hi\n")
                    echoed = await pty.recv(timeout=5.0)
                    assert echoed == b"hi\r\n"

                    await pty.resize(cols=120, rows=40)
                    resize_ack = await pty.recv(timeout=5.0)
                    assert resize_ack == b"resized:120x40\n"

                    await pty.send_signal(2)
                    await pty.send(b"exit 0\n")

                    eof = await pty.recv(timeout=5.0)
                    assert eof == b""
                    assert pty.exit_code == 0

                assert len(ws_srv.recorded_upgrades) == 1
                upg = ws_srv.recorded_upgrades[0]
                assert upg["sandbox_id"] == sbx.id
                encoded_env = upg["query"]["env_b64"][0]
                padded = encoded_env + "=" * ((4 - len(encoded_env) % 4) % 4)
                assert json.loads(base64.urlsafe_b64decode(padded)) == {
                    "FOO": "bar",
                    "NUM": "42",
                }
                assert upg["query"] == {
                    "cmd": ["/bin/sh"],
                    "cols": ["80"],
                    "rows": ["24"],
                    "cwd": ["/workspace"],
                    "env_b64": [encoded_env],
                    "pty": ["true"],
                }
                assert ws_srv.recorded_resizes == [(120, 40)]
                assert ws_srv.recorded_signals == [2]
                assert ws_srv.pong_payloads == [b"hb-1"]

                # Error handling on unknown sandbox & bad token
                with pytest.raises(NotFoundError):
                    async with client.connect_pty("stratabox-edge-node-01-uvm-missing") as _:
                        pass

        async with StrataBoxClient(endpoint=ws_srv.endpoint, token="wrong-token") as bad_client:
            with pytest.raises(UnauthorizedError):
                async with bad_client.connect_pty(sbx.id) as _:
                    pass


def test_sync_connect_pty_end_to_end() -> None:
    loop = asyncio.new_event_loop()
    ws_srv = _MockPtyWsServer()
    ws_srv.exit_code_to_send = 7
    server = loop.run_until_complete(
        asyncio.start_server(ws_srv._handle_conn, "127.0.0.1", 0)
    )
    host, port = server.sockets[0].getsockname()[:2]
    endpoint = f"http://{host}:{port}"

    import threading

    srv_thread = threading.Thread(target=loop.run_forever, daemon=True)
    srv_thread.start()
    try:
        with SyncStrataBoxClient(endpoint=endpoint) as client:
            with client.run_microvm() as sbx:
                with sbx.connect_pty(cmd="/bin/sh", cols=90, rows=30) as pty:
                    pty.send(b"echo hi\n")
                    pty.resize(cols=132, rows=43)
                    pty.send(b"exit\n")
                    collected = b"".join(pty)
                    assert b"hi\r\n" in collected
                    assert b"resized:132x43\n" in collected
                    assert pty.exit_code == 7
    finally:
        loop.call_soon_threadsafe(server.close)
        loop.call_soon_threadsafe(loop.stop)
        srv_thread.join(timeout=5.0)
        loop.close()


async def test_preview_url_formatting_and_config(
    mock_api: tuple[MockApiState, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, transport = mock_api
    async with StrataBoxClient(endpoint="http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_microvm() as sbx:
            # Explicit domain -> exact https://{port}-{sandbox_id}.{domain}
            assert (
                sbx.preview_url(8000, domain="sandbox.yourdomain.com")
                == f"https://8000-{sbx.id}.sandbox.yourdomain.com"
            )
            # Default local endpoint -> preserves scheme & port with sandbox.localhost
            assert (
                sbx.preview_url(8000)
                == f"http://8000-{sbx.id}.sandbox.localhost:18080"
            )
            # Explicit scheme override
            assert (
                sbx.preview_url(3000, domain="sandbox.yourdomain.com", scheme="http")
                == f"http://3000-{sbx.id}.sandbox.yourdomain.com"
            )

            with pytest.raises(InvalidArgumentError):
                sbx.preview_url(0)
            with pytest.raises(InvalidArgumentError):
                sbx.preview_url(70000)
            with pytest.raises(InvalidArgumentError):
                sbx.preview_url(True)  # type: ignore[arg-type]

    # Client-level preview_domain on HTTPS endpoint
    async with StrataBoxClient(
        endpoint="https://api.yourdomain.com",
        preview_domain="sandbox.yourdomain.com",
        transport=transport,
    ) as prod_client:
        assert (
            prod_client.preview_url("stratabox-edge-01-uvm-abcd", 8080)
            == "https://8080-stratabox-edge-01-uvm-abcd.sandbox.yourdomain.com"
        )

    # Environment variable STRATABOX_PREVIEW_DOMAIN + SyncSandbox
    monkeypatch.setenv("STRATABOX_PREVIEW_DOMAIN", "preview.internal")
    with SyncStrataBoxClient(endpoint="http://10.0.0.5:18080", transport=transport) as sync_client:
        with sync_client.run_container() as sync_sbx:
            assert (
                sync_sbx.preview_url(5173)
                == f"http://5173-{sync_sbx.id}.preview.internal:18080"
            )
            assert (
                sync_sbx.preview_url(8000, domain="sandbox.yourdomain.com")
                == f"https://8000-{sync_sbx.id}.sandbox.yourdomain.com"
            )
