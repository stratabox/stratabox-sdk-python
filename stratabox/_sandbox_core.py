"""Stateful `Sandbox` handle for command execution, streaming, HTTP proxy, and lifecycle."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any

from ._pty import PtySession, _AsyncResourceHandle, format_preview_url
from ._sandbox_files import _SandboxFilesMixin, _fmt_sandbox_route
from ._snapshots import _SandboxSnapshotsMixin
from .constants import (
    DEFAULT_CREATE_TIMEOUT_SECS,
    DEFAULT_EXEC_TIMEOUT_MS,
    DEFAULT_EXEC_TIMEOUT_SECS,
    DEFAULT_HTTP_PROXY_TIMEOUT_SECS,
    DEFAULT_MAX_STDOUT_BYTES,
    DEFAULT_SESSION_ID,
    ROUTE_SANDBOX_BY_ID,
    ROUTE_SANDBOX_EXEC,
    ROUTE_SANDBOX_HTTP_PROXY,
    ROUTE_SANDBOX_NETWORK_RULES,
    ROUTE_SANDBOX_PACK_DIFF,
    ROUTE_SANDBOX_PAUSE,
    ROUTE_SANDBOX_RESUME,
    ROUTE_SANDBOX_SESSION_CLOSE,
    ROUTE_SANDBOX_STREAM_INPUT,
    ROUTE_SANDBOX_STREAM_KILL,
    ROUTE_SANDBOX_STREAM_POLL,
    ROUTE_SANDBOX_STREAM_START,
)
from .errors import InvalidArgumentError, InvalidSandboxIdError, NotFoundError, TimeoutError
from .id import parse_sandbox_id
from .models import (
    BackendKind,
    CloseSessionResult,
    ExecResult,
    HttpProxyResult,
    LayerKind,
    PackDiffResult,
    PauseResult,
    RequestTelemetry,
    ResumeResult,
    SandboxInfo,
    SandboxState,
    SnapshotRestoreMode,
    StopSandboxResult,
    StreamChannel,
    StreamFrame,
    StreamInputResult,
    StreamKillResult,
    StreamPollResult,
    StreamStartResult,
    TransferTicketResult,
    UpdateNetworkRulesResult,
    encode_b64,
    timeout_secs_to_ms,
)

if TYPE_CHECKING:
    from ._sandbox_group import SandboxGroup
    from .client import StrataBoxClient


class Sandbox(_SandboxFilesMixin, _SandboxSnapshotsMixin):
    """Stateful handle to a live StrataBox Container, MicroVM, or FullVM sandbox."""

    def __init__(self, client: StrataBoxClient, info: SandboxInfo) -> None:
        self._client: StrataBoxClient = client
        self._info: SandboxInfo = info

        server_edge_id = info.edge_id.strip() if isinstance(info.edge_id, str) else ""
        server_backend: BackendKind | None = None
        if info.backend:
            try:
                server_backend = BackendKind.from_code(info.backend)
            except ValueError:
                server_backend = None

        if server_edge_id and server_backend is not None:
            self._edge_id: str = server_edge_id
            self._backend: BackendKind = server_backend
        else:
            parsed = None
            try:
                parsed = parse_sandbox_id(info.sandbox_id)
            except InvalidSandboxIdError:
                if not server_edge_id:
                    raise
            self._edge_id = server_edge_id or (parsed.edge_id if parsed is not None else "")
            if server_backend is not None:
                self._backend = server_backend
            elif parsed is not None:
                self._backend = parsed.backend
            else:
                self._backend = BackendKind.CONTAINER
            if not self._info.edge_id and self._edge_id:
                self._info.edge_id = self._edge_id

        self._stopped: bool = info.state == SandboxState.STOPPED
        self._cached_ticket: TransferTicketResult | None = None

    @property
    def id(self) -> str:
        """Canonical sandbox identifier (`stratabox-<edge_id>-<backend_code>-<uid>`)."""
        return self._info.sandbox_id

    @property
    def sandbox_id(self) -> str:
        """Alias for `sandbox.id`."""
        return self._info.sandbox_id

    @property
    def edge_id(self) -> str:
        """Owning `edge_id` parsed client-side in O(1) from `sandbox.id`."""
        return self._edge_id

    @property
    def backend(self) -> BackendKind:
        """Sandbox backend parsed from `sandbox.id` or `SandboxInfo`."""
        return self._backend

    @property
    def state(self) -> SandboxState:
        """Last observed lifecycle state (`RUNNING`, `PAUSED`, `STOPPED`, `FAILED`, ...)."""
        return self._info.state

    @property
    def info(self) -> SandboxInfo:
        """Latest cached `SandboxInfo` metadata."""
        return self._info

    def _note_active_data_op(self) -> None:
        """Update cached state when a data-plane RPC transparently resumes a paused sandbox."""
        if self._info.state == SandboxState.PAUSED:
            self._info.state = SandboxState.RUNNING

    def _note_data_op_telemetry(self, telemetry: RequestTelemetry | None) -> None:
        """Update cached state unless the server explicitly reported `x-stratabox-auto-resumed: false` (zero-wake frozen I/O)."""
        if telemetry is not None and telemetry.auto_resumed_header is False:
            return
        self._note_active_data_op()

    async def __aenter__(self) -> Sandbox:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if not self._stopped and self._info.state != SandboxState.STOPPED:
            try:
                await self.stop()
            except NotFoundError:
                self._stopped = True
                self._info.state = SandboxState.STOPPED

    async def refresh(self) -> SandboxInfo:
        """Fetch the latest `SandboxInfo` from `GET /v1/sandboxes/{id}`."""
        path = _fmt_sandbox_route(ROUTE_SANDBOX_BY_ID, self.id)
        data, meta = await self._client._request_json_with_meta(
            "GET", path, default_edge_id=self._edge_id
        )
        self._info = SandboxInfo.from_wire(data, telemetry=meta)
        if self._info.edge_id:
            self._edge_id = self._info.edge_id
        if self._info.state == SandboxState.STOPPED:
            self._stopped = True
        return self._info

    async def run_shell(
        self,
        cmd: str,
        session_id: str = DEFAULT_SESSION_ID,
        timeout: float | None = DEFAULT_EXEC_TIMEOUT_SECS,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        user: str | None = None,
        max_output_bytes: int | None = None,
        stdin: str | bytes | None = None,
        rollout_id: str | None = None,
        step_seq: int | None = None,
        idempotency_key: str | None = None,
        background: bool = False,
    ) -> ExecResult:
        """Execute a stateful shell command (`POST /v1/sandboxes/{id}/exec`)."""
        effective_timeout = DEFAULT_EXEC_TIMEOUT_SECS if timeout is None else timeout
        resolved_timeout_ms = timeout_secs_to_ms(effective_timeout)
        if resolved_timeout_ms == 0:
            effective_timeout = DEFAULT_EXEC_TIMEOUT_SECS
            resolved_timeout_ms = DEFAULT_EXEC_TIMEOUT_MS

        payload: dict[str, Any] = {
            "session_id": session_id,
            "cmd": cmd,
            "env": {str(k): str(v) for k, v in (env or {}).items()},
            "timeout_ms": resolved_timeout_ms,
            "max_output_bytes": (
                int(max_output_bytes) if max_output_bytes is not None else DEFAULT_MAX_STDOUT_BYTES
            ),
            "background": bool(background),
        }
        if cwd is not None:
            payload["cwd"] = cwd
        if user is not None:
            payload["user"] = user
        if stdin is not None:
            payload["stdin"] = stdin.decode("utf-8") if isinstance(stdin, bytes) else stdin
        if rollout_id is not None:
            payload["rollout_id"] = rollout_id
        if step_seq is not None:
            payload["step_seq"] = int(step_seq)
        if idempotency_key is not None:
            payload["idempotency_key"] = idempotency_key

        path = _fmt_sandbox_route(ROUTE_SANDBOX_EXEC, self.id)
        data, meta = await self._client._request_json_with_meta(
            "POST",
            path,
            json_body=payload,
            timeout=effective_timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return ExecResult.from_wire(data, telemetry=meta)

    async def start_stream(
        self,
        cmd: str,
        session_id: str = DEFAULT_SESSION_ID,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        pty: bool = False,
        max_output_bytes: int | None = None,
    ) -> StreamStartResult:
        """Start an interactive command stream (`POST /v1/sandboxes/{id}/stream/start`)."""
        payload: dict[str, Any] = {
            "session_id": session_id,
            "cmd": cmd,
            "env": {str(k): str(v) for k, v in (env or {}).items()},
            "pty": bool(pty),
            "max_output_bytes": (
                int(max_output_bytes) if max_output_bytes is not None else DEFAULT_MAX_STDOUT_BYTES
            ),
        }
        if cwd is not None:
            payload["cwd"] = cwd
        if user is not None:
            payload["user"] = user

        path = _fmt_sandbox_route(ROUTE_SANDBOX_STREAM_START, self.id)
        data = await self._client._request_json(
            "POST",
            path,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return StreamStartResult.from_wire(data)

    async def write_stream(
        self,
        stream_id: str,
        data: bytes | str = b"",
        eof: bool = False,
    ) -> StreamInputResult:
        """Write stdin bytes/text (and/or EOF) to an active stream (`/stream/input`)."""
        payload: dict[str, Any] = {
            "stream_id": stream_id,
            "data_b64": encode_b64(data),
            "eof": bool(eof),
        }
        path = _fmt_sandbox_route(ROUTE_SANDBOX_STREAM_INPUT, self.id)
        resp = await self._client._request_json(
            "POST",
            path,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return StreamInputResult.from_wire(resp)

    async def poll_stream(
        self,
        stream_id: str,
        after_seq: int | None = None,
        wait_ms: int | None = None,
    ) -> StreamPollResult:
        """Poll output or exit frames from an active stream (`POST /v1/sandboxes/{id}/stream/poll`)."""
        payload: dict[str, Any] = {"stream_id": stream_id}
        if after_seq is not None:
            payload["after_seq"] = int(after_seq)
        if wait_ms is not None:
            payload["wait_ms"] = int(wait_ms)

        path = _fmt_sandbox_route(ROUTE_SANDBOX_STREAM_POLL, self.id)
        resp = await self._client._request_json(
            "POST",
            path,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return StreamPollResult.from_wire(resp)

    async def kill_stream(
        self,
        stream_id: str,
        *,
        signal: int = 9,
    ) -> StreamKillResult:
        """Terminate an active stream and its process group (`POST /v1/sandboxes/{id}/stream/kill`)."""
        if not stream_id or not stream_id.strip():
            raise InvalidArgumentError("stream_id must not be empty")
        if isinstance(signal, bool) or not isinstance(signal, int) or signal <= 0:
            raise InvalidArgumentError(f"signal must be a positive integer, got {signal!r}")
        payload: dict[str, Any] = {
            "stream_id": stream_id,
            "signal": int(signal),
        }
        path = _fmt_sandbox_route(ROUTE_SANDBOX_STREAM_KILL, self.id)
        resp = await self._client._request_json(
            "POST",
            path,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return StreamKillResult.from_wire(resp)

    async def _best_effort_kill_stream(self, stream_id: str) -> None:
        with contextlib.suppress(Exception):
            await self.kill_stream(stream_id)

    async def stream_shell(
        self,
        cmd: str,
        session_id: str = DEFAULT_SESSION_ID,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        pty: bool = False,
        max_output_bytes: int | None = None,
        stdin: bytes | str | None = None,
        stdin_eof: bool = True,
        wait_ms: int = 500,
        poll_interval: float = 0.01,
        timeout: float | None = DEFAULT_EXEC_TIMEOUT_SECS,
        kill_on_cancel: bool = True,
    ) -> AsyncIterator[StreamFrame]:
        """Async generator starting `cmd`, optionally feeding `stdin`, and yielding `StreamFrame`s."""
        started = await self.start_stream(
            cmd=cmd,
            session_id=session_id,
            cwd=cwd,
            env=env,
            user=user,
            pty=pty,
            max_output_bytes=max_output_bytes,
        )
        completed = False
        try:
            if stdin is not None:
                await self.write_stream(started.stream_id, stdin, eof=stdin_eof)

            deadline = (time.monotonic() + timeout) if timeout is not None else None
            last_seq: int | None = None

            while True:
                effective_wait_ms = wait_ms
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            f"stream '{started.stream_id}' exceeded timeout of {timeout}s",
                            status_code=504,
                            edge_id=self._edge_id,
                        )
                    effective_wait_ms = min(wait_ms, max(1, int(remaining * 1000)))

                batch = await self.poll_stream(
                    started.stream_id,
                    after_seq=last_seq,
                    wait_ms=effective_wait_ms,
                )
                saw_exit = False
                for frame in batch.frames:
                    if last_seq is not None and frame.seq <= last_seq:
                        continue
                    last_seq = frame.seq
                    if frame.channel == StreamChannel.EXIT:
                        saw_exit = True
                    yield frame

                if batch.done or saw_exit:
                    completed = True
                    break
                if not batch.frames and poll_interval > 0:
                    sleep_secs = poll_interval
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError(
                                f"stream '{started.stream_id}' exceeded timeout of {timeout}s",
                                status_code=504,
                                edge_id=self._edge_id,
                            )
                        sleep_secs = min(sleep_secs, remaining)
                    await asyncio.sleep(sleep_secs)
        finally:
            if kill_on_cancel and not completed:
                with contextlib.suppress(BaseException):
                    await asyncio.shield(self._best_effort_kill_stream(started.stream_id))

    async def http_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body: bytes | str | None = None,
        timeout: float = DEFAULT_HTTP_PROXY_TIMEOUT_SECS,
    ) -> HttpProxyResult:
        """Issue an HTTP request inside the sandbox network namespace (`/http`)."""
        payload: dict[str, Any] = {
            "method": method.upper(),
            "url": url,
            "headers": {str(k): str(v) for k, v in (headers or {}).items()},
            "timeout_ms": timeout_secs_to_ms(timeout),
        }
        if body is not None:
            payload["body_b64"] = encode_b64(body)

        route = _fmt_sandbox_route(ROUTE_SANDBOX_HTTP_PROXY, self.id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return HttpProxyResult.from_wire(resp)

    async def close_session(self, session_id: str) -> CloseSessionResult:
        """Close a shell session and terminate its process group (`/sessions/{session_id}/close`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_SESSION_CLOSE, self.id, session_id=session_id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body={},
            default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return CloseSessionResult.from_wire(resp)

    async def update_network_rules(
        self,
        network_rules: dict[str, bool],
        custom_allowlist: list[str] | None = None,
        *,
        custom_network_allowlist: list[str] | None = None,
    ) -> UpdateNetworkRulesResult:
        """Hot-update per-sandbox network allowlist (`PATCH /v1/sandboxes/{id}/network_rules`)."""
        effective_custom = (
            custom_network_allowlist
            if custom_network_allowlist is not None
            else (custom_allowlist if custom_allowlist is not None else [])
        )
        payload: dict[str, Any] = {
            "network_rules": {str(k): bool(v) for k, v in network_rules.items()},
            "custom_network_allowlist": list(effective_custom),
        }
        route = _fmt_sandbox_route(ROUTE_SANDBOX_NETWORK_RULES, self.id)
        resp = await self._client._request_json(
            "PATCH",
            route,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        res = UpdateNetworkRulesResult.from_wire(resp)
        self._info.network_rules = dict(res.network_rules)
        self._info.custom_network_allowlist = list(res.custom_network_allowlist)
        return res

    async def pause(self) -> PauseResult:
        """Freeze sandbox processes and reclaim memory (`POST /v1/sandboxes/{id}/pause`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_PAUSE, self.id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body={},
            default_edge_id=self._edge_id,
        )
        res = PauseResult.from_wire(resp)
        self._info.state = res.state
        return res

    async def resume(self) -> ResumeResult:
        """Prefetch evicted pages and unfreeze sandbox (`POST /v1/sandboxes/{id}/resume`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_RESUME, self.id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body={},
            default_edge_id=self._edge_id,
        )
        res = ResumeResult.from_wire(resp)
        self._info.state = res.state
        return res

    async def pack_diff(
        self,
        layer_id: str | None = None,
        layer_kind: LayerKind | str = LayerKind.WORKSPACE,
        scrub_paths: list[str] | None = None,
        scrub_builder_uid: int | None = None,
    ) -> PackDiffResult:
        """Scrub residual build data and snapshot writable diff (`POST /v1/sandboxes/{id}/pack_diff`)."""
        payload: dict[str, Any] = {
            "layer_kind": LayerKind.normalize(layer_kind).value,
            "scrub_paths": list(scrub_paths) if scrub_paths is not None else [],
        }
        if layer_id is not None:
            payload["layer_id"] = layer_id
        if scrub_builder_uid is not None:
            payload["scrub_builder_uid"] = int(scrub_builder_uid)

        route = _fmt_sandbox_route(ROUTE_SANDBOX_PACK_DIFF, self.id)
        resp = await self._client._request_json(
            "POST",
            route,
            json_body=payload,
            default_edge_id=self._edge_id,
        )
        return PackDiffResult.from_wire(resp)

    def fork(
        self,
        count: int = 1,
        *,
        restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
        ttl_secs: int | None = None,
        auto_pause_idle_secs: int | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Fork `count` parallel clone sandboxes from this sandbox (`POST /v1/sandboxes/{id}/fork`)."""
        return _AsyncResourceHandle(
            self._client._fork_sandbox_impl(
                self.id,
                count=count,
                restore_mode=restore_mode,
                ttl_secs=ttl_secs,
                auto_pause_idle_secs=auto_pause_idle_secs,
                labels=labels,
                timeout=timeout,
                default_edge_id=self._edge_id,
                on_active=self._note_active_data_op,
            )
        )

    def connect_pty(
        self,
        cmd: str | None = "/bin/sh",
        cols: int = 80,
        rows: int = 24,
        cwd: str | None = None,
        *,
        pty: bool = True,
        user: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> _AsyncResourceHandle[PtySession]:
        """Connect an interactive WebSocket PTY session (`GET /v1/sandboxes/{id}/pty`)."""
        return _AsyncResourceHandle(
            PtySession._connect(
                endpoint=self._client.endpoint,
                token=self._client.token,
                sandbox_id=self.id,
                cmd=cmd,
                cols=cols,
                rows=rows,
                cwd=cwd,
                pty=pty,
                user=user,
                env=env,
                timeout=timeout,
                default_edge_id=self._edge_id,
                on_active=self._note_active_data_op,
            )
        )

    def preview_url(
        self,
        port: int,
        domain: str | None = None,
        *,
        scheme: str | None = None,
    ) -> str:
        """Build a stateless wildcard subdomain preview URL for `port` inside this sandbox."""
        return format_preview_url(
            self.id,
            port,
            endpoint=self._client.endpoint,
            configured_domain=self._client.preview_domain,
            domain=domain,
            scheme=scheme,
        )

    async def stop(self) -> StopSandboxResult:
        """Terminate sandbox and reclaim resources (`DELETE /v1/sandboxes/{id}`)."""
        route = _fmt_sandbox_route(ROUTE_SANDBOX_BY_ID, self.id)
        resp = await self._client._request_json(
            "DELETE",
            route,
            default_edge_id=self._edge_id,
        )
        res = StopSandboxResult.from_wire(resp)
        self._info.state = res.state
        self._stopped = True
        return res


Sandbox.__module__ = "stratabox.sandbox"
