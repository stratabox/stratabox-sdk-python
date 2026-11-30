"""Synchronous `SyncSandbox` handle wrapping an async `Sandbox`."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any

from ._pty import SyncPtySession
from .constants import (
    DEFAULT_CREATE_TIMEOUT_SECS,
    DEFAULT_EXEC_TIMEOUT_SECS,
    DEFAULT_FILE_READ_CHUNK_BYTES,
    DEFAULT_FILE_WRITE_CHUNK_BYTES,
    DEFAULT_HTTP_PROXY_TIMEOUT_SECS,
    DEFAULT_SESSION_ID,
)
from .models import (
    BackendKind,
    BatchFileWriteResult,
    CloseSessionResult,
    CreateSnapshotResult,
    ExecResult,
    FileDeleteResult,
    FileListResult,
    FileReadResult,
    FileStatResult,
    FileWriteResult,
    HttpProxyResult,
    LayerKind,
    ModifiedFileEntry,
    PackDiffResult,
    PauseResult,
    ResumeResult,
    SandboxInfo,
    SandboxState,
    SnapshotKind,
    SnapshotRestoreMode,
    StopSandboxResult,
    StreamFrame,
    StreamInputResult,
    StreamKillResult,
    StreamPollResult,
    StreamStartResult,
    TransferTicketResult,
    UpdateNetworkRulesResult,
)
from .sandbox import Sandbox

if TYPE_CHECKING:
    from ._sync_group import SyncSandboxGroup
    from .sync_client import SyncStrataBoxClient


class SyncSandbox:
    """Synchronous handle wrapping an async `Sandbox`."""

    def __init__(self, sync_client: SyncStrataBoxClient, sandbox: Sandbox) -> None:
        self._sync_client: SyncStrataBoxClient = sync_client
        self._sandbox: Sandbox = sandbox

    @property
    def id(self) -> str:
        return self._sandbox.id

    @property
    def sandbox_id(self) -> str:
        return self._sandbox.sandbox_id

    @property
    def edge_id(self) -> str:
        return self._sandbox.edge_id

    @property
    def backend(self) -> BackendKind:
        return self._sandbox.backend

    @property
    def state(self) -> SandboxState:
        return self._sandbox.state

    @property
    def info(self) -> SandboxInfo:
        return self._sandbox.info

    def __enter__(self) -> SyncSandbox:
        self._sync_client._run(self._sandbox.__aenter__())
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._sync_client._run(self._sandbox.__aexit__(exc_type, exc_val, exc_tb))

    def refresh(self) -> SandboxInfo:
        return self._sync_client._run(self._sandbox.refresh())

    def run_shell(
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
        return self._sync_client._run(
            self._sandbox.run_shell(
                cmd=cmd,
                session_id=session_id,
                timeout=timeout,
                cwd=cwd,
                env=env,
                user=user,
                max_output_bytes=max_output_bytes,
                stdin=stdin,
                rollout_id=rollout_id,
                step_seq=step_seq,
                idempotency_key=idempotency_key,
                background=background,
            )
        )

    def start_stream(
        self,
        cmd: str,
        session_id: str = DEFAULT_SESSION_ID,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        pty: bool = False,
        max_output_bytes: int | None = None,
    ) -> StreamStartResult:
        return self._sync_client._run(
            self._sandbox.start_stream(
                cmd=cmd,
                session_id=session_id,
                cwd=cwd,
                env=env,
                user=user,
                pty=pty,
                max_output_bytes=max_output_bytes,
            )
        )

    def write_stream(
        self,
        stream_id: str,
        data: bytes | str = b"",
        eof: bool = False,
    ) -> StreamInputResult:
        return self._sync_client._run(
            self._sandbox.write_stream(stream_id=stream_id, data=data, eof=eof)
        )

    def poll_stream(
        self,
        stream_id: str,
        after_seq: int | None = None,
        wait_ms: int | None = None,
    ) -> StreamPollResult:
        return self._sync_client._run(
            self._sandbox.poll_stream(
                stream_id=stream_id,
                after_seq=after_seq,
                wait_ms=wait_ms,
            )
        )

    def kill_stream(
        self,
        stream_id: str,
        *,
        signal: int = 9,
    ) -> StreamKillResult:
        return self._sync_client._run(
            self._sandbox.kill_stream(stream_id=stream_id, signal=signal)
        )

    def stream_shell(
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
    ) -> Iterator[StreamFrame]:
        agen = self._sandbox.stream_shell(
            cmd=cmd,
            session_id=session_id,
            cwd=cwd,
            env=env,
            user=user,
            pty=pty,
            max_output_bytes=max_output_bytes,
            stdin=stdin,
            stdin_eof=stdin_eof,
            wait_ms=wait_ms,
            poll_interval=poll_interval,
            timeout=timeout,
            kill_on_cancel=kill_on_cancel,
        )
        try:
            while True:
                try:
                    frame = self._sync_client._run(agen.__anext__())
                except StopAsyncIteration:
                    break
                yield frame
        finally:
            if not self._sync_client._closed:
                with contextlib.suppress(Exception):
                    self._sync_client._run(agen.aclose())

    def write_file(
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
        return self._sync_client._run(
            self._sandbox.write_file(
                path=path,
                data=data,
                mode=mode,
                create_dirs=create_dirs,
                append=append,
                chunk_size=chunk_size,
                timeout=timeout,
            )
        )

    def write_files(
        self,
        files: Mapping[str, str | bytes],
        *,
        mode: int | None = None,
        create_dirs: bool = True,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> BatchFileWriteResult:
        return self._sync_client._run(
            self._sandbox.write_files(
                files,
                mode=mode,
                create_dirs=create_dirs,
                timeout=timeout,
            )
        )

    def upload_tar(
        self,
        source: str | Path | bytes,
        dest_dir: str = "/workspace",
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> BatchFileWriteResult:
        return self._sync_client._run(
            self._sandbox.upload_tar(source=source, dest_dir=dest_dir, timeout=timeout)
        )

    def download_tar(
        self,
        source_dir: str,
        dest_dir: str | Path | None = None,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> bytes:
        return self._sync_client._run(
            self._sandbox.download_tar(
                source_dir=source_dir,
                dest_dir=dest_dir,
                timeout=timeout,
            )
        )

    def create_transfer_ticket(
        self,
        *,
        ttl_secs: int | None = None,
        scope: str | None = None,
        timeout: float | None = None,
    ) -> TransferTicketResult:
        return self._sync_client._run(
            self._sandbox.create_transfer_ticket(
                ttl_secs=ttl_secs,
                scope=scope,
                timeout=timeout,
            )
        )

    def upload_file_stream(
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
        return self._sync_client._run(
            self._sandbox.upload_file_stream(
                path=path,
                source=source,
                mode=mode,
                create_parents=create_parents,
                create_dirs=create_dirs,
                append=append,
                direct_edge=direct_edge,
                transfer_ticket=transfer_ticket,
                chunk_size=chunk_size,
                timeout=timeout,
            )
        )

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
    ) -> Iterator[bytes]:
        agen = self._sandbox.download_file_stream(
            path=path,
            offset=offset,
            max_bytes=max_bytes,
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
            chunk_size=chunk_size,
            timeout=timeout,
        )
        try:
            while True:
                try:
                    chunk = self._sync_client._run(agen.__anext__())
                except StopAsyncIteration:
                    break
                yield chunk
        finally:
            if not self._sync_client._closed:
                with contextlib.suppress(Exception):
                    self._sync_client._run(agen.aclose())  # type: ignore[attr-defined]

    def download_tar_stream(
        self,
        path: str,
        *,
        direct_edge: bool = False,
        transfer_ticket: TransferTicketResult | None = None,
        chunk_size: int = 65536,
        timeout: float | None = None,
    ) -> Iterator[bytes]:
        agen = self._sandbox.download_tar_stream(
            path=path,
            direct_edge=direct_edge,
            transfer_ticket=transfer_ticket,
            chunk_size=chunk_size,
            timeout=timeout,
        )
        try:
            while True:
                try:
                    chunk = self._sync_client._run(agen.__anext__())
                except StopAsyncIteration:
                    break
                yield chunk
        finally:
            if not self._sync_client._closed:
                with contextlib.suppress(Exception):
                    self._sync_client._run(agen.aclose())  # type: ignore[attr-defined]

    def read_file_info(
        self,
        path: str,
        offset: int | None = None,
        max_bytes: int | None = None,
    ) -> FileReadResult:
        return self._sync_client._run(
            self._sandbox.read_file_info(path=path, offset=offset, max_bytes=max_bytes)
        )

    def read_file(
        self,
        path: str,
        offset: int | None = None,
        max_bytes: int | None = None,
        chunk_size: int = DEFAULT_FILE_READ_CHUNK_BYTES,
    ) -> bytes:
        return self._sync_client._run(
            self._sandbox.read_file(
                path=path,
                offset=offset,
                max_bytes=max_bytes,
                chunk_size=chunk_size,
            )
        )

    def upload_file_path(
        self,
        local_path: str | Path,
        remote_path: str,
        *,
        mode: int | None = None,
        create_dirs: bool = True,
        chunk_size: int = DEFAULT_FILE_WRITE_CHUNK_BYTES,
    ) -> FileWriteResult:
        return self._sync_client._run(
            self._sandbox.upload_file_path(
                local_path=local_path,
                remote_path=remote_path,
                mode=mode,
                create_dirs=create_dirs,
                chunk_size=chunk_size,
            )
        )

    def download_file_path(
        self,
        remote_path: str,
        local_path: str | Path,
        *,
        chunk_size: int = DEFAULT_FILE_READ_CHUNK_BYTES,
    ) -> int:
        return self._sync_client._run(
            self._sandbox.download_file_path(
                remote_path=remote_path,
                local_path=local_path,
                chunk_size=chunk_size,
            )
        )

    def read_text(
        self,
        path: str,
        encoding: str = "utf-8",
        errors: str = "strict",
    ) -> str:
        return self._sync_client._run(
            self._sandbox.read_text(path=path, encoding=encoding, errors=errors)
        )

    def list_dir(self, path: str) -> FileListResult:
        return self._sync_client._run(self._sandbox.list_dir(path=path))

    def stat_file(self, path: str) -> FileStatResult:
        return self._sync_client._run(self._sandbox.stat_file(path=path))

    def delete_file(self, path: str, recursive: bool = False) -> FileDeleteResult:
        return self._sync_client._run(
            self._sandbox.delete_file(path=path, recursive=recursive)
        )

    def list_modified_files(
        self,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> list[ModifiedFileEntry]:
        return self._sync_client._run(self._sandbox.list_modified_files(timeout=timeout))

    def http_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body: bytes | str | None = None,
        timeout: float = DEFAULT_HTTP_PROXY_TIMEOUT_SECS,
    ) -> HttpProxyResult:
        return self._sync_client._run(
            self._sandbox.http_request(
                method=method,
                url=url,
                headers=headers,
                body=body,
                timeout=timeout,
            )
        )

    def close_session(self, session_id: str) -> CloseSessionResult:
        return self._sync_client._run(self._sandbox.close_session(session_id=session_id))

    def update_network_rules(
        self,
        network_rules: dict[str, bool],
        custom_allowlist: list[str] | None = None,
        *,
        custom_network_allowlist: list[str] | None = None,
    ) -> UpdateNetworkRulesResult:
        return self._sync_client._run(
            self._sandbox.update_network_rules(
                network_rules=network_rules,
                custom_allowlist=custom_allowlist,
                custom_network_allowlist=custom_network_allowlist,
            )
        )

    def pause(self) -> PauseResult:
        return self._sync_client._run(self._sandbox.pause())

    def resume(self) -> ResumeResult:
        return self._sync_client._run(self._sandbox.resume())

    def pack_diff(
        self,
        layer_id: str | None = None,
        layer_kind: LayerKind | str = LayerKind.WORKSPACE,
        scrub_paths: list[str] | None = None,
        scrub_builder_uid: int | None = None,
    ) -> PackDiffResult:
        return self._sync_client._run(
            self._sandbox.pack_diff(
                layer_id=layer_id,
                layer_kind=layer_kind,
                scrub_paths=scrub_paths,
                scrub_builder_uid=scrub_builder_uid,
            )
        )

    def create_snapshot(
        self,
        *,
        snapshot_id: str | None = None,
        snapshot_kind: SnapshotKind | str = SnapshotKind.FULL,
        keep_running: bool = True,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> CreateSnapshotResult:
        return self._sync_client._run(
            self._sandbox.create_snapshot(
                snapshot_id=snapshot_id,
                snapshot_kind=snapshot_kind,
                keep_running=keep_running,
                labels=labels,
                timeout=timeout,
            )
        )

    def fork(
        self,
        count: int = 1,
        *,
        restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
        ttl_secs: int | None = None,
        auto_pause_idle_secs: int | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> SyncSandboxGroup:
        return self._sync_client.fork_sandbox(
            self.id,
            count=count,
            restore_mode=restore_mode,
            ttl_secs=ttl_secs,
            auto_pause_idle_secs=auto_pause_idle_secs,
            labels=labels,
            timeout=timeout,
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
    ) -> SyncPtySession:
        pty_sess = self._sync_client._run(
            self._sandbox.connect_pty(
                cmd=cmd,
                cols=cols,
                rows=rows,
                cwd=cwd,
                pty=pty,
                user=user,
                env=env,
                timeout=timeout,
            )
        )
        return SyncPtySession(self._sync_client, pty_sess)

    def preview_url(
        self,
        port: int,
        domain: str | None = None,
        *,
        scheme: str | None = None,
    ) -> str:
        return self._sandbox.preview_url(port, domain=domain, scheme=scheme)

    def stop(self) -> StopSandboxResult:
        return self._sync_client._run(self._sandbox.stop())


SyncSandbox.__module__ = "stratabox.sync_client"
