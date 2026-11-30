"""Synchronous `SyncSandboxGroup` batch collection wrapping `SandboxGroup`."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING

from ._sync_sandbox import SyncSandbox
from .constants import DEFAULT_EXEC_TIMEOUT_SECS, DEFAULT_SESSION_ID
from .models import (
    ExecResult,
    FileWriteResult,
    ModifiedFileEntry,
    PauseResult,
    ResumeResult,
    SandboxInfo,
    StopSandboxResult,
    UpdateNetworkRulesResult,
)
from .sandbox import SandboxGroup

if TYPE_CHECKING:
    from .sync_client import SyncStrataBoxClient


class SyncSandboxGroup(list[SyncSandbox]):
    """Synchronous batch collection of `SyncSandbox` handles."""

    def __init__(
        self,
        sync_client: SyncStrataBoxClient,
        sandboxes: Iterable[SyncSandbox] = (),
        *,
        parent_id: str | None = None,
        snapshot_id: str | None = None,
        duration_ms: int = 0,
    ) -> None:
        super().__init__(sandboxes)
        self._sync_client: SyncStrataBoxClient = sync_client
        self.parent_id: str | None = parent_id
        self.snapshot_id: str | None = snapshot_id
        self.duration_ms: int = int(duration_ms)

    def __enter__(self) -> SyncSandboxGroup:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.stop_all()

    def _to_async_group(self) -> SandboxGroup:
        return SandboxGroup(sbx._sandbox for sbx in self)

    def stop_all(self, *, concurrency: int = 64) -> list[StopSandboxResult]:
        return self._sync_client._run(self._to_async_group().stop_all(concurrency=concurrency))

    def pause_all(self, *, concurrency: int = 64) -> list[PauseResult]:
        return self._sync_client._run(self._to_async_group().pause_all(concurrency=concurrency))

    def resume_all(self, *, concurrency: int = 64) -> list[ResumeResult]:
        return self._sync_client._run(self._to_async_group().resume_all(concurrency=concurrency))

    def run_shell_all(
        self,
        cmds: str | Sequence[str],
        *,
        session_id: str = DEFAULT_SESSION_ID,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        user: str | None = None,
        stdin: str | bytes | Sequence[str | bytes | None] | None = None,
        timeout: float | None = DEFAULT_EXEC_TIMEOUT_SECS,
        max_output_bytes: int | None = None,
        rollout_id: str | Sequence[str | None] | None = None,
        step_seq: int | Sequence[int | None] | None = None,
        idempotency_key: str | Sequence[str | None] | None = None,
        background: bool = False,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[ExecResult | BaseException]:
        return self._sync_client._run(
            self._to_async_group().run_shell_all(
                cmds,
                session_id=session_id,
                cwd=cwd,
                env=env,
                user=user,
                stdin=stdin,
                timeout=timeout,
                max_output_bytes=max_output_bytes,
                rollout_id=rollout_id,
                step_seq=step_seq,
                idempotency_key=idempotency_key,
                background=background,
                return_exceptions=return_exceptions,
                concurrency=concurrency,
            )
        )

    def write_file_all(
        self,
        path_or_paths: str | Sequence[str],
        content_or_contents: str | bytes | Sequence[str | bytes],
        *,
        mode: int | None = None,
        create_dirs: bool = True,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[FileWriteResult | BaseException]:
        return self._sync_client._run(
            self._to_async_group().write_file_all(
                path_or_paths,
                content_or_contents,
                mode=mode,
                create_dirs=create_dirs,
                timeout=timeout,
                return_exceptions=return_exceptions,
                concurrency=concurrency,
            )
        )

    def refresh_all(
        self,
        *,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[SandboxInfo | BaseException]:
        return self._sync_client._run(
            self._to_async_group().refresh_all(
                return_exceptions=return_exceptions,
                concurrency=concurrency,
            )
        )

    def update_network_rules_all(
        self,
        network_rules: Mapping[str, bool] | Sequence[Mapping[str, bool]],
        custom_allowlist: Sequence[str] | Sequence[Sequence[str]] | None = None,
        *,
        custom_network_allowlist: Sequence[str] | Sequence[Sequence[str]] | None = None,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[UpdateNetworkRulesResult | BaseException]:
        return self._sync_client._run(
            self._to_async_group().update_network_rules_all(
                network_rules,
                custom_allowlist,
                custom_network_allowlist=custom_network_allowlist,
                return_exceptions=return_exceptions,
                concurrency=concurrency,
            )
        )

    def list_modified_files_all(
        self,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[list[ModifiedFileEntry] | BaseException]:
        return self._sync_client._run(
            self._to_async_group().list_modified_files_all(
                timeout=timeout,
                return_exceptions=return_exceptions,
                concurrency=concurrency,
            )
        )


SyncSandboxGroup.__module__ = "stratabox.sync_client"
