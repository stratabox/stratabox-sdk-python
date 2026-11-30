"""Bounded-concurrency batch operations across a `SandboxGroup`."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from types import TracebackType

from ._sandbox_core import Sandbox
from .constants import DEFAULT_EXEC_TIMEOUT_SECS, DEFAULT_SESSION_ID
from .errors import InvalidArgumentError, NotFoundError
from .models import (
    ExecResult,
    FileWriteResult,
    ModifiedFileEntry,
    PauseResult,
    ResumeResult,
    SandboxInfo,
    SandboxState,
    StopSandboxResult,
    UpdateNetworkRulesResult,
    timeout_secs_to_ms,
)


class _BatchArgumentError(InvalidArgumentError, ValueError):
    """Raised on invalid batch arguments (subclass of both `InvalidArgumentError` and `ValueError`)."""


def _resolve_optional_str_batch(
    name: str,
    value: str | Sequence[str | None] | None,
    count: int,
) -> list[str | None]:
    if value is None or isinstance(value, str):
        return [value] * count
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray, memoryview)):
        items = list(value)
        if len(items) != count:
            raise _BatchArgumentError(
                f"{name} length ({len(items)}) must match sandbox group size ({count})"
            )
        for idx, item in enumerate(items):
            if item is not None and not isinstance(item, str):
                raise _BatchArgumentError(
                    f"{name}[{idx}] must be str | None, got {type(item).__name__}"
                )
        return items
    raise _BatchArgumentError(
        f"{name} must be str, Sequence[str | None], or None, got {type(value).__name__}"
    )


def _resolve_optional_int_batch(
    name: str,
    value: int | Sequence[int | None] | None,
    count: int,
) -> list[int | None]:
    if value is None:
        return [None] * count
    if isinstance(value, int) and not isinstance(value, bool):
        return [value] * count
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray, memoryview)):
        items = list(value)
        if len(items) != count:
            raise _BatchArgumentError(
                f"{name} length ({len(items)}) must match sandbox group size ({count})"
            )
        resolved: list[int | None] = []
        for idx, item in enumerate(items):
            if item is None:
                resolved.append(None)
            elif isinstance(item, int) and not isinstance(item, bool):
                resolved.append(item)
            else:
                raise _BatchArgumentError(
                    f"{name}[{idx}] must be int | None, got {type(item).__name__}"
                )
        return resolved
    raise _BatchArgumentError(
        f"{name} must be int, Sequence[int | None], or None, got {type(value).__name__}"
    )


def _resolve_optional_stdin_batch(
    name: str,
    value: str | bytes | Sequence[str | bytes | None] | None,
    count: int,
) -> list[str | bytes | None]:
    if value is None or isinstance(value, str):
        return [value] * count
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return [raw] * count
    if isinstance(value, Sequence):
        items = list(value)
        if len(items) != count:
            raise _BatchArgumentError(
                f"{name} length ({len(items)}) must match sandbox group size ({count})"
            )
        resolved: list[str | bytes | None] = []
        for idx, item in enumerate(items):
            if item is None or isinstance(item, str):
                resolved.append(item)
            elif isinstance(item, (bytes, bytearray, memoryview)):
                resolved.append(bytes(item))
            else:
                raise _BatchArgumentError(
                    f"{name}[{idx}] must be str | bytes | None, got {type(item).__name__}"
                )
        return resolved
    raise _BatchArgumentError(
        f"{name} must be str, bytes, Sequence[str | bytes | None], or None, got {type(value).__name__}"
    )


def _resolve_allowlist_batch(
    raw_allow: Sequence[str] | Sequence[Sequence[str]] | None,
    count: int,
) -> list[list[str]]:
    if raw_allow is None:
        return [[] for _ in range(count)]
    if isinstance(raw_allow, (str, bytes, bytearray, memoryview)) or not isinstance(
        raw_allow, Sequence
    ):
        raise _BatchArgumentError(
            "custom_allowlist must be Sequence[str] or Sequence[Sequence[str]], "
            f"got {type(raw_allow).__name__}"
        )
    items = list(raw_allow)
    if not items:
        return [[] for _ in range(count)]
    if all(isinstance(item, str) for item in items):
        shared = [str(item) for item in items]
        return [list(shared) for _ in range(count)]
    if len(items) != count:
        raise _BatchArgumentError(
            f"custom_allowlist length ({len(items)}) must match sandbox group size ({count})"
        )
    resolved: list[list[str]] = []
    for idx, sub in enumerate(items):
        if isinstance(sub, (str, bytes, bytearray, memoryview)) or not isinstance(sub, Sequence):
            raise _BatchArgumentError(
                f"custom_allowlist[{idx}] must be Sequence[str], got {type(sub).__name__}"
            )
        entries: list[str] = []
        for j, entry in enumerate(sub):
            if not isinstance(entry, str):
                raise _BatchArgumentError(
                    f"custom_allowlist[{idx}][{j}] must be str, got {type(entry).__name__}"
                )
            entries.append(entry)
        resolved.append(entries)
    return resolved


class SandboxGroup(list[Sandbox]):
    """Batch collection of `Sandbox` handles with bounded-concurrency lifecycle helpers."""

    def __init__(
        self,
        sandboxes: Iterable[Sandbox] = (),
        *,
        parent_id: str | None = None,
        snapshot_id: str | None = None,
        duration_ms: int = 0,
    ) -> None:
        super().__init__(sandboxes)
        self.parent_id: str | None = parent_id
        self.snapshot_id: str | None = snapshot_id
        self.duration_ms: int = int(duration_ms)

    async def __aenter__(self) -> SandboxGroup:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.stop_all()

    async def stop_all(self, *, concurrency: int = 64) -> list[StopSandboxResult]:
        """Concurrently stop all non-stopped sandboxes in the group, ignoring `NotFoundError`."""
        if not self:
            return []
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _stop_one(sbx: Sandbox) -> StopSandboxResult:
            if sbx._stopped or sbx.state == SandboxState.STOPPED:
                sbx._stopped = True
                return StopSandboxResult(sandbox_id=sbx.id, state=SandboxState.STOPPED)
            async with sem:
                if sbx._stopped or sbx.state == SandboxState.STOPPED:
                    sbx._stopped = True
                    return StopSandboxResult(sandbox_id=sbx.id, state=SandboxState.STOPPED)
                try:
                    return await sbx.stop()
                except NotFoundError:
                    sbx._stopped = True
                    sbx._info.state = SandboxState.STOPPED
                    return StopSandboxResult(sandbox_id=sbx.id, state=SandboxState.STOPPED)

        outcomes = await asyncio.gather(
            *(_stop_one(sbx) for sbx in self),
            return_exceptions=True,
        )
        for item in outcomes:
            if isinstance(item, BaseException):
                raise item
        return [item for item in outcomes if not isinstance(item, BaseException)]

    async def pause_all(self, *, concurrency: int = 64) -> list[PauseResult]:
        """Concurrently pause all sandboxes in the group, preserving group order."""
        if not self:
            return []
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _pause_one(sbx: Sandbox) -> PauseResult:
            async with sem:
                return await sbx.pause()

        return list(await asyncio.gather(*(_pause_one(sbx) for sbx in self)))

    async def resume_all(self, *, concurrency: int = 64) -> list[ResumeResult]:
        """Concurrently resume all sandboxes in the group, preserving group order."""
        if not self:
            return []
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _resume_one(sbx: Sandbox) -> ResumeResult:
            async with sem:
                return await sbx.resume()

        return list(await asyncio.gather(*(_resume_one(sbx) for sbx in self)))

    async def run_shell_all(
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
        """Concurrently run a broadcast command (`str`) or per-sandbox commands (`Sequence[str]`).

        Metadata fields (`rollout_id`, `step_seq`, `idempotency_key`, `stdin`) accept either
        a scalar broadcast value or a per-sandbox `Sequence` matching `len(self)`.
        """
        n = len(self)
        if isinstance(cmds, str):
            resolved_cmds = [cmds] * n
        elif isinstance(cmds, Sequence) and not isinstance(cmds, (bytes, bytearray, memoryview)):
            resolved_cmds = list(cmds)
            if len(resolved_cmds) != n:
                raise _BatchArgumentError(
                    f"cmds length ({len(resolved_cmds)}) must match sandbox group size ({n})"
                )
            for idx, item in enumerate(resolved_cmds):
                if not isinstance(item, str):
                    raise _BatchArgumentError(
                        f"cmds[{idx}] must be str, got {type(item).__name__}"
                    )
        else:
            raise _BatchArgumentError(
                f"cmds must be str or Sequence[str], got {type(cmds).__name__}"
            )

        resolved_rollout_ids = _resolve_optional_str_batch("rollout_id", rollout_id, n)
        resolved_step_seqs = _resolve_optional_int_batch("step_seq", step_seq, n)
        resolved_idem_keys = _resolve_optional_str_batch("idempotency_key", idempotency_key, n)
        resolved_stdins = _resolve_optional_stdin_batch("stdin", stdin, n)

        if not self:
            return []

        sem = asyncio.Semaphore(max(1, int(concurrency)))
        env_dict = dict(env) if env is not None else None

        async def _run_one(
            sbx: Sandbox,
            cmd: str,
            r_id: str | None,
            s_seq: int | None,
            idem: str | None,
            in_data: str | bytes | None,
        ) -> ExecResult:
            async with sem:
                return await sbx.run_shell(
                    cmd,
                    session_id=session_id,
                    timeout=timeout,
                    cwd=cwd,
                    env=env_dict,
                    user=user,
                    stdin=in_data,
                    max_output_bytes=max_output_bytes,
                    rollout_id=r_id,
                    step_seq=s_seq,
                    idempotency_key=idem,
                    background=background,
                )

        outcomes = await asyncio.gather(
            *(
                _run_one(sbx, cmd, r_id, s_seq, idem, in_data)
                for sbx, cmd, r_id, s_seq, idem, in_data in zip(
                    self,
                    resolved_cmds,
                    resolved_rollout_ids,
                    resolved_step_seqs,
                    resolved_idem_keys,
                    resolved_stdins,
                    strict=True,
                )
            ),
            return_exceptions=return_exceptions,
        )
        return list(outcomes)

    async def write_file_all(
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
        """Concurrently write files across all sandboxes in the group.

        Supports broadcast `(str, str|bytes)`, shared path with per-sandbox contents
        `(str, Sequence[str|bytes])`, per-sandbox paths with shared content
        `(Sequence[str], str|bytes)`, or per-sandbox `(Sequence[str], Sequence[str|bytes])`.
        """
        timeout_secs_to_ms(timeout)

        if isinstance(path_or_paths, str):
            resolved_paths = [path_or_paths] * len(self)
        elif isinstance(path_or_paths, Sequence) and not isinstance(
            path_or_paths, (bytes, bytearray, memoryview)
        ):
            resolved_paths = list(path_or_paths)
            if len(resolved_paths) != len(self):
                raise _BatchArgumentError(
                    f"path_or_paths length ({len(resolved_paths)}) must match sandbox group size ({len(self)})"
                )
            for idx, item in enumerate(resolved_paths):
                if not isinstance(item, str):
                    raise _BatchArgumentError(
                        f"path_or_paths[{idx}] must be str, got {type(item).__name__}"
                    )
        else:
            raise _BatchArgumentError(
                f"path_or_paths must be str or Sequence[str], got {type(path_or_paths).__name__}"
            )

        if isinstance(content_or_contents, (str, bytes, bytearray, memoryview)):
            scalar_content: str | bytes = (
                content_or_contents
                if isinstance(content_or_contents, str)
                else bytes(content_or_contents)
            )
            resolved_contents: list[str | bytes] = [scalar_content] * len(self)
        elif isinstance(content_or_contents, Sequence):
            raw_contents = list(content_or_contents)
            if len(raw_contents) != len(self):
                raise _BatchArgumentError(
                    f"content_or_contents length ({len(raw_contents)}) must match sandbox group size ({len(self)})"
                )
            resolved_contents = []
            for idx, item in enumerate(raw_contents):
                if isinstance(item, str):
                    resolved_contents.append(item)
                elif isinstance(item, (bytes, bytearray, memoryview)):
                    resolved_contents.append(bytes(item))
                else:
                    raise _BatchArgumentError(
                        f"content_or_contents[{idx}] must be str or bytes, got {type(item).__name__}"
                    )
        else:
            raise _BatchArgumentError(
                "content_or_contents must be str, bytes, or Sequence[str | bytes], "
                f"got {type(content_or_contents).__name__}"
            )

        if not self:
            return []

        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _write_one(sbx: Sandbox, path: str, content: str | bytes) -> FileWriteResult:
            async with sem:
                return await sbx.write_file(
                    path,
                    content,
                    mode=mode,
                    create_dirs=create_dirs,
                    timeout=timeout,
                )

        outcomes = await asyncio.gather(
            *(
                _write_one(sbx, path, content)
                for sbx, path, content in zip(
                    self, resolved_paths, resolved_contents, strict=True
                )
            ),
            return_exceptions=return_exceptions,
        )
        return list(outcomes)

    async def refresh_all(
        self,
        *,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[SandboxInfo | BaseException]:
        """Concurrently refresh metadata for all sandboxes in the group, preserving group order."""
        if not self:
            return []
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _refresh_one(sbx: Sandbox) -> SandboxInfo:
            async with sem:
                return await sbx.refresh()

        outcomes = await asyncio.gather(
            *(_refresh_one(sbx) for sbx in self),
            return_exceptions=return_exceptions,
        )
        return list(outcomes)

    async def update_network_rules_all(
        self,
        network_rules: Mapping[str, bool] | Sequence[Mapping[str, bool]],
        custom_allowlist: Sequence[str] | Sequence[Sequence[str]] | None = None,
        *,
        custom_network_allowlist: Sequence[str] | Sequence[Sequence[str]] | None = None,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[UpdateNetworkRulesResult | BaseException]:
        """Concurrently hot-update network rules across all sandboxes in the group."""
        n = len(self)
        if isinstance(network_rules, Mapping):
            shared_rules = {str(k): bool(v) for k, v in network_rules.items()}
            resolved_rules: list[dict[str, bool]] = [dict(shared_rules) for _ in range(n)]
        elif isinstance(network_rules, Sequence) and not isinstance(
            network_rules, (str, bytes, bytearray, memoryview)
        ):
            raw_rules = list(network_rules)
            if len(raw_rules) != n:
                raise _BatchArgumentError(
                    f"network_rules length ({len(raw_rules)}) must match sandbox group size ({n})"
                )
            resolved_rules = []
            for idx, item in enumerate(raw_rules):
                if not isinstance(item, Mapping):
                    raise _BatchArgumentError(
                        f"network_rules[{idx}] must be Mapping[str, bool], got {type(item).__name__}"
                    )
                resolved_rules.append({str(k): bool(v) for k, v in item.items()})
        else:
            raise _BatchArgumentError(
                "network_rules must be Mapping[str, bool] or Sequence[Mapping[str, bool]], "
                f"got {type(network_rules).__name__}"
            )

        raw_allow = (
            custom_network_allowlist
            if custom_network_allowlist is not None
            else custom_allowlist
        )
        resolved_allowlists = _resolve_allowlist_batch(raw_allow, n)

        if not self:
            return []

        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _update_one(
            sbx: Sandbox,
            rules: dict[str, bool],
            allowlist: list[str],
        ) -> UpdateNetworkRulesResult:
            async with sem:
                return await sbx.update_network_rules(
                    rules,
                    custom_network_allowlist=allowlist,
                )

        outcomes = await asyncio.gather(
            *(
                _update_one(sbx, rules, allowlist)
                for sbx, rules, allowlist in zip(
                    self, resolved_rules, resolved_allowlists, strict=True
                )
            ),
            return_exceptions=return_exceptions,
        )
        return list(outcomes)

    async def list_modified_files_all(
        self,
        *,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
        return_exceptions: bool = True,
        concurrency: int = 64,
    ) -> list[list[ModifiedFileEntry] | BaseException]:
        """Concurrently list modified upperdir files across all sandboxes in the group."""
        timeout_secs_to_ms(timeout)
        if not self:
            return []
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _list_one(sbx: Sandbox) -> list[ModifiedFileEntry]:
            async with sem:
                return await sbx.list_modified_files(timeout=timeout)

        outcomes = await asyncio.gather(
            *(_list_one(sbx) for sbx in self),
            return_exceptions=return_exceptions,
        )
        return list(outcomes)


SandboxGroup.__module__ = "stratabox.sandbox"
