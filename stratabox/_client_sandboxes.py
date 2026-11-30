"""Sandbox creation, group orchestration, fleet listing, and `FnCall` client mixin."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import (
    Awaitable,
    Callable,
    Mapping,
    Sequence,
)
from typing import TYPE_CHECKING, Any, TypeVar, cast
from urllib.parse import quote

import httpx

from ._pty import (
    PtySession,
    _AsyncResourceHandle,
    build_fork_payload,
    format_preview_url,
)
from .constants import (
    DEFAULT_CREATE_TIMEOUT_SECS,
    DEFAULT_EXEC_TIMEOUT_SECS,
    ROUTE_FNCALL_INVOKE,
    ROUTE_HEALTHZ,
    ROUTE_SANDBOXES,
    ROUTE_SANDBOX_BY_ID,
    ROUTE_SANDBOX_FORK,
)
from .errors import InvalidArgumentError
from ._models_common import (
    _validate_gpu_count,
    _validate_knowledge_cutoff,
)
from .models import (
    BackendKind,
    BatchStopResult,
    FnCallResult,
    ForkSandboxResult,
    GpuMode,
    RequestTelemetry,
    SandboxInfo,
    SandboxState,
    SnapshotRestoreMode,
    StopSandboxResult,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxSandboxRunArgs,
    StrataBoxVmRunArgs,
    normalize_blocked_repos,
    normalize_init_dirs,
    timeout_secs_to_ms,
)
from .sandbox import Sandbox, SandboxGroup

if TYPE_CHECKING:
    from .client import StrataBoxClient

_RunArgsT = TypeVar(
    "_RunArgsT",
    StrataBoxSandboxRunArgs,
    StrataBoxContainerRunArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxVmRunArgs,
)
_AnyRunArgs = (
    StrataBoxSandboxRunArgs | StrataBoxContainerRunArgs | StrataBoxMicroVmRunArgs | StrataBoxVmRunArgs
)
_ANY_RUN_ARGS_TYPES = (
    StrataBoxSandboxRunArgs,
    StrataBoxContainerRunArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxVmRunArgs,
)


def _apply_init_dirs(
    payload: dict[str, Any],
    init_dirs: Sequence[str] | None,
) -> dict[str, Any]:
    if init_dirs is None:
        return payload
    normalized = normalize_init_dirs(init_dirs)
    if normalized:
        payload["init_dirs"] = normalized
    else:
        payload.pop("init_dirs", None)
    return payload


def _apply_sandbox_overrides(
    payload: dict[str, Any],
    *,
    init_dirs: Sequence[str] | None = None,
    gpu_mode: GpuMode | str | None = None,
    gpu_count: int | None = None,
    knowledge_cutoff: str | None = None,
    blocked_repos: Sequence[str] | None = None,
) -> dict[str, Any]:
    _apply_init_dirs(payload, init_dirs)
    if gpu_mode is not None:
        payload["gpu_mode"] = GpuMode.normalize(gpu_mode).value
    if gpu_count is not None:
        payload["gpu_count"] = _validate_gpu_count(gpu_count)
    if knowledge_cutoff is not None:
        payload["knowledge_cutoff"] = _validate_knowledge_cutoff(knowledge_cutoff)
    if blocked_repos is not None:
        norm_blocked = normalize_blocked_repos(blocked_repos)
        if norm_blocked:
            payload["blocked_repos"] = norm_blocked
        else:
            payload.pop("blocked_repos", None)
    return payload


class _ClientSandboxesMixin:
    """Health, sandbox creation, group rollout, and stateless `FnCall` methods."""

    if TYPE_CHECKING:
        endpoint: str
        token: str
        preview_domain: str | None

        async def _ensure_http(self) -> httpx.AsyncClient: ...

        async def _request_json_with_meta(
            self,
            method: str,
            path: str,
            *,
            params: Mapping[str, Any] | None = None,
            json_body: Any | None = None,
            timeout: float | None = None,
            add_timeout_grace: bool = False,
            default_edge_id: str | None = None,
            max_retries: int | None = None,
            retry_on_transport_error: bool | None = None,
        ) -> tuple[Any, RequestTelemetry]: ...

        async def _request_json(
            self,
            method: str,
            path: str,
            *,
            params: Mapping[str, Any] | None = None,
            json_body: Any | None = None,
            timeout: float | None = None,
            add_timeout_grace: bool = False,
            default_edge_id: str | None = None,
            max_retries: int | None = None,
            retry_on_transport_error: bool | None = None,
        ) -> Any: ...

    async def healthz(self) -> dict[str, Any]:
        """Probe control-plane liveness (`GET /healthz`)."""
        res = await self._request_json("GET", ROUTE_HEALTHZ)
        return dict(res) if isinstance(res, Mapping) else {"status": "ok"}

    async def _run_container_impl(
        self,
        args: StrataBoxContainerRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> Sandbox:
        effective_args = args if args is not None else StrataBoxContainerRunArgs()
        payload = _apply_sandbox_overrides(
            effective_args.to_wire(timeout=timeout),
            init_dirs=init_dirs,
            gpu_mode=gpu_mode,
            gpu_count=gpu_count,
            knowledge_cutoff=knowledge_cutoff,
            blocked_repos=blocked_repos,
        )
        data, meta = await self._request_json_with_meta(
            "POST",
            ROUTE_SANDBOXES,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return Sandbox(cast("StrataBoxClient", self), SandboxInfo.from_wire(data, telemetry=meta))

    def run_container(
        self,
        args: StrataBoxContainerRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> _AsyncResourceHandle[Sandbox]:
        """Create and start a stateful Container sandbox (`POST /v1/sandboxes`)."""
        return _AsyncResourceHandle(
            self._run_container_impl(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )

    async def _run_microvm_impl(
        self,
        args: StrataBoxMicroVmRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> Sandbox:
        effective_args = args if args is not None else StrataBoxMicroVmRunArgs()
        payload = _apply_sandbox_overrides(
            effective_args.to_wire(timeout=timeout),
            init_dirs=init_dirs,
            gpu_mode=gpu_mode,
            gpu_count=gpu_count,
            knowledge_cutoff=knowledge_cutoff,
            blocked_repos=blocked_repos,
        )
        data, meta = await self._request_json_with_meta(
            "POST",
            ROUTE_SANDBOXES,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return Sandbox(cast("StrataBoxClient", self), SandboxInfo.from_wire(data, telemetry=meta))

    def run_microvm(
        self,
        args: StrataBoxMicroVmRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> _AsyncResourceHandle[Sandbox]:
        """Create and start a stateful MicroVM sandbox (`POST /v1/sandboxes`)."""
        return _AsyncResourceHandle(
            self._run_microvm_impl(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )

    async def _run_vm_impl(
        self,
        args: StrataBoxVmRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> Sandbox:
        effective_args = args if args is not None else StrataBoxVmRunArgs()
        payload = _apply_sandbox_overrides(
            effective_args.to_wire(timeout=timeout),
            init_dirs=init_dirs,
            gpu_mode=gpu_mode,
            gpu_count=gpu_count,
            knowledge_cutoff=knowledge_cutoff,
            blocked_repos=blocked_repos,
        )
        data, meta = await self._request_json_with_meta(
            "POST",
            ROUTE_SANDBOXES,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return Sandbox(cast("StrataBoxClient", self), SandboxInfo.from_wire(data, telemetry=meta))

    def run_vm(
        self,
        args: StrataBoxVmRunArgs | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        *,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> _AsyncResourceHandle[Sandbox]:
        """Create and start a stateful FullVM sandbox (`POST /v1/sandboxes`)."""
        return _AsyncResourceHandle(
            self._run_vm_impl(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )

    def _build_unified_sandbox_wire(
        self,
        args: _AnyRunArgs | None,
        *,
        backend: BackendKind | str | None,
        timeout: float,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        if args is None:
            effective = StrataBoxSandboxRunArgs(
                backend=backend if backend is not None else BackendKind.CONTAINER
            )
            return _apply_sandbox_overrides(
                effective.to_wire(timeout=timeout),
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        if isinstance(args, StrataBoxSandboxRunArgs):
            return _apply_sandbox_overrides(
                args.to_wire(timeout=timeout, backend=backend),
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        if isinstance(args, _ANY_RUN_ARGS_TYPES):
            payload = args.to_wire(timeout=timeout)
            if backend is not None:
                try:
                    payload["backend"] = BackendKind.from_code(backend).value
                except ValueError as exc:
                    raise InvalidArgumentError(str(exc)) from exc
            return _apply_sandbox_overrides(
                payload,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        raise InvalidArgumentError(
            "args must be StrataBoxSandboxRunArgs, StrataBoxContainerRunArgs, StrataBoxMicroVmRunArgs, "
            f"StrataBoxVmRunArgs, or None; got {type(args).__name__}"
        )

    async def _run_sandbox_impl(
        self,
        args: _AnyRunArgs | None = None,
        *,
        backend: BackendKind | str | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> Sandbox:
        payload = self._build_unified_sandbox_wire(
            args,
            backend=backend,
            timeout=timeout,
            init_dirs=init_dirs,
            gpu_mode=gpu_mode,
            gpu_count=gpu_count,
            knowledge_cutoff=knowledge_cutoff,
            blocked_repos=blocked_repos,
        )
        data, meta = await self._request_json_with_meta(
            "POST",
            ROUTE_SANDBOXES,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return Sandbox(cast("StrataBoxClient", self), SandboxInfo.from_wire(data, telemetry=meta))

    def run_sandbox(
        self,
        args: _AnyRunArgs | None = None,
        *,
        backend: BackendKind | str | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> _AsyncResourceHandle[Sandbox]:
        """Create and start a sandbox on any backend (`container`, `microvm`, `fullvm`)."""
        return _AsyncResourceHandle(
            self._run_sandbox_impl(
                args=args,
                backend=backend,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )

    def create_sandbox(
        self,
        args: _AnyRunArgs | None = None,
        *,
        backend: BackendKind | str | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        init_dirs: Sequence[str] | None = None,
        gpu_mode: GpuMode | str | None = None,
        gpu_count: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
    ) -> _AsyncResourceHandle[Sandbox]:
        """Alias for `run_sandbox` (`POST /v1/sandboxes`)."""
        return self.run_sandbox(
            args=args,
            backend=backend,
            timeout=timeout,
            init_dirs=init_dirs,
            gpu_mode=gpu_mode,
            gpu_count=gpu_count,
            knowledge_cutoff=knowledge_cutoff,
            blocked_repos=blocked_repos,
        )

    async def _run_sandbox_group(
        self,
        args: _RunArgsT | Sequence[_RunArgsT] | None,
        count: int | None,
        *,
        args_cls: type[_RunArgsT] | tuple[type[Any], ...],
        default_cls: type[Any] | None = None,
        create_fn: Callable[[Any, float], Awaitable[Sandbox]],
        validate_fn: Callable[[Any, float], Any] | None = None,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> SandboxGroup:
        if count is not None and (isinstance(count, bool) or not isinstance(count, int) or count < 0):
            raise InvalidArgumentError(f"count must be a non-negative integer, got {count!r}")
        timeout_secs_to_ms(timeout)

        expected_label = (
            args_cls.__name__
            if isinstance(args_cls, type)
            else " | ".join(c.__name__ for c in args_cls)
        )
        factory_cls = default_cls if default_cls is not None else (
            args_cls if isinstance(args_cls, type) else args_cls[0]
        )

        resolved_args: list[Any]
        if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
            seq_items = list(args)
            if count is not None and count != len(seq_items):
                raise InvalidArgumentError(
                    f"count ({count}) must match len(args) ({len(seq_items)}) when args is a sequence"
                )
            for idx, item in enumerate(seq_items):
                if not isinstance(item, args_cls):
                    raise InvalidArgumentError(
                        f"args[{idx}] must be {expected_label}, got {type(item).__name__}"
                    )
                if validate_fn is not None:
                    validate_fn(item, timeout)
                else:
                    item.to_wire(timeout=timeout)
            resolved_args = seq_items
        elif args is None or isinstance(args, args_cls):
            if count is None:
                raise InvalidArgumentError(
                    f"count is required when args is {expected_label} or None"
                )
            template = args if args is not None else factory_cls()
            if validate_fn is not None:
                validate_fn(template, timeout)
            else:
                template.to_wire(timeout=timeout)
            resolved_args = [template for _ in range(count)]
        else:
            raise InvalidArgumentError(
                f"args must be {expected_label}, Sequence[{expected_label}], or None; "
                f"got {type(args).__name__}"
            )

        total = len(resolved_args)
        if total == 0:
            return SandboxGroup()

        await self._ensure_http()
        effective_concurrency = max(1, int(concurrency))
        sem = asyncio.Semaphore(effective_concurrency)
        created: list[Sandbox | None] = [None] * total

        async def _create_one(idx: int, item_args: Any) -> Sandbox:
            async with sem:
                sbx = await create_fn(item_args, timeout)
                created[idx] = sbx
                return sbx

        tasks = [
            asyncio.create_task(_create_one(idx, item_args))
            for idx, item_args in enumerate(resolved_args)
        ]
        first_exc: BaseException | None = None
        try:
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                if t.cancelled():
                    if first_exc is None:
                        first_exc = asyncio.CancelledError()
                else:
                    exc = t.exception()
                    if exc is not None:
                        first_exc = exc
                        break

            if first_exc is not None:
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                if cleanup_on_error:
                    survivors = [sbx for sbx in created if sbx is not None]
                    if survivors:
                        with contextlib.suppress(Exception):
                            await SandboxGroup(survivors).stop_all(concurrency=effective_concurrency)
                raise first_exc
        except asyncio.CancelledError:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if cleanup_on_error:
                survivors = [sbx for sbx in created if sbx is not None]
                if survivors:
                    with contextlib.suppress(Exception):
                        await SandboxGroup(survivors).stop_all(concurrency=effective_concurrency)
            raise

        return SandboxGroup(t.result() for t in tasks)

    def run_container_group(
        self,
        args: StrataBoxContainerRunArgs | Sequence[StrataBoxContainerRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Create a homogeneous (`count=G`) or heterogeneous (`[args_0, ...]`) group of Containers."""
        return _AsyncResourceHandle(
            self._run_sandbox_group(
                args,
                count,
                args_cls=StrataBoxContainerRunArgs,
                create_fn=self._run_container_impl,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )

    def run_microvm_group(
        self,
        args: StrataBoxMicroVmRunArgs | Sequence[StrataBoxMicroVmRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Create a homogeneous (`count=G`) or heterogeneous (`[args_0, ...]`) group of MicroVMs."""
        return _AsyncResourceHandle(
            self._run_sandbox_group(
                args,
                count,
                args_cls=StrataBoxMicroVmRunArgs,
                create_fn=self._run_microvm_impl,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )

    def run_vm_group(
        self,
        args: StrataBoxVmRunArgs | Sequence[StrataBoxVmRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Create a homogeneous (`count=G`) or heterogeneous (`[args_0, ...]`) group of FullVMs."""
        return _AsyncResourceHandle(
            self._run_sandbox_group(
                args,
                count,
                args_cls=StrataBoxVmRunArgs,
                create_fn=self._run_vm_impl,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )

    def run_sandbox_group(
        self,
        args: _AnyRunArgs | Sequence[_AnyRunArgs] | None = None,
        count: int | None = None,
        *,
        backend: BackendKind | str | None = None,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Create a homogeneous or heterogeneous group of sandboxes across any backend."""
        return _AsyncResourceHandle(
            self._run_sandbox_group(
                args,
                count,
                args_cls=_ANY_RUN_ARGS_TYPES,
                default_cls=StrataBoxSandboxRunArgs,
                create_fn=lambda item, t: self._run_sandbox_impl(
                    item, backend=backend, timeout=t
                ),
                validate_fn=lambda item, t: self._build_unified_sandbox_wire(
                    item, backend=backend, timeout=t
                ),
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )

    async def run_fncall(
        self,
        args: StrataBoxFnCallArgs,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> FnCallResult:
        """Execute a stateless invocation on the warm `FnCall` pool (`POST /v1/fncall/invoke`)."""
        payload = args.to_wire(timeout=timeout)
        data, meta = await self._request_json_with_meta(
            "POST",
            ROUTE_FNCALL_INVOKE,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return FnCallResult.from_wire(data, telemetry=meta)

    async def get_sandbox(self, sandbox_id: str) -> Sandbox:
        """Fetch an existing sandbox by ID (`GET /v1/sandboxes/{id}`) and return a `Sandbox` handle."""
        path = ROUTE_SANDBOX_BY_ID.format(id=quote(sandbox_id, safe=""))
        data, meta = await self._request_json_with_meta("GET", path)
        return Sandbox(cast("StrataBoxClient", self), SandboxInfo.from_wire(data, telemetry=meta))

    async def stop_sandbox(self, sandbox_id: str) -> StopSandboxResult:
        """Stop a sandbox directly by ID (`DELETE /v1/sandboxes/{id}`)."""
        path = ROUTE_SANDBOX_BY_ID.format(id=quote(sandbox_id, safe=""))
        data = await self._request_json("DELETE", path)
        return StopSandboxResult.from_wire(data)

    async def list_sandboxes(
        self,
        *,
        project_id: str | None = None,
        state: SandboxState | str | None = None,
        backend: BackendKind | str | None = None,
        task_id: str | None = None,
        include_stopped: bool = False,
    ) -> list[SandboxInfo]:
        """List sandboxes across the fleet (`GET /v1/sandboxes`)."""
        params: dict[str, str] = {}
        if project_id is not None:
            params["project_id"] = project_id
        if state is not None:
            try:
                params["state"] = SandboxState.normalize(state).value
            except ValueError as exc:
                raise InvalidArgumentError(f"unknown sandbox state {state!r}") from exc
        if backend is not None:
            try:
                params["backend"] = BackendKind.from_code(backend).value
            except ValueError as exc:
                raise InvalidArgumentError(str(exc)) from exc
        if task_id is not None:
            params["task_id"] = task_id
        if include_stopped:
            params["include_stopped"] = "true"

        data = await self._request_json("GET", ROUTE_SANDBOXES, params=params)
        return [SandboxInfo.from_wire(item) for item in (data.get("sandboxes") or [])]

    async def stop_project_sandboxes(self, project_id: str) -> BatchStopResult:
        """Stop all active sandboxes belonging to `project_id` (`DELETE /v1/sandboxes?project_id=...`)."""
        if not project_id or not project_id.strip():
            raise InvalidArgumentError("project_id must not be empty")
        data = await self._request_json(
            "DELETE",
            ROUTE_SANDBOXES,
            params={"project_id": project_id},
        )
        return BatchStopResult.from_wire(data)

    async def _fork_sandbox_impl(
        self,
        sandbox_id: str,
        count: int = 1,
        *,
        restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
        ttl_secs: int | None = None,
        auto_pause_idle_secs: int | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        default_edge_id: str | None = None,
        on_active: Callable[[], None] | None = None,
    ) -> SandboxGroup:
        if not isinstance(sandbox_id, str) or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty")
        timeout_secs_to_ms(timeout)
        payload = build_fork_payload(
            count=count,
            restore_mode=restore_mode,
            ttl_secs=ttl_secs,
            auto_pause_idle_secs=auto_pause_idle_secs,
            labels=labels,
        )
        path = ROUTE_SANDBOX_FORK.format(id=quote(sandbox_id.strip(), safe=""))
        data, meta = await self._request_json_with_meta(
            "POST",
            path,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=default_edge_id,
        )
        if on_active is not None:
            on_active()
        res = ForkSandboxResult.from_wire(data, telemetry=meta)
        client_ref = cast("StrataBoxClient", self)
        return SandboxGroup(
            (Sandbox(client_ref, info) for info in res.sandboxes),
            parent_id=res.parent_id or sandbox_id.strip(),
            snapshot_id=res.snapshot_id,
            duration_ms=res.duration_ms,
        )

    def fork_sandbox(
        self,
        sandbox_id: str,
        count: int = 1,
        *,
        restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
        ttl_secs: int | None = None,
        auto_pause_idle_secs: int | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> _AsyncResourceHandle[SandboxGroup]:
        """Fork `count` parallel clone sandboxes from `sandbox_id` (`POST /v1/sandboxes/{id}/fork`)."""
        return _AsyncResourceHandle(
            self._fork_sandbox_impl(
                sandbox_id,
                count=count,
                restore_mode=restore_mode,
                ttl_secs=ttl_secs,
                auto_pause_idle_secs=auto_pause_idle_secs,
                labels=labels,
                timeout=timeout,
            )
        )

    def connect_pty(
        self,
        sandbox_id: str,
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
        """Open an interactive WebSocket PTY session (`GET /v1/sandboxes/{id}/pty`)."""
        return _AsyncResourceHandle(
            PtySession._connect(
                endpoint=self.endpoint,
                token=self.token,
                sandbox_id=sandbox_id,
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

    def preview_url(
        self,
        sandbox_id: str,
        port: int,
        domain: str | None = None,
        *,
        scheme: str | None = None,
    ) -> str:
        """Build a stateless wildcard subdomain preview URL for `port` inside `sandbox_id`."""
        return format_preview_url(
            sandbox_id,
            port,
            endpoint=self.endpoint,
            configured_domain=self.preview_domain,
            domain=domain,
            scheme=scheme,
        )
