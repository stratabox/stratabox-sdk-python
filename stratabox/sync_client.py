"""Synchronous `SyncStrataBoxClient` wrapper backed by a private daemon event loop.

Safe to use from both plain synchronous Python scripts and environments that already have
a running `asyncio` event loop (Jupyter Notebooks, TRL, OpenRLHF).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
from collections.abc import AsyncIterator, Awaitable, Iterable, Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, TypeVar

import httpx

from ._pty import SyncPtySession
from ._sync_group import SyncSandboxGroup
from ._sync_sandbox import SyncSandbox
from .client import StrataBoxClient, _AnyRunArgs, _AsyncResourceHandle
from .constants import (
    DEFAULT_CLIENT_TIMEOUT_SECS,
    DEFAULT_CREATE_TIMEOUT_SECS,
    DEFAULT_EXEC_TIMEOUT_SECS,
)
from .errors import TransportError
from .models import (
    BackendKind,
    BatchStopResult,
    CreateProjectResult,
    CreateSnapshotResult,
    DeleteLayerResult,
    DeleteSnapshotResult,
    FleetSnapshot,
    FnCallResult,
    GpuMode,
    IssueTokenResult,
    LayerInfo,
    LayerKind,
    Permission,
    PlacementSelectResult,
    Project,
    ProjectQuotas,
    QoSClass,
    RegisterEdgeResult,
    SandboxInfo,
    SandboxState,
    SnapshotInfo,
    SnapshotKind,
    SnapshotRestoreMode,
    StopSandboxResult,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxVmRunArgs,
)

_T = TypeVar("_T")


class SyncStrataBoxClient:
    """Synchronous StrataBox client backed by a private daemon `asyncio` event-loop thread."""

    def __init__(
        self,
        endpoint: str | None = None,
        token: str | None = None,
        timeout: float = DEFAULT_CLIENT_TIMEOUT_SECS,
        transport: httpx.AsyncBaseTransport | None = None,
        trust_env: bool = False,
        max_retries: int = 4,
        retry_base_delay: float = 0.05,
        retry_max_delay: float = 2.0,
        retry_statuses: tuple[int, ...] = (429, 503),
        max_connections: int = 1024,
        max_keepalive_connections: int = 256,
        preview_domain: str | None = None,
    ) -> None:
        self._async_client: StrataBoxClient = StrataBoxClient(
            endpoint=endpoint,
            token=token,
            timeout=timeout,
            transport=transport,
            trust_env=trust_env,
            max_retries=max_retries,
            retry_base_delay=retry_base_delay,
            retry_max_delay=retry_max_delay,
            retry_statuses=retry_statuses,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            preview_domain=preview_domain,
        )
        self._loop_ready: threading.Event = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed: bool = False
        self._lock: threading.Lock = threading.Lock()
        self._thread: threading.Thread = threading.Thread(
            target=self._run_loop,
            name="stratabox-sync-loop",
            daemon=True,
        )
        self._thread.start()
        self._loop_ready.wait()

    def _run_loop(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        self._loop_ready.set()
        try:
            loop.run_forever()
        finally:
            try:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                loop.run_until_complete(loop.shutdown_asyncgens())
            finally:
                loop.close()

    def _run(self, awaitable: Awaitable[_T]) -> _T:
        if self._closed or self._loop is None or not self._loop.is_running():
            if isinstance(awaitable, _AsyncResourceHandle):
                awaitable._coro.close()
            elif inspect.iscoroutine(awaitable):
                awaitable.close()
            raise TransportError("SyncStrataBoxClient is closed")

        if inspect.iscoroutine(awaitable):
            coro: Any = awaitable
        else:
            async def _adapt() -> _T:
                return await awaitable

            coro = _adapt()

        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result()

    @property
    def endpoint(self) -> str:
        return self._async_client.endpoint

    @property
    def token(self) -> str:
        return self._async_client.token

    @property
    def preview_domain(self) -> str | None:
        return self._async_client.preview_domain

    @property
    def is_open(self) -> bool:
        return not self._closed and self._async_client.is_open

    @property
    def last_retry_count(self) -> int:
        return self._async_client.last_retry_count

    def open(self) -> SyncStrataBoxClient:
        self._run(self._async_client.open())
        return self

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            loop = self._loop
            thread = self._thread

        if loop is not None and loop.is_running():
            with contextlib.suppress(Exception):
                fut = asyncio.run_coroutine_threadsafe(self._async_client.close(), loop)
                fut.result(timeout=10.0)
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(loop.stop)

        if thread.is_alive() and threading.current_thread() is not thread:
            thread.join(timeout=5.0)

    def __enter__(self) -> SyncStrataBoxClient:
        return self.open()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.close()

    def healthz(self) -> dict[str, Any]:
        return self._run(self._async_client.healthz())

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
    ) -> SyncSandbox:
        sbx = self._run(
            self._async_client.run_container(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )
        return SyncSandbox(self, sbx)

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
    ) -> SyncSandbox:
        sbx = self._run(
            self._async_client.run_microvm(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )
        return SyncSandbox(self, sbx)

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
    ) -> SyncSandbox:
        sbx = self._run(
            self._async_client.run_vm(
                args=args,
                timeout=timeout,
                init_dirs=init_dirs,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
            )
        )
        return SyncSandbox(self, sbx)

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
    ) -> SyncSandbox:
        sbx = self._run(
            self._async_client.run_sandbox(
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
        return SyncSandbox(self, sbx)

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
    ) -> SyncSandbox:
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

    def run_container_group(
        self,
        args: StrataBoxContainerRunArgs | Sequence[StrataBoxContainerRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> SyncSandboxGroup:
        group = self._run(
            self._async_client.run_container_group(
                args=args,
                count=count,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )
        return SyncSandboxGroup(self, (SyncSandbox(self, s) for s in group))

    def run_microvm_group(
        self,
        args: StrataBoxMicroVmRunArgs | Sequence[StrataBoxMicroVmRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> SyncSandboxGroup:
        group = self._run(
            self._async_client.run_microvm_group(
                args=args,
                count=count,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )
        return SyncSandboxGroup(self, (SyncSandbox(self, s) for s in group))

    def run_vm_group(
        self,
        args: StrataBoxVmRunArgs | Sequence[StrataBoxVmRunArgs] | None = None,
        count: int | None = None,
        *,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> SyncSandboxGroup:
        group = self._run(
            self._async_client.run_vm_group(
                args=args,
                count=count,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )
        return SyncSandboxGroup(self, (SyncSandbox(self, s) for s in group))

    def run_sandbox_group(
        self,
        args: _AnyRunArgs | Sequence[_AnyRunArgs] | None = None,
        count: int | None = None,
        *,
        backend: BackendKind | str | None = None,
        concurrency: int = 64,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        cleanup_on_error: bool = True,
    ) -> SyncSandboxGroup:
        group = self._run(
            self._async_client.run_sandbox_group(
                args=args,
                count=count,
                backend=backend,
                concurrency=concurrency,
                timeout=timeout,
                cleanup_on_error=cleanup_on_error,
            )
        )
        return SyncSandboxGroup(self, (SyncSandbox(self, s) for s in group))

    def run_fncall(
        self,
        args: StrataBoxFnCallArgs,
        timeout: float = DEFAULT_EXEC_TIMEOUT_SECS,
    ) -> FnCallResult:
        return self._run(self._async_client.run_fncall(args=args, timeout=timeout))

    def get_sandbox(self, sandbox_id: str) -> SyncSandbox:
        sbx = self._run(self._async_client.get_sandbox(sandbox_id=sandbox_id))
        return SyncSandbox(self, sbx)

    def stop_sandbox(self, sandbox_id: str) -> StopSandboxResult:
        return self._run(self._async_client.stop_sandbox(sandbox_id=sandbox_id))

    def list_sandboxes(
        self,
        *,
        project_id: str | None = None,
        state: SandboxState | str | None = None,
        backend: BackendKind | str | None = None,
        task_id: str | None = None,
        include_stopped: bool = False,
    ) -> list[SandboxInfo]:
        return self._run(
            self._async_client.list_sandboxes(
                project_id=project_id,
                state=state,
                backend=backend,
                task_id=task_id,
                include_stopped=include_stopped,
            )
        )

    def stop_project_sandboxes(self, project_id: str) -> BatchStopResult:
        return self._run(self._async_client.stop_project_sandboxes(project_id=project_id))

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
    ) -> SyncSandboxGroup:
        group = self._run(
            self._async_client.fork_sandbox(
                sandbox_id=sandbox_id,
                count=count,
                restore_mode=restore_mode,
                ttl_secs=ttl_secs,
                auto_pause_idle_secs=auto_pause_idle_secs,
                labels=labels,
                timeout=timeout,
            )
        )
        return SyncSandboxGroup(
            self,
            (SyncSandbox(self, s) for s in group),
            parent_id=group.parent_id,
            snapshot_id=group.snapshot_id,
            duration_ms=group.duration_ms,
        )

    def create_snapshot(
        self,
        sandbox_id: str,
        *,
        snapshot_id: str | None = None,
        snapshot_kind: SnapshotKind | str = SnapshotKind.FULL,
        keep_running: bool = True,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> CreateSnapshotResult:
        return self._run(
            self._async_client.create_snapshot(
                sandbox_id,
                snapshot_id=snapshot_id,
                snapshot_kind=snapshot_kind,
                keep_running=keep_running,
                labels=labels,
                timeout=timeout,
            )
        )

    def list_snapshots(self) -> list[SnapshotInfo]:
        return self._run(self._async_client.list_snapshots())

    def get_snapshot(self, snapshot_id: str) -> SnapshotInfo:
        return self._run(self._async_client.get_snapshot(snapshot_id=snapshot_id))

    def delete_snapshot(self, snapshot_id: str) -> DeleteSnapshotResult:
        return self._run(self._async_client.delete_snapshot(snapshot_id=snapshot_id))

    def clone_snapshot(
        self,
        snapshot_id: str,
        *,
        restore_mode: SnapshotRestoreMode | str = SnapshotRestoreMode.AUTO,
        project_id: str | None = None,
        task_id: str | None = None,
        ttl_running_stop: int | None = None,
        ttl_max_lifetime: int | None = None,
        network_rules: Mapping[str, bool] | None = None,
        custom_network_allowlist: Sequence[str] | None = None,
        qos_class: QoSClass | str | None = None,
        idle_auto_pause_ms: int | None = None,
        knowledge_cutoff: str | None = None,
        blocked_repos: Sequence[str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> SyncSandbox:
        sbx = self._run(
            self._async_client.clone_snapshot(
                snapshot_id=snapshot_id,
                restore_mode=restore_mode,
                project_id=project_id,
                task_id=task_id,
                ttl_running_stop=ttl_running_stop,
                ttl_max_lifetime=ttl_max_lifetime,
                network_rules=network_rules,
                custom_network_allowlist=custom_network_allowlist,
                qos_class=qos_class,
                idle_auto_pause_ms=idle_auto_pause_ms,
                knowledge_cutoff=knowledge_cutoff,
                blocked_repos=blocked_repos,
                timeout=timeout,
            )
        )
        return SyncSandbox(self, sbx)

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
    ) -> SyncPtySession:
        pty_sess = self._run(
            self._async_client.connect_pty(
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
        return SyncPtySession(self, pty_sess)

    def preview_url(
        self,
        sandbox_id: str,
        port: int,
        domain: str | None = None,
        *,
        scheme: str | None = None,
    ) -> str:
        return self._async_client.preview_url(
            sandbox_id=sandbox_id,
            port=port,
            domain=domain,
            scheme=scheme,
        )

    def list_layers(
        self,
        *,
        kind: LayerKind | str | None = None,
        prefix: str | None = None,
    ) -> list[LayerInfo]:
        return self._run(self._async_client.list_layers(kind=kind, prefix=prefix))

    def get_layer(self, layer_id: str) -> LayerInfo:
        return self._run(self._async_client.get_layer(layer_id=layer_id))

    def layer_exists(self, layer_id: str) -> bool:
        return self._run(self._async_client.layer_exists(layer_id=layer_id))

    def delete_layer(self, layer_id: str) -> DeleteLayerResult:
        return self._run(self._async_client.delete_layer(layer_id=layer_id))

    def upload_layer(
        self,
        layer_id: str,
        source: str | Path | bytes,
        *,
        kind: LayerKind | str = LayerKind.WORKSPACE,
        overwrite: bool = True,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> LayerInfo:
        return self._run(
            self._async_client.upload_layer(
                layer_id=layer_id,
                source=source,
                kind=kind,
                overwrite=overwrite,
                timeout=timeout,
            )
        )

    def import_oci_layer(
        self,
        layer_id: str,
        source: str | Path,
        *,
        image_ref: str | None = None,
        multi_device: bool = False,
        overwrite: bool = True,
        pull_if_missing: bool = True,
        timeout: float = 600.0,
    ) -> LayerInfo:
        return self._run(
            self._async_client.import_oci_layer(
                layer_id=layer_id,
                source=source,
                image_ref=image_ref,
                multi_device=multi_device,
                overwrite=overwrite,
                pull_if_missing=pull_if_missing,
                timeout=timeout,
            )
        )

    def upload_layer_stream(
        self,
        layer_id: str,
        source_path: str | Path | None = None,
        *,
        source_stream: AsyncIterator[bytes] | Iterable[bytes] | None = None,
        kind: LayerKind | str = LayerKind.WORKSPACE,
        format: str = "rootfs_tar",
        overwrite: bool = True,
        timeout: float = 600.0,
    ) -> LayerInfo:
        return self._run(
            self._async_client.upload_layer_stream(
                layer_id=layer_id,
                source_path=source_path,
                source_stream=source_stream,
                kind=kind,
                format=format,
                overwrite=overwrite,
                timeout=timeout,
            )
        )

    def create_project(
        self,
        name: str,
        quotas: ProjectQuotas | Mapping[str, Any],
        parent_project_id: str | None = None,
        permissions: Iterable[str | Permission] | None = None,
        issue_initial_token: bool = False,
        project_id: str | None = None,
    ) -> CreateProjectResult:
        return self._run(
            self._async_client.create_project(
                name=name,
                quotas=quotas,
                parent_project_id=parent_project_id,
                permissions=permissions,
                issue_initial_token=issue_initial_token,
                project_id=project_id,
            )
        )

    def get_project(self, project_id: str) -> Project:
        return self._run(self._async_client.get_project(project_id=project_id))

    def update_project_quotas(
        self,
        project_id: str,
        quotas: ProjectQuotas | Mapping[str, Any],
    ) -> Project:
        return self._run(
            self._async_client.update_project_quotas(project_id=project_id, quotas=quotas)
        )

    def issue_token(
        self,
        project_id: str,
        principal: str = "sdk-client",
        permissions: Iterable[str | Permission] | None = None,
        ttl_secs: int | None = None,
    ) -> IssueTokenResult:
        return self._run(
            self._async_client.issue_token(
                project_id=project_id,
                principal=principal,
                permissions=permissions,
                ttl_secs=ttl_secs,
            )
        )

    def get_fleet_snapshot(self) -> FleetSnapshot:
        return self._run(self._async_client.get_fleet_snapshot())

    def register_edge(
        self,
        edge_id: str,
        endpoint: str,
        is_cloud: bool = False,
    ) -> RegisterEdgeResult:
        return self._run(
            self._async_client.register_edge(
                edge_id=edge_id,
                endpoint=endpoint,
                is_cloud=is_cloud,
            )
        )

    def select_placement(
        self,
        backend: str | BackendKind = BackendKind.CONTAINER,
        hardware_tags: list[str] | None = None,
        required_layers: list[str] | None = None,
        memory_limit_mb: int = 0,
        cpu_cores_limit: int | float = 1,
        exclude_edges: list[str] | None = None,
        *,
        gpu_mode: str | GpuMode = GpuMode.NONE,
        gpu_count: int | None = None,
        required_snapshot_id: str | None = None,
    ) -> PlacementSelectResult:
        return self._run(
            self._async_client.select_placement(
                backend=backend,
                hardware_tags=hardware_tags,
                required_layers=required_layers,
                memory_limit_mb=memory_limit_mb,
                cpu_cores_limit=cpu_cores_limit,
                exclude_edges=exclude_edges,
                gpu_mode=gpu_mode,
                gpu_count=gpu_count,
                required_snapshot_id=required_snapshot_id,
            )
        )


__all__ = [
    "SyncStrataBoxClient",
    "SyncSandbox",
    "SyncSandboxGroup",
    "SyncPtySession",
]
