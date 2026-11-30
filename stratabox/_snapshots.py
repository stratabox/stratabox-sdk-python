"""VM snapshot template DTOs and async client/sandbox mixins."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote

from ._models_common import (
    BackendKind,
    QoSClass,
    SnapshotKind,
    SnapshotRestoreMode,
    _validate_idle_auto_pause_ms,
    _validate_knowledge_cutoff,
    normalize_blocked_repos,
    timeout_secs_to_ms,
)
from ._pty import _AsyncResourceHandle
from .constants import (
    DEFAULT_CREATE_TIMEOUT_SECS,
    ROUTE_SANDBOX_SNAPSHOTS,
    ROUTE_SNAPSHOTS,
    ROUTE_SNAPSHOT_BY_ID,
    ROUTE_SNAPSHOT_CLONE,
)
from .errors import InvalidArgumentError

if TYPE_CHECKING:
    from ._sandbox_core import Sandbox
    from .client import StrataBoxClient


def _fmt_snapshot_route(template: str, snapshot_id: str) -> str:
    clean = snapshot_id.strip() if isinstance(snapshot_id, str) else ""
    if not clean:
        raise InvalidArgumentError("snapshot_id must not be empty")
    return template.format(snapshot_id=quote(clean, safe=""))


@dataclass
class SnapshotInfo:
    """Stored VM/sandbox snapshot template metadata (`stratabox_proto::models::SnapshotInfo`)."""

    snapshot_id: str
    source_sandbox_id: str
    edge_id: str
    backend: BackendKind
    snapshot_kind: SnapshotKind = SnapshotKind.FULL
    project_id: str | None = None
    parent_snapshot_id: str | None = None
    mem_size_bytes: int = 0
    dirty_bytes: int = 0
    memory_limit_mb: int = 0
    cpu_cores_limit: int = 1
    created_at_ms: int = 0
    labels: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> SnapshotInfo:
        raw_proj = data.get("project_id")
        raw_parent = data.get("parent_snapshot_id")
        return cls(
            snapshot_id=str(data["snapshot_id"]),
            source_sandbox_id=str(data["source_sandbox_id"]),
            edge_id=str(data.get("edge_id", "")),
            backend=BackendKind.from_code(str(data["backend"])),
            snapshot_kind=SnapshotKind.normalize(str(data.get("snapshot_kind", "full"))),
            project_id=str(raw_proj) if raw_proj is not None else None,
            parent_snapshot_id=str(raw_parent) if raw_parent is not None else None,
            mem_size_bytes=int(data.get("mem_size_bytes", 0) or 0),
            dirty_bytes=int(data.get("dirty_bytes", 0) or 0),
            memory_limit_mb=int(data.get("memory_limit_mb", 0) or 0),
            cpu_cores_limit=int(data.get("cpu_cores_limit", 1) or 1),
            created_at_ms=int(data.get("created_at_ms", 0) or 0),
            labels={str(k): str(v) for k, v in (data.get("labels") or {}).items()},
        )


@dataclass
class CreateSnapshotResult:
    """Response from `POST /v1/sandboxes/{id}/snapshots` (`CreateSnapshotResponse`)."""

    snapshot: SnapshotInfo
    duration_ms: int = 0

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> CreateSnapshotResult:
        return cls(
            snapshot=SnapshotInfo.from_wire(data["snapshot"]),
            duration_ms=int(data.get("duration_ms", 0) or 0),
        )


@dataclass
class DeleteSnapshotResult:
    """Response from `DELETE /v1/snapshots/{snapshot_id}` (`DeleteSnapshotResponse`)."""

    snapshot_id: str
    deleted: bool

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> DeleteSnapshotResult:
        return cls(
            snapshot_id=str(data["snapshot_id"]),
            deleted=bool(data.get("deleted", False)),
        )


class _SandboxSnapshotsMixin:
    """Snapshot creation method mixed into `Sandbox`."""

    if TYPE_CHECKING:
        id: str
        _edge_id: str
        _client: StrataBoxClient

        def _note_active_data_op(self) -> None: ...

    async def create_snapshot(
        self,
        *,
        snapshot_id: str | None = None,
        snapshot_kind: SnapshotKind | str = SnapshotKind.FULL,
        keep_running: bool = True,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> CreateSnapshotResult:
        """Capture a reusable VM snapshot template (`POST /v1/sandboxes/{id}/snapshots`)."""
        res = await self._client.create_snapshot(
            self.id,
            snapshot_id=snapshot_id,
            snapshot_kind=snapshot_kind,
            keep_running=keep_running,
            labels=labels,
            timeout=timeout,
            _default_edge_id=self._edge_id,
        )
        self._note_active_data_op()
        return res


class _ClientSnapshotsMixin:
    """Cluster-wide VM snapshot CRUD and cloning methods mixed into `StrataBoxClient`."""

    if TYPE_CHECKING:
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
        ) -> tuple[Any, Any]: ...

    async def create_snapshot(
        self,
        sandbox_id: str,
        *,
        snapshot_id: str | None = None,
        snapshot_kind: SnapshotKind | str = SnapshotKind.FULL,
        keep_running: bool = True,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
        _default_edge_id: str | None = None,
    ) -> CreateSnapshotResult:
        """Capture a reusable snapshot template from `sandbox_id` (`POST /v1/sandboxes/{id}/snapshots`)."""
        clean_id = sandbox_id.strip() if isinstance(sandbox_id, str) else ""
        if not clean_id:
            raise InvalidArgumentError("sandbox_id must not be empty")
        timeout_secs_to_ms(timeout)
        payload: dict[str, Any] = {
            "snapshot_kind": SnapshotKind.normalize(snapshot_kind).value,
            "keep_running": bool(keep_running),
        }
        if snapshot_id is not None:
            clean_snap = snapshot_id.strip()
            if not clean_snap:
                raise InvalidArgumentError("snapshot_id must not be empty")
            payload["snapshot_id"] = clean_snap
        if labels:
            payload["labels"] = {str(k): str(v) for k, v in labels.items()}

        path = ROUTE_SANDBOX_SNAPSHOTS.format(id=quote(clean_id, safe=""))
        data = await self._request_json(
            "POST",
            path,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
            default_edge_id=_default_edge_id,
        )
        return CreateSnapshotResult.from_wire(data)

    async def list_snapshots(self) -> list[SnapshotInfo]:
        """List stored VM snapshot templates across healthy edges (`GET /v1/snapshots`)."""
        data = await self._request_json("GET", ROUTE_SNAPSHOTS)
        return [SnapshotInfo.from_wire(item) for item in (data.get("snapshots") or [])]

    async def get_snapshot(self, snapshot_id: str) -> SnapshotInfo:
        """Fetch metadata for a stored snapshot template (`GET /v1/snapshots/{snapshot_id}`)."""
        path = _fmt_snapshot_route(ROUTE_SNAPSHOT_BY_ID, snapshot_id)
        data = await self._request_json("GET", path)
        return SnapshotInfo.from_wire(data)

    async def delete_snapshot(self, snapshot_id: str) -> DeleteSnapshotResult:
        """Delete a stored snapshot template (`DELETE /v1/snapshots/{snapshot_id}`)."""
        path = _fmt_snapshot_route(ROUTE_SNAPSHOT_BY_ID, snapshot_id)
        data = await self._request_json("DELETE", path)
        return DeleteSnapshotResult.from_wire(data)

    async def _clone_snapshot_impl(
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
    ) -> Sandbox:
        from ._models_sandbox import SandboxInfo
        from ._sandbox_core import Sandbox

        path = _fmt_snapshot_route(ROUTE_SNAPSHOT_CLONE, snapshot_id)
        timeout_secs_to_ms(timeout)
        payload: dict[str, Any] = {
            "restore_mode": SnapshotRestoreMode.normalize(restore_mode).value,
        }
        if project_id is not None:
            payload["project_id"] = str(project_id)
        if task_id is not None:
            payload["task_id"] = str(task_id)
        if ttl_running_stop is not None:
            payload["ttl_running_stop"] = int(ttl_running_stop)
        if ttl_max_lifetime is not None:
            payload["ttl_max_lifetime"] = int(ttl_max_lifetime)
        if network_rules:
            payload["network_rules"] = {str(k): bool(v) for k, v in network_rules.items()}
        if custom_network_allowlist:
            payload["custom_network_allowlist"] = [str(x) for x in custom_network_allowlist]
        if qos_class is not None:
            payload["qos_class"] = QoSClass.normalize(qos_class).value
        if idle_auto_pause_ms is not None:
            payload["idle_auto_pause_ms"] = _validate_idle_auto_pause_ms(idle_auto_pause_ms)
        if knowledge_cutoff is not None:
            payload["knowledge_cutoff"] = _validate_knowledge_cutoff(knowledge_cutoff)
        norm_blocked = normalize_blocked_repos(blocked_repos)
        if norm_blocked:
            payload["blocked_repos"] = norm_blocked

        data, meta = await self._request_json_with_meta(
            "POST",
            path,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        info = SandboxInfo.from_wire(data, telemetry=meta)
        return Sandbox(cast("StrataBoxClient", self), info)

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
    ) -> _AsyncResourceHandle[Sandbox]:
        """Clone a new live sandbox from `snapshot_id` (`POST /v1/snapshots/{snapshot_id}/clone`)."""
        return _AsyncResourceHandle(
            self._clone_snapshot_impl(
                snapshot_id,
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
