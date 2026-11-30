"""Hierarchical IAM project, token, fleet watcher, and placement models."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .constants import DEFAULT_CPU_CORES_LIMIT
from .errors import InvalidArgumentError
from ._models_common import BackendKind, Permission


@dataclass(kw_only=True)
class ProjectQuotas:
    """Hierarchical IAM project resource quotas (`stratabox_proto::iam::ProjectQuotas`).

    Keyword-only construction prevents callers from accidentally swapping
    `max_cpu_cores`, `max_memory_mb`, and `max_sandboxes_total` positionally.
    """

    max_cpu_cores: int = 0
    max_memory_mb: int = 0
    max_sandboxes_total: int = 0
    max_sandboxes_per_backend: dict[BackendKind | str, int] = field(default_factory=dict)

    @classmethod
    def unlimited(cls) -> ProjectQuotas:
        """Return an effectively unlimited quota envelope matching `stratabox_proto::iam::ProjectQuotas::unlimited()`."""
        u32_half = (1 << 31) - 1
        u64_half = (1 << 63) - 1
        return cls(
            max_cpu_cores=u32_half,
            max_memory_mb=u64_half,
            max_sandboxes_total=u32_half,
            max_sandboxes_per_backend={backend: u32_half for backend in BackendKind},
        )

    def to_wire(self) -> dict[str, Any]:
        per_backend: dict[str, int] = {}
        for k, v in self.max_sandboxes_per_backend.items():
            try:
                key_str = BackendKind.from_code(str(k)).value
            except ValueError as exc:
                raise InvalidArgumentError(f"unknown backend in quota map: {k!r}") from exc
            per_backend[key_str] = int(v)
        return {
            "max_cpu_cores": int(self.max_cpu_cores),
            "max_memory_mb": int(self.max_memory_mb),
            "max_sandboxes_total": int(self.max_sandboxes_total),
            "max_sandboxes_per_backend": per_backend,
        }

    @classmethod
    def coerce_wire(cls, value: ProjectQuotas | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(value, cls):
            return value.to_wire()
        if isinstance(value, Mapping):
            return cls(
                max_cpu_cores=int(value.get("max_cpu_cores", 0)),
                max_memory_mb=int(value.get("max_memory_mb", 0)),
                max_sandboxes_total=int(value.get("max_sandboxes_total", 0)),
                max_sandboxes_per_backend=dict(value.get("max_sandboxes_per_backend") or {}),
            ).to_wire()
        raise InvalidArgumentError(f"expected ProjectQuotas or dict, got {type(value).__name__}")

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> ProjectQuotas:
        per_backend: dict[BackendKind | str, int] = {}
        for k, v in (data.get("max_sandboxes_per_backend") or {}).items():
            per_backend[BackendKind.from_code(str(k))] = int(v)
        return cls(
            max_cpu_cores=int(data.get("max_cpu_cores", 0)),
            max_memory_mb=int(data.get("max_memory_mb", 0)),
            max_sandboxes_total=int(data.get("max_sandboxes_total", 0)),
            max_sandboxes_per_backend=per_backend,
        )


@dataclass
class ProjectUsage:
    """Live resource consumption of a single project (`ProjectUsage`)."""

    cpu_cores_used: int = 0
    memory_mb_used: int = 0
    sandboxes_total: int = 0
    sandboxes_per_backend: dict[BackendKind | str, int] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> ProjectUsage:
        per_backend: dict[BackendKind | str, int] = {}
        for k, v in (data.get("sandboxes_per_backend") or {}).items():
            per_backend[BackendKind.from_code(str(k))] = int(v)
        return cls(
            cpu_cores_used=int(data.get("cpu_cores_used", 0)),
            memory_mb_used=int(data.get("memory_mb_used", 0)),
            sandboxes_total=int(data.get("sandboxes_total", 0)),
            sandboxes_per_backend=per_backend,
        )


@dataclass
class Project:
    """Multi-level nested IAM project record (`stratabox_proto::iam::Project`)."""

    project_id: str
    name: str
    permissions: set[Permission]
    quotas: ProjectQuotas
    self_usage: ProjectUsage
    created_at_ms: int
    parent_project_id: str | None = None
    children_ids: list[str] = field(default_factory=list)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> Project:
        return cls(
            project_id=str(data["project_id"]),
            name=str(data["name"]),
            parent_project_id=data.get("parent_project_id"),
            children_ids=list(data.get("children_ids") or []),
            permissions={Permission.normalize(str(p)) for p in (data.get("permissions") or [])},
            quotas=ProjectQuotas.from_wire(data.get("quotas") or {}),
            self_usage=ProjectUsage.from_wire(data.get("self_usage") or {}),
            created_at_ms=int(data.get("created_at_ms", 0)),
        )


@dataclass
class CreateProjectResult:
    """Nested subproject creation response (`CreateProjectResponse`)."""

    project: Project
    initial_token: str | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> CreateProjectResult:
        return cls(
            project=Project.from_wire(data["project"]),
            initial_token=data.get("initial_token"),
        )


@dataclass
class AuthContext:
    """Authenticated bearer token principal and scope (`AuthContext`)."""

    token_id: str
    principal: str
    project_id: str
    permissions: set[Permission]
    expires_at_ms: int | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> AuthContext:
        raw_exp = data.get("expires_at_ms")
        return cls(
            token_id=str(data["token_id"]),
            principal=str(data["principal"]),
            project_id=str(data["project_id"]),
            permissions={Permission.normalize(str(p)) for p in (data.get("permissions") or [])},
            expires_at_ms=int(raw_exp) if raw_exp is not None else None,
        )


@dataclass
class IssueTokenResult:
    """Issued IAM bearer token response (`IssueTokenResponse`)."""

    token: str
    token_id: str
    auth: AuthContext

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> IssueTokenResult:
        return cls(
            token=str(data["token"]),
            token_id=str(data["token_id"]),
            auth=AuthContext.from_wire(data["auth"]),
        )


@dataclass
class SandboxGroupCount:
    """Per-`(backend, edge_id, project_id, task_id)` live sandbox count (`SandboxGroupCount`)."""

    backend: BackendKind
    edge_id: str
    project_id: str
    count: int
    task_id: str | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> SandboxGroupCount:
        return cls(
            backend=BackendKind.from_code(str(data["backend"])),
            edge_id=str(data["edge_id"]),
            project_id=str(data["project_id"]),
            task_id=data.get("task_id"),
            count=int(data.get("count", 0)),
        )


@dataclass
class HostResourceMetrics:
    """Host-level resource telemetry (`stratabox_proto::models::HostResourceMetrics`)."""

    host_cpu_utilization: float = 0.0
    mem_available_mb: int = 0
    mem_total_mb: int = 0
    swap_free_mb: int = 0
    swap_total_mb: int = 0
    disk_available_mb: int = 0
    disk_total_mb: int = 0
    inode_free_pct: float = 0.0

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> HostResourceMetrics:
        return cls(
            host_cpu_utilization=float(data.get("host_cpu_utilization", 0.0) or 0.0),
            mem_available_mb=int(data.get("mem_available_mb", 0) or 0),
            mem_total_mb=int(data.get("mem_total_mb", 0) or 0),
            swap_free_mb=int(data.get("swap_free_mb", 0) or 0),
            swap_total_mb=int(data.get("swap_total_mb", 0) or 0),
            disk_available_mb=int(data.get("disk_available_mb", 0) or 0),
            disk_total_mb=int(data.get("disk_total_mb", 0) or 0),
            inode_free_pct=float(data.get("inode_free_pct", 0.0) or 0.0),
        )


@dataclass
class EdgeHeartbeatSnapshot:
    """Node health, capacity, and load snapshot (`EdgeHeartbeatSnapshot`)."""

    edge_id: str
    healthy: bool
    endpoint: str
    is_cloud: bool
    supported_backends: list[BackendKind]
    hardware_tags: list[str]
    cached_layers: list[str]
    cpu_utilization: float
    cpu_cores_total: int
    memory_used_mb: int
    memory_total_mb: int
    active_sandboxes: int
    max_sandboxes: int
    counts_by_group: list[SandboxGroupCount]
    timestamp_ms: int
    cached_snapshots: list[str] = field(default_factory=list)
    paused_sandboxes: int = 0
    auto_pause_count: int = 0
    auto_resume_count: int = 0
    reclaimed_bytes_total: int = 0
    paused_gib_hours_saved: float = 0.0
    fncall_warm_pool: int = 0
    fncall_warm_hits: int = 0
    fncall_invocations: int = 0
    host_resources: HostResourceMetrics | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> EdgeHeartbeatSnapshot:
        raw_hr = data.get("host_resources")
        return cls(
            edge_id=str(data["edge_id"]),
            healthy=bool(data.get("healthy", False)),
            endpoint=str(data["endpoint"]),
            is_cloud=bool(data.get("is_cloud", False)),
            supported_backends=[
                BackendKind.from_code(str(b)) for b in (data.get("supported_backends") or [])
            ],
            hardware_tags=list(data.get("hardware_tags") or []),
            cached_layers=list(data.get("cached_layers") or []),
            cached_snapshots=[str(s) for s in (data.get("cached_snapshots") or [])],
            cpu_utilization=float(data.get("cpu_utilization", 0.0)),
            cpu_cores_total=int(data.get("cpu_cores_total", DEFAULT_CPU_CORES_LIMIT)),
            memory_used_mb=int(data.get("memory_used_mb", 0)),
            memory_total_mb=int(data.get("memory_total_mb", 0)),
            active_sandboxes=int(data.get("active_sandboxes", 0)),
            max_sandboxes=int(data.get("max_sandboxes", 0)),
            counts_by_group=[
                SandboxGroupCount.from_wire(g) for g in (data.get("counts_by_group") or [])
            ],
            timestamp_ms=int(data.get("timestamp_ms", 0)),
            paused_sandboxes=int(data.get("paused_sandboxes", 0) or 0),
            auto_pause_count=int(data.get("auto_pause_count", 0) or 0),
            auto_resume_count=int(data.get("auto_resume_count", 0) or 0),
            reclaimed_bytes_total=int(data.get("reclaimed_bytes_total", 0) or 0),
            paused_gib_hours_saved=float(data.get("paused_gib_hours_saved", 0.0) or 0.0),
            fncall_warm_pool=int(data.get("fncall_warm_pool", 0) or 0),
            fncall_warm_hits=int(data.get("fncall_warm_hits", 0) or 0),
            fncall_invocations=int(data.get("fncall_invocations", 0) or 0),
            host_resources=(
                HostResourceMetrics.from_wire(raw_hr) if isinstance(raw_hr, Mapping) else None
            ),
        )


@dataclass
class FleetSnapshot:
    """Cluster-wide Watcher fleet snapshot (`FleetSnapshot`)."""

    version: int
    timestamp_ms: int
    edges: list[EdgeHeartbeatSnapshot]
    on_prem_utilization: float
    total_paused_sandboxes: int = 0
    total_auto_pause_count: int = 0
    total_auto_resume_count: int = 0
    total_reclaimed_bytes: int = 0
    total_paused_gib_hours_saved: float = 0.0
    total_fncall_warm_hits: int = 0
    total_fncall_invocations: int = 0

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FleetSnapshot:
        return cls(
            version=int(data.get("version", 0)),
            timestamp_ms=int(data.get("timestamp_ms", 0)),
            edges=[EdgeHeartbeatSnapshot.from_wire(e) for e in (data.get("edges") or [])],
            on_prem_utilization=float(data.get("on_prem_utilization", 0.0)),
            total_paused_sandboxes=int(data.get("total_paused_sandboxes", 0) or 0),
            total_auto_pause_count=int(data.get("total_auto_pause_count", 0) or 0),
            total_auto_resume_count=int(data.get("total_auto_resume_count", 0) or 0),
            total_reclaimed_bytes=int(data.get("total_reclaimed_bytes", 0) or 0),
            total_paused_gib_hours_saved=float(data.get("total_paused_gib_hours_saved", 0.0) or 0.0),
            total_fncall_warm_hits=int(data.get("total_fncall_warm_hits", 0) or 0),
            total_fncall_invocations=int(data.get("total_fncall_invocations", 0) or 0),
        )


@dataclass
class RegisterEdgeResult:
    """Edge registration confirmation (`RegisterEdgeResponse`)."""

    registered: bool
    fleet_size: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> RegisterEdgeResult:
        return cls(
            registered=bool(data.get("registered", False)),
            fleet_size=int(data.get("fleet_size", 0)),
        )


@dataclass
class PlacementSelectResult:
    """Placement Engine selection decision (`PlacementSelectResponse`)."""

    edge_id: str
    endpoint: str
    is_cloud: bool
    effective_load: float

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> PlacementSelectResult:
        return cls(
            edge_id=str(data["edge_id"]),
            endpoint=str(data["endpoint"]),
            is_cloud=bool(data.get("is_cloud", False)),
            effective_load=float(data.get("effective_load", 0.0)),
        )
