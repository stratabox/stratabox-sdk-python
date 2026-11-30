"""Sandbox and stateless `FnCall` run argument dataclasses."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from .constants import (
    DEFAULT_CPU_CORES_LIMIT,
    DEFAULT_INIT_USER,
    DEFAULT_MAX_STDOUT_BYTES,
    DEFAULT_MEMORY_LIMIT_MB,
    DEFAULT_TTL_MAX_LIFETIME_SECS,
    DEFAULT_TTL_RUNNING_STOP_SECS,
)
from .errors import InvalidArgumentError
from ._models_common import (
    BackendKind,
    GpuMode,
    QoSClass,
    SnapshotRestoreMode,
    _resolve_cpu_limits,
    _validate_gpu_count,
    _validate_idle_auto_pause_ms,
    _validate_knowledge_cutoff,
    _validate_scratch_quota_mb,
    encode_b64,
    normalize_blocked_repos,
    normalize_init_dirs,
    timeout_secs_to_ms,
)


def _append_optional_sandbox_fields(
    payload: dict[str, Any],
    *,
    gpu_mode: GpuMode | str = GpuMode.NONE,
    gpu_count: int | None = None,
    knowledge_cutoff: str | None = None,
    blocked_repos: Sequence[str] = (),
    scratch_quota_mb: int | None,
    dns_servers: Sequence[str],
    init_dirs: Sequence[str],
    idle_auto_pause_ms: int | None,
    project_id: str | None,
    task_id: str | None,
    from_snapshot_id: str | None = None,
    snapshot_restore_mode: SnapshotRestoreMode | str | None = None,
    timeout: float | None,
) -> None:
    payload["gpu_mode"] = GpuMode.normalize(gpu_mode).value
    if gpu_count is not None:
        payload["gpu_count"] = _validate_gpu_count(gpu_count)
    if knowledge_cutoff is not None:
        payload["knowledge_cutoff"] = _validate_knowledge_cutoff(knowledge_cutoff)
    normalized_blocked = normalize_blocked_repos(blocked_repos)
    if normalized_blocked:
        payload["blocked_repos"] = normalized_blocked
    if scratch_quota_mb is not None:
        payload["scratch_quota_mb"] = _validate_scratch_quota_mb(scratch_quota_mb)
    if dns_servers:
        payload["dns_servers"] = [str(s) for s in dns_servers]
    normalized_init_dirs = normalize_init_dirs(init_dirs)
    if normalized_init_dirs:
        payload["init_dirs"] = normalized_init_dirs
    if idle_auto_pause_ms is not None:
        payload["idle_auto_pause_ms"] = _validate_idle_auto_pause_ms(idle_auto_pause_ms)
    if project_id is not None:
        payload["project_id"] = project_id
    if task_id is not None:
        payload["task_id"] = task_id
    if from_snapshot_id is not None:
        clean_snap = str(from_snapshot_id).strip()
        if not clean_snap:
            raise InvalidArgumentError("from_snapshot_id must not be empty")
        payload["from_snapshot_id"] = clean_snap
    if snapshot_restore_mode is not None:
        payload["snapshot_restore_mode"] = SnapshotRestoreMode.normalize(snapshot_restore_mode).value
    if timeout is not None:
        payload["create_timeout_ms"] = timeout_secs_to_ms(timeout)


@dataclass
class StrataBoxSandboxRunArgs:
    """Unified backend-agnostic sandbox creation arguments."""

    backend: BackendKind | str = BackendKind.CONTAINER
    base_layer: str = "base:default"
    workspace_layers: list[str] = field(default_factory=list)
    toolkit_layers: list[str] = field(default_factory=list)
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB
    cpu_cores_limit: float = float(DEFAULT_CPU_CORES_LIMIT)
    qos_class: QoSClass | str = QoSClass.BE
    ttl_running_stop: int = DEFAULT_TTL_RUNNING_STOP_SECS
    ttl_max_lifetime: int = DEFAULT_TTL_MAX_LIFETIME_SECS
    idle_auto_pause_ms: int | None = None
    network_rules: dict[str, bool] = field(default_factory=dict)
    custom_network_allowlist: list[str] = field(default_factory=list)
    init_user: str = DEFAULT_INIT_USER
    hardware_tags: list[str] = field(default_factory=list)
    project_id: str | None = None
    task_id: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    enable_docker_disk: bool = False
    container_image: str | None = None
    vm_image: str | None = None
    scratch_quota_mb: int | None = None
    cpu_millicores: int | None = None
    dns_servers: list[str] = field(default_factory=list)
    apply_oci_config: bool = True
    init_dirs: Sequence[str] = ()
    gpu_mode: GpuMode | str = GpuMode.NONE
    gpu_count: int | None = None
    knowledge_cutoff: str | None = None
    blocked_repos: Sequence[str] = ()
    from_snapshot_id: str | None = None
    snapshot_restore_mode: SnapshotRestoreMode | str | None = None

    def to_wire(
        self,
        timeout: float | None = None,
        *,
        backend: BackendKind | str | None = None,
    ) -> dict[str, Any]:
        try:
            effective_backend = BackendKind.from_code(
                backend if backend is not None else self.backend
            )
        except ValueError as exc:
            raise InvalidArgumentError(str(exc)) from exc

        wire_cpu_cores, wire_cpu_millicores = _resolve_cpu_limits(
            self.cpu_cores_limit, self.cpu_millicores
        )
        effective_base = self.vm_image or self.container_image or self.base_layer or "base:default"
        payload: dict[str, Any] = {
            "backend": effective_backend.value,
            "base_layer": effective_base,
            "workspace_layers": list(self.workspace_layers),
            "toolkit_layers": list(self.toolkit_layers),
            "memory_limit_mb": int(self.memory_limit_mb),
            "cpu_cores_limit": wire_cpu_cores,
            "cpu_millicores": wire_cpu_millicores,
            "qos_class": QoSClass.normalize(self.qos_class).value,
            "ttl_running_stop": int(self.ttl_running_stop),
            "ttl_max_lifetime": int(self.ttl_max_lifetime),
            "network_rules": {str(k): bool(v) for k, v in self.network_rules.items()},
            "custom_network_allowlist": list(self.custom_network_allowlist),
            "init_user": self.init_user,
            "hardware_tags": list(self.hardware_tags),
            "env": {str(k): str(v) for k, v in self.env.items()},
            "enable_docker_disk": bool(self.enable_docker_disk),
            "apply_oci_config": bool(self.apply_oci_config),
        }
        if self.container_image is not None:
            payload["container_image"] = self.container_image
        elif effective_backend == BackendKind.CONTAINER:
            payload["container_image"] = effective_base
        _append_optional_sandbox_fields(
            payload,
            gpu_mode=self.gpu_mode,
            gpu_count=self.gpu_count,
            knowledge_cutoff=self.knowledge_cutoff,
            blocked_repos=self.blocked_repos,
            scratch_quota_mb=self.scratch_quota_mb,
            dns_servers=self.dns_servers,
            init_dirs=self.init_dirs,
            idle_auto_pause_ms=self.idle_auto_pause_ms,
            project_id=self.project_id,
            task_id=self.task_id,
            from_snapshot_id=self.from_snapshot_id,
            snapshot_restore_mode=self.snapshot_restore_mode,
            timeout=timeout,
        )
        return payload


CreateSandboxArgs = StrataBoxSandboxRunArgs


@dataclass
class StrataBoxContainerRunArgs:
    """Container sandbox creation arguments."""

    container_image: str | None = None
    workspace_layers: list[str] = field(default_factory=list)
    toolkit_layers: list[str] = field(default_factory=list)
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB
    cpu_cores_limit: float = float(DEFAULT_CPU_CORES_LIMIT)
    qos_class: QoSClass | str = QoSClass.BE
    ttl_running_stop: int = DEFAULT_TTL_RUNNING_STOP_SECS
    ttl_max_lifetime: int = DEFAULT_TTL_MAX_LIFETIME_SECS
    network_rules: dict[str, bool] = field(default_factory=dict)
    custom_network_allowlist: list[str] = field(default_factory=list)
    init_user: str = DEFAULT_INIT_USER
    hardware_tags: list[str] = field(default_factory=list)
    project_id: str | None = None
    task_id: str | None = None
    base_layer: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    idle_auto_pause_ms: int | None = None
    scratch_quota_mb: int | None = None
    cpu_millicores: int | None = None
    dns_servers: list[str] = field(default_factory=list)
    apply_oci_config: bool = True
    init_dirs: Sequence[str] = ()
    gpu_mode: GpuMode | str = GpuMode.NONE
    gpu_count: int | None = None
    knowledge_cutoff: str | None = None
    blocked_repos: Sequence[str] = ()
    from_snapshot_id: str | None = None
    snapshot_restore_mode: SnapshotRestoreMode | str | None = None

    def to_wire(self, timeout: float | None = None) -> dict[str, Any]:
        wire_cpu_cores, wire_cpu_millicores = _resolve_cpu_limits(
            self.cpu_cores_limit, self.cpu_millicores
        )
        effective_base = self.base_layer or self.container_image or "base:default"
        payload: dict[str, Any] = {
            "backend": BackendKind.CONTAINER.value,
            "container_image": self.container_image or effective_base,
            "base_layer": effective_base,
            "workspace_layers": list(self.workspace_layers),
            "toolkit_layers": list(self.toolkit_layers),
            "memory_limit_mb": int(self.memory_limit_mb),
            "cpu_cores_limit": wire_cpu_cores,
            "cpu_millicores": wire_cpu_millicores,
            "qos_class": QoSClass.normalize(self.qos_class).value,
            "ttl_running_stop": int(self.ttl_running_stop),
            "ttl_max_lifetime": int(self.ttl_max_lifetime),
            "network_rules": {str(k): bool(v) for k, v in self.network_rules.items()},
            "custom_network_allowlist": list(self.custom_network_allowlist),
            "init_user": self.init_user,
            "hardware_tags": list(self.hardware_tags),
            "env": {str(k): str(v) for k, v in self.env.items()},
            "enable_docker_disk": False,
            "apply_oci_config": bool(self.apply_oci_config),
        }
        _append_optional_sandbox_fields(
            payload,
            gpu_mode=self.gpu_mode,
            gpu_count=self.gpu_count,
            knowledge_cutoff=self.knowledge_cutoff,
            blocked_repos=self.blocked_repos,
            scratch_quota_mb=self.scratch_quota_mb,
            dns_servers=self.dns_servers,
            init_dirs=self.init_dirs,
            idle_auto_pause_ms=self.idle_auto_pause_ms,
            project_id=self.project_id,
            task_id=self.task_id,
            from_snapshot_id=self.from_snapshot_id,
            snapshot_restore_mode=self.snapshot_restore_mode,
            timeout=timeout,
        )
        return payload


@dataclass
class StrataBoxMicroVmRunArgs:
    """MicroVM sandbox creation arguments."""

    base_layer: str = "base:microvm"
    workspace_layers: list[str] = field(default_factory=list)
    toolkit_layers: list[str] = field(default_factory=list)
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB
    cpu_cores_limit: float = float(DEFAULT_CPU_CORES_LIMIT)
    qos_class: QoSClass | str = QoSClass.BE
    ttl_running_stop: int = DEFAULT_TTL_RUNNING_STOP_SECS
    ttl_max_lifetime: int = DEFAULT_TTL_MAX_LIFETIME_SECS
    network_rules: dict[str, bool] = field(default_factory=dict)
    custom_network_allowlist: list[str] = field(default_factory=list)
    init_user: str = DEFAULT_INIT_USER
    hardware_tags: list[str] = field(default_factory=list)
    project_id: str | None = None
    task_id: str | None = None
    enable_docker_disk: bool = False
    env: dict[str, str] = field(default_factory=dict)
    vm_image: str | None = None
    container_image: str | None = None
    idle_auto_pause_ms: int | None = None
    scratch_quota_mb: int | None = None
    cpu_millicores: int | None = None
    dns_servers: list[str] = field(default_factory=list)
    apply_oci_config: bool = True
    init_dirs: Sequence[str] = ()
    gpu_mode: GpuMode | str = GpuMode.NONE
    gpu_count: int | None = None
    knowledge_cutoff: str | None = None
    blocked_repos: Sequence[str] = ()
    from_snapshot_id: str | None = None
    snapshot_restore_mode: SnapshotRestoreMode | str | None = None

    def to_wire(self, timeout: float | None = None) -> dict[str, Any]:
        wire_cpu_cores, wire_cpu_millicores = _resolve_cpu_limits(
            self.cpu_cores_limit, self.cpu_millicores
        )
        effective_base = self.vm_image or self.base_layer
        payload: dict[str, Any] = {
            "backend": BackendKind.MICROVM.value,
            "base_layer": effective_base,
            "workspace_layers": list(self.workspace_layers),
            "toolkit_layers": list(self.toolkit_layers),
            "memory_limit_mb": int(self.memory_limit_mb),
            "cpu_cores_limit": wire_cpu_cores,
            "cpu_millicores": wire_cpu_millicores,
            "qos_class": QoSClass.normalize(self.qos_class).value,
            "ttl_running_stop": int(self.ttl_running_stop),
            "ttl_max_lifetime": int(self.ttl_max_lifetime),
            "network_rules": {str(k): bool(v) for k, v in self.network_rules.items()},
            "custom_network_allowlist": list(self.custom_network_allowlist),
            "init_user": self.init_user,
            "hardware_tags": list(self.hardware_tags),
            "env": {str(k): str(v) for k, v in self.env.items()},
            "enable_docker_disk": bool(self.enable_docker_disk),
            "apply_oci_config": bool(self.apply_oci_config),
        }
        if self.container_image is not None:
            payload["container_image"] = self.container_image
        _append_optional_sandbox_fields(
            payload,
            gpu_mode=self.gpu_mode,
            gpu_count=self.gpu_count,
            knowledge_cutoff=self.knowledge_cutoff,
            blocked_repos=self.blocked_repos,
            scratch_quota_mb=self.scratch_quota_mb,
            dns_servers=self.dns_servers,
            init_dirs=self.init_dirs,
            idle_auto_pause_ms=self.idle_auto_pause_ms,
            project_id=self.project_id,
            task_id=self.task_id,
            from_snapshot_id=self.from_snapshot_id,
            snapshot_restore_mode=self.snapshot_restore_mode,
            timeout=timeout,
        )
        return payload


@dataclass
class StrataBoxVmRunArgs:
    """FullVM sandbox creation arguments (`BackendKind.FULLVM`)."""

    base_layer: str = "base:fullvm"
    workspace_layers: list[str] = field(default_factory=list)
    toolkit_layers: list[str] = field(default_factory=list)
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB
    cpu_cores_limit: float = float(DEFAULT_CPU_CORES_LIMIT)
    qos_class: QoSClass | str = QoSClass.BE
    ttl_running_stop: int = DEFAULT_TTL_RUNNING_STOP_SECS
    ttl_max_lifetime: int = DEFAULT_TTL_MAX_LIFETIME_SECS
    network_rules: dict[str, bool] = field(default_factory=dict)
    custom_network_allowlist: list[str] = field(default_factory=list)
    init_user: str = DEFAULT_INIT_USER
    hardware_tags: list[str] = field(default_factory=list)
    project_id: str | None = None
    task_id: str | None = None
    enable_docker_disk: bool = False
    env: dict[str, str] = field(default_factory=dict)
    vm_image: str | None = None
    container_image: str | None = None
    idle_auto_pause_ms: int | None = None
    scratch_quota_mb: int | None = None
    cpu_millicores: int | None = None
    dns_servers: list[str] = field(default_factory=list)
    apply_oci_config: bool = True
    init_dirs: Sequence[str] = ()
    gpu_mode: GpuMode | str = GpuMode.NONE
    gpu_count: int | None = None
    knowledge_cutoff: str | None = None
    blocked_repos: Sequence[str] = ()
    from_snapshot_id: str | None = None
    snapshot_restore_mode: SnapshotRestoreMode | str | None = None

    def to_wire(self, timeout: float | None = None) -> dict[str, Any]:
        wire_cpu_cores, wire_cpu_millicores = _resolve_cpu_limits(
            self.cpu_cores_limit, self.cpu_millicores
        )
        effective_base = self.vm_image or self.base_layer
        payload: dict[str, Any] = {
            "backend": BackendKind.FULLVM.value,
            "base_layer": effective_base,
            "workspace_layers": list(self.workspace_layers),
            "toolkit_layers": list(self.toolkit_layers),
            "memory_limit_mb": int(self.memory_limit_mb),
            "cpu_cores_limit": wire_cpu_cores,
            "cpu_millicores": wire_cpu_millicores,
            "qos_class": QoSClass.normalize(self.qos_class).value,
            "ttl_running_stop": int(self.ttl_running_stop),
            "ttl_max_lifetime": int(self.ttl_max_lifetime),
            "network_rules": {str(k): bool(v) for k, v in self.network_rules.items()},
            "custom_network_allowlist": list(self.custom_network_allowlist),
            "init_user": self.init_user,
            "hardware_tags": list(self.hardware_tags),
            "env": {str(k): str(v) for k, v in self.env.items()},
            "enable_docker_disk": bool(self.enable_docker_disk),
            "apply_oci_config": bool(self.apply_oci_config),
        }
        if self.container_image is not None:
            payload["container_image"] = self.container_image
        _append_optional_sandbox_fields(
            payload,
            gpu_mode=self.gpu_mode,
            gpu_count=self.gpu_count,
            knowledge_cutoff=self.knowledge_cutoff,
            blocked_repos=self.blocked_repos,
            scratch_quota_mb=self.scratch_quota_mb,
            dns_servers=self.dns_servers,
            init_dirs=self.init_dirs,
            idle_auto_pause_ms=self.idle_auto_pause_ms,
            project_id=self.project_id,
            task_id=self.task_id,
            from_snapshot_id=self.from_snapshot_id,
            snapshot_restore_mode=self.snapshot_restore_mode,
            timeout=timeout,
        )
        return payload


ContainerArgs = StrataBoxContainerRunArgs
MicroVmArgs = StrataBoxMicroVmRunArgs
FullVmArgs = StrataBoxVmRunArgs


@dataclass
class StrataBoxFnCallArgs:
    """Stateless `FnCall` invocation arguments (`FnCallInvokeRequest`)."""

    language: str = "python"
    code: str = ""
    files: dict[str, str | bytes] = field(default_factory=dict)
    files_b64: dict[str, str] = field(default_factory=dict)
    compile_cmd: str | None = None
    run_cmd: str | None = None
    stdin: str | bytes | None = None
    use_warm_python: bool = False
    gpu_mode: GpuMode | str = GpuMode.NONE
    timeout_ms: int | None = None
    max_output_bytes: int = DEFAULT_MAX_STDOUT_BYTES
    project_id: str | None = None
    task_id: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    return_workspace_files: bool = False

    def to_wire(self, timeout: float = 60.0) -> dict[str, Any]:
        text_files: dict[str, str] = {}
        b64_files: dict[str, str] = dict(self.files_b64)
        for rel_path, content in self.files.items():
            if isinstance(content, bytes):
                b64_files[rel_path] = encode_b64(content)
            else:
                text_files[rel_path] = str(content)

        resolved_timeout_ms = (
            int(self.timeout_ms) if self.timeout_ms is not None else timeout_secs_to_ms(timeout)
        )
        payload: dict[str, Any] = {
            "language": self.language,
            "code": self.code,
            "files": text_files,
            "files_b64": b64_files,
            "use_warm_python": bool(self.use_warm_python),
            "gpu_mode": GpuMode.normalize(self.gpu_mode).value,
            "timeout_ms": resolved_timeout_ms,
            "max_output_bytes": int(self.max_output_bytes),
            "env": {str(k): str(v) for k, v in self.env.items()},
            "return_workspace_files": bool(self.return_workspace_files),
        }
        if self.compile_cmd is not None:
            payload["compile_cmd"] = self.compile_cmd
        if self.run_cmd is not None:
            payload["run_cmd"] = self.run_cmd
        if self.stdin is not None:
            payload["stdin"] = (
                self.stdin.decode("utf-8") if isinstance(self.stdin, bytes) else self.stdin
            )
        if self.project_id is not None:
            payload["project_id"] = self.project_id
        if self.task_id is not None:
            payload["task_id"] = self.task_id
        return payload
