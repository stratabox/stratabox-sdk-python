"""Sandbox info, command execution, filesystem, and HTTP proxy response models."""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from ._models_common import (
    BackendKind,
    FileChangeKind,
    GpuMode,
    QoSClass,
    SandboxState,
    decode_b64,
)


@dataclass(frozen=True)
class RequestTelemetry:
    """Per-request tail-latency diagnostic telemetry from retries and response headers."""

    retry_count: int = 0
    placement_retries: int = 0
    auto_resumed: bool = False
    auto_resume_ms: int = 0
    auto_resumed_header: bool | None = field(default=None, compare=False, repr=False)


def _resolve_retry_count(data: Mapping[str, Any], telemetry: RequestTelemetry | None) -> int:
    if telemetry is not None:
        return telemetry.retry_count
    raw = data.get("retry_count")
    return int(raw) if raw is not None else 0


def _resolve_placement_retries(data: Mapping[str, Any], telemetry: RequestTelemetry | None) -> int:
    if telemetry is not None and telemetry.placement_retries > 0:
        return telemetry.placement_retries
    raw = data.get("placement_retries")
    if raw is not None:
        return int(raw)
    if telemetry is not None:
        return telemetry.placement_retries
    return 0


@dataclass
class SandboxInfo:
    """Live metadata and status of a StrataBox sandbox (`stratabox_proto::models::SandboxInfo`)."""

    sandbox_id: str
    edge_id: str
    backend: BackendKind
    state: SandboxState
    project_id: str
    qos_class: QoSClass
    memory_limit_mb: int
    cpu_cores_limit: int
    ttl_running_stop: int
    ttl_max_lifetime: int
    init_user: str
    created_at_ms: int
    last_active_at_ms: int
    task_id: str | None = None
    base_layer: str | None = None
    workspace_layers: list[str] = field(default_factory=list)
    toolkit_layers: list[str] = field(default_factory=list)
    network_rules: dict[str, bool] = field(default_factory=dict)
    custom_network_allowlist: list[str] = field(default_factory=list)
    gpu_mode: GpuMode = GpuMode.NONE
    allocated_gpus: list[str] = field(default_factory=list)
    knowledge_cutoff: str | None = None
    blocked_repos: list[str] = field(default_factory=list)
    idle_auto_pause_ms: int | None = None
    pause_count: int = 0
    auto_pause_count: int = 0
    resume_count: int = 0
    auto_resume_count: int = 0
    reclaimed_bytes: int = 0
    total_paused_ms: int = 0
    restore_mode: str | None = None
    retry_count: int = 0
    placement_retries: int = 0

    @classmethod
    def from_wire(
        cls,
        data: Mapping[str, Any],
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> SandboxInfo:
        raw_idle = data.get("idle_auto_pause_ms")
        raw_restore_mode = data.get("restore_mode")
        raw_cutoff = data.get("knowledge_cutoff")
        raw_gpu_mode = data.get("gpu_mode")
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            edge_id=str(data.get("edge_id") or ""),
            backend=BackendKind.from_code(str(data["backend"])),
            state=SandboxState.normalize(str(data["state"])),
            project_id=str(data["project_id"]),
            task_id=data.get("task_id"),
            qos_class=QoSClass.normalize(str(data.get("qos_class", "BE"))),
            memory_limit_mb=int(data["memory_limit_mb"]),
            cpu_cores_limit=int(data["cpu_cores_limit"]),
            ttl_running_stop=int(data["ttl_running_stop"]),
            ttl_max_lifetime=int(data["ttl_max_lifetime"]),
            init_user=str(data["init_user"]),
            base_layer=data.get("base_layer"),
            workspace_layers=list(data.get("workspace_layers") or []),
            toolkit_layers=list(data.get("toolkit_layers") or []),
            network_rules={str(k): bool(v) for k, v in (data.get("network_rules") or {}).items()},
            custom_network_allowlist=list(data.get("custom_network_allowlist") or []),
            gpu_mode=(
                GpuMode.normalize(str(raw_gpu_mode))
                if raw_gpu_mode is not None
                else GpuMode.NONE
            ),
            allocated_gpus=[str(g) for g in (data.get("allocated_gpus") or [])],
            knowledge_cutoff=str(raw_cutoff) if raw_cutoff is not None else None,
            blocked_repos=[str(r) for r in (data.get("blocked_repos") or [])],
            created_at_ms=int(data.get("created_at_ms", 0)),
            last_active_at_ms=int(data.get("last_active_at_ms", 0)),
            idle_auto_pause_ms=int(raw_idle) if raw_idle is not None else None,
            pause_count=int(data.get("pause_count", 0) or 0),
            auto_pause_count=int(data.get("auto_pause_count", 0) or 0),
            resume_count=int(data.get("resume_count", 0) or 0),
            auto_resume_count=int(data.get("auto_resume_count", 0) or 0),
            reclaimed_bytes=int(data.get("reclaimed_bytes", 0) or 0),
            total_paused_ms=int(data.get("total_paused_ms", 0) or 0),
            restore_mode=str(raw_restore_mode) if raw_restore_mode is not None else None,
            retry_count=_resolve_retry_count(data, telemetry),
            placement_retries=_resolve_placement_retries(data, telemetry),
        )


@dataclass
class ForkSandboxResult:
    """Parallel universe fork response (`stratabox_proto::models::ForkSandboxResponse`)."""

    parent_id: str
    snapshot_id: str
    sandboxes: list[SandboxInfo]
    duration_ms: int = 0

    @classmethod
    def from_wire(
        cls,
        data: Mapping[str, Any],
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> ForkSandboxResult:
        raw_sandboxes = data.get("sandboxes") or []
        return cls(
            parent_id=str(data.get("parent_id", "")),
            snapshot_id=str(data.get("snapshot_id", "")),
            sandboxes=[SandboxInfo.from_wire(item, telemetry=telemetry) for item in raw_sandboxes],
            duration_ms=int(data.get("duration_ms", 0) or 0),
        )


@dataclass
class ExecResult:
    """Shell command execution result (`stratabox_proto::models::ExecResponse`)."""

    exit_code: int
    stdout: str
    stderr: str
    truncated: bool
    duration_ms: int
    replayed_from_log: bool = False
    background_pid: int | None = None
    auto_resumed: bool = False
    auto_resume_ms: int = 0
    retry_count: int = 0

    @property
    def ok(self) -> bool:
        return self.exit_code == 0

    @classmethod
    def from_wire(
        cls,
        data: Mapping[str, Any],
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> ExecResult:
        bg_pid = data.get("background_pid")
        raw_auto_resumed = data.get("auto_resumed")
        if raw_auto_resumed is not None:
            auto_resumed = bool(raw_auto_resumed)
        elif telemetry is not None:
            auto_resumed = telemetry.auto_resumed
        else:
            auto_resumed = False

        raw_auto_resume_ms = data.get("auto_resume_ms")
        if raw_auto_resume_ms is not None:
            auto_resume_ms = int(raw_auto_resume_ms)
        elif telemetry is not None:
            auto_resume_ms = telemetry.auto_resume_ms
        else:
            auto_resume_ms = 0

        return cls(
            exit_code=int(data["exit_code"]),
            stdout=str(data.get("stdout", "")),
            stderr=str(data.get("stderr", "")),
            truncated=bool(data.get("truncated", False)),
            duration_ms=int(data.get("duration_ms", 0)),
            replayed_from_log=bool(data.get("replayed_from_log", False)),
            background_pid=int(bg_pid) if bg_pid is not None else None,
            auto_resumed=auto_resumed,
            auto_resume_ms=auto_resume_ms,
            retry_count=_resolve_retry_count(data, telemetry),
        )


@dataclass
class FnCallResult:
    """Stateless `FnCall` invocation result (`stratabox_proto::models::FnCallInvokeResponse`)."""

    exit_code: int
    stdout: str
    stderr: str
    truncated: bool
    compile_duration_ms: int
    run_duration_ms: int
    warm_hit: bool
    edge_id: str
    retry_count: int = 0
    placement_retries: int = 0
    output_files_b64: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.exit_code == 0

    @property
    def duration_ms(self) -> int:
        return self.compile_duration_ms + self.run_duration_ms

    @property
    def output_files(self) -> dict[str, bytes]:
        """Decoded raw bytes for each workspace output file returned by `FnCall`."""
        return {path: decode_b64(b64) for path, b64 in self.output_files_b64.items()}

    @classmethod
    def from_wire(
        cls,
        data: Mapping[str, Any],
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> FnCallResult:
        return cls(
            exit_code=int(data["exit_code"]),
            stdout=str(data.get("stdout", "")),
            stderr=str(data.get("stderr", "")),
            truncated=bool(data.get("truncated", False)),
            compile_duration_ms=int(data.get("compile_duration_ms", 0)),
            run_duration_ms=int(data.get("run_duration_ms", 0)),
            warm_hit=bool(data.get("warm_hit", False)),
            edge_id=str(data.get("edge_id", "")),
            retry_count=_resolve_retry_count(data, telemetry),
            placement_retries=_resolve_placement_retries(data, telemetry),
            output_files_b64={
                str(k): str(v) for k, v in (data.get("output_files_b64") or {}).items()
            },
        )


@dataclass
class FileReadResult:
    """Metadata and decoded bytes of a file read (`FileReadResponse`)."""

    path: str
    data: bytes
    size_bytes: int
    truncated: bool = False

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileReadResult:
        raw = decode_b64(str(data.get("content_b64", "")))
        return cls(
            path=str(data["path"]),
            data=raw,
            size_bytes=int(data.get("size_bytes", len(raw))),
            truncated=bool(data.get("truncated", False)),
        )


@dataclass
class FileWriteResult:
    """File write confirmation (`FileWriteResponse`)."""

    path: str
    bytes_written: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileWriteResult:
        return cls(
            path=str(data["path"]),
            bytes_written=int(data["bytes_written"]),
        )


@dataclass
class FileEntry:
    """Single directory listing entry (`FileEntry`)."""

    name: str
    path: str
    is_dir: bool
    is_symlink: bool
    size_bytes: int
    mode: int
    modified_at_ms: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileEntry:
        return cls(
            name=str(data["name"]),
            path=str(data["path"]),
            is_dir=bool(data.get("is_dir", False)),
            is_symlink=bool(data.get("is_symlink", False)),
            size_bytes=int(data.get("size_bytes", 0)),
            mode=int(data.get("mode", 0)),
            modified_at_ms=int(data.get("modified_at_ms", 0)),
        )


class FileListResult(list[FileEntry]):
    """Directory listing result acting as both `list[FileEntry]` and `.path`/`.entries` DTO."""

    def __init__(self, path: str, entries: Iterable[FileEntry]) -> None:
        super().__init__(entries)
        self.path: str = path

    @property
    def entries(self) -> list[FileEntry]:
        return list(self)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileListResult:
        raw_entries = data.get("entries") or []
        return cls(
            path=str(data.get("path", "")),
            entries=[FileEntry.from_wire(e) for e in raw_entries],
        )


@dataclass
class FileStatResult:
    """In-sandbox file stat metadata (`FileStatResponse`)."""

    path: str
    exists: bool
    is_dir: bool
    is_file: bool
    is_symlink: bool
    size_bytes: int
    mode: int
    uid: int
    gid: int
    modified_at_ms: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileStatResult:
        return cls(
            path=str(data["path"]),
            exists=bool(data.get("exists", False)),
            is_dir=bool(data.get("is_dir", False)),
            is_file=bool(data.get("is_file", False)),
            is_symlink=bool(data.get("is_symlink", False)),
            size_bytes=int(data.get("size_bytes", 0)),
            mode=int(data.get("mode", 0)),
            uid=int(data.get("uid", 0)),
            gid=int(data.get("gid", 0)),
            modified_at_ms=int(data.get("modified_at_ms", 0)),
        )


@dataclass
class FileDeleteResult:
    """In-sandbox file or directory deletion result (`FileDeleteResponse`)."""

    path: str
    deleted: bool

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> FileDeleteResult:
        return cls(
            path=str(data["path"]),
            deleted=bool(data.get("deleted", False)),
        )


@dataclass
class BatchFileWriteResult:
    """Batch file write or tar upload confirmation (`BatchFileWriteResponse`)."""

    files_written: int
    bytes_written: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> BatchFileWriteResult:
        return cls(
            files_written=int(data.get("files_written", 0)),
            bytes_written=int(data.get("bytes_written", 0)),
        )


@dataclass
class DownloadTarResult:
    """Directory tar download payload (`DownloadTarResponse`)."""

    tar_b64: str
    file_count: int = 0
    total_bytes: int = 0

    def tar_bytes(self) -> bytes:
        """Decode `tar_b64` into raw `.tar.gz` archive bytes."""
        return decode_b64(self.tar_b64)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> DownloadTarResult:
        return cls(
            tar_b64=str(data.get("tar_b64", "")),
            file_count=int(data.get("file_count", 0)),
            total_bytes=int(data.get("total_bytes", 0)),
        )


@dataclass
class ModifiedFileEntry:
    """Single OverlayFS upperdir modified file entry (`ModifiedFileEntry`)."""

    path: str
    change: FileChangeKind
    size_bytes: int = 0

    @property
    def kind(self) -> FileChangeKind:
        """Alias for `self.change`."""
        return self.change

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> ModifiedFileEntry:
        return cls(
            path=str(data["path"]),
            change=FileChangeKind.normalize(str(data["change"])),
            size_bytes=int(data.get("size_bytes", 0)),
        )


@dataclass
class HttpProxyResult:
    """In-sandbox HTTP proxy response (`HttpProxyResponse`)."""

    status: int
    headers: dict[str, str]
    body: bytes
    body_b64: str

    @property
    def status_code(self) -> int:
        return self.status

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8"))

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> HttpProxyResult:
        b64 = str(data.get("body_b64", ""))
        return cls(
            status=int(data["status"]),
            headers={str(k): str(v) for k, v in (data.get("headers") or {}).items()},
            body=decode_b64(b64),
            body_b64=b64,
        )


@dataclass(frozen=True)
class TransferTicketResult:
    """Short-lived HMAC-SHA256 direct-edge data-plane ticket (`TransferTicketResponse`)."""

    sandbox_id: str
    edge_endpoint: str
    ticket: str
    expires_at_ms: int

    def is_expired(self, *, now_ms: int | None = None, skew_ms: int = 0) -> bool:
        """Return `True` if `expires_at_ms` is positive and `now_ms + skew_ms >= expires_at_ms`."""
        if self.expires_at_ms <= 0:
            return False
        effective_now = int(time.time() * 1000) if now_ms is None else int(now_ms)
        return effective_now + int(skew_ms) >= self.expires_at_ms

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> TransferTicketResult:
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            edge_endpoint=str(data["edge_endpoint"]).rstrip("/"),
            ticket=str(data["ticket"]),
            expires_at_ms=int(data.get("expires_at_ms", 0) or 0),
        )


TransferTicket = TransferTicketResult
