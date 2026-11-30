"""Shared wire encoding helpers and protocol enums for `stratabox`."""

from __future__ import annotations

import base64
import math
from collections.abc import Sequence
from enum import StrEnum

from .errors import InvalidArgumentError


def timeout_secs_to_ms(timeout: float) -> int:
    """Convert seconds (`float`) into an unsigned integer millisecond count (`u64`)."""
    if timeout < 0 or math.isnan(timeout) or math.isinf(timeout):
        raise InvalidArgumentError(f"timeout must be a finite non-negative number, got {timeout!r}")
    if timeout == 0:
        return 0
    return max(1, int(round(timeout * 1000.0)))


def cpu_cores_to_u32(cpu_cores_limit: int | float) -> int:
    """Convert Python `int | float` CPU limit into wire `u32` integer cores (`>= 1`)."""
    if isinstance(cpu_cores_limit, bool) or math.isnan(cpu_cores_limit) or math.isinf(cpu_cores_limit):
        raise InvalidArgumentError(f"invalid cpu_cores_limit: {cpu_cores_limit!r}")
    if cpu_cores_limit <= 0:
        raise InvalidArgumentError(f"cpu_cores_limit must be > 0, got {cpu_cores_limit!r}")
    return max(1, int(math.ceil(float(cpu_cores_limit))))


def encode_b64(data: bytes | str) -> str:
    raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
    return base64.b64encode(raw).decode("ascii")


def decode_b64(data_b64: str) -> bytes:
    return base64.b64decode(data_b64)


def _validate_idle_auto_pause_ms(value: int) -> int:
    """Validate optional `idle_auto_pause_ms` wire field (`Option<u64>`)."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidArgumentError(
            f"idle_auto_pause_ms must be a non-negative integer, got {value!r}"
        )
    return int(value)


def _validate_scratch_quota_mb(value: int) -> int:
    """Validate optional `scratch_quota_mb` wire field (`Option<u64>`)."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidArgumentError(
            f"scratch_quota_mb must be a non-negative integer, got {value!r}"
        )
    return int(value)


def normalize_init_dirs(init_dirs: Sequence[str] | None) -> list[str]:
    """Validate and normalize optional `init_dirs` paths for `CreateSandboxRequest`."""
    if not init_dirs:
        return []
    if isinstance(init_dirs, (str, bytes, bytearray)):
        raise InvalidArgumentError(
            f"init_dirs must be a sequence of directory path strings, got {type(init_dirs).__name__}"
        )
    result: list[str] = []
    for entry in init_dirs:
        if not isinstance(entry, str):
            raise InvalidArgumentError(
                f"init_dirs entries must be strings, got {type(entry).__name__}"
            )
        cleaned = entry.strip()
        if cleaned:
            result.append(cleaned)
    return result


def _validate_gpu_count(value: int) -> int:
    """Validate optional `gpu_count` wire field (`Option<u32>`, `>= 1`)."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise InvalidArgumentError(
            f"gpu_count must be a positive integer (>= 1), got {value!r}"
        )
    return int(value)


def _validate_knowledge_cutoff(value: str) -> str:
    """Validate optional `knowledge_cutoff` ISO-8601 date/timestamp string."""
    if not isinstance(value, str):
        raise InvalidArgumentError(
            f"knowledge_cutoff must be an ISO-8601 date/timestamp string, got {type(value).__name__}"
        )
    cleaned = value.strip()
    if not cleaned:
        raise InvalidArgumentError("knowledge_cutoff must not be empty")
    return cleaned


def normalize_blocked_repos(blocked_repos: Sequence[str] | None) -> list[str]:
    """Validate and normalize optional `blocked_repos` patterns for `CreateSandboxRequest`."""
    if not blocked_repos:
        return []
    if isinstance(blocked_repos, (str, bytes, bytearray)):
        raise InvalidArgumentError(
            f"blocked_repos must be a sequence of repository strings, got {type(blocked_repos).__name__}"
        )
    result: list[str] = []
    for entry in blocked_repos:
        if not isinstance(entry, str):
            raise InvalidArgumentError(
                f"blocked_repos entries must be strings, got {type(entry).__name__}"
            )
        cleaned = entry.strip()
        if cleaned:
            result.append(cleaned)
    return result


def _resolve_cpu_limits(
    cpu_cores_limit: int | float,
    cpu_millicores: int | None,
) -> tuple[int, int]:
    """Resolve `(cpu_cores_limit, cpu_millicores)` wire integers (`u32`, `u32`)."""
    if cpu_millicores is not None:
        if isinstance(cpu_millicores, bool) or not isinstance(cpu_millicores, int) or cpu_millicores <= 0:
            raise InvalidArgumentError(
                f"cpu_millicores must be a positive integer, got {cpu_millicores!r}"
            )
        millicores = int(cpu_millicores)
        cores = max(1, (millicores + 999) // 1000)
        return cores, millicores

    cores = cpu_cores_to_u32(cpu_cores_limit)
    millicores = max(100, int(round(float(cpu_cores_limit) * 1000.0)))
    return cores, millicores


class BackendKind(StrEnum):
    """Sandbox execution backend (`stratabox_proto::models::BackendKind`)."""

    FNCALL = "fncall"
    CONTAINER = "container"
    MICROVM = "microvm"
    FULLVM = "fullvm"

    @property
    def short_code(self) -> str:
        return _BACKEND_SHORT_CODES[self]

    @classmethod
    def from_code(cls, value: str | BackendKind) -> BackendKind:
        if isinstance(value, cls):
            return value
        norm = value.strip().lower()
        mapped = _BACKEND_LOOKUP.get(norm)
        if mapped is None:
            raise ValueError(f"unknown backend '{value}'")
        return mapped


_BACKEND_SHORT_CODES: dict[BackendKind, str] = {
    BackendKind.FNCALL: "fn",
    BackendKind.CONTAINER: "ctr",
    BackendKind.MICROVM: "uvm",
    BackendKind.FULLVM: "vm",
}

_BACKEND_LOOKUP: dict[str, BackendKind] = {
    "fn": BackendKind.FNCALL,
    "fncall": BackendKind.FNCALL,
    "fn_call": BackendKind.FNCALL,
    "ctr": BackendKind.CONTAINER,
    "container": BackendKind.CONTAINER,
    "uvm": BackendKind.MICROVM,
    "microvm": BackendKind.MICROVM,
    "micro_vm": BackendKind.MICROVM,
    "vm": BackendKind.FULLVM,
    "fullvm": BackendKind.FULLVM,
    "full_vm": BackendKind.FULLVM,
}


class QoSClass(StrEnum):
    """Two-layer CPU Quality-of-Service class (`LS` | `BE`)."""

    LS = "LS"
    BE = "BE"

    @classmethod
    def normalize(cls, value: str | QoSClass) -> QoSClass:
        if isinstance(value, cls):
            return value
        norm = value.strip().upper()
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(f"qos_class must be 'LS' or 'BE', got {value!r}") from exc


class SandboxState(StrEnum):
    """Stateful sandbox lifecycle states (`stratabox_proto::models::SandboxState`)."""

    CREATING = "CREATING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    FAILED = "FAILED"

    @property
    def is_terminal(self) -> bool:
        return self in (SandboxState.STOPPED, SandboxState.FAILED)

    @classmethod
    def normalize(cls, value: str | SandboxState) -> SandboxState:
        if isinstance(value, cls):
            return value
        return cls(value.strip().upper())


class LayerKind(StrEnum):
    """Immutable composable layer kind (`base`, `workspace`, `toolkit`)."""

    BASE = "base"
    WORKSPACE = "workspace"
    TOOLKIT = "toolkit"

    @classmethod
    def normalize(cls, value: str | LayerKind) -> LayerKind:
        if isinstance(value, cls):
            return value
        norm = value.strip().lower()
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(
                f"layer_kind must be 'base', 'workspace', or 'toolkit', got {value!r}"
            ) from exc


class GpuMode(StrEnum):
    """GPU execution mode for stateful `Container` sandboxes and `FnCall` workers (`none`, `shared`, `exclusive_mig`)."""

    NONE = "none"
    SHARED = "shared"
    EXCLUSIVE_MIG = "exclusive_mig"

    @classmethod
    def normalize(cls, value: str | GpuMode) -> GpuMode:
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise InvalidArgumentError(
                f"gpu_mode must be 'none', 'shared', or 'exclusive_mig', got {value!r}"
            )
        norm = value.strip().lower()
        if norm == "mig":
            return cls.EXCLUSIVE_MIG
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(
                f"gpu_mode must be 'none', 'shared', or 'exclusive_mig', got {value!r}"
            ) from exc


class StreamChannel(StrEnum):
    """Interactive streaming frame channel (`stratabox_proto::models::StreamChannel`)."""

    STDIN = "stdin"
    STDOUT = "stdout"
    STDERR = "stderr"
    EXIT = "exit"
    ERROR = "error"


class Permission(StrEnum):
    """IAM permission wire identifiers (`stratabox_proto::iam::Permission`)."""

    CREATE = "create"
    DELETE = "delete"
    PAUSE = "pause"
    PACK_DIFF = "pack_diff"
    MANAGE_SUBPROJECT = "manage_subproject"
    UPDATE_NETWORK = "update_network"
    FN_CALL = "fn_call"
    FNCALL = "fn_call"

    @classmethod
    def normalize(cls, value: str | Permission) -> Permission:
        if isinstance(value, cls):
            return value
        norm = value.strip().lower()
        if norm == "fncall":
            return cls.FN_CALL
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(f"unknown IAM permission {value!r}") from exc


class FileChangeKind(StrEnum):
    """OverlayFS upperdir file modification kind (`stratabox_proto::models::FileChangeKind`)."""

    ADDED = "added"
    MODIFIED = "modified"
    DELETED = "deleted"
    OPAQUE_DIR = "opaque_dir"

    @classmethod
    def normalize(cls, value: str | FileChangeKind) -> FileChangeKind:
        if isinstance(value, cls):
            return value
        norm = value.strip().lower()
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(
                "file change kind must be 'added', 'modified', 'deleted', or 'opaque_dir', "
                f"got {value!r}"
            ) from exc


class SnapshotKind(StrEnum):
    """VM snapshot capture kind (`stratabox_proto::models::SnapshotKind`)."""

    FULL = "full"
    DIFF = "diff"

    @classmethod
    def normalize(cls, value: str | SnapshotKind) -> SnapshotKind:
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise InvalidArgumentError(f"snapshot_kind must be 'full' or 'diff', got {value!r}")
        norm = value.strip().lower()
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(
                f"snapshot_kind must be 'full' or 'diff', got {value!r}"
            ) from exc


class SnapshotRestoreMode(StrEnum):
    """VM snapshot memory restoration backend (`stratabox_proto::models::SnapshotRestoreMode`)."""

    AUTO = "auto"
    FILE = "file"
    UFFD = "uffd"

    @classmethod
    def normalize(cls, value: str | SnapshotRestoreMode) -> SnapshotRestoreMode:
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise InvalidArgumentError(
                f"restore_mode must be 'auto', 'file', or 'uffd', got {value!r}"
            )
        norm = value.strip().lower()
        try:
            return cls(norm)
        except ValueError as exc:
            raise InvalidArgumentError(
                f"restore_mode must be 'auto', 'file', or 'uffd', got {value!r}"
            ) from exc
