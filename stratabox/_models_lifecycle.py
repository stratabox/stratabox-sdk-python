"""Interactive streaming, sandbox lifecycle, and immutable layer catalog models."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from ._models_common import (
    LayerKind,
    SandboxState,
    StreamChannel,
    decode_b64,
)


@dataclass
class StreamStartResult:
    """Interactive stream handle metadata (`StreamStartResponse`)."""

    stream_id: str
    session_id: str

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StreamStartResult:
        return cls(
            stream_id=str(data["stream_id"]),
            session_id=str(data["session_id"]),
        )


@dataclass
class StreamInputResult:
    """Stdin write acknowledgement (`StreamInputResponse`)."""

    accepted: bool

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StreamInputResult:
        return cls(accepted=bool(data.get("accepted", False)))


@dataclass
class StreamFrame:
    """Single interactive stream output or exit frame (`StreamFrame`)."""

    seq: int
    channel: StreamChannel
    data_b64: str | None = None
    exit_code: int | None = None
    eof: bool = False

    @property
    def data(self) -> bytes:
        if self.data_b64 is None:
            return b""
        return decode_b64(self.data_b64)

    @property
    def text(self) -> str:
        return self.data.decode("utf-8", errors="replace")

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StreamFrame:
        raw_exit = data.get("exit_code")
        return cls(
            seq=int(data["seq"]),
            channel=StreamChannel(str(data["channel"]).lower()),
            data_b64=data.get("data_b64"),
            exit_code=int(raw_exit) if raw_exit is not None else None,
            eof=bool(data.get("eof", False)),
        )


@dataclass
class StreamPollResult:
    """Polled batch of interactive stream frames (`StreamPollResponse`)."""

    stream_id: str
    frames: list[StreamFrame]
    done: bool
    truncated: bool = False

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StreamPollResult:
        return cls(
            stream_id=str(data["stream_id"]),
            frames=[StreamFrame.from_wire(f) for f in (data.get("frames") or [])],
            done=bool(data.get("done", False)),
            truncated=bool(data.get("truncated", False)),
        )


@dataclass
class StreamKillResult:
    """Interactive stream kill acknowledgement (`StreamKillResponse`)."""

    stream_id: str
    killed: bool

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StreamKillResult:
        return cls(
            stream_id=str(data["stream_id"]),
            killed=bool(data.get("killed", False)),
        )


@dataclass
class CloseSessionResult:
    """Session teardown summary (`CloseSessionResponse`)."""

    session_id: str
    closed: bool
    killed_processes: int = 0

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> CloseSessionResult:
        return cls(
            session_id=str(data["session_id"]),
            closed=bool(data.get("closed", False)),
            killed_processes=int(data.get("killed_processes", 0)),
        )


@dataclass
class PauseResult:
    """Sandbox pause response (`PauseResponse`)."""

    sandbox_id: str
    state: SandboxState
    reclaimed_bytes: int
    cgroup_reclaimed_bytes: int = 0
    advised_vma_bytes: int = 0

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> PauseResult:
        raw_reclaimed = data.get("reclaimed_bytes")
        reclaimed = int(raw_reclaimed) if raw_reclaimed is not None else 0
        raw_cgroup = data.get("cgroup_reclaimed_bytes")
        cgroup_reclaimed = int(raw_cgroup) if raw_cgroup is not None else reclaimed
        raw_advised = data.get("advised_vma_bytes")
        advised_vma = int(raw_advised) if raw_advised is not None else 0
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            state=SandboxState.normalize(str(data["state"])),
            reclaimed_bytes=reclaimed,
            cgroup_reclaimed_bytes=cgroup_reclaimed,
            advised_vma_bytes=advised_vma,
        )


@dataclass
class ResumeResult:
    """Sandbox resume response (`ResumeResponse`)."""

    sandbox_id: str
    state: SandboxState
    auto_resumed: bool
    duration_ms: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> ResumeResult:
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            state=SandboxState.normalize(str(data["state"])),
            auto_resumed=bool(data.get("auto_resumed", False)),
            duration_ms=int(data.get("duration_ms", 0)),
        )


@dataclass
class StopSandboxResult:
    """Sandbox stop response (`StopSandboxResponse`)."""

    sandbox_id: str
    state: SandboxState

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> StopSandboxResult:
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            state=SandboxState.normalize(str(data["state"])),
        )


@dataclass
class PackDiffResult:
    """Environment checkpointing response (`PackDiffResponse`)."""

    layer_id: str
    layer_kind: LayerKind
    size_bytes: int
    scrubbed_entries: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> PackDiffResult:
        return cls(
            layer_id=str(data["layer_id"]),
            layer_kind=LayerKind.normalize(str(data.get("layer_kind", "workspace"))),
            size_bytes=int(data.get("size_bytes", 0)),
            scrubbed_entries=int(data.get("scrubbed_entries", 0)),
        )


@dataclass
class UpdateNetworkRulesResult:
    """Hot-updated firewall policy response (`UpdateNetworkRulesResponse`)."""

    sandbox_id: str
    network_rules: dict[str, bool]
    custom_network_allowlist: list[str] = field(default_factory=list)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> UpdateNetworkRulesResult:
        return cls(
            sandbox_id=str(data["sandbox_id"]),
            network_rules={str(k): bool(v) for k, v in (data.get("network_rules") or {}).items()},
            custom_network_allowlist=list(data.get("custom_network_allowlist") or []),
        )


@dataclass
class OciRuntimeConfig:
    """OCI image runtime defaults (`stratabox_proto::models::OciRuntimeConfig`)."""

    env: dict[str, str] = field(default_factory=dict)
    working_dir: str | None = None
    user: str | None = None
    entrypoint: list[str] = field(default_factory=list)
    cmd: list[str] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)
    architecture: str | None = None
    os: str | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> OciRuntimeConfig:
        raw_env = data.get("env")
        parsed_env: dict[str, str] = {}
        if isinstance(raw_env, Mapping):
            parsed_env = {str(k): str(v) for k, v in raw_env.items()}
        elif isinstance(raw_env, (list, tuple)):
            for entry in raw_env:
                key, _, val = str(entry).partition("=")
                if key:
                    parsed_env[key] = val

        raw_wd = data.get("working_dir")
        raw_user = data.get("user")
        raw_arch = data.get("architecture")
        raw_os = data.get("os")
        return cls(
            env=parsed_env,
            working_dir=str(raw_wd) if raw_wd is not None else None,
            user=str(raw_user) if raw_user is not None else None,
            entrypoint=[str(x) for x in (data.get("entrypoint") or [])],
            cmd=[str(x) for x in (data.get("cmd") or [])],
            labels={str(k): str(v) for k, v in (data.get("labels") or {}).items()},
            architecture=str(raw_arch) if raw_arch is not None else None,
            os=str(raw_os) if raw_os is not None else None,
        )

    def to_wire(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "env": {str(k): str(v) for k, v in self.env.items()},
            "entrypoint": [str(x) for x in self.entrypoint],
            "cmd": [str(x) for x in self.cmd],
        }
        if self.working_dir is not None:
            payload["working_dir"] = self.working_dir
        if self.user is not None:
            payload["user"] = self.user
        if self.labels:
            payload["labels"] = {str(k): str(v) for k, v in self.labels.items()}
        if self.architecture is not None:
            payload["architecture"] = self.architecture
        if self.os is not None:
            payload["os"] = self.os
        return payload


@dataclass
class LayerInfo:
    """Immutable layer catalog metadata (`stratabox_proto::models::LayerInfo`)."""

    layer_id: str
    kind: LayerKind
    size_bytes: int
    sha256: str
    edge_ids: list[str] = field(default_factory=list)
    oci_config: OciRuntimeConfig | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> LayerInfo:
        raw_oci = data.get("oci_config")
        return cls(
            layer_id=str(data["layer_id"]),
            kind=LayerKind.normalize(str(data.get("kind", "workspace"))),
            size_bytes=int(data.get("size_bytes", 0)),
            sha256=str(data.get("sha256", "")),
            edge_ids=[str(e) for e in (data.get("edge_ids") or [])],
            oci_config=(
                OciRuntimeConfig.from_wire(raw_oci) if isinstance(raw_oci, Mapping) else None
            ),
        )


@dataclass
class DeleteLayerResult:
    """Layer deletion response (`stratabox_proto::models::DeleteLayerResponse`)."""

    layer_id: str
    deleted: bool
    deleted_edges: list[str] = field(default_factory=list)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> DeleteLayerResult:
        return cls(
            layer_id=str(data["layer_id"]),
            deleted=bool(data.get("deleted", False)),
            deleted_edges=[str(e) for e in (data.get("deleted_edges") or [])],
        )


@dataclass
class BatchStopResult:
    """Batch sandbox stop response (`stratabox_proto::models::BatchStopSandboxesResponse`)."""

    stopped_ids: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)

    @property
    def stopped_count(self) -> int:
        """Number of sandboxes successfully stopped in this batch."""
        return len(self.stopped_ids)

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> BatchStopResult:
        return cls(
            stopped_ids=[str(s) for s in (data.get("stopped_ids") or [])],
            failed={str(k): str(v) for k, v in (data.get("failed") or {}).items()},
        )
