"""Canonical protocol constants and REST route templates matching `crates/stratabox-proto`."""

from __future__ import annotations

# Concrete production constants & protocol defaults from `stratabox_proto::constants`
COMPACTION_THRESHOLD_BYTES: int = 3 * 1024 * 1024 * 1024
ON_DEMAND_CHUNK_BYTES: int = 256 * 1024
BALLOON_FPR_ORDER: int = 9
BALLOON_FPR_BLOCK_BYTES: int = (1 << BALLOON_FPR_ORDER) * 4096
VIRTIO_PMEM_STRUCT_PAGE_RATIO_DENOM: int = 64

DEFAULT_MAX_STDOUT_BYTES: int = 16 * 1024 * 1024
DEFAULT_FILE_WRITE_CHUNK_BYTES: int = 16 * 1024 * 1024
DEFAULT_FILE_READ_CHUNK_BYTES: int = 16 * 1024 * 1024
MAX_RPC_FRAME_BYTES: int = 64 * 1024 * 1024
CLOUD_BURST_UTIL_THRESHOLD: float = 0.80
XFS_IOC_SWAPEXT_CMD: int = 0x586D

DEFAULT_MEMORY_LIMIT_MB: int = 4096
DEFAULT_CPU_CORES_LIMIT: int = 4
DEFAULT_TTL_RUNNING_STOP_SECS: int = 300
DEFAULT_TTL_MAX_LIFETIME_SECS: int = 14_400

DEFAULT_CREATE_TIMEOUT_SECS: float = 120.0
DEFAULT_EXEC_TIMEOUT_SECS: float = 60.0
DEFAULT_HTTP_PROXY_TIMEOUT_SECS: float = 30.0
DEFAULT_CLIENT_TIMEOUT_SECS: float = 60.0
DEFAULT_TIMEOUT_GRACE_SECS: float = 5.0

DEFAULT_CREATE_TIMEOUT_MS: int = 120_000
DEFAULT_EXEC_TIMEOUT_MS: int = 60_000
DEFAULT_HTTP_PROXY_TIMEOUT_MS: int = 30_000

DEFAULT_INIT_USER: str = "root"
DEFAULT_SESSION_ID: str = "default"
DEFAULT_ROOT_TOKEN: str = "stratabox-root-token"
DEFAULT_STRATABOX_ENDPOINT: str = "http://127.0.0.1:18080"
DEFAULT_STRATABOX_TOKEN: str = DEFAULT_ROOT_TOKEN
DEFAULT_PREVIEW_DOMAIN: str = "sandbox.localhost"
ENV_STRATABOX_ENDPOINT: str = "STRATABOX_ENDPOINT"
ENV_STRATABOX_TOKEN: str = "STRATABOX_TOKEN"
ENV_STRATABOX_PREVIEW_DOMAIN: str = "STRATABOX_PREVIEW_DOMAIN"

SANDBOX_ID_PREFIX: str = "stratabox-"

# P99 Tail-Latency Diagnostic Telemetry & Direct-Edge Transfer Headers
HEADER_PLACEMENT_RETRIES: str = "x-stratabox-placement-retries"
HEADER_AUTO_RESUMED: str = "x-stratabox-auto-resumed"
HEADER_AUTO_RESUME_MS: str = "x-stratabox-auto-resume-ms"
HEADER_TRANSFER_TICKET: str = "x-stratabox-transfer-ticket"

# Public Ingress & Control Plane Routes (`stratabox_proto::routes`)
ROUTE_HEALTHZ: str = "/healthz"

ROUTE_IAM_PROJECTS: str = "/v1/iam/projects"
ROUTE_IAM_PROJECT_BY_ID: str = "/v1/iam/projects/{project_id}"
ROUTE_IAM_PROJECT_QUOTAS: str = "/v1/iam/projects/{project_id}/quotas"
ROUTE_IAM_TOKENS: str = "/v1/iam/tokens"
ROUTE_IAM_AUTHORIZE: str = "/v1/iam/authorize"

ROUTE_WATCHER_FLEET: str = "/v1/watcher/fleet"
ROUTE_WATCHER_REGISTER_EDGE: str = "/v1/watcher/edges/register"
ROUTE_PLACEMENT_SELECT: str = "/v1/placement/select"

ROUTE_SANDBOXES: str = "/v1/sandboxes"
ROUTE_SANDBOX_BY_ID: str = "/v1/sandboxes/{id}"
ROUTE_SANDBOX_EXEC: str = "/v1/sandboxes/{id}/exec"
ROUTE_SANDBOX_STREAM_START: str = "/v1/sandboxes/{id}/stream/start"
ROUTE_SANDBOX_STREAM_INPUT: str = "/v1/sandboxes/{id}/stream/input"
ROUTE_SANDBOX_STREAM_POLL: str = "/v1/sandboxes/{id}/stream/poll"
ROUTE_SANDBOX_STREAM_KILL: str = "/v1/sandboxes/{id}/stream/kill"
ROUTE_SANDBOX_FILE_READ: str = "/v1/sandboxes/{id}/files/read"
ROUTE_SANDBOX_FILE_WRITE: str = "/v1/sandboxes/{id}/files/write"
ROUTE_SANDBOX_FILE_LIST: str = "/v1/sandboxes/{id}/files/list"
ROUTE_SANDBOX_FILE_STAT: str = "/v1/sandboxes/{id}/files/stat"
ROUTE_SANDBOX_FILE_DELETE: str = "/v1/sandboxes/{id}/files/delete"
ROUTE_SANDBOX_FILES_BATCH_WRITE: str = "/v1/sandboxes/{id}/files/batch_write"
ROUTE_SANDBOX_FILES_DOWNLOAD_TAR: str = "/v1/sandboxes/{id}/files/download_tar"
ROUTE_SANDBOX_FILE_RAW: str = "/v1/sandboxes/{id}/files/raw"
ROUTE_SANDBOX_TAR_STREAM: str = "/v1/sandboxes/{id}/files/tar_stream"
ROUTE_SANDBOX_TRANSFER_TICKET: str = "/v1/sandboxes/{id}/transfer_ticket"
ROUTE_EDGE_SANDBOX_FILE_RAW: str = "/v1/edge/sandboxes/{id}/files/raw"
ROUTE_EDGE_SANDBOX_TAR_STREAM: str = "/v1/edge/sandboxes/{id}/files/tar_stream"
ROUTE_SANDBOX_DIFF_FILES: str = "/v1/sandboxes/{id}/diff_files"
ROUTE_SANDBOX_HTTP_PROXY: str = "/v1/sandboxes/{id}/http"
ROUTE_SANDBOX_SESSION_CLOSE: str = "/v1/sandboxes/{id}/sessions/{session_id}/close"
ROUTE_SANDBOX_PAUSE: str = "/v1/sandboxes/{id}/pause"
ROUTE_SANDBOX_RESUME: str = "/v1/sandboxes/{id}/resume"
ROUTE_SANDBOX_PACK_DIFF: str = "/v1/sandboxes/{id}/pack_diff"
ROUTE_SANDBOX_FORK: str = "/v1/sandboxes/{id}/fork"
ROUTE_SANDBOX_PTY_WS: str = "/v1/sandboxes/{id}/pty"
ROUTE_SANDBOX_NETWORK_RULES: str = "/v1/sandboxes/{id}/network_rules"
ROUTE_FNCALL_INVOKE: str = "/v1/fncall/invoke"

ROUTE_LAYERS: str = "/v1/layers"
ROUTE_LAYER_BY_ID: str = "/v1/layers/{id}"
ROUTE_LAYERS_IMPORT_OCI: str = "/v1/layers/import_oci"
ROUTE_LAYERS_UPLOAD: str = "/v1/layers/upload"

ROUTE_SANDBOX_SNAPSHOTS: str = "/v1/sandboxes/{id}/snapshots"
ROUTE_SNAPSHOTS: str = "/v1/snapshots"
ROUTE_SNAPSHOT_BY_ID: str = "/v1/snapshots/{snapshot_id}"
ROUTE_SNAPSHOT_CLONE: str = "/v1/snapshots/{snapshot_id}/clone"
