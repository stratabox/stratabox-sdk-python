"""Immutable layer catalog, streaming upload, IAM, and fleet placement client mixin."""

from __future__ import annotations

import asyncio
from collections.abc import (
    AsyncIterator,
    Callable,
    Iterable,
    Iterator,
    Mapping,
)
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from .archive import pack_tar_source
from .constants import (
    DEFAULT_CREATE_TIMEOUT_SECS,
    ROUTE_IAM_PROJECTS,
    ROUTE_IAM_PROJECT_BY_ID,
    ROUTE_IAM_PROJECT_QUOTAS,
    ROUTE_IAM_TOKENS,
    ROUTE_LAYERS,
    ROUTE_LAYERS_IMPORT_OCI,
    ROUTE_LAYERS_UPLOAD,
    ROUTE_LAYER_BY_ID,
    ROUTE_PLACEMENT_SELECT,
    ROUTE_WATCHER_FLEET,
    ROUTE_WATCHER_REGISTER_EDGE,
)
from .errors import InvalidArgumentError, NotFoundError
from ._models_common import GpuMode, _validate_gpu_count
from .models import (
    BackendKind,
    CreateProjectResult,
    DeleteLayerResult,
    FleetSnapshot,
    IssueTokenResult,
    LayerInfo,
    LayerKind,
    Permission,
    PlacementSelectResult,
    Project,
    ProjectQuotas,
    RegisterEdgeResult,
    cpu_cores_to_u32,
    encode_b64,
    timeout_secs_to_ms,
)

_STREAM_END = object()


def _iter_next_or_end(iterator: Iterator[bytes]) -> bytes | object:
    try:
        return next(iterator)
    except StopIteration:
        return _STREAM_END


def _fmt_layer_route(layer_id: str) -> str:
    clean = layer_id.strip()
    if not clean:
        raise InvalidArgumentError("layer_id must not be empty")
    return ROUTE_LAYER_BY_ID.format(id=quote(clean.lstrip("/"), safe="/:"))


class _ClientControlMixin:
    """Layer catalog, streaming layer uploads, nested IAM, and Watcher/Placement APIs."""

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

        async def _request_stream_json(
            self,
            method: str,
            path: str,
            *,
            content_factory: Callable[[], AsyncIterator[bytes]],
            headers: Mapping[str, str] | None = None,
            params: Mapping[str, Any] | None = None,
            timeout: float | None = None,
            add_timeout_grace: bool = False,
            default_edge_id: str | None = None,
            max_retries: int | None = None,
        ) -> Any: ...

    async def list_layers(
        self,
        *,
        kind: LayerKind | str | None = None,
        prefix: str | None = None,
    ) -> list[LayerInfo]:
        """List immutable layers across healthy edges (`GET /v1/layers`)."""
        params: dict[str, str] = {}
        if kind is not None:
            params["kind"] = LayerKind.normalize(kind).value
        if prefix is not None:
            params["prefix"] = prefix
        data = await self._request_json("GET", ROUTE_LAYERS, params=params)
        return [LayerInfo.from_wire(item) for item in (data.get("layers") or [])]

    async def get_layer(self, layer_id: str) -> LayerInfo:
        """Fetch metadata for a single immutable layer (`GET /v1/layers/{id}`)."""
        path = _fmt_layer_route(layer_id)
        data = await self._request_json("GET", path)
        return LayerInfo.from_wire(data)

    async def layer_exists(self, layer_id: str) -> bool:
        """Check whether an immutable layer exists (`HEAD /v1/layers/{id}`)."""
        path = _fmt_layer_route(layer_id)
        try:
            await self._request_json("HEAD", path)
            return True
        except NotFoundError:
            return False

    async def delete_layer(self, layer_id: str) -> DeleteLayerResult:
        """Delete an immutable layer across healthy edges (`DELETE /v1/layers/{id}`)."""
        path = _fmt_layer_route(layer_id)
        data = await self._request_json("DELETE", path)
        return DeleteLayerResult.from_wire(data)

    async def upload_layer(
        self,
        layer_id: str,
        source: str | Path | bytes,
        *,
        kind: LayerKind | str = LayerKind.WORKSPACE,
        overwrite: bool = True,
        timeout: float = DEFAULT_CREATE_TIMEOUT_SECS,
    ) -> LayerInfo:
        """Upload a local directory, `.tar`/`.tar.gz` file, or archive bytes as an immutable layer (`POST /v1/layers`)."""
        if not layer_id or not layer_id.strip():
            raise InvalidArgumentError("layer_id must not be empty")
        timeout_secs_to_ms(timeout)
        archive_bytes = pack_tar_source(source)
        payload: dict[str, Any] = {
            "layer_id": layer_id,
            "kind": LayerKind.normalize(kind).value,
            "archive_b64": encode_b64(archive_bytes),
            "overwrite": bool(overwrite),
        }
        data = await self._request_json(
            "POST",
            ROUTE_LAYERS,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return LayerInfo.from_wire(data)

    async def import_oci_layer(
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
        """Import an OCI image (`docker:<ref>`, local OCI dir, or tarball) as an immutable base layer (`POST /v1/layers/import_oci`)."""
        if not layer_id or not layer_id.strip():
            raise InvalidArgumentError("layer_id must not be empty")
        source_str = str(source).strip()
        if not source_str:
            raise InvalidArgumentError("source must not be empty")
        timeout_secs_to_ms(timeout)
        payload: dict[str, Any] = {
            "layer_id": layer_id,
            "source": source_str,
            "multi_device": bool(multi_device),
            "overwrite": bool(overwrite),
            "pull_if_missing": bool(pull_if_missing),
        }
        if image_ref is not None:
            payload["image_ref"] = image_ref

        data = await self._request_json(
            "POST",
            ROUTE_LAYERS_IMPORT_OCI,
            json_body=payload,
            timeout=timeout,
            add_timeout_grace=True,
        )
        return LayerInfo.from_wire(data)

    async def upload_layer_stream(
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
        """Stream a local `.tar`/`.tar.gz` file or live byte stream to `POST /v1/layers/upload` in O(1) RAM.

        Provide exactly one of `source_path` or `source_stream` (an `AsyncIterator[bytes]` or
        `Iterable[bytes]`); passing neither or both raises `ValueError`.
        """
        if not layer_id or not layer_id.strip():
            raise InvalidArgumentError("layer_id must not be empty")
        norm_format = format.strip().lower()
        if norm_format not in {"rootfs_tar", "oci_tar"}:
            raise InvalidArgumentError(
                f"format must be 'rootfs_tar' or 'oci_tar', got {format!r}"
            )
        timeout_secs_to_ms(timeout)

        if (source_path is None) == (source_stream is None):
            raise ValueError(
                "exactly one of 'source_path' or 'source_stream' must be provided"
            )

        params = {
            "layer_id": layer_id,
            "kind": LayerKind.normalize(kind).value,
            "format": norm_format,
            "overwrite": "true" if overwrite else "false",
        }

        if source_path is not None:
            src = Path(source_path)
            if not src.exists():
                raise FileNotFoundError(f"layer archive does not exist: {src}")
            if not src.is_file():
                raise InvalidArgumentError(f"source_path must be a file, got {src}")

            async def _iter_chunks() -> AsyncIterator[bytes]:
                fp = await asyncio.to_thread(src.open, "rb")
                try:
                    while True:
                        chunk = await asyncio.to_thread(fp.read, 1024 * 1024)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    await asyncio.to_thread(fp.close)

            data = await self._request_stream_json(
                "POST",
                ROUTE_LAYERS_UPLOAD,
                content_factory=_iter_chunks,
                headers={"Content-Type": "application/octet-stream"},
                params=params,
                timeout=timeout,
                add_timeout_grace=True,
            )
            return LayerInfo.from_wire(data)

        assert source_stream is not None
        if isinstance(source_stream, (str, bytes, bytearray, memoryview)):
            raise ValueError(
                "source_stream must be an AsyncIterator[bytes] or Iterable[bytes], "
                f"not {type(source_stream).__name__}"
            )

        if hasattr(source_stream, "__aiter__"):
            async def _iter_live_stream() -> AsyncIterator[bytes]:
                async for chunk in source_stream:  # type: ignore[union-attr]
                    if chunk:
                        yield bytes(chunk)
        else:
            async def _iter_live_stream() -> AsyncIterator[bytes]:
                it = iter(source_stream)  # type: ignore[arg-type]
                while True:
                    chunk = await asyncio.to_thread(_iter_next_or_end, it)
                    if chunk is _STREAM_END:
                        break
                    if chunk:
                        yield bytes(chunk)  # type: ignore[arg-type]

        data = await self._request_stream_json(
            "POST",
            ROUTE_LAYERS_UPLOAD,
            content_factory=_iter_live_stream,
            headers={"Content-Type": "application/octet-stream"},
            params=params,
            timeout=timeout,
            add_timeout_grace=True,
            max_retries=0,
        )
        return LayerInfo.from_wire(data)

    async def create_project(
        self,
        name: str,
        quotas: ProjectQuotas | Mapping[str, Any],
        parent_project_id: str | None = None,
        permissions: Iterable[str | Permission] | None = None,
        issue_initial_token: bool = False,
        project_id: str | None = None,
    ) -> CreateProjectResult:
        """Create a root or nested child IAM project (`POST /v1/iam/projects`)."""
        payload: dict[str, Any] = {
            "name": name,
            "quotas": ProjectQuotas.coerce_wire(quotas),
            "issue_initial_token": bool(issue_initial_token),
        }
        if project_id is not None:
            payload["project_id"] = project_id
        if parent_project_id is not None:
            payload["parent_project_id"] = parent_project_id
        if permissions is not None:
            payload["permissions"] = sorted(
                {Permission.normalize(p).value for p in permissions}
            )

        data = await self._request_json("POST", ROUTE_IAM_PROJECTS, json_body=payload)
        return CreateProjectResult.from_wire(data)

    async def get_project(self, project_id: str) -> Project:
        """Inspect an IAM project and its live usage (`GET /v1/iam/projects/{project_id}`)."""
        path = ROUTE_IAM_PROJECT_BY_ID.format(project_id=quote(project_id, safe=""))
        data = await self._request_json("GET", path)
        return Project.from_wire(data)

    async def update_project_quotas(
        self,
        project_id: str,
        quotas: ProjectQuotas | Mapping[str, Any],
    ) -> Project:
        """Update quotas on an IAM project (`PATCH /v1/iam/projects/{project_id}/quotas`)."""
        path = ROUTE_IAM_PROJECT_QUOTAS.format(project_id=quote(project_id, safe=""))
        payload = {"quotas": ProjectQuotas.coerce_wire(quotas)}
        data = await self._request_json("PATCH", path, json_body=payload)
        return Project.from_wire(data)

    async def issue_token(
        self,
        project_id: str,
        principal: str = "sdk-client",
        permissions: Iterable[str | Permission] | None = None,
        ttl_secs: int | None = None,
    ) -> IssueTokenResult:
        """Issue a scoped bearer token for `project_id` (`POST /v1/iam/tokens`)."""
        payload: dict[str, Any] = {
            "project_id": project_id,
            "principal": principal,
        }
        if permissions is not None:
            payload["permissions"] = sorted(
                {Permission.normalize(p).value for p in permissions}
            )
        if ttl_secs is not None:
            payload["ttl_secs"] = int(ttl_secs)

        data = await self._request_json("POST", ROUTE_IAM_TOKENS, json_body=payload)
        return IssueTokenResult.from_wire(data)

    async def get_fleet_snapshot(self) -> FleetSnapshot:
        """Fetch the current Watcher cluster snapshot (`GET /v1/watcher/fleet`)."""
        data = await self._request_json("GET", ROUTE_WATCHER_FLEET)
        return FleetSnapshot.from_wire(data)

    async def register_edge(
        self,
        edge_id: str,
        endpoint: str,
        is_cloud: bool = False,
    ) -> RegisterEdgeResult:
        """Register an `edge` node with Watcher (`POST /v1/watcher/edges/register`)."""
        payload = {
            "edge_id": edge_id,
            "endpoint": endpoint,
            "is_cloud": bool(is_cloud),
        }
        data = await self._request_json("POST", ROUTE_WATCHER_REGISTER_EDGE, json_body=payload)
        return RegisterEdgeResult.from_wire(data)

    async def select_placement(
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
        """Query Placement Engine directly (`POST /v1/placement/select`)."""
        payload: dict[str, Any] = {
            "backend": BackendKind.from_code(backend).value,
            "gpu_mode": GpuMode.normalize(gpu_mode).value,
            "hardware_tags": list(hardware_tags or []),
            "required_layers": list(required_layers or []),
            "memory_limit_mb": int(memory_limit_mb),
            "cpu_cores_limit": cpu_cores_to_u32(cpu_cores_limit) if cpu_cores_limit else 0,
            "exclude_edges": list(exclude_edges or []),
        }
        if gpu_count is not None:
            payload["gpu_count"] = _validate_gpu_count(gpu_count)
        if required_snapshot_id is not None:
            clean_snap = str(required_snapshot_id).strip()
            if clean_snap:
                payload["required_snapshot_id"] = clean_snap
        data = await self._request_json("POST", ROUTE_PLACEMENT_SELECT, json_body=payload)
        return PlacementSelectResult.from_wire(data)
