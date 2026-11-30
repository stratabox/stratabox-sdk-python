"""Mock transport and archive builders for tar extraction, streaming layer upload, and batch group tests."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass, field
from typing import Any

import httpx

from stratabox.constants import ROUTE_LAYERS_UPLOAD


def make_tar_gz(entries: list[tuple[str, str, bytes | str, int]]) -> bytes:
    """Build a `.tar.gz` byte payload from `(kind, name, data_or_linkname, mode)` tuples."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for kind, name, payload, mode in entries:
            info = tarfile.TarInfo(name=name)
            info.mode = mode
            if kind == "file":
                raw = payload.encode("utf-8") if isinstance(payload, str) else payload
                info.type = tarfile.REGTYPE
                info.size = len(raw)
                tf.addfile(info, io.BytesIO(raw))
            elif kind == "dir":
                info.type = tarfile.DIRTYPE
                tf.addfile(info)
            elif kind == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = str(payload)
                tf.addfile(info)
            elif kind == "hardlink":
                info.type = tarfile.LNKTYPE
                info.linkname = str(payload)
                tf.addfile(info)
            elif kind == "fifo":
                info.type = tarfile.FIFOTYPE
                tf.addfile(info)
            else:
                raise ValueError(f"unsupported test tar kind: {kind}")
    return buf.getvalue()


@dataclass
class ExtendedMockState:
    sandboxes: dict[str, dict[str, Any]] = field(default_factory=dict)
    tar_by_source: dict[str, bytes] = field(default_factory=dict)
    uploaded_streams: dict[str, bytes] = field(default_factory=dict)
    files: dict[tuple[str, str], tuple[bytes, int | None]] = field(default_factory=dict)
    requests: list[tuple[str, str, dict[str, str], dict[str, str], Any]] = field(
        default_factory=list
    )
    next_seq: int = 1
    in_flight: int = 0
    peak_in_flight: int = 0
    op_delay: float = 0.0
    fail_sandbox_ids: set[str] = field(default_factory=set)
    refresh_counts: dict[str, int] = field(default_factory=dict)


def make_extended_transport(state: ExtendedMockState) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path
        params = dict(request.url.params)
        headers = {k.lower(): v for k, v in request.headers.items()}

        if path == ROUTE_LAYERS_UPLOAD and method == "POST":
            chunks: list[bytes] = []
            async for chunk in request.stream:
                chunks.append(chunk)
            raw = b"".join(chunks)
            state.requests.append((method, path, params, headers, {"len": len(raw)}))
            lid = params["layer_id"]
            state.uploaded_streams[lid] = raw
            doc: dict[str, Any] = {
                "layer_id": lid,
                "kind": params.get("kind", "workspace"),
                "size_bytes": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(),
                "edge_ids": ["edge-01"],
            }
            if params.get("format") == "oci_tar":
                doc["oci_config"] = {
                    "env": {"PATH": "/usr/bin:/bin"},
                    "working_dir": "/app",
                    "entrypoint": [],
                    "cmd": ["bash"],
                }
            return httpx.Response(200, json=doc)

        body: Any = None
        if request.content:
            body = json.loads(request.content.decode("utf-8"))
        state.requests.append((method, path, params, headers, body))

        if path == "/healthz" and method == "GET":
            return httpx.Response(200, json={"status": "ok", "auth": headers.get("authorization")})

        if path == "/v1/sandboxes" and method == "POST":
            backend = body["backend"]
            short_map = {"container": "ctr", "microvm": "uvm", "fullvm": "vm", "fncall": "fn"}
            uid = f"{state.next_seq:032x}"
            state.next_seq += 1
            sbx_id = f"stratabox-edge-01-{short_map[backend]}-{uid}"
            doc = {
                "sandbox_id": sbx_id,
                "edge_id": "edge-01",
                "backend": backend,
                "state": "RUNNING",
                "project_id": body.get("project_id") or "root",
                "task_id": body.get("task_id"),
                "qos_class": body["qos_class"],
                "memory_limit_mb": body["memory_limit_mb"],
                "cpu_cores_limit": body["cpu_cores_limit"],
                "ttl_running_stop": body["ttl_running_stop"],
                "ttl_max_lifetime": body["ttl_max_lifetime"],
                "init_user": body["init_user"],
                "base_layer": body.get("base_layer"),
                "created_at_ms": 1700000000000,
                "last_active_at_ms": 1700000000000,
            }
            state.sandboxes[sbx_id] = doc
            return httpx.Response(200, json=doc)

        if path.startswith("/v1/sandboxes/"):
            rest = path.removeprefix("/v1/sandboxes/")
            parts = rest.split("/")
            sbx_id = parts[0]
            sbx = state.sandboxes.get(sbx_id)
            if sbx is None:
                return httpx.Response(404, json={"code": "NOT_FOUND", "message": "not found"})

            if len(parts) == 1 and method == "DELETE":
                sbx["state"] = "STOPPED"
                return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

            if len(parts) == 1 and method == "GET":
                state.in_flight += 1
                state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
                try:
                    if state.op_delay > 0:
                        await asyncio.sleep(state.op_delay)
                    if sbx_id in state.fail_sandbox_ids:
                        return httpx.Response(
                            502,
                            json={
                                "code": "SANDBOX_FAILED",
                                "message": f"refresh failed for {sbx_id}",
                                "edge_id": "edge-01",
                            },
                        )
                    state.refresh_counts[sbx_id] = state.refresh_counts.get(sbx_id, 0) + 1
                    sbx["last_active_at_ms"] = 1700000000000 + state.refresh_counts[sbx_id]
                    return httpx.Response(200, json=sbx)
                finally:
                    state.in_flight -= 1

            action = "/".join(parts[1:])

            if action == "pause" and method == "POST":
                sbx["state"] = "PAUSED"
                return httpx.Response(
                    200,
                    json={"sandbox_id": sbx_id, "state": "PAUSED", "reclaimed_bytes": 1024},
                )

            if sbx["state"] == "PAUSED":
                sbx["state"] = "RUNNING"

            if action == "files/download_tar" and method == "POST":
                source_dir = body["source_dir"]
                archive = state.tar_by_source.get(source_dir)
                if archive is None:
                    return httpx.Response(
                        404,
                        json={"code": "NOT_FOUND", "message": f"dir {source_dir} not found"},
                    )
                return httpx.Response(
                    200,
                    json={
                        "tar_b64": base64.b64encode(archive).decode("ascii"),
                        "file_count": 3,
                        "total_bytes": len(archive),
                    },
                )

            if action == "exec" and method == "POST":
                state.in_flight += 1
                state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
                try:
                    if state.op_delay > 0:
                        await asyncio.sleep(state.op_delay)
                    if sbx_id in state.fail_sandbox_ids:
                        return httpx.Response(
                            502,
                            json={
                                "code": "SANDBOX_FAILED",
                                "message": f"exec failed on {sbx_id}",
                                "edge_id": "edge-01",
                            },
                        )
                    return httpx.Response(
                        200,
                        json={
                            "exit_code": 0,
                            "stdout": f"{sbx_id}:{body['cmd']}:{body.get('cwd')}:{body.get('env')}\n",
                            "stderr": "",
                            "truncated": False,
                            "duration_ms": 2,
                        },
                    )
                finally:
                    state.in_flight -= 1

            if action == "files/write" and method == "POST":
                state.in_flight += 1
                state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
                try:
                    if state.op_delay > 0:
                        await asyncio.sleep(state.op_delay)
                    if sbx_id in state.fail_sandbox_ids:
                        return httpx.Response(
                            502,
                            json={
                                "code": "SANDBOX_FAILED",
                                "message": f"write failed on {sbx_id}",
                                "edge_id": "edge-01",
                            },
                        )
                    raw = base64.b64decode(body["content_b64"])
                    state.files[(sbx_id, body["path"])] = (raw, body.get("mode"))
                    return httpx.Response(
                        200,
                        json={"path": body["path"], "bytes_written": len(raw)},
                    )
                finally:
                    state.in_flight -= 1

            if action == "network_rules" and method == "PATCH":
                state.in_flight += 1
                state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
                try:
                    if state.op_delay > 0:
                        await asyncio.sleep(state.op_delay)
                    if sbx_id in state.fail_sandbox_ids:
                        return httpx.Response(
                            502,
                            json={
                                "code": "SANDBOX_FAILED",
                                "message": f"network_rules failed on {sbx_id}",
                                "edge_id": "edge-01",
                            },
                        )
                    rules = dict(body.get("network_rules") or {})
                    allowlist = list(body.get("custom_network_allowlist") or [])
                    sbx["network_rules"] = rules
                    sbx["custom_network_allowlist"] = allowlist
                    return httpx.Response(
                        200,
                        json={
                            "sandbox_id": sbx_id,
                            "network_rules": rules,
                            "custom_network_allowlist": allowlist,
                        },
                    )
                finally:
                    state.in_flight -= 1

            if action == "diff_files" and method == "GET":
                state.in_flight += 1
                state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
                try:
                    if state.op_delay > 0:
                        await asyncio.sleep(state.op_delay)
                    if sbx_id in state.fail_sandbox_ids:
                        return httpx.Response(
                            502,
                            json={
                                "code": "SANDBOX_FAILED",
                                "message": f"diff_files failed on {sbx_id}",
                                "edge_id": "edge-01",
                            },
                        )
                    return httpx.Response(
                        200,
                        json={
                            "files": [
                                {
                                    "path": f"/workspace/{sbx_id}.txt",
                                    "change": "added",
                                    "size_bytes": 42,
                                }
                            ]
                        },
                    )
                finally:
                    state.in_flight -= 1

        return httpx.Response(404, json={"code": "NOT_FOUND", "message": f"unhandled {method} {path}"})

    return httpx.MockTransport(handler)
