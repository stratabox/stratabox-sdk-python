"""Mock transport for layer catalog, batch file write, upperdir diff, and fleet sandbox listing tests."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import httpx


@dataclass
class CatalogMockState:
    layers: dict[str, dict[str, Any]] = field(default_factory=dict)
    layer_archives: dict[str, bytes] = field(default_factory=dict)
    sandboxes: dict[str, dict[str, Any]] = field(default_factory=dict)
    sandbox_files: dict[tuple[str, str], bytes] = field(default_factory=dict)
    sandbox_tars: list[tuple[str, str, bytes]] = field(default_factory=list)
    diff_files: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    requests: list[tuple[str, str, dict[str, str], Any]] = field(default_factory=list)
    next_seq: int = 1


def make_catalog_transport(state: CatalogMockState) -> httpx.MockTransport:
    """Mock control and data-plane transport for layer catalog, batch file, and sandbox listing tests."""

    async def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path
        params = dict(request.url.params)
        body: Any = None
        if request.content:
            body = json.loads(request.content.decode("utf-8"))
        state.requests.append((method, path, params, body))

        if path == "/healthz" and method == "GET":
            return httpx.Response(200, json={"status": "ok"})

        if path == "/v1/layers" and method == "GET":
            items = list(state.layers.values())
            if "kind" in params:
                items = [i for i in items if i["kind"] == params["kind"]]
            if "prefix" in params:
                items = [i for i in items if i["layer_id"].startswith(params["prefix"])]
            return httpx.Response(200, json={"layers": items})

        if path == "/v1/layers" and method == "POST":
            lid = body["layer_id"]
            overwrite = body.get("overwrite", True)
            if not overwrite and lid in state.layers:
                return httpx.Response(
                    409,
                    json={"code": "ALREADY_EXISTS", "message": f"layer {lid} exists"},
                )
            raw = base64.b64decode(body["archive_b64"])
            state.layer_archives[lid] = raw
            doc = {
                "layer_id": lid,
                "kind": body.get("kind", "workspace"),
                "size_bytes": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(),
                "edge_ids": ["edge-01", "edge-02"],
            }
            state.layers[lid] = doc
            return httpx.Response(200, json=doc)

        if path.startswith("/v1/layers/"):
            lid = unquote(path.removeprefix("/v1/layers/"))
            if method == "HEAD":
                if lid in state.layers:
                    return httpx.Response(200)
                return httpx.Response(404)
            if method == "GET":
                doc = state.layers.get(lid)
                if doc is None:
                    return httpx.Response(
                        404,
                        json={"code": "NOT_FOUND", "message": f"layer {lid} not found"},
                    )
                return httpx.Response(200, json=doc)
            if method == "DELETE":
                existed = lid in state.layers
                if existed:
                    del state.layers[lid]
                    state.layer_archives.pop(lid, None)
                return httpx.Response(
                    200,
                    json={
                        "layer_id": lid,
                        "deleted": existed,
                        "deleted_edges": ["edge-01", "edge-02"] if existed else [],
                    },
                )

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
                "base_layer": body.get("base_layer") or body.get("container_image"),
                "workspace_layers": body.get("workspace_layers", []),
                "toolkit_layers": body.get("toolkit_layers", []),
                "network_rules": body.get("network_rules", {}),
                "custom_network_allowlist": body.get("custom_network_allowlist", []),
                "created_at_ms": 1700000000000 + state.next_seq,
                "last_active_at_ms": 1700000000000 + state.next_seq,
            }
            if "idle_auto_pause_ms" in body:
                doc["idle_auto_pause_ms"] = body["idle_auto_pause_ms"]
            state.sandboxes[sbx_id] = doc
            return httpx.Response(200, json=doc)

        if path == "/v1/sandboxes" and method == "GET":
            include_stopped = params.get("include_stopped", "").lower() == "true"
            items = list(state.sandboxes.values())
            if not include_stopped:
                items = [s for s in items if s["state"] != "STOPPED"]
            if "project_id" in params:
                items = [s for s in items if s["project_id"] == params["project_id"]]
            if "state" in params:
                items = [s for s in items if s["state"] == params["state"]]
            if "backend" in params:
                items = [s for s in items if s["backend"] == params["backend"]]
            if "task_id" in params:
                items = [s for s in items if s.get("task_id") == params["task_id"]]
            return httpx.Response(200, json={"sandboxes": items})

        if path == "/v1/sandboxes" and method == "DELETE":
            pid = params.get("project_id")
            if not pid:
                return httpx.Response(
                    400,
                    json={"code": "INVALID_ARGUMENT", "message": "project_id required"},
                )
            stopped_ids: list[str] = []
            for sid, doc in state.sandboxes.items():
                if doc["project_id"] == pid and doc["state"] != "STOPPED":
                    doc["state"] = "STOPPED"
                    stopped_ids.append(sid)
            return httpx.Response(
                200,
                json={"stopped_ids": stopped_ids, "failed": {}},
            )

        if path == "/v1/fncall/invoke" and method == "POST":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": f"fn:{body['language']}\n",
                    "stderr": "",
                    "truncated": False,
                    "compile_duration_ms": 0,
                    "run_duration_ms": 2,
                    "warm_hit": bool(body.get("use_warm_python", False)),
                    "edge_id": "edge-01",
                },
            )

        if path.startswith("/v1/sandboxes/"):
            rest = path.removeprefix("/v1/sandboxes/")
            parts = rest.split("/")
            sbx_id = parts[0]
            sbx = state.sandboxes.get(sbx_id)
            if sbx is None:
                return httpx.Response(
                    404,
                    json={"code": "NOT_FOUND", "message": f"sandbox {sbx_id} not found"},
                )

            if len(parts) == 1 and method == "GET":
                return httpx.Response(200, json=sbx)
            if len(parts) == 1 and method == "DELETE":
                sbx["state"] = "STOPPED"
                return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

            action = "/".join(parts[1:])

            if action == "pause" and method == "POST":
                sbx["state"] = "PAUSED"
                return httpx.Response(
                    200,
                    json={
                        "sandbox_id": sbx_id,
                        "state": "PAUSED",
                        "reclaimed_bytes": 4096,
                        "cgroup_reclaimed_bytes": 4096,
                        "advised_vma_bytes": 8192,
                    },
                )
            if action == "resume" and method == "POST":
                sbx["state"] = "RUNNING"
                return httpx.Response(
                    200,
                    json={
                        "sandbox_id": sbx_id,
                        "state": "RUNNING",
                        "auto_resumed": False,
                        "duration_ms": 2,
                    },
                )
            if action == "pack_diff" and method == "POST":
                return httpx.Response(
                    200,
                    json={
                        "layer_id": body.get("layer_id") or "ws/packed:v1",
                        "layer_kind": body["layer_kind"],
                        "size_bytes": 65536,
                        "scrubbed_entries": len(body.get("scrub_paths") or []),
                    },
                )
            if action == "network_rules" and method == "PATCH":
                sbx["network_rules"] = body["network_rules"]
                sbx["custom_network_allowlist"] = body["custom_network_allowlist"]
                return httpx.Response(
                    200,
                    json={
                        "sandbox_id": sbx_id,
                        "network_rules": sbx["network_rules"],
                        "custom_network_allowlist": sbx["custom_network_allowlist"],
                    },
                )

            if sbx["state"] == "PAUSED":
                sbx["state"] = "RUNNING"

            if action == "exec" and method == "POST":
                return httpx.Response(
                    200,
                    json={
                        "exit_code": 0,
                        "stdout": f"ran:{body['cmd']}\n",
                        "stderr": "",
                        "truncated": False,
                        "duration_ms": 1,
                    },
                )
            if action == "files/write" and method == "POST":
                raw = base64.b64decode(body["content_b64"])
                state.sandbox_files[(sbx_id, body["path"])] = raw
                return httpx.Response(
                    200,
                    json={"path": body["path"], "bytes_written": len(raw)},
                )
            if action == "files/read" and method == "POST":
                raw = state.sandbox_files.get((sbx_id, body["path"]))
                if raw is None:
                    return httpx.Response(
                        404,
                        json={"code": "NOT_FOUND", "message": "file not found"},
                    )
                return httpx.Response(
                    200,
                    json={
                        "path": body["path"],
                        "content_b64": base64.b64encode(raw).decode("ascii"),
                        "size_bytes": len(raw),
                        "truncated": False,
                    },
                )
            if action == "files/batch_write" and method == "POST":
                files_written = 0
                bytes_written = 0
                for entry in body.get("files") or []:
                    raw = base64.b64decode(entry["content_b64"])
                    state.sandbox_files[(sbx_id, entry["path"])] = raw
                    files_written += 1
                    bytes_written += len(raw)
                if body.get("tar_b64"):
                    tar_raw = base64.b64decode(body["tar_b64"])
                    dest_dir = body.get("dest_dir") or "/workspace"
                    state.sandbox_tars.append((sbx_id, dest_dir, tar_raw))
                    with tarfile.open(fileobj=io.BytesIO(tar_raw), mode="r:*") as tf:
                        for member in tf.getmembers():
                            if member.isfile():
                                extracted = tf.extractfile(member)
                                data = extracted.read() if extracted is not None else b""
                                full_path = f"{dest_dir.rstrip('/')}/{member.name.lstrip('/')}"
                                state.sandbox_files[(sbx_id, full_path)] = data
                                files_written += 1
                                bytes_written += len(data)
                return httpx.Response(
                    200,
                    json={
                        "files_written": files_written,
                        "bytes_written": bytes_written,
                    },
                )
            if action == "diff_files" and method == "GET":
                entries = state.diff_files.get(sbx_id, [])
                return httpx.Response(200, json={"files": entries})

        return httpx.Response(
            404,
            json={"code": "NOT_FOUND", "message": f"unhandled {method} {path}"},
        )

    return httpx.MockTransport(handler)
