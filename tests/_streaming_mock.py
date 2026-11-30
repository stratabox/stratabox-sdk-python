"""Mock transport for OCI layer import, streaming layer upload, chunked file I/O, and stream termination tests."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

import httpx

from stratabox.constants import ROUTE_LAYERS_IMPORT_OCI, ROUTE_LAYERS_UPLOAD


@dataclass
class StreamingMockState:
    sandboxes: dict[str, dict[str, Any]] = field(default_factory=dict)
    files: dict[tuple[str, str], tuple[bytes, int]] = field(default_factory=dict)
    layers: dict[str, dict[str, Any]] = field(default_factory=dict)
    uploaded_layer_bytes: dict[str, bytes] = field(default_factory=dict)
    streams: dict[str, dict[str, Any]] = field(default_factory=dict)
    killed_streams: list[tuple[str, int]] = field(default_factory=list)
    requests: list[tuple[str, str, dict[str, str], Any]] = field(default_factory=list)
    server_read_cap: int | None = None
    fail_upload_attempts: int = 0
    upload_attempts: int = 0
    next_seq: int = 1


def make_streaming_transport(state: StreamingMockState) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path
        params = dict(request.url.params)

        if path == ROUTE_LAYERS_UPLOAD and method == "POST":
            raw_body = await request.aread()
            state.upload_attempts += 1
            state.requests.append(
                (
                    method,
                    path,
                    params,
                    {
                        "content_type": request.headers.get("content-type"),
                        "len": len(raw_body),
                        "timeout": dict(request.extensions.get("timeout", {})),
                    },
                )
            )
            if state.upload_attempts <= state.fail_upload_attempts:
                return httpx.Response(
                    503,
                    json={"code": "RESOURCE_EXHAUSTED", "message": "temporary edge busy"},
                )

            lid = params["layer_id"]
            overwrite = params.get("overwrite", "true").lower() == "true"
            if not overwrite and lid in state.layers:
                return httpx.Response(
                    409,
                    json={"code": "ALREADY_EXISTS", "message": f"layer {lid} exists"},
                )
            state.uploaded_layer_bytes[lid] = raw_body
            doc: dict[str, Any] = {
                "layer_id": lid,
                "kind": params.get("kind", "workspace"),
                "size_bytes": len(raw_body),
                "sha256": hashlib.sha256(raw_body).hexdigest(),
                "edge_ids": ["edge-01"],
            }
            if params.get("format") == "oci_tar":
                doc["oci_config"] = {
                    "env": {"PATH": "/usr/local/bin:/usr/bin:/bin", "PYTHONUNBUFFERED": "1"},
                    "working_dir": "/app",
                    "user": "1000:1000",
                    "entrypoint": ["/bin/sh", "-c"],
                    "cmd": ["python3"],
                    "labels": {"org.opencontainers.image.title": "eval-task"},
                    "architecture": "amd64",
                    "os": "linux",
                }
            state.layers[lid] = doc
            return httpx.Response(200, json=doc)

        body: Any = None
        if request.content:
            body = json.loads(request.content.decode("utf-8"))
        state.requests.append((method, path, params, body))

        if path == ROUTE_LAYERS_IMPORT_OCI and method == "POST":
            lid = body["layer_id"]
            overwrite = body.get("overwrite", True)
            if not overwrite and lid in state.layers:
                return httpx.Response(
                    409,
                    json={"code": "ALREADY_EXISTS", "message": f"layer {lid} exists"},
                )
            doc = {
                "layer_id": lid,
                "kind": "base",
                "size_bytes": 12_345_678,
                "sha256": "a" * 64,
                "edge_ids": ["edge-01"],
                "oci_config": {
                    "env": {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
                    "working_dir": "/testbed",
                    "user": "appuser",
                    "entrypoint": ["/usr/bin/env"],
                    "cmd": ["bash"],
                    "labels": {"vendor": "stratabox"},
                    "architecture": "amd64",
                    "os": "linux",
                },
            }
            state.layers[lid] = doc
            return httpx.Response(200, json=doc)

        if path == "/v1/fncall/invoke" and method == "POST":
            env = body.get("env") or {}
            ret_files = bool(body.get("return_workspace_files", False))
            out_b64: dict[str, str] = {}
            if ret_files:
                out_b64 = {
                    "logs/verifier/reward.txt": base64.b64encode(b"1.0\n").decode("ascii"),
                    "artifacts/blob.bin": base64.b64encode(b"\x00\x01\xff\xfe").decode("ascii"),
                }
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": f"env_keys={sorted(env.keys())}\n",
                    "stderr": "",
                    "truncated": False,
                    "compile_duration_ms": 0,
                    "run_duration_ms": 3,
                    "warm_hit": bool(body.get("use_warm_python", False)),
                    "edge_id": "edge-01",
                    "output_files_b64": out_b64,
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
                "base_layer": body.get("base_layer"),
                "created_at_ms": 1,
                "last_active_at_ms": 1,
            }
            state.sandboxes[sbx_id] = doc
            return httpx.Response(200, json=doc)

        if path.startswith("/v1/sandboxes/"):
            rest = path.removeprefix("/v1/sandboxes/")
            parts = rest.split("/")
            sbx_id = parts[0]
            sbx = state.sandboxes.get(sbx_id)
            if sbx is None:
                return httpx.Response(
                    404, json={"code": "NOT_FOUND", "message": f"sandbox {sbx_id} not found"}
                )

            if len(parts) == 1 and method == "DELETE":
                sbx["state"] = "STOPPED"
                return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

            action = "/".join(parts[1:])

            if action == "exec" and method == "POST":
                return httpx.Response(
                    200,
                    json={
                        "exit_code": 0,
                        "stdout": f"timeout_ms={body['timeout_ms']}\n",
                        "stderr": "",
                        "truncated": False,
                        "duration_ms": 1,
                    },
                )

            if action == "files/write" and method == "POST":
                fpath = body["path"]
                chunk = base64.b64decode(body["content_b64"])
                append = bool(body.get("append", False))
                mode = body.get("mode")
                prev_bytes, prev_mode = state.files.get((sbx_id, fpath), (b"", 0o644))
                new_bytes = (prev_bytes + chunk) if append else chunk
                new_mode = int(mode) if mode is not None else prev_mode
                state.files[(sbx_id, fpath)] = (new_bytes, new_mode)
                return httpx.Response(
                    200,
                    json={"path": fpath, "bytes_written": len(chunk)},
                )

            if action == "files/read" and method == "POST":
                fpath = body["path"]
                hit = state.files.get((sbx_id, fpath))
                if hit is None:
                    return httpx.Response(
                        404,
                        json={
                            "code": "NOT_FOUND",
                            "message": f"file {fpath} not found",
                            "edge_id": "edge-01",
                        },
                    )
                raw, _ = hit
                offset = int(body.get("offset") or 0)
                sliced = raw[offset:]
                req_max = body.get("max_bytes")
                effective_cap = req_max
                if state.server_read_cap is not None:
                    if effective_cap is None or effective_cap > state.server_read_cap:
                        effective_cap = state.server_read_cap
                truncated = False
                if effective_cap is not None and len(sliced) > effective_cap:
                    sliced = sliced[:effective_cap]
                    truncated = True
                return httpx.Response(
                    200,
                    json={
                        "path": fpath,
                        "content_b64": base64.b64encode(sliced).decode("ascii"),
                        "size_bytes": len(raw),
                        "truncated": truncated,
                    },
                )

            if action == "stream/start" and method == "POST":
                sid = f"stream-{len(state.streams) + 1}"
                state.streams[sid] = {
                    "cmd": body["cmd"],
                    "polls": 0,
                    "killed": False,
                }
                return httpx.Response(
                    200, json={"stream_id": sid, "session_id": body["session_id"]}
                )

            if action == "stream/poll" and method == "POST":
                sid = body["stream_id"]
                st = state.streams[sid]
                st["polls"] += 1
                if st["cmd"] == "hang":
                    return httpx.Response(
                        200,
                        json={"stream_id": sid, "frames": [], "done": False, "truncated": False},
                    )
                if st["cmd"] == "slow-cancel":
                    await asyncio.sleep(0.05)
                    return httpx.Response(
                        200,
                        json={
                            "stream_id": sid,
                            "frames": [
                                {
                                    "seq": st["polls"],
                                    "channel": "stdout",
                                    "data_b64": base64.b64encode(b"tick\n").decode("ascii"),
                                    "eof": False,
                                }
                            ],
                            "done": False,
                            "truncated": False,
                        },
                    )
                return httpx.Response(
                    200,
                    json={
                        "stream_id": sid,
                        "frames": [
                            {
                                "seq": 1,
                                "channel": "stdout",
                                "data_b64": base64.b64encode(b"done\n").decode("ascii"),
                                "eof": False,
                            },
                            {"seq": 2, "channel": "exit", "exit_code": 0, "eof": True},
                        ],
                        "done": True,
                        "truncated": False,
                    },
                )

            if action == "stream/kill" and method == "POST":
                sid = body["stream_id"]
                sig = int(body.get("signal", 9))
                state.killed_streams.append((sid, sig))
                existed = sid in state.streams and not state.streams[sid]["killed"]
                if sid in state.streams:
                    state.streams[sid]["killed"] = True
                return httpx.Response(
                    200,
                    json={"stream_id": sid, "killed": existed},
                )

        return httpx.Response(
            404, json={"code": "NOT_FOUND", "message": f"unhandled {method} {path}"}
        )

    return httpx.MockTransport(handler)
