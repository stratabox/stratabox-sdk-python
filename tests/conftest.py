"""Shared `httpx.MockTransport` control and data-plane test harness verifying `stratabox-proto` wire contracts."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest

from ._mock_sandbox_routes import assert_wire_int, handle_sandbox_routes


@dataclass
class RecordedRequest:
    method: str
    path: str
    headers: dict[str, str]
    json_body: Any


@dataclass
class MockApiState:
    expected_tokens: set[str] = field(default_factory=lambda: {"stratabox-root-token"})
    recorded: list[RecordedRequest] = field(default_factory=list)
    sandboxes: dict[str, dict[str, Any]] = field(default_factory=dict)
    files: dict[tuple[str, str], tuple[bytes, int]] = field(default_factory=dict)
    command_log: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    streams: dict[str, dict[str, Any]] = field(default_factory=dict)
    projects: dict[str, dict[str, Any]] = field(default_factory=dict)
    next_uid_seq: int = 1

    def __post_init__(self) -> None:
        self.projects["root"] = {
            "project_id": "root",
            "name": "root",
            "permissions": [
                "create",
                "delete",
                "pause",
                "pack_diff",
                "manage_subproject",
                "update_network",
                "fn_call",
            ],
            "quotas": {
                "max_cpu_cores": 1024,
                "max_memory_mb": 1048576,
                "max_sandboxes_total": 500,
                "max_sandboxes_per_backend": {
                    "fncall": 500,
                    "container": 500,
                    "microvm": 100,
                    "fullvm": 50,
                },
            },
            "self_usage": {
                "cpu_cores_used": 0,
                "memory_mb_used": 0,
                "sandboxes_total": 0,
                "sandboxes_per_backend": {},
            },
            "children_ids": [],
            "created_at_ms": 1700000000000,
        }


def make_mock_transport(state: MockApiState) -> httpx.MockTransport:
    """Create an `httpx.MockTransport` enforcing `crates/stratabox-proto` schemas."""

    async def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method
        headers = {k.lower(): v for k, v in request.headers.items()}
        body_json: Any = None
        if request.content:
            body_json = json.loads(request.content.decode("utf-8"))

        state.recorded.append(
            RecordedRequest(
                method=method,
                path=path,
                headers=headers,
                json_body=body_json,
            )
        )

        if path == "/healthz" and method == "GET":
            return httpx.Response(200, json={"status": "ok"})

        auth = headers.get("authorization", "")
        if not auth.startswith("Bearer "):
            return httpx.Response(
                401,
                json={"code": "UNAUTHORIZED", "message": "missing bearer token"},
            )
        token = auth.removeprefix("Bearer ").strip()
        if token not in state.expected_tokens:
            return httpx.Response(
                401,
                json={"code": "UNAUTHORIZED", "message": f"invalid token {token!r}"},
            )

        if path == "/v1/iam/projects" and method == "POST":
            assert isinstance(body_json, dict)
            quotas = body_json["quotas"]
            assert_wire_int(quotas["max_cpu_cores"], "quotas.max_cpu_cores")
            assert_wire_int(quotas["max_memory_mb"], "quotas.max_memory_mb")
            assert_wire_int(quotas["max_sandboxes_total"], "quotas.max_sandboxes_total")
            for bk, bv in quotas.get("max_sandboxes_per_backend", {}).items():
                assert bk in {"fncall", "container", "microvm", "fullvm"}
                assert_wire_int(bv, f"quotas.max_sandboxes_per_backend[{bk}]")

            parent_id = body_json.get("parent_project_id") or "root"
            if parent_id not in state.projects:
                return httpx.Response(
                    404,
                    json={"code": "NOT_FOUND", "message": f"parent {parent_id} not found"},
                )
            parent = state.projects[parent_id]
            if quotas["max_cpu_cores"] > parent["quotas"]["max_cpu_cores"]:
                return httpx.Response(
                    429,
                    json={
                        "code": "QUOTA_EXCEEDED",
                        "message": "requested max_cpu_cores exceeds parent quota",
                    },
                )

            proj_id = body_json.get("project_id") or f"proj_{len(state.projects)}"
            perms = body_json.get("permissions")
            if perms is not None:
                valid_perms = {
                    "create",
                    "delete",
                    "pause",
                    "pack_diff",
                    "manage_subproject",
                    "update_network",
                    "fn_call",
                }
                assert set(perms).issubset(valid_perms)
            else:
                perms = list(parent["permissions"])

            project_doc: dict[str, Any] = {
                "project_id": proj_id,
                "name": body_json["name"],
                "parent_project_id": parent_id,
                "children_ids": [],
                "permissions": perms,
                "quotas": quotas,
                "self_usage": {
                    "cpu_cores_used": 0,
                    "memory_mb_used": 0,
                    "sandboxes_total": 0,
                    "sandboxes_per_backend": {},
                },
                "created_at_ms": 1700000001000,
            }
            state.projects[proj_id] = project_doc
            parent["children_ids"].append(proj_id)

            init_tok: str | None = None
            if body_json.get("issue_initial_token"):
                init_tok = f"tok-{proj_id}-initial"
                state.expected_tokens.add(init_tok)
            resp_doc: dict[str, Any] = {"project": project_doc}
            if init_tok is not None:
                resp_doc["initial_token"] = init_tok
            return httpx.Response(200, json=resp_doc)

        if path.startswith("/v1/iam/projects/") and path.endswith("/quotas") and method == "PATCH":
            proj_id = path.removeprefix("/v1/iam/projects/").removesuffix("/quotas")
            if proj_id not in state.projects:
                return httpx.Response(404, json={"code": "NOT_FOUND", "message": "unknown project"})
            quotas = body_json["quotas"]
            assert_wire_int(quotas["max_cpu_cores"], "quotas.max_cpu_cores")
            state.projects[proj_id]["quotas"] = quotas
            return httpx.Response(200, json=state.projects[proj_id])

        if path.startswith("/v1/iam/projects/") and method == "GET":
            proj_id = path.removeprefix("/v1/iam/projects/")
            if proj_id not in state.projects:
                return httpx.Response(404, json={"code": "NOT_FOUND", "message": "unknown project"})
            return httpx.Response(200, json=state.projects[proj_id])

        if path == "/v1/iam/tokens" and method == "POST":
            proj_id = body_json["project_id"]
            if proj_id not in state.projects:
                return httpx.Response(404, json={"code": "NOT_FOUND", "message": "unknown project"})
            if "ttl_secs" in body_json:
                assert_wire_int(body_json["ttl_secs"], "ttl_secs")
            tok = f"tok-{proj_id}-{body_json['principal']}"
            state.expected_tokens.add(tok)
            perms = body_json.get("permissions") or state.projects[proj_id]["permissions"]
            return httpx.Response(
                200,
                json={
                    "token": tok,
                    "token_id": f"id-{tok}",
                    "auth": {
                        "token_id": f"id-{tok}",
                        "principal": body_json["principal"],
                        "project_id": proj_id,
                        "permissions": perms,
                        "expires_at_ms": 1800000000000 if "ttl_secs" in body_json else None,
                    },
                },
            )

        if path == "/v1/watcher/fleet" and method == "GET":
            return httpx.Response(
                200,
                json={
                    "version": 7,
                    "timestamp_ms": 1700000002000,
                    "on_prem_utilization": 0.42,
                    "edges": [
                        {
                            "edge_id": "edge-node-01",
                            "healthy": True,
                            "endpoint": "http://127.0.0.1:19001",
                            "is_cloud": False,
                            "supported_backends": ["fncall", "container", "microvm", "fullvm"],
                            "hardware_tags": ["cpu", "kvm"],
                            "cached_layers": ["base:default"],
                            "cpu_utilization": 0.25,
                            "cpu_cores_total": 32,
                            "memory_used_mb": 8192,
                            "memory_total_mb": 65536,
                            "active_sandboxes": len(state.sandboxes),
                            "max_sandboxes": 256,
                            "counts_by_group": [
                                {
                                    "backend": "container",
                                    "edge_id": "edge-node-01",
                                    "project_id": "root",
                                    "task_id": "swe-1",
                                    "count": len(state.sandboxes),
                                }
                            ],
                            "timestamp_ms": 1700000002000,
                        }
                    ],
                },
            )

        if path == "/v1/watcher/edges/register" and method == "POST":
            return httpx.Response(200, json={"registered": True, "fleet_size": 2})

        if path == "/v1/placement/select" and method == "POST":
            assert_wire_int(body_json["memory_limit_mb"], "memory_limit_mb")
            assert_wire_int(body_json["cpu_cores_limit"], "cpu_cores_limit")
            return httpx.Response(
                200,
                json={
                    "edge_id": "edge-node-01",
                    "endpoint": "http://127.0.0.1:19001",
                    "is_cloud": False,
                    "effective_load": 0.15,
                },
            )

        if path == "/v1/fncall/invoke" and method == "POST":
            assert_wire_int(body_json["timeout_ms"], "timeout_ms")
            assert_wire_int(body_json["max_output_bytes"], "max_output_bytes")
            assert body_json["gpu_mode"] in {"none", "shared", "exclusive_mig"}
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": f"fn:{body_json['language']}:{len(body_json['files'])}:{len(body_json['files_b64'])}\n",
                    "stderr": "",
                    "truncated": False,
                    "compile_duration_ms": 12 if body_json.get("compile_cmd") else 0,
                    "run_duration_ms": 4,
                    "warm_hit": bool(body_json.get("use_warm_python", False)),
                    "edge_id": "edge-node-01",
                },
            )

        sbx_resp = handle_sandbox_routes(state, method, path, body_json)
        if sbx_resp is not None:
            return sbx_resp

        return httpx.Response(
            404,
            json={"code": "NOT_FOUND", "message": f"unhandled mock route {method} {path}"},
        )

    return httpx.MockTransport(handler)


@pytest.fixture
def mock_api() -> tuple[MockApiState, httpx.MockTransport]:
    state = MockApiState()
    return state, make_mock_transport(state)
