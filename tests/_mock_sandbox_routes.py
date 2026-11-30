"""Mock sandbox collection and instance route handlers for `tests/conftest.py`."""

from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING, Any

import httpx

if TYPE_CHECKING:
    from .conftest import MockApiState


def assert_wire_int(val: Any, field_name: str) -> None:
    """Ensure wire JSON value is an exact JSON integer (never `bool` or `float`)."""
    assert isinstance(val, int) and not isinstance(val, bool), (
        f"wire field {field_name!r} must be JSON int, got {type(val).__name__}: {val!r}"
    )


def handle_sandbox_routes(
    state: MockApiState,
    method: str,
    path: str,
    body_json: Any,
) -> httpx.Response | None:
    """Handle `/v1/sandboxes` and `/v1/sandboxes/{id}/*` routes, or return `None` if unmatched."""
    if path == "/v1/sandboxes" and method == "POST":
        backend = body_json["backend"]
        assert backend in {"container", "microvm", "fullvm", "fncall"}
        assert body_json["qos_class"] in {"BE", "LS"}
        assert_wire_int(body_json["memory_limit_mb"], "memory_limit_mb")
        assert_wire_int(body_json["cpu_cores_limit"], "cpu_cores_limit")
        assert_wire_int(body_json["ttl_running_stop"], "ttl_running_stop")
        assert_wire_int(body_json["ttl_max_lifetime"], "ttl_max_lifetime")
        if "create_timeout_ms" in body_json:
            assert_wire_int(body_json["create_timeout_ms"], "create_timeout_ms")

        short_map = {"container": "ctr", "microvm": "uvm", "fullvm": "vm", "fncall": "fn"}
        uid = f"{state.next_uid_seq:032x}"
        state.next_uid_seq += 1
        sbx_id = f"stratabox-edge-node-01-{short_map[backend]}-{uid}"
        info = {
            "sandbox_id": sbx_id,
            "edge_id": "edge-node-01",
            "backend": backend,
            "state": "RUNNING",
            "project_id": body_json.get("project_id") or "root",
            "task_id": body_json.get("task_id"),
            "qos_class": body_json["qos_class"],
            "memory_limit_mb": body_json["memory_limit_mb"],
            "cpu_cores_limit": body_json["cpu_cores_limit"],
            "ttl_running_stop": body_json["ttl_running_stop"],
            "ttl_max_lifetime": body_json["ttl_max_lifetime"],
            "init_user": body_json["init_user"],
            "base_layer": body_json.get("base_layer") or body_json.get("container_image"),
            "workspace_layers": body_json.get("workspace_layers", []),
            "toolkit_layers": body_json.get("toolkit_layers", []),
            "network_rules": body_json.get("network_rules", {}),
            "custom_network_allowlist": body_json.get("custom_network_allowlist", []),
            "created_at_ms": 1700000010000,
            "last_active_at_ms": 1700000010000,
        }
        state.sandboxes[sbx_id] = info
        return httpx.Response(200, json=info)

    if not path.startswith("/v1/sandboxes/"):
        return None

    rest = path.removeprefix("/v1/sandboxes/")
    parts = rest.split("/")
    sbx_id = parts[0]
    sbx = state.sandboxes.get(sbx_id)
    if sbx is None:
        return httpx.Response(
            404,
            json={
                "code": "NOT_FOUND",
                "message": f"sandbox {sbx_id} not found",
                "edge_id": "edge-node-01",
            },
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
                "reclaimed_bytes": 33554432,
                "cgroup_reclaimed_bytes": 33554432,
                "advised_vma_bytes": 67108864,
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
                "duration_ms": 5,
            },
        )

    if action == "network_rules" and method == "PATCH":
        assert "custom_network_allowlist" in body_json
        assert "custom_allowlist" not in body_json
        sbx["network_rules"] = body_json["network_rules"]
        sbx["custom_network_allowlist"] = body_json["custom_network_allowlist"]
        return httpx.Response(
            200,
            json={
                "sandbox_id": sbx_id,
                "network_rules": sbx["network_rules"],
                "custom_network_allowlist": sbx["custom_network_allowlist"],
            },
        )

    if action == "pack_diff" and method == "POST":
        assert body_json["layer_kind"] in {"base", "workspace", "toolkit"}
        if "scrub_builder_uid" in body_json:
            assert_wire_int(body_json["scrub_builder_uid"], "scrub_builder_uid")
        lid = body_json.get("layer_id") or "ws/packed-auto-001"
        return httpx.Response(
            200,
            json={
                "layer_id": lid,
                "layer_kind": body_json["layer_kind"],
                "size_bytes": 131072,
                "scrubbed_entries": len(body_json.get("scrub_paths", [])),
            },
        )

    if action == "fork" and method == "POST":
        assert isinstance(body_json, dict)
        for key, val in body_json.items():
            assert val is not None, f"optional field {key!r} must be omitted when None, not null"
        assert_wire_int(body_json["count"], "count")
        count = body_json["count"]
        assert 1 <= count <= 128
        restore_mode = body_json.get("restore_mode", "auto")
        assert restore_mode in {"auto", "file", "uffd"}
        if "ttl_secs" in body_json:
            assert_wire_int(body_json["ttl_secs"], "ttl_secs")
        if "auto_pause_idle_secs" in body_json:
            assert_wire_int(body_json["auto_pause_idle_secs"], "auto_pause_idle_secs")
        if "labels" in body_json:
            assert isinstance(body_json["labels"], dict)

        if sbx["state"] == "PAUSED":
            sbx["state"] = "RUNNING"

        short_map = {"container": "ctr", "microvm": "uvm", "fullvm": "vm", "fncall": "fn"}
        backend = sbx["backend"]
        snap_id = f"snap-fork-{state.next_uid_seq:08x}"
        state.next_uid_seq += 1

        parent_files = [
            (fpath, raw_mode)
            for (fid_sbx, fpath), raw_mode in list(state.files.items())
            if fid_sbx == sbx_id
        ]

        forked: list[dict[str, Any]] = []
        for idx in range(count):
            uid = f"{state.next_uid_seq:032x}"
            state.next_uid_seq += 1
            clone_id = f"stratabox-{sbx['edge_id']}-{short_map[backend]}-{uid}"
            eff_mode = ("uffd" if idx == 0 else "file") if restore_mode == "auto" else restore_mode
            clone_info = dict(sbx)
            clone_info["sandbox_id"] = clone_id
            clone_info["state"] = "RUNNING"
            clone_info["restore_mode"] = eff_mode
            if "ttl_secs" in body_json:
                clone_info["ttl_running_stop"] = body_json["ttl_secs"]
            if "auto_pause_idle_secs" in body_json:
                clone_info["idle_auto_pause_ms"] = body_json["auto_pause_idle_secs"] * 1000
            state.sandboxes[clone_id] = clone_info
            for fpath, raw_mode in parent_files:
                state.files[(clone_id, fpath)] = raw_mode
            forked.append(clone_info)

        return httpx.Response(
            200,
            json={
                "parent_id": sbx_id,
                "snapshot_id": snap_id,
                "sandboxes": forked,
                "duration_ms": 42,
            },
        )

    if sbx["state"] == "PAUSED":
        sbx["state"] = "RUNNING"

    if action == "exec" and method == "POST":
        assert_wire_int(body_json["timeout_ms"], "timeout_ms")
        assert_wire_int(body_json["max_output_bytes"], "max_output_bytes")
        if "step_seq" in body_json:
            assert_wire_int(body_json["step_seq"], "step_seq")

        r_key: str | None = None
        if (
            body_json.get("rollout_id") is not None
            and body_json.get("step_seq") is not None
            and body_json.get("idempotency_key") is not None
        ):
            r_key = f"{body_json['rollout_id']}:{body_json['step_seq']}:{body_json['idempotency_key']}"
        elif body_json.get("idempotency_key") is not None:
            r_key = f"idem:{body_json['idempotency_key']}"

        if r_key and (sbx_id, r_key) in state.command_log:
            cached = dict(state.command_log[(sbx_id, r_key)])
            cached["replayed_from_log"] = True
            return httpx.Response(200, json=cached)

        cmd = body_json["cmd"]
        out = cmd.removeprefix("echo ") + "\n" if cmd.startswith("echo ") else f"ran:{cmd}\n"
        if body_json.get("stdin"):
            out += f"stdin:{body_json['stdin']}"
        res = {
            "exit_code": 0,
            "stdout": out,
            "stderr": "",
            "truncated": False,
            "duration_ms": 3,
            "replayed_from_log": False,
        }
        if body_json.get("background"):
            res["background_pid"] = 4242
        if r_key:
            state.command_log[(sbx_id, r_key)] = dict(res)
        return httpx.Response(200, json=res)

    if action == "files/write" and method == "POST":
        raw = base64.b64decode(body_json["content_b64"])
        mode = body_json.get("mode", 0o644)
        if "mode" in body_json:
            assert_wire_int(body_json["mode"], "mode")
        state.files[(sbx_id, body_json["path"])] = (raw, mode)
        return httpx.Response(
            200,
            json={"path": body_json["path"], "bytes_written": len(raw)},
        )

    if action == "files/read" and method == "POST":
        fpath = body_json["path"]
        if (sbx_id, fpath) not in state.files:
            return httpx.Response(
                404,
                json={
                    "code": "NOT_FOUND",
                    "message": f"file {fpath} not found",
                    "edge_id": "edge-node-01",
                },
            )
        raw, _ = state.files[(sbx_id, fpath)]
        total_len = len(raw)
        offset = body_json.get("offset") or 0
        sliced = raw[offset:]
        truncated = False
        if body_json.get("max_bytes") is not None and len(sliced) > body_json["max_bytes"]:
            sliced = sliced[: body_json["max_bytes"]]
            truncated = True
        return httpx.Response(
            200,
            json={
                "path": fpath,
                "content_b64": base64.b64encode(sliced).decode("ascii"),
                "size_bytes": total_len,
                "truncated": truncated,
            },
        )

    if action == "files/list" and method == "POST":
        prefix = body_json["path"].rstrip("/") + "/"
        entries = []
        for (fid_sbx, fpath), (raw, mode) in sorted(state.files.items()):
            if fid_sbx == sbx_id and fpath.startswith(prefix):
                rel = fpath[len(prefix) :]
                if "/" not in rel:
                    entries.append(
                        {
                            "name": rel,
                            "path": fpath,
                            "is_dir": False,
                            "is_symlink": False,
                            "size_bytes": len(raw),
                            "mode": mode,
                            "modified_at_ms": 1700000012000,
                        }
                    )
        return httpx.Response(200, json={"path": body_json["path"], "entries": entries})

    if action == "files/stat" and method == "POST":
        fpath = body_json["path"]
        hit = state.files.get((sbx_id, fpath))
        if hit is None:
            return httpx.Response(
                200,
                json={
                    "path": fpath,
                    "exists": False,
                    "is_dir": False,
                    "is_file": False,
                    "is_symlink": False,
                    "size_bytes": 0,
                    "mode": 0,
                    "uid": 0,
                    "gid": 0,
                    "modified_at_ms": 0,
                },
            )
        raw, mode = hit
        return httpx.Response(
            200,
            json={
                "path": fpath,
                "exists": True,
                "is_dir": False,
                "is_file": True,
                "is_symlink": False,
                "size_bytes": len(raw),
                "mode": mode,
                "uid": 0,
                "gid": 0,
                "modified_at_ms": 1700000012000,
            },
        )

    if action == "files/delete" and method == "POST":
        fpath = body_json["path"]
        deleted = False
        if body_json.get("recursive"):
            to_del = [
                k
                for k in state.files
                if k[0] == sbx_id and (k[1] == fpath or k[1].startswith(fpath.rstrip("/") + "/"))
            ]
            for k in to_del:
                del state.files[k]
                deleted = True
        elif (sbx_id, fpath) in state.files:
            del state.files[(sbx_id, fpath)]
            deleted = True
        return httpx.Response(200, json={"path": fpath, "deleted": deleted})

    if action == "http" and method == "POST":
        assert_wire_int(body_json["timeout_ms"], "timeout_ms")
        req_body = (
            base64.b64decode(body_json["body_b64"])
            if "body_b64" in body_json
            else b""
        )
        resp_payload = json.dumps(
            {
                "ok": True,
                "method": body_json["method"],
                "url": body_json["url"],
                "echo_len": len(req_body),
            }
        ).encode("utf-8")
        return httpx.Response(
            200,
            json={
                "status": 200,
                "headers": {"content-type": "application/json"},
                "body_b64": base64.b64encode(resp_payload).decode("ascii"),
            },
        )

    if action.startswith("sessions/") and action.endswith("/close") and method == "POST":
        sess_id = action.removeprefix("sessions/").removesuffix("/close")
        return httpx.Response(
            200,
            json={"session_id": sess_id, "closed": True, "killed_processes": 2},
        )

    if action == "stream/start" and method == "POST":
        assert_wire_int(body_json["max_output_bytes"], "max_output_bytes")
        sid = f"stream-{len(state.streams) + 1}"
        state.streams[sid] = {
            "cmd": body_json["cmd"],
            "session_id": body_json["session_id"],
            "stdin": b"",
            "polls": 0,
        }
        return httpx.Response(
            200,
            json={"stream_id": sid, "session_id": body_json["session_id"]},
        )

    if action == "stream/input" and method == "POST":
        sid = body_json["stream_id"]
        chunk = base64.b64decode(body_json["data_b64"])
        state.streams[sid]["stdin"] += chunk
        state.streams[sid]["eof"] = body_json.get("eof", False)
        return httpx.Response(200, json={"accepted": True})

    if action == "stream/poll" and method == "POST":
        sid = body_json["stream_id"]
        st = state.streams[sid]
        st["polls"] += 1
        if st["polls"] == 1:
            first_out = b"line1\n" + st["stdin"]
            return httpx.Response(
                200,
                json={
                    "stream_id": sid,
                    "frames": [
                        {
                            "seq": 1,
                            "channel": "stdout",
                            "data_b64": base64.b64encode(first_out).decode("ascii"),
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
                        "seq": 2,
                        "channel": "stderr",
                        "data_b64": base64.b64encode(b"warn\n").decode("ascii"),
                        "eof": False,
                    },
                    {
                        "seq": 3,
                        "channel": "exit",
                        "exit_code": 0,
                        "eof": True,
                    },
                ],
                "done": True,
                "truncated": False,
            },
        )

    return None
