"""Tests for snapshot lifecycle APIs, scoped transfer ticket caching, and GPU/snapshot placement fields."""

from __future__ import annotations

import json
import time
from typing import Any

import httpx

from stratabox import (
    BackendKind,
    GpuMode,
    HEADER_TRANSFER_TICKET,
    SnapshotKind,
    SnapshotRestoreMode,
    StrataBoxClient,
    SyncStrataBoxClient,
)


def _make_snapshot_and_ticket_transport() -> tuple[dict[str, Any], httpx.MockTransport]:
    state: dict[str, Any] = {
        "snapshots": {},
        "tickets": {},
        "minted": [],
        "placements": [],
        "edge_401_once": False,
        "files": {},
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path
        params = dict(request.url.params)
        hdrs = {k.lower(): v for k, v in request.headers.items()}
        raw = await request.aread()
        body = json.loads(raw.decode("utf-8")) if raw and not path.endswith("/files/raw") else {}

        if path.startswith("/v1/edge/sandboxes/"):
            rest = path.removeprefix("/v1/edge/sandboxes/")
            sbx_id, _, action = rest.partition("/")
            tok = hdrs.get(HEADER_TRANSFER_TICKET, "")
            meta = state["tickets"].get(tok)
            if state["edge_401_once"]:
                state["edge_401_once"] = False
                return httpx.Response(401, json={"code": "UNAUTHORIZED", "message": "revoked"})
            if meta is None:
                return httpx.Response(401, json={"code": "UNAUTHORIZED", "message": "bad ticket"})
            scope = meta["scope"]
            if action == "files/raw" and method == "PUT":
                if scope not in ("write", "read_write"):
                    return httpx.Response(403, json={"code": "FORBIDDEN", "message": "read-only ticket"})
                state["files"][(sbx_id, params["path"])] = raw
                return httpx.Response(200, json={"path": params["path"], "bytes_written": len(raw)})
            if action == "files/raw" and method == "GET":
                if scope not in ("read", "read_write"):
                    return httpx.Response(403, json={"code": "FORBIDDEN", "message": "write-only ticket"})
                return httpx.Response(200, content=state["files"].get((sbx_id, params["path"]), b""))

        if method == "POST" and path == "/v1/sandboxes":
            sbx_id = f"stratabox-edge-01-uvm-{len(state['files']) + 1:032x}"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-01",
                    "backend": body.get("backend", "microvm"),
                    "state": "RUNNING",
                    "project_id": "proj-alpha",
                    "qos_class": "BE",
                    "memory_limit_mb": 2048,
                    "cpu_cores_limit": 2,
                    "ttl_running_stop": 300,
                    "ttl_max_lifetime": 3600,
                    "init_user": "root",
                    "created_at_ms": 1700000000000,
                    "last_active_at_ms": 1700000000000,
                },
            )

        if method == "DELETE" and path.startswith("/v1/sandboxes/"):
            sbx_id = path.removeprefix("/v1/sandboxes/")
            return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

        if method == "POST" and path.endswith("/transfer_ticket"):
            sbx_id = path.removeprefix("/v1/sandboxes/").removesuffix("/transfer_ticket")
            scope = body.get("scope", "read_write")
            tok = f"tkt-{len(state['minted']) + 1}-{scope}"
            exp = int(time.time() * 1000) + 60_000
            state["tickets"][tok] = {"sbx_id": sbx_id, "scope": scope, "exp": exp}
            state["minted"].append((sbx_id, scope, tok))
            return httpx.Response(
                200,
                json={
                    "ticket": tok,
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-01",
                    "edge_endpoint": "http://edge-01.internal:19090",
                    "expires_at_ms": exp,
                    "scope": scope,
                },
            )

        if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/snapshots"):
            sbx_id = path.removeprefix("/v1/sandboxes/").removesuffix("/snapshots")
            snap_id = body.get("snapshot_id") or "snap-001"
            snap_doc = {
                "snapshot_id": snap_id,
                "source_sandbox_id": sbx_id,
                "edge_id": "edge-01",
                "project_id": "proj-alpha",
                "backend": "microvm",
                "snapshot_kind": "full",
                "memory_limit_mb": 2048,
                "cpu_cores_limit": 2,
                "mem_size_bytes": 1048576,
                "created_at_ms": 1700000001000,
                "labels": body.get("labels", {}),
            }
            state["snapshots"][snap_id] = snap_doc
            return httpx.Response(200, json={"snapshot": snap_doc, "duration_ms": 19})

        if method == "GET" and path == "/v1/snapshots":
            return httpx.Response(200, json={"snapshots": list(state["snapshots"].values())})

        if method == "GET" and path.startswith("/v1/snapshots/"):
            snap_id = path.removeprefix("/v1/snapshots/")
            return httpx.Response(200, json=state["snapshots"][snap_id])

        if method == "POST" and path.startswith("/v1/snapshots/") and path.endswith("/clone"):
            snap_id = path.removeprefix("/v1/snapshots/").removesuffix("/clone")
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "stratabox-edge-01-uvm-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "edge_id": "edge-01",
                    "backend": "microvm",
                    "state": "RUNNING",
                    "project_id": "proj-alpha",
                    "qos_class": "BE",
                    "memory_limit_mb": 2048,
                    "cpu_cores_limit": 2,
                    "ttl_running_stop": body.get("ttl_secs") or 300,
                    "ttl_max_lifetime": 3600,
                    "init_user": "root",
                    "created_at_ms": 1700000002000,
                    "last_active_at_ms": 1700000002000,
                    "knowledge_cutoff": body.get("knowledge_cutoff"),
                    "blocked_repos": body.get("blocked_repos", []),
                    "restore_mode": body.get("restore_mode", "auto"),
                    "labels": {"cloned_from": snap_id, **body.get("labels", {})},
                },
            )

        if method == "DELETE" and path.startswith("/v1/snapshots/"):
            snap_id = path.removeprefix("/v1/snapshots/")
            state["snapshots"].pop(snap_id, None)
            return httpx.Response(200, json={"snapshot_id": snap_id, "deleted": True})

        if method == "POST" and path == "/v1/placement/select":
            state["placements"].append(body)
            return httpx.Response(
                200,
                json={"edge_id": "edge-01", "endpoint": "http://edge-01.internal:19090", "effective_load": 0.12},
            )

        if method == "GET" and path == "/v1/watcher/fleet":
            return httpx.Response(
                200,
                json={
                    "version": 3,
                    "timestamp_ms": 1700000003000,
                    "on_prem_utilization": 0.25,
                    "total_paused_sandboxes": 1,
                    "total_fncall_warm_hits": 9,
                    "total_fncall_invocations": 10,
                    "edges": [
                        {
                            "edge_id": "edge-01",
                            "endpoint": "http://edge-01.internal:19090",
                            "active_sandboxes": 2,
                            "paused_sandboxes": 1,
                            "cached_layers": ["base:ubuntu"],
                            "cached_snapshots": ["snap-001"],
                            "supported_backends": ["container", "microvm", "fncall"],
                            "fncall_warm_pool": 4,
                            "fncall_warm_hits": 9,
                            "fncall_invocations": 10,
                            "host_resources": {
                                "host_cpu_utilization": 0.25,
                                "mem_available_mb": 32768,
                                "mem_total_mb": 65536,
                                "disk_available_mb": 102400,
                                "disk_total_mb": 204800,
                                "inode_free_pct": 98.0,
                            },
                            "healthy": True,
                        }
                    ],
                },
            )

        return httpx.Response(404, json={"code": "NOT_FOUND", "message": f"unhandled {method} {path}"})

    return state, httpx.MockTransport(handler)


async def test_snapshots_scoped_tickets_and_placement_fields() -> None:
    state, transport = _make_snapshot_and_ticket_transport()
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_microvm() as sbx:
            # Scoped read-only ticket must not poison auto-cached read_write direct-edge upload.
            ro_tkt = await sbx.create_transfer_ticket(scope="read")
            assert ro_tkt.ticket == "tkt-1-read"

            await sbx.upload_file_stream("/workspace/a.bin", b"hello-edge", direct_edge=True)
            assert [m[1] for m in state["minted"]] == ["read", "read_write"]

            # 401 on cached ticket invalidates cache so next call mints a fresh read_write ticket.
            state["edge_401_once"] = True
            try:
                await sbx.upload_file_stream("/workspace/b.bin", b"retry", direct_edge=True)
                raise AssertionError("expected UnauthorizedError on simulated 401")
            except Exception as exc:
                assert "revoked" in str(exc)

            await sbx.upload_file_stream("/workspace/b.bin", b"recovered", direct_edge=True)
            assert [m[1] for m in state["minted"]] == ["read", "read_write", "read_write"]

            # Snapshot create -> list -> get -> clone -> delete
            created = await sbx.create_snapshot(snapshot_id="snap-uvm-1", labels={"tag": "gold"})
            assert created.duration_ms == 19
            assert created.snapshot.snapshot_id == "snap-uvm-1"
            assert created.snapshot.project_id == "proj-alpha"
            assert created.snapshot.snapshot_kind == SnapshotKind.FULL

            snaps = await client.list_snapshots()
            assert [s.snapshot_id for s in snaps] == ["snap-uvm-1"]
            got = await client.get_snapshot("snap-uvm-1")
            assert got.project_id == "proj-alpha"

            cloned = await client.clone_snapshot(
                "snap-uvm-1",
                restore_mode=SnapshotRestoreMode.UFFD,
                knowledge_cutoff="2025-01-01",
                blocked_repos=["owner/repo"],
            )
            assert cloned.info.knowledge_cutoff == "2025-01-01"
            assert cloned.info.blocked_repos == ["owner/repo"]
            assert cloned.info.restore_mode == "uffd"
            await cloned.stop()

            deleted = await client.delete_snapshot("snap-uvm-1")
            assert deleted.deleted is True

            dec = await client.select_placement(
                backend=BackendKind.MICROVM,
                gpu_mode=GpuMode.EXCLUSIVE_MIG,
                gpu_count=1,
                required_snapshot_id="snap-001",
            )
            assert dec.edge_id == "edge-01"
            assert state["placements"][-1]["gpu_mode"] == "exclusive_mig"
            assert state["placements"][-1]["gpu_count"] == 1
            assert state["placements"][-1]["required_snapshot_id"] == "snap-001"

            fleet = await client.get_fleet_snapshot()
            assert fleet.total_fncall_warm_hits == 9
            assert fleet.edges[0].cached_snapshots == ["snap-001"]
            assert fleet.edges[0].fncall_warm_pool == 4
            assert fleet.edges[0].host_resources is not None
            assert fleet.edges[0].host_resources.mem_available_mb == 32768

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        with sync_client.run_microvm() as sbx:
            snap_res = sbx.create_snapshot(snapshot_id="snap-sync-1")
            assert snap_res.snapshot.snapshot_id == "snap-sync-1"
            assert len(sync_client.list_snapshots()) == 1
            cloned_sync = sync_client.clone_snapshot("snap-sync-1")
            cloned_sync.stop()
            assert sync_client.delete_snapshot("snap-sync-1").deleted is True
