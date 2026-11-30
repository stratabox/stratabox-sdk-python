"""Tests for GPU/MIG leasing, L7 Time-Machine (`knowledge_cutoff` & `blocked_repos`),
zero-copy raw binary file/tar streaming, Direct-Edge HMAC transfer tickets, and zero-wake frozen container I/O.
"""

from __future__ import annotations

import io
import json
import tarfile
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest

from stratabox import (
    BackendKind,
    ContainerArgs,
    CreateSandboxArgs,
    ForbiddenError,
    FullVmArgs,
    GpuMode,
    HEADER_AUTO_RESUMED,
    HEADER_TRANSFER_TICKET,
    InvalidArgumentError,
    MicroVmArgs,
    NotFoundError,
    SandboxState,
    StrataBoxClient,
    SyncStrataBoxClient,
    TransferTicket,
    TransferTicketResult,
)


def _make_sample_tar_gz(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for rel_path, content in entries.items():
            ti = tarfile.TarInfo(name=rel_path)
            ti.size = len(content)
            ti.mode = 0o644
            tf.addfile(ti, io.BytesIO(content))
    return buf.getvalue()


@dataclass
class StreamPolicyMockState:
    sandboxes: dict[str, dict[str, Any]] = field(default_factory=dict)
    files: dict[tuple[str, str], tuple[bytes, int]] = field(default_factory=dict)
    tickets: dict[str, tuple[str, int]] = field(default_factory=dict)
    control_requests: list[tuple[str, str, dict[str, str], dict[str, str], Any]] = field(
        default_factory=list
    )
    edge_requests: list[tuple[str, str, str, dict[str, str], dict[str, str], int]] = field(
        default_factory=list
    )
    ticket_ttl_ms: int = 60_000
    minted_count: int = 0
    next_seq: int = 1


def make_stream_policy_transport(state: StreamPolicyMockState) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        port_suffix = f":{request.url.port}" if request.url.port else ""
        host_origin = f"{request.url.scheme}://{request.url.host}{port_suffix}"
        path = request.url.path
        params = dict(request.url.params)
        hdrs = {k.lower(): v for k, v in request.headers.items()}
        raw_body = await request.aread()

        # Direct-Edge data-plane requests (`http://edge-01.internal:19090/v1/edge/...`)
        if path.startswith("/v1/edge/sandboxes/"):
            state.edge_requests.append(
                (method, host_origin, path, params, hdrs, len(raw_body))
            )
            rest = path.removeprefix("/v1/edge/sandboxes/")
            parts = rest.split("/")
            sbx_id = parts[0]
            action = "/".join(parts[1:])

            ticket_val = hdrs.get(HEADER_TRANSFER_TICKET)
            valid = state.tickets.get(ticket_val or "")
            now_ms = int(time.time() * 1000)
            if valid is None or valid[0] != sbx_id or now_ms > valid[1]:
                return httpx.Response(
                    403,
                    json={
                        "code": "FORBIDDEN",
                        "message": "invalid or expired x-stratabox-transfer-ticket",
                        "edge_id": "edge-01",
                    },
                )

            sbx = state.sandboxes.get(sbx_id)
            if sbx is None:
                return httpx.Response(
                    404,
                    json={"code": "NOT_FOUND", "message": f"sandbox {sbx_id} not found"},
                )

            auto_resumed_hdr = "false" if (sbx["state"] == "PAUSED" and sbx["backend"] == "container") else "false"
            if action == "files/raw" and method == "PUT":
                fpath = params["path"]
                mode = int(params["mode"]) if "mode" in params else 0o644
                state.files[(sbx_id, fpath)] = (raw_body, mode)
                return httpx.Response(
                    200,
                    headers={HEADER_AUTO_RESUMED: auto_resumed_hdr},
                    json={"path": fpath, "bytes_written": len(raw_body)},
                )
            if action == "files/raw" and method == "GET":
                fpath = params["path"]
                hit = state.files.get((sbx_id, fpath))
                if hit is None:
                    return httpx.Response(
                        404,
                        json={"code": "NOT_FOUND", "message": f"file {fpath} not found"},
                    )
                return httpx.Response(
                    200,
                    headers={
                        "Content-Type": "application/octet-stream",
                        HEADER_AUTO_RESUMED: auto_resumed_hdr,
                    },
                    content=hit[0],
                )
            if action == "files/tar_stream" and method == "GET":
                prefix = params["path"].rstrip("/")
                matched: dict[str, bytes] = {}
                for (fid, fpath), (fbytes, _) in state.files.items():
                    if fid == sbx_id and fpath.startswith(prefix):
                        rel = fpath.lstrip("/")
                        matched[rel] = fbytes
                archive = _make_sample_tar_gz(matched or {"empty.txt": b""})
                return httpx.Response(
                    200,
                    headers={
                        "Content-Type": "application/gzip",
                        HEADER_AUTO_RESUMED: auto_resumed_hdr,
                    },
                    content=archive,
                )

            return httpx.Response(404, json={"code": "NOT_FOUND", "message": path})

        # Control-plane requests (`http://127.0.0.1:18080/v1/...`)
        parsed_json: Any = None
        if raw_body and "application/json" in hdrs.get("content-type", "application/json"):
            try:
                parsed_json = json.loads(raw_body.decode("utf-8"))
            except ValueError:
                parsed_json = None
        state.control_requests.append((method, path, params, hdrs, parsed_json))

        if path == "/v1/sandboxes" and method == "POST":
            backend = parsed_json["backend"]
            short_map = {"container": "ctr", "microvm": "uvm", "fullvm": "vm", "fncall": "fn"}
            uid = f"{state.next_seq:032x}"
            state.next_seq += 1
            sbx_id = f"stratabox-edge-01-{short_map[backend]}-{uid}"
            gpu_mode = parsed_json.get("gpu_mode", "none")
            gpu_count = int(parsed_json.get("gpu_count") or (1 if gpu_mode != "none" else 0))
            if gpu_mode == "exclusive_mig":
                allocated = [f"MIG-GPU-0/{i}/0" for i in range(gpu_count)]
            elif gpu_mode == "shared":
                allocated = [f"GPU-{i}" for i in range(gpu_count)]
            else:
                allocated = []

            doc: dict[str, Any] = {
                "sandbox_id": sbx_id,
                "edge_id": "edge-01",
                "backend": backend,
                "state": "RUNNING",
                "project_id": parsed_json.get("project_id") or "root",
                "task_id": parsed_json.get("task_id"),
                "qos_class": parsed_json.get("qos_class", "BE"),
                "memory_limit_mb": parsed_json["memory_limit_mb"],
                "cpu_cores_limit": parsed_json["cpu_cores_limit"],
                "ttl_running_stop": parsed_json["ttl_running_stop"],
                "ttl_max_lifetime": parsed_json["ttl_max_lifetime"],
                "init_user": parsed_json["init_user"],
                "base_layer": parsed_json.get("base_layer"),
                "workspace_layers": parsed_json.get("workspace_layers") or [],
                "toolkit_layers": parsed_json.get("toolkit_layers") or [],
                "gpu_mode": gpu_mode,
                "allocated_gpus": allocated,
                "knowledge_cutoff": parsed_json.get("knowledge_cutoff"),
                "blocked_repos": parsed_json.get("blocked_repos") or [],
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
                return httpx.Response(
                    404,
                    json={"code": "NOT_FOUND", "message": f"sandbox {sbx_id} not found"},
                )
            if len(parts) == 1 and method == "DELETE":
                sbx["state"] = "STOPPED"
                return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})
            if len(parts) == 1 and method == "GET":
                return httpx.Response(200, json=sbx)

            action = "/".join(parts[1:])
            if action == "pause" and method == "POST":
                sbx["state"] = "PAUSED"
                return httpx.Response(
                    200,
                    json={"sandbox_id": sbx_id, "state": "PAUSED", "reclaimed_bytes": 4096},
                )

            if action == "transfer_ticket" and method == "POST":
                state.minted_count += 1
                token_str = f"hmac-ticket-{state.minted_count}-{sbx_id}"
                exp_ms = int(time.time() * 1000) + state.ticket_ttl_ms
                state.tickets[token_str] = (sbx_id, exp_ms)
                return httpx.Response(
                    200,
                    json={
                        "sandbox_id": sbx_id,
                        "edge_endpoint": "http://edge-01.internal:19090",
                        "ticket": token_str,
                        "expires_at_ms": exp_ms,
                    },
                )

            # Container frozen_fs zero-wake vs MicroVM auto-resume
            if sbx["state"] == "PAUSED":
                if sbx["backend"] == "container":
                    auto_hdr = "false"
                else:
                    sbx["state"] = "RUNNING"
                    auto_hdr = "true"
            else:
                auto_hdr = "false"

            if action == "files/raw" and method == "PUT":
                fpath = params["path"]
                mode = int(params["mode"]) if "mode" in params else 0o644
                state.files[(sbx_id, fpath)] = (raw_body, mode)
                return httpx.Response(
                    200,
                    headers={HEADER_AUTO_RESUMED: auto_hdr},
                    json={"path": fpath, "bytes_written": len(raw_body)},
                )

            if action == "files/raw" and method == "GET":
                fpath = params["path"]
                hit = state.files.get((sbx_id, fpath))
                if hit is None:
                    return httpx.Response(
                        404,
                        json={"code": "NOT_FOUND", "message": f"file {fpath} not found"},
                    )
                return httpx.Response(
                    200,
                    headers={
                        "Content-Type": "application/octet-stream",
                        HEADER_AUTO_RESUMED: auto_hdr,
                    },
                    content=hit[0],
                )

            if action == "files/tar_stream" and method == "GET":
                prefix = params["path"].rstrip("/")
                matched = {
                    fpath.lstrip("/"): fbytes
                    for (fid, fpath), (fbytes, _) in state.files.items()
                    if fid == sbx_id and fpath.startswith(prefix)
                }
                archive = _make_sample_tar_gz(matched or {"empty.txt": b""})
                return httpx.Response(
                    200,
                    headers={
                        "Content-Type": "application/gzip",
                        HEADER_AUTO_RESUMED: auto_hdr,
                    },
                    content=archive,
                )

        return httpx.Response(404, json={"code": "NOT_FOUND", "message": path})

    return httpx.MockTransport(handler)


async def test_gpu_mode_and_time_machine_fields_across_all_run_args() -> None:
    state = StreamPolicyMockState()
    transport = make_stream_policy_transport(state)

    ctr_wire = ContainerArgs(
        base_layer="base:cuda12",
        gpu_mode=GpuMode.EXCLUSIVE_MIG,
        gpu_count=2,
        knowledge_cutoff="2025-03-01",
        blocked_repos=["django/django", "https://github.com/pallets/flask.git"],
    ).to_wire()
    assert ctr_wire["gpu_mode"] == "exclusive_mig"
    assert ctr_wire["gpu_count"] == 2
    assert ctr_wire["knowledge_cutoff"] == "2025-03-01"
    assert ctr_wire["blocked_repos"] == [
        "django/django",
        "https://github.com/pallets/flask.git",
    ]

    default_wire = CreateSandboxArgs().to_wire()
    assert default_wire["gpu_mode"] == "none"
    assert "gpu_count" not in default_wire
    assert "knowledge_cutoff" not in default_wire
    assert "blocked_repos" not in default_wire

    uvm_wire = MicroVmArgs(
        knowledge_cutoff="2024-12-31T23:59:59Z",
        blocked_repos=("astropy/astropy",),
    ).to_wire()
    assert uvm_wire["knowledge_cutoff"] == "2024-12-31T23:59:59Z"
    assert uvm_wire["blocked_repos"] == ["astropy/astropy"]

    vm_wire = FullVmArgs(gpu_mode="shared", gpu_count=1).to_wire()
    assert vm_wire["gpu_mode"] == "shared"
    assert vm_wire["gpu_count"] == 1

    with pytest.raises(InvalidArgumentError):
        ContainerArgs(gpu_mode="invalid").to_wire()
    with pytest.raises(InvalidArgumentError):
        ContainerArgs(gpu_count=0).to_wire()
    with pytest.raises(InvalidArgumentError):
        ContainerArgs(gpu_count=True).to_wire()  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError):
        ContainerArgs(knowledge_cutoff="   ").to_wire()
    with pytest.raises(InvalidArgumentError):
        ContainerArgs(blocked_repos="django/django").to_wire()  # type: ignore[arg-type]

    async with StrataBoxClient(transport=transport) as client:
        async with client.create_sandbox(
            ContainerArgs(base_layer="base:cuda12"),
            gpu_mode=GpuMode.EXCLUSIVE_MIG,
            gpu_count=2,
            knowledge_cutoff="2025-03-01",
            blocked_repos=["django/django"],
        ) as sbx:
            assert sbx.info.gpu_mode == GpuMode.EXCLUSIVE_MIG
            assert sbx.info.allocated_gpus == ["MIG-GPU-0/0/0", "MIG-GPU-0/1/0"]
            assert sbx.info.knowledge_cutoff == "2025-03-01"
            assert sbx.info.blocked_repos == ["django/django"]

    with SyncStrataBoxClient(transport=transport) as sync_client:
        with sync_client.create_sandbox(
            backend=BackendKind.CONTAINER,
            gpu_mode="shared",
            gpu_count=1,
            knowledge_cutoff="2025-01-15",
            blocked_repos=["scikit-learn/scikit-learn"],
        ) as sync_sbx:
            assert sync_sbx.info.gpu_mode == GpuMode.SHARED
            assert sync_sbx.info.allocated_gpus == ["GPU-0"]
            assert sync_sbx.info.knowledge_cutoff == "2025-01-15"
            assert sync_sbx.info.blocked_repos == ["scikit-learn/scikit-learn"]


async def test_raw_binary_streams_direct_edge_ticket_and_zero_wake_frozen_io(
    tmp_path: Path,
) -> None:
    state = StreamPolicyMockState()
    transport = make_stream_policy_transport(state)

    binary_payload = bytes(range(256)) * 512  # 128 KiB raw binary (zero Base64)
    local_src = tmp_path / "weights.bin"
    local_src.write_bytes(binary_payload)

    async def _async_chunks() -> AsyncIterator[bytes]:
        for offset in range(0, len(binary_payload), 16384):
            yield binary_payload[offset : offset + 16384]

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            # 1. Control-plane zero-copy raw upload & download stream
            wr = await sbx.upload_file_stream(
                "/workspace/artifacts/chunked.bin",
                _async_chunks(),
                mode=0o640,
                create_parents=True,
            )
            assert wr.path == "/workspace/artifacts/chunked.bin"
            assert wr.bytes_written == len(binary_payload)
            last_method, last_path, last_params, _, _ = state.control_requests[-1]
            assert last_method == "PUT"
            assert last_path == f"/v1/sandboxes/{sbx.id}/files/raw"
            assert last_params == {
                "path": "/workspace/artifacts/chunked.bin",
                "create_parents": "true",
                "mode": str(0o640),
            }

            downloaded = bytearray()
            async for chunk in sbx.download_file_stream(
                "/workspace/artifacts/chunked.bin", chunk_size=8192
            ):
                downloaded.extend(chunk)
            assert bytes(downloaded) == binary_payload

            with pytest.raises(NotFoundError):
                async for _ in sbx.download_file_stream("/workspace/missing.bin"):
                    pass

            # Pause container -> frozen zero-wake upload/download/tar_stream stays PAUSED
            await sbx.pause()
            assert sbx.state == SandboxState.PAUSED

            wr_path = await sbx.upload_file_stream(
                "/workspace/artifacts/from_path.bin",
                local_src,
                direct_edge=True,
            )
            assert wr_path.bytes_written == len(binary_payload)
            assert sbx.state == SandboxState.PAUSED
            assert state.minted_count == 1
            assert len(state.edge_requests) == 1
            edge_method, edge_origin, edge_path, edge_params, edge_hdrs, edge_len = (
                state.edge_requests[-1]
            )
            assert edge_method == "PUT"
            assert edge_origin == "http://edge-01.internal:19090"
            assert edge_path == f"/v1/edge/sandboxes/{sbx.id}/files/raw"
            assert edge_params["path"] == "/workspace/artifacts/from_path.bin"
            assert HEADER_TRANSFER_TICKET in edge_hdrs
            assert edge_len == len(binary_payload)

            # Second direct_edge call reuses cached unexpired ticket without extra control RTT
            direct_dl = bytearray()
            async for chunk in sbx.download_file_stream(
                "/workspace/artifacts/from_path.bin",
                direct_edge=True,
                chunk_size=16384,
            ):
                direct_dl.extend(chunk)
            assert bytes(direct_dl) == binary_payload
            assert state.minted_count == 1
            assert len(state.edge_requests) == 2
            assert sbx.state == SandboxState.PAUSED

            # Tar stream via direct_edge
            tar_buf = bytearray()
            async for chunk in sbx.download_tar_stream("/workspace/artifacts", direct_edge=True):
                tar_buf.extend(chunk)
            assert state.minted_count == 1
            assert len(state.edge_requests) == 3
            assert sbx.state == SandboxState.PAUSED
            with tarfile.open(fileobj=io.BytesIO(bytes(tar_buf)), mode="r:gz") as tf:
                names = sorted(tf.getnames())
                assert "workspace/artifacts/chunked.bin" in names
                assert "workspace/artifacts/from_path.bin" in names

            # Expired/tampered explicit ticket raises ForbiddenError
            bad_ticket = TransferTicket(
                sandbox_id=sbx.id,
                edge_endpoint="http://edge-01.internal:19090",
                ticket="tampered-hmac",
                expires_at_ms=int(time.time() * 1000) + 60_000,
            )
            assert isinstance(bad_ticket, TransferTicketResult)
            with pytest.raises(ForbiddenError):
                async for _ in sbx.download_file_stream(
                    "/workspace/artifacts/from_path.bin",
                    transfer_ticket=bad_ticket,
                ):
                    pass

            # Cached ticket near expiry triggers automatic re-mint
            state.ticket_ttl_ms = 60_000
            sbx._cached_ticket = TransferTicketResult(
                sandbox_id=sbx.id,
                edge_endpoint="http://edge-01.internal:19090",
                ticket="about-to-expire",
                expires_at_ms=int(time.time() * 1000) + 1000,
            )
            await sbx.upload_file_stream(
                "/workspace/artifacts/reminted.txt",
                [b"hello ", b"direct ", b"edge"],
                direct_edge=True,
            )
            assert state.minted_count == 2

        # MicroVM paused -> auto-resumes (`x-stratabox-auto-resumed: true`) -> state becomes RUNNING
        async with client.run_microvm() as uvm:
            await uvm.pause()
            assert uvm.state == SandboxState.PAUSED
            await uvm.upload_file_stream("/workspace/uvm.txt", b"wake-vm")
            assert uvm.state == SandboxState.RUNNING

    # Synchronous SyncSandbox streaming + early generator exit without ResourceWarning
    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        with sync_client.run_container() as sync_sbx:
            ticket = sync_sbx.create_transfer_ticket(ttl_secs=120)
            assert ticket.sandbox_id == sync_sbx.id
            sync_wr = sync_sbx.upload_file_stream(
                "/workspace/sync.bin",
                [b"part-1-", b"part-2-", b"part-3"],
                direct_edge=True,
            )
            assert sync_wr.bytes_written == 20

            full_sync = b"".join(
                sync_sbx.download_file_stream("/workspace/sync.bin", direct_edge=True, chunk_size=6)
            )
            assert full_sync == b"part-1-part-2-part-3"

            # Early break closes underlying async stream cleanly
            for first_chunk in sync_sbx.download_tar_stream("/workspace", chunk_size=16):
                assert len(first_chunk) > 0
                break
