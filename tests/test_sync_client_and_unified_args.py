"""Unit tests for async resource context managers, `SyncStrataBoxClient`, and unified run arguments."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from stratabox import (
    BackendKind,
    FileChangeKind,
    GpuMode,
    InvalidArgumentError,
    LayerKind,
    QoSClass,
    Sandbox,
    SandboxGroup,
    SandboxInfo,
    SandboxState,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxSandboxRunArgs,
    StrataBoxVmRunArgs,
    SyncSandbox,
    SyncSandboxGroup,
    SyncStrataBoxClient,
    TransportError,
)

from ._catalog_mock import CatalogMockState, make_catalog_transport


async def test_async_with_without_await_and_backward_compatible_patterns() -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container(StrataBoxContainerRunArgs(base_layer="base:py311")) as s1:
            assert isinstance(s1, Sandbox)
            assert s1.state == SandboxState.RUNNING
            res = await s1.run_shell("echo direct-aenter")
            assert res.stdout == "ran:echo direct-aenter\n"
        assert s1.state == SandboxState.STOPPED

        async with await client.run_container() as s2:
            assert isinstance(s2, Sandbox)
            assert s2.state == SandboxState.RUNNING
        assert s2.state == SandboxState.STOPPED

        s3 = await client.run_container()
        assert s3.state == SandboxState.RUNNING
        await s3.stop()
        assert s3.state == SandboxState.STOPPED

        async with client.run_microvm() as uvm:
            assert uvm.backend == BackendKind.MICROVM
        assert uvm.state == SandboxState.STOPPED

        async with client.run_vm() as vm:
            assert vm.backend == BackendKind.FULLVM
        assert vm.state == SandboxState.STOPPED

        async with client.run_sandbox(StrataBoxSandboxRunArgs(backend="microvm")) as usbx:
            assert usbx.backend == BackendKind.MICROVM
        assert usbx.state == SandboxState.STOPPED

        async with client.run_container_group(StrataBoxContainerRunArgs(), count=3) as grp:
            assert isinstance(grp, SandboxGroup)
            assert len(grp) == 3
            assert all(s.state == SandboxState.RUNNING for s in grp)
        assert all(s.state == SandboxState.STOPPED for s in grp)

        async with await client.run_container_group(count=2) as legacy_grp:
            assert len(legacy_grp) == 2
        assert all(s.state == SandboxState.STOPPED for s in legacy_grp)

        async with client.run_sandbox_group(
            StrataBoxSandboxRunArgs(base_layer="base:default"),
            count=2,
            backend=BackendKind.MICROVM,
        ) as sgrp:
            assert len(sgrp) == 2
            assert all(s.backend == BackendKind.MICROVM for s in sgrp)
        assert all(s.state == SandboxState.STOPPED for s in sgrp)


def test_sync_stratabox_client_full_workflow(tmp_path: Path) -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    ws_dir = tmp_path / "sync_ws"
    ws_dir.mkdir()
    (ws_dir / "hello.txt").write_text("sync-hello", encoding="utf-8")

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        assert client.healthz() == {"status": "ok"}

        uploaded = client.upload_layer("ws/sync-layer:v1", ws_dir, kind=LayerKind.WORKSPACE)
        assert uploaded.layer_id == "ws/sync-layer:v1"
        assert client.layer_exists("ws/sync-layer:v1") is True
        assert [layer.layer_id for layer in client.list_layers()] == ["ws/sync-layer:v1"]

        with client.run_container(
            StrataBoxContainerRunArgs(base_layer="base:py311", idle_auto_pause_ms=5000)
        ) as sbx:
            assert isinstance(sbx, SyncSandbox)
            assert sbx.info.idle_auto_pause_ms == 5000
            out = sbx.run_shell("echo hi")
            assert out.stdout == "ran:echo hi\n"

            sbx.write_file("/workspace/one.txt", "1")
            assert sbx.read_text("/workspace/one.txt") == "1"

            bw = sbx.write_files({"/workspace/a.txt": "aa", "/workspace/b.bin": b"\x01\x02"})
            assert bw.files_written == 2
            assert bw.bytes_written == 4

            tw = sbx.upload_tar(ws_dir, dest_dir="/workspace/sub")
            assert tw.files_written == 1
            assert sbx.read_file("/workspace/sub/hello.txt") == b"sync-hello"

            state.diff_files[sbx.id] = [
                {"path": "/workspace/one.txt", "change": "added", "size_bytes": 1}
            ]
            diffs = sbx.list_modified_files()
            assert len(diffs) == 1
            assert diffs[0].change == FileChangeKind.ADDED

            sbx.pause()
            assert sbx.state == SandboxState.PAUSED
            sbx.resume()
            assert sbx.state == SandboxState.RUNNING
            sbx.update_network_rules({"pypi": True})
            packed = sbx.pack_diff("ws/sync-pack:v1", layer_kind=LayerKind.WORKSPACE)
            assert packed.layer_id == "ws/sync-pack:v1"
        assert sbx.state == SandboxState.STOPPED

        with client.run_container_group(count=2) as group:
            assert isinstance(group, SyncSandboxGroup)
            assert len(group) == 2
            group.pause_all()
            assert all(s.state == SandboxState.PAUSED for s in group)
            group.resume_all()
            assert all(s.state == SandboxState.RUNNING for s in group)
        assert all(s.state == SandboxState.STOPPED for s in group)

        fn_res = client.run_fncall(StrataBoxFnCallArgs(language="python", code="print(1)"))
        assert fn_res.ok

        p_sbx = client.run_sandbox(StrataBoxSandboxRunArgs(project_id="proj-sync"))
        assert len(client.list_sandboxes(project_id="proj-sync")) == 1
        stopped = client.stop_project_sandboxes("proj-sync")
        assert stopped.stopped_ids == [p_sbx.id]

        del_res = client.delete_layer("ws/sync-layer:v1")
        assert del_res.deleted is True

    assert not client._thread.is_alive()
    with pytest.raises(TransportError):
        client.healthz()


async def test_sync_client_works_safely_inside_running_asyncio_event_loop() -> None:
    """Verify `SyncStrataBoxClient` works cleanly when an `asyncio` event loop is already running."""
    running_loop = asyncio.get_running_loop()
    assert running_loop.is_running()

    state = CatalogMockState()
    transport = make_catalog_transport(state)

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        assert client._loop is not running_loop
        assert client.healthz() == {"status": "ok"}

        with client.run_container() as sbx:
            res = sbx.run_shell("echo inside-jupyter-loop")
            assert res.stdout == "ran:echo inside-jupyter-loop\n"
        assert sbx.state == SandboxState.STOPPED

        with client.run_sandbox_group(count=2, backend=BackendKind.MICROVM) as grp:
            assert len(grp) == 2
            assert all(s.backend == BackendKind.MICROVM for s in grp)
        assert all(s.state == SandboxState.STOPPED for s in grp)

    assert not client._thread.is_alive()


async def test_unified_run_args_relaxed_enums_and_idle_auto_pause_ms() -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    default_ctr = StrataBoxContainerRunArgs().to_wire()
    assert default_ctr["base_layer"] == "base:default"
    assert default_ctr["container_image"] == "base:default"
    assert "idle_auto_pause_ms" not in default_ctr

    base_only = StrataBoxContainerRunArgs(
        base_layer="base:py311",
        qos_class=QoSClass.LS,
        idle_auto_pause_ms=2500,
    ).to_wire()
    assert base_only["base_layer"] == "base:py311"
    assert base_only["container_image"] == "base:py311"
    assert base_only["qos_class"] == "LS"
    assert base_only["idle_auto_pause_ms"] == 2500

    img_only = StrataBoxContainerRunArgs(container_image="base:custom").to_wire()
    assert img_only["base_layer"] == "base:custom"
    assert img_only["container_image"] == "base:custom"

    uvm_wire = StrataBoxMicroVmRunArgs(qos_class=QoSClass.LS, idle_auto_pause_ms=1500).to_wire()
    assert uvm_wire["idle_auto_pause_ms"] == 1500
    assert uvm_wire["qos_class"] == "LS"

    vm_wire = StrataBoxVmRunArgs(qos_class=QoSClass.BE, idle_auto_pause_ms=3000).to_wire()
    assert vm_wire["idle_auto_pause_ms"] == 3000

    with pytest.raises(InvalidArgumentError):
        StrataBoxSandboxRunArgs(idle_auto_pause_ms=-10).to_wire()
    with pytest.raises(InvalidArgumentError):
        StrataBoxContainerRunArgs(idle_auto_pause_ms=True).to_wire()  # type: ignore[arg-type]

    fn_wire = StrataBoxFnCallArgs(code="print(1)", gpu_mode=GpuMode.SHARED).to_wire()
    assert fn_wire["gpu_mode"] == "shared"

    shared_args = StrataBoxSandboxRunArgs(
        backend=BackendKind.CONTAINER,
        base_layer="base:py311",
        workspace_layers=["ws/repo:v1"],
        qos_class=QoSClass.LS,
        idle_auto_pause_ms=4000,
        project_id="proj-unified",
        task_id="task-unified",
    )

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_sandbox(shared_args) as s_ctr:
            assert s_ctr.backend == BackendKind.CONTAINER
            assert s_ctr.info.base_layer == "base:py311"
            assert s_ctr.info.qos_class == QoSClass.LS
            assert s_ctr.info.idle_auto_pause_ms == 4000
            packed = await s_ctr.pack_diff("ws/out:v1", layer_kind=LayerKind.TOOLKIT)
            assert packed.layer_kind == LayerKind.TOOLKIT

        async with client.run_sandbox(shared_args, backend=BackendKind.MICROVM) as s_uvm:
            assert s_uvm.backend == BackendKind.MICROVM
            assert s_uvm.info.base_layer == "base:py311"
            assert s_uvm.info.idle_auto_pause_ms == 4000

        async with client.run_sandbox(shared_args, backend="vm") as s_vm:
            assert s_vm.backend == BackendKind.FULLVM
            assert s_vm.info.idle_auto_pause_ms == 4000

        info_no_idle = SandboxInfo.from_wire(
            {
                "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000001",
                "edge_id": "edge-01",
                "backend": "container",
                "state": "RUNNING",
                "project_id": "root",
                "qos_class": "BE",
                "memory_limit_mb": 4096,
                "cpu_cores_limit": 4,
                "ttl_running_stop": 300,
                "ttl_max_lifetime": 14400,
                "init_user": "root",
            }
        )
        assert info_no_idle.idle_auto_pause_ms is None
