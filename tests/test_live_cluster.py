"""Live StrataBox cluster integration test suite for `stratabox`.

Automatically skipped unless the `STRATABOX_ENDPOINT` environment variable is set.
Set `STRATABOX_TOKEN` to override the default root bearer token (`stratabox-root-token`).

Example:
    STRATABOX_ENDPOINT=http://127.0.0.1:18080 STRATABOX_TOKEN=stratabox-root-token \
        pytest -v tests/test_live_cluster.py
"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path

import pytest

from stratabox import (
    AlreadyExistsError,
    BackendKind,
    DEFAULT_ROOT_TOKEN,
    ErrorCode,
    FileChangeKind,
    LayerKind,
    Permission,
    ProjectQuotas,
    SandboxGroup,
    SandboxState,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxSandboxRunArgs,
    SyncSandbox,
    SyncSandboxGroup,
    SyncStrataBoxClient,
    extract_edge_id,
)

STRATABOX_ENDPOINT = os.environ.get("STRATABOX_ENDPOINT", "").strip()
STRATABOX_TOKEN = os.environ.get("STRATABOX_TOKEN", "").strip() or DEFAULT_ROOT_TOKEN

pytestmark = pytest.mark.skipif(
    not STRATABOX_ENDPOINT,
    reason="STRATABOX_ENDPOINT environment variable is not set; skipping live cluster integration tests",
)


async def test_live_healthz_and_fncall() -> None:
    """Verify control-plane liveness and stateless `run_fncall` (warm pool + subprocess)."""
    async with StrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as client:
        health = await client.healthz()
        assert health.get("status") == "ok"

        warm_res = await client.run_fncall(
            StrataBoxFnCallArgs(
                language="python",
                code="import math\nopen('scratch_marker.txt', 'w').write('x')\nprint(math.factorial(7))",
                use_warm_python=True,
                task_id=f"py-sdk-live-fn-{uuid.uuid4().hex[:8]}",
            )
        )
        assert warm_res.ok, warm_res.stderr
        assert warm_res.stdout.strip() == "5040"
        assert warm_res.warm_hit is True

        clean_res = await client.run_fncall(
            StrataBoxFnCallArgs(
                language="python",
                code="import os\nprint(os.path.exists('scratch_marker.txt'))",
                use_warm_python=True,
            )
        )
        assert clean_res.ok, clean_res.stderr
        assert clean_res.stdout.strip() == "False"

        subproc_res = await client.run_fncall(
            StrataBoxFnCallArgs(
                language="python",
                code=(
                    "import sys; sys.path.insert(0, '.')\n"
                    "import helper\n"
                    "print(helper.mul(int(sys.stdin.read().strip()), 6))"
                ),
                files={"helper.py": "def mul(a, b):\n    return a * b\n"},
                stdin="7\n",
                use_warm_python=False,
            )
        )
        assert subproc_res.ok, subproc_res.stderr
        assert subproc_res.stdout.strip() == "42"


async def test_live_layer_upload_exists_list_mount_and_delete(tmp_path: Path) -> None:
    """Verify HTTP layer upload, existence probe, 409 overwrite guard, listing, mount, and delete."""
    uid = uuid.uuid4().hex[:8]
    layer_id = f"ws/py-sdk-live-{uid}:v1"
    prefix = f"ws/py-sdk-live-{uid}"

    layer_src = tmp_path / "layer_src"
    (layer_src / "workspace" / "py_live").mkdir(parents=True, exist_ok=True)
    (layer_src / "workspace" / "py_live" / "hello.txt").write_text(
        f"HELLO_LIVE_LAYER_{uid}\n", encoding="utf-8"
    )
    script = layer_src / "workspace" / "py_live" / "tool.sh"
    script.write_text("#!/bin/sh\necho LAYER_SCRIPT_OK\n", encoding="utf-8")
    os.chmod(script, 0o755)

    async with StrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as client:
        try:
            assert await client.layer_exists(layer_id) is False

            uploaded = await client.upload_layer(
                layer_id,
                layer_src,
                kind=LayerKind.WORKSPACE,
            )
            assert uploaded.layer_id == layer_id
            assert uploaded.kind == LayerKind.WORKSPACE
            assert uploaded.size_bytes > 0
            assert len(uploaded.sha256) == 64

            assert await client.layer_exists(layer_id) is True

            with pytest.raises(AlreadyExistsError) as dup_exc:
                await client.upload_layer(
                    layer_id,
                    layer_src,
                    kind=LayerKind.WORKSPACE,
                    overwrite=False,
                )
            assert dup_exc.value.status_code == 409
            assert dup_exc.value.code == ErrorCode.ALREADY_EXISTS

            fetched = await client.get_layer(layer_id)
            assert fetched.layer_id == layer_id
            assert fetched.kind == LayerKind.WORKSPACE

            listed = await client.list_layers(kind=LayerKind.WORKSPACE, prefix=prefix)
            assert any(item.layer_id == layer_id for item in listed)

            async with client.run_container(
                StrataBoxContainerRunArgs(
                    base_layer="base:default",
                    workspace_layers=[layer_id],
                    memory_limit_mb=256,
                    cpu_cores_limit=1,
                    task_id=f"py-sdk-live-layer-{uid}",
                )
            ) as sbx:
                chk = await sbx.run_shell(
                    "cat /workspace/py_live/hello.txt && /workspace/py_live/tool.sh"
                )
                assert chk.ok, chk.stderr
                assert f"HELLO_LIVE_LAYER_{uid}" in chk.stdout
                assert "LAYER_SCRIPT_OK" in chk.stdout

            deleted = await client.delete_layer(layer_id)
            assert deleted.layer_id == layer_id
            assert deleted.deleted is True
            assert await client.layer_exists(layer_id) is False
        finally:
            if await client.layer_exists(layer_id):
                await client.delete_layer(layer_id)


async def test_live_run_container_group_pause_and_auto_resume() -> None:
    """Verify `async with client.run_container_group(...)`, `pause()`, transparent auto-resume, and `pause_all`/`resume_all`."""
    uid = uuid.uuid4().hex[:8]
    async with StrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as client:
        args = StrataBoxContainerRunArgs(
            base_layer="base:default",
            memory_limit_mb=256,
            cpu_cores_limit=1,
            task_id=f"py-sdk-live-group-{uid}",
        )
        async with client.run_container_group(args, count=2, concurrency=2) as group:
            assert isinstance(group, SandboxGroup)
            assert len(group) == 2

            for idx, sbx in enumerate(group):
                assert sbx.backend == BackendKind.CONTAINER
                assert sbx.edge_id == extract_edge_id(sbx.id)
                res = await sbx.run_shell(f"echo GROUP_ITEM_{idx} > /tmp/marker.txt && cat /tmp/marker.txt")
                assert res.ok, res.stderr
                assert res.stdout.strip() == f"GROUP_ITEM_{idx}"

            # Pause member 0 and verify transparent auto-resume on the next `run_shell` call.
            paused = await group[0].pause()
            assert paused.state == SandboxState.PAUSED
            assert group[0].state == SandboxState.PAUSED

            auto_resumed = await group[0].run_shell("cat /tmp/marker.txt && echo AUTO_RESUMED")
            assert auto_resumed.ok, auto_resumed.stderr
            assert "GROUP_ITEM_0" in auto_resumed.stdout
            assert "AUTO_RESUMED" in auto_resumed.stdout
            assert group[0].state == SandboxState.RUNNING

            # Group-level pause_all & resume_all across all members.
            pause_results = await group.pause_all()
            assert len(pause_results) == 2
            assert all(r.state == SandboxState.PAUSED for r in pause_results)

            resume_results = await group.resume_all()
            assert len(resume_results) == 2
            assert all(r.state == SandboxState.RUNNING for r in resume_results)

        assert all(sbx.state == SandboxState.STOPPED for sbx in group)


async def test_live_write_files_upload_tar_and_list_modified_files(tmp_path: Path) -> None:
    """Verify unified `run_sandbox`, `write_files`, `upload_tar`, deletion, and `list_modified_files`."""
    uid = uuid.uuid4().hex[:8]
    layer_id = f"ws/py-sdk-diff-{uid}:v1"

    base_ws = tmp_path / "base_ws"
    (base_ws / "workspace" / "diff_repo").mkdir(parents=True, exist_ok=True)
    (base_ws / "workspace" / "diff_repo" / "orig.txt").write_text("v1\n", encoding="utf-8")
    (base_ws / "workspace" / "diff_repo" / "obsolete.txt").write_text("remove\n", encoding="utf-8")

    tar_src = tmp_path / "tar_src"
    (tar_src / "pkg").mkdir(parents=True, exist_ok=True)
    (tar_src / "main.py").write_text("print('tar_main_ok')\n", encoding="utf-8")
    (tar_src / "pkg" / "util.py").write_text("VAL = 99\n", encoding="utf-8")

    async with StrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as client:
        await client.upload_layer(layer_id, base_ws, kind=LayerKind.WORKSPACE)
        try:
            async with client.run_sandbox(
                StrataBoxSandboxRunArgs(
                    backend=BackendKind.CONTAINER,
                    base_layer="base:default",
                    workspace_layers=[layer_id],
                    memory_limit_mb=256,
                    cpu_cores_limit=1,
                    task_id=f"py-sdk-live-files-{uid}",
                )
            ) as sbx:
                bw = await sbx.write_files(
                    {
                        "/workspace/added_a.py": "print('added_a')\n",
                        "/workspace/nested/added_b.py": "print('added_b')\n",
                        "/workspace/diff_repo/orig.txt": "v2_modified\n",
                    }
                )
                assert bw.files_written == 3
                assert bw.bytes_written > 0

                ut = await sbx.upload_tar(tar_src, dest_dir="/workspace/tar_dest")
                assert ut.files_written >= 2
                assert ut.bytes_written > 0

                del_res = await sbx.delete_file("/workspace/diff_repo/obsolete.txt")
                assert del_res.deleted is True

                verify = await sbx.run_shell(
                    "python3 /workspace/added_a.py && python3 /workspace/tar_dest/main.py && "
                    "cat /workspace/diff_repo/orig.txt"
                )
                assert verify.ok, verify.stderr
                assert "added_a" in verify.stdout
                assert "tar_main_ok" in verify.stdout
                assert "v2_modified" in verify.stdout

                diffs = await sbx.list_modified_files()
                by_path = {entry.path: entry for entry in diffs}

                assert by_path["/workspace/added_a.py"].change == FileChangeKind.ADDED
                assert by_path["/workspace/nested/added_b.py"].change == FileChangeKind.ADDED
                assert by_path["/workspace/tar_dest/main.py"].change == FileChangeKind.ADDED
                assert by_path["/workspace/tar_dest/pkg/util.py"].change == FileChangeKind.ADDED
                assert by_path["/workspace/diff_repo/orig.txt"].change == FileChangeKind.MODIFIED
                assert by_path["/workspace/diff_repo/obsolete.txt"].change == FileChangeKind.DELETED
        finally:
            if await client.layer_exists(layer_id):
                await client.delete_layer(layer_id)


async def test_live_list_sandboxes_and_stop_project_sandboxes() -> None:
    """Verify `list_sandboxes` filtering and `stop_project_sandboxes` cleanup + IAM quota release."""
    uid = uuid.uuid4().hex[:8]
    project_id = f"proj-py-live-{uid}"

    async with StrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as root_client:
        subproj = await root_client.create_project(
            name=f"Python SDK Live {uid}",
            project_id=project_id,
            quotas=ProjectQuotas(
                max_sandboxes_total=2,
                max_cpu_cores=4,
                max_memory_mb=1024,
                max_sandboxes_per_backend={"container": 2},
            ),
            permissions=[Permission.CREATE, Permission.DELETE, Permission.PAUSE],
            issue_initial_token=True,
        )
        assert subproj.initial_token is not None

        try:
            async with StrataBoxClient(
                endpoint=STRATABOX_ENDPOINT, token=subproj.initial_token
            ) as proj_client:
                sbx1 = await proj_client.run_container(
                    StrataBoxContainerRunArgs(
                        base_layer="base:default",
                        memory_limit_mb=256,
                        cpu_cores_limit=1,
                        task_id=f"py-live-ops-{uid}",
                    )
                )
                sbx2 = await proj_client.run_container(
                    StrataBoxContainerRunArgs(
                        base_layer="base:default",
                        memory_limit_mb=256,
                        cpu_cores_limit=1,
                        task_id=f"py-live-ops-{uid}",
                    )
                )
                expected_ids = {sbx1.id, sbx2.id}

                listed = await root_client.list_sandboxes(project_id=project_id)
                assert {s.sandbox_id for s in listed} == expected_ids

                stopped = await root_client.stop_project_sandboxes(project_id)
                assert set(stopped.stopped_ids) == expected_ids
                assert stopped.failed == {}

                listed_after = await root_client.list_sandboxes(project_id=project_id)
                assert listed_after == []

                # Verify IAM quota was immediately released after `stop_project_sandboxes`.
                async with proj_client.run_container(
                    StrataBoxContainerRunArgs(
                        base_layer="base:default",
                        memory_limit_mb=256,
                        cpu_cores_limit=1,
                    )
                ) as fresh:
                    res = await fresh.run_shell("echo QUOTA_RELEASED_OK")
                    assert res.ok and res.stdout.strip() == "QUOTA_RELEASED_OK"
        finally:
            await root_client.stop_project_sandboxes(project_id)


def test_live_sync_client_end_to_end() -> None:
    """Verify `SyncStrataBoxClient` end-to-end from plain synchronous Python."""
    uid = uuid.uuid4().hex[:8]
    with SyncStrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as client:
        assert client.healthz().get("status") == "ok"

        fn = client.run_fncall(
            StrataBoxFnCallArgs(language="python", code="print(21 * 2)", use_warm_python=True)
        )
        assert fn.ok and fn.stdout.strip() == "42"

        task_id = f"py-sdk-live-sync-{uid}"
        with client.run_container(
            StrataBoxContainerRunArgs(
                base_layer="base:default",
                memory_limit_mb=256,
                cpu_cores_limit=1,
                task_id=task_id,
            )
        ) as sbx:
            assert isinstance(sbx, SyncSandbox)
            bw = sbx.write_files({"/workspace/sync_probe.py": "print('SYNC_WRITE_OK')\n"})
            assert bw.files_written == 1

            listed = client.list_sandboxes(task_id=task_id)
            assert any(item.sandbox_id == sbx.id for item in listed)

            paused = sbx.pause()
            assert paused.state == SandboxState.PAUSED

            res = sbx.run_shell("python3 /workspace/sync_probe.py")
            assert res.ok and res.stdout.strip() == "SYNC_WRITE_OK"
            assert sbx.state == SandboxState.RUNNING

        assert sbx.state == SandboxState.STOPPED

        with client.run_container_group(
            StrataBoxContainerRunArgs(base_layer="base:default", memory_limit_mb=256, cpu_cores_limit=1),
            count=2,
        ) as group:
            assert isinstance(group, SyncSandboxGroup)
            assert len(group) == 2
            for idx, item in enumerate(group):
                out = item.run_shell(f"echo SYNC_GRP_{idx}")
                assert out.ok and out.stdout.strip() == f"SYNC_GRP_{idx}"
        assert all(item.state == SandboxState.STOPPED for item in group)


async def test_live_sync_client_inside_running_event_loop() -> None:
    """Verify `SyncStrataBoxClient` works cleanly inside an active `asyncio` event loop (Jupyter/TRL/OpenRLHF)."""
    assert asyncio.get_running_loop().is_running()
    with SyncStrataBoxClient(endpoint=STRATABOX_ENDPOINT, token=STRATABOX_TOKEN) as sync_client:
        with sync_client.run_container(
            StrataBoxContainerRunArgs(
                base_layer="base:default",
                memory_limit_mb=256,
                cpu_cores_limit=1,
            )
        ) as sbx:
            out = sbx.run_shell("echo SYNC_INSIDE_LOOP_OK")
            assert out.ok and out.stdout.strip() == "SYNC_INSIDE_LOOP_OK"
        assert sbx.state == SandboxState.STOPPED
