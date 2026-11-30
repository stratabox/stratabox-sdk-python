"""Unit tests for immutable layer CRUD, sandbox fleet listing, batch file writes, and upperdir diff."""

from __future__ import annotations

import io
import os
import stat
import tarfile
from pathlib import Path

import pytest

from stratabox import (
    AlreadyExistsError,
    BackendKind,
    BatchFileWriteResult,
    BatchStopResult,
    DeleteLayerResult,
    ErrorCode,
    FileChangeKind,
    InvalidArgumentError,
    LayerInfo,
    LayerKind,
    ModifiedFileEntry,
    NotFoundError,
    SandboxState,
    StrataBoxAlreadyExistsError,
    StrataBoxClient,
    StrataBoxSandboxRunArgs,
    error_from_wire,
)

from ._catalog_mock import CatalogMockState, make_catalog_transport


async def test_layer_upload_from_directory_tar_and_bytes_plus_crud(tmp_path: Path) -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    src_dir = tmp_path / "repo_src"
    (src_dir / "pkg").mkdir(parents=True)
    (src_dir / "empty_dir").mkdir()
    (src_dir / "pkg" / "main.py").write_text("print('hello stratabox')\n", encoding="utf-8")
    script_path = src_dir / "run.sh"
    script_path.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    os.chmod(script_path, 0o755)
    os.symlink("pkg/main.py", src_dir / "entry.py")

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        info_ws = await client.upload_layer(
            "ws/my-repo:v1",
            src_dir,
            kind=LayerKind.WORKSPACE,
            overwrite=True,
        )
        assert isinstance(info_ws, LayerInfo)
        assert info_ws.layer_id == "ws/my-repo:v1"
        assert info_ws.kind == LayerKind.WORKSPACE
        assert info_ws.size_bytes > 0
        assert info_ws.edge_ids == ["edge-01", "edge-02"]

        raw_archive = state.layer_archives["ws/my-repo:v1"]
        assert raw_archive[:2] == b"\x1f\x8b"
        with tarfile.open(fileobj=io.BytesIO(raw_archive), mode="r:gz") as tf:
            members = {m.name: m for m in tf.getmembers()}
            assert "pkg/main.py" in members
            assert "run.sh" in members
            assert "entry.py" in members
            assert "empty_dir" in members
            assert stat.S_IMODE(members["run.sh"].mode) & 0o111 == 0o111
            assert members["entry.py"].issym()
            assert members["entry.py"].linkname == "pkg/main.py"
            assert tf.extractfile(members["pkg/main.py"]).read() == b"print('hello stratabox')\n"  # type: ignore[union-attr]

        tar_file = tmp_path / "toolkit.tar.gz"
        tar_file.write_bytes(raw_archive)
        info_tk = await client.upload_layer("tk/tools:v2", tar_file, kind="toolkit", overwrite=False)
        assert info_tk.kind == LayerKind.TOOLKIT
        assert state.requests[-1][3]["overwrite"] is False

        assert StrataBoxAlreadyExistsError is AlreadyExistsError
        assert ErrorCode.ALREADY_EXISTS == "ALREADY_EXISTS"
        assert ErrorCode.ALREADY_EXISTS.default_status_code == 409
        assert ErrorCode.from_http_status(409) == ErrorCode.ALREADY_EXISTS
        with pytest.raises(AlreadyExistsError) as exc_exists:
            await client.upload_layer("tk/tools:v2", tar_file, kind="toolkit", overwrite=False)
        assert exc_exists.value.code == ErrorCode.ALREADY_EXISTS.value
        assert exc_exists.value.status_code == 409

        raw_409 = error_from_wire(409, None, fallback_text="Conflict")
        assert isinstance(raw_409, AlreadyExistsError)
        assert raw_409.code == "ALREADY_EXISTS"
        assert raw_409.status_code == 409

        info_base = await client.upload_layer("base:py311", raw_archive, kind=LayerKind.BASE)
        assert info_base.kind == LayerKind.BASE

        all_layers = await client.list_layers()
        assert len(all_layers) == 3
        ws_only = await client.list_layers(kind=LayerKind.WORKSPACE, prefix="ws/")
        assert [layer.layer_id for layer in ws_only] == ["ws/my-repo:v1"]
        tk_only = await client.list_layers(kind="toolkit")
        assert [layer.layer_id for layer in tk_only] == ["tk/tools:v2"]

        fetched = await client.get_layer("ws/my-repo:v1")
        assert fetched.sha256 == info_ws.sha256
        assert await client.layer_exists("ws/my-repo:v1") is True
        assert await client.layer_exists("ws/does-not-exist:v9") is False
        with pytest.raises(NotFoundError):
            await client.get_layer("ws/does-not-exist:v9")

        del_res = await client.delete_layer("ws/my-repo:v1")
        assert isinstance(del_res, DeleteLayerResult)
        assert del_res.layer_id == "ws/my-repo:v1"
        assert del_res.deleted is True
        assert del_res.deleted_edges == ["edge-01", "edge-02"]
        assert await client.layer_exists("ws/my-repo:v1") is False

        with pytest.raises(InvalidArgumentError):
            await client.upload_layer("   ", b"")
        with pytest.raises(InvalidArgumentError):
            await client.layer_exists("")


async def test_list_sandboxes_filters_and_stop_project_sandboxes() -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        s1 = await client.run_sandbox(
            StrataBoxSandboxRunArgs(backend=BackendKind.CONTAINER, project_id="proj-a", task_id="t1")
        )
        s2 = await client.run_sandbox(
            StrataBoxSandboxRunArgs(backend=BackendKind.MICROVM, project_id="proj-a", task_id="t2")
        )
        s3 = await client.run_sandbox(
            StrataBoxSandboxRunArgs(backend=BackendKind.CONTAINER, project_id="proj-b", task_id="t1")
        )
        await s2.pause()

        proj_a = await client.list_sandboxes(project_id="proj-a")
        assert {s.sandbox_id for s in proj_a} == {s1.id, s2.id}

        paused_uvm = await client.list_sandboxes(
            project_id="proj-a",
            state=SandboxState.PAUSED,
            backend=BackendKind.MICROVM,
            task_id="t2",
        )
        assert [s.sandbox_id for s in paused_uvm] == [s2.id]
        _, _, last_params, _ = state.requests[-1]
        assert last_params == {
            "project_id": "proj-a",
            "state": "PAUSED",
            "backend": "microvm",
            "task_id": "t2",
        }

        batch_res = await client.stop_project_sandboxes("proj-a")
        assert isinstance(batch_res, BatchStopResult)
        assert set(batch_res.stopped_ids) == {s1.id, s2.id}
        assert batch_res.failed == {}

        active_remaining = await client.list_sandboxes()
        assert [s.sandbox_id for s in active_remaining] == [s3.id]

        with_stopped = await client.list_sandboxes(project_id="proj-a", include_stopped=True)
        assert {s.sandbox_id for s in with_stopped} == {s1.id, s2.id}

        with pytest.raises(InvalidArgumentError):
            await client.stop_project_sandboxes("")


async def test_write_files_upload_tar_and_list_modified_files(tmp_path: Path) -> None:
    state = CatalogMockState()
    transport = make_catalog_transport(state)

    src_dir = tmp_path / "payload_dir"
    (src_dir / "nested").mkdir(parents=True)
    (src_dir / "nested" / "app.py").write_text("x = 42\n", encoding="utf-8")
    (src_dir / "data.bin").write_bytes(b"\x00\xff\x10\x20")

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            await sbx.pause()
            assert sbx.state == SandboxState.PAUSED

            req_count_before = len(state.requests)
            bw = await sbx.write_files(
                {
                    "/workspace/foo.txt": "hello world",
                    "/workspace/raw.bin": b"\xde\xad\xbe\xef",
                },
                mode=0o640,
                create_dirs=True,
            )
            assert len(state.requests) == req_count_before + 1
            assert isinstance(bw, BatchFileWriteResult)
            assert bw.files_written == 2
            assert bw.bytes_written == len("hello world") + 4
            assert sbx.state == SandboxState.RUNNING
            assert state.requests[-1][1] == f"/v1/sandboxes/{sbx.id}/files/batch_write"
            assert state.requests[-1][3]["files"][0]["mode"] == 0o640
            assert state.requests[-1][3]["files"][0]["create_dirs"] is True
            assert await sbx.read_file("/workspace/raw.bin") == b"\xde\xad\xbe\xef"

            req_count_before = len(state.requests)
            tw = await sbx.upload_tar(src_dir, dest_dir="/workspace/project")
            assert len(state.requests) == req_count_before + 1
            assert tw.files_written == 2
            assert tw.bytes_written == len("x = 42\n") + 4
            assert state.requests[-1][3]["dest_dir"] == "/workspace/project"
            assert await sbx.read_text("/workspace/project/nested/app.py") == "x = 42\n"
            assert await sbx.read_file("/workspace/project/data.bin") == b"\x00\xff\x10\x20"

            tar_bytes = state.sandbox_tars[-1][2]
            tw2 = await sbx.upload_tar(tar_bytes, dest_dir="/workspace/copy")
            assert tw2.files_written == 2
            assert await sbx.read_text("/workspace/copy/nested/app.py") == "x = 42\n"

            state.diff_files[sbx.id] = [
                {"path": "/workspace/new.py", "change": "added", "size_bytes": 128},
                {"path": "/workspace/old.py", "change": "modified", "size_bytes": 256},
                {"path": "/workspace/gone.py", "change": "deleted", "size_bytes": 0},
                {"path": "/workspace/replaced_dir", "change": "opaque_dir", "size_bytes": 0},
            ]
            diffs = await sbx.list_modified_files()
            assert diffs == [
                ModifiedFileEntry(path="/workspace/new.py", change=FileChangeKind.ADDED, size_bytes=128),
                ModifiedFileEntry(path="/workspace/old.py", change=FileChangeKind.MODIFIED, size_bytes=256),
                ModifiedFileEntry(path="/workspace/gone.py", change=FileChangeKind.DELETED, size_bytes=0),
                ModifiedFileEntry(path="/workspace/replaced_dir", change=FileChangeKind.OPAQUE_DIR, size_bytes=0),
            ]
