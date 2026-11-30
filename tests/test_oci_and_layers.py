"""Unit tests for OCI runtime config, fractional CPU millicores, `FnCall` output files, and OCI layer uploads."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

import stratabox
from stratabox import (
    DEFAULT_FILE_READ_CHUNK_BYTES,
    DEFAULT_FILE_WRITE_CHUNK_BYTES,
    AlreadyExistsError,
    FnCallResult,
    InvalidArgumentError,
    LayerInfo,
    LayerKind,
    OciRuntimeConfig,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxSandboxRunArgs,
    StrataBoxVmRunArgs,
    SyncStrataBoxClient,
)
from stratabox.constants import (
    ROUTE_LAYERS_IMPORT_OCI,
    ROUTE_LAYERS_UPLOAD,
    ROUTE_SANDBOX_STREAM_KILL,
)

from ._streaming_mock import StreamingMockState, make_streaming_transport


def test_constants_and_public_exports() -> None:
    assert ROUTE_SANDBOX_STREAM_KILL == "/v1/sandboxes/{id}/stream/kill"
    assert ROUTE_LAYERS_IMPORT_OCI == "/v1/layers/import_oci"
    assert ROUTE_LAYERS_UPLOAD == "/v1/layers/upload"
    assert DEFAULT_FILE_WRITE_CHUNK_BYTES == 16 * 1024 * 1024
    assert DEFAULT_FILE_READ_CHUNK_BYTES == 16 * 1024 * 1024

    for symbol in (
        "OciRuntimeConfig",
        "StreamKillResult",
        "DEFAULT_FILE_WRITE_CHUNK_BYTES",
        "DEFAULT_FILE_READ_CHUNK_BYTES",
    ):
        assert hasattr(stratabox, symbol)
        assert symbol in stratabox.__all__


def test_oci_runtime_config_and_layer_info_wire_roundtrip() -> None:
    wire_doc = {
        "env": {"PATH": "/usr/local/bin:/usr/bin", "FOO": "bar=baz"},
        "working_dir": "/testbed",
        "user": "1000:1000",
        "entrypoint": ["/bin/sh", "-c"],
        "cmd": ["pytest"],
        "labels": {"maintainer": "stratabox"},
        "architecture": "amd64",
        "os": "linux",
    }
    cfg = OciRuntimeConfig.from_wire(wire_doc)
    assert cfg.env == {"PATH": "/usr/local/bin:/usr/bin", "FOO": "bar=baz"}
    assert cfg.working_dir == "/testbed"
    assert cfg.user == "1000:1000"
    assert cfg.entrypoint == ["/bin/sh", "-c"]
    assert cfg.cmd == ["pytest"]
    assert cfg.labels == {"maintainer": "stratabox"}
    assert cfg.architecture == "amd64"
    assert cfg.os == "linux"
    assert cfg.to_wire() == wire_doc

    from_list = OciRuntimeConfig.from_wire(
        {"env": ["A=1", "B=x=y", "EMPTY="], "entrypoint": [], "cmd": []}
    )
    assert from_list.env == {"A": "1", "B": "x=y", "EMPTY": ""}
    assert from_list.working_dir is None
    assert from_list.labels == {}
    assert from_list.to_wire() == {
        "env": {"A": "1", "B": "x=y", "EMPTY": ""},
        "entrypoint": [],
        "cmd": [],
    }

    with_cfg = LayerInfo.from_wire(
        {
            "layer_id": "base:py312",
            "kind": "base",
            "size_bytes": 100,
            "sha256": "deadbeef",
            "edge_ids": ["edge-01"],
            "oci_config": wire_doc,
        }
    )
    assert with_cfg.oci_config == cfg

    without_cfg = LayerInfo.from_wire(
        {
            "layer_id": "ws:plain",
            "kind": "workspace",
            "size_bytes": 50,
            "sha256": "cafe",
        }
    )
    assert without_cfg.oci_config is None


@pytest.mark.parametrize(
    "args_cls",
    [
        StrataBoxSandboxRunArgs,
        StrataBoxContainerRunArgs,
        StrataBoxMicroVmRunArgs,
        StrataBoxVmRunArgs,
    ],
)
def test_run_args_cpu_millicores_scratch_quota_dns_and_oci_config(
    args_cls: type[
        StrataBoxSandboxRunArgs
        | StrataBoxContainerRunArgs
        | StrataBoxMicroVmRunArgs
        | StrataBoxVmRunArgs
    ],
) -> None:
    default_wire = args_cls().to_wire()
    assert default_wire["cpu_cores_limit"] == 4
    assert default_wire["cpu_millicores"] == 4000
    assert isinstance(default_wire["cpu_millicores"], int)
    assert default_wire["apply_oci_config"] is True
    assert "scratch_quota_mb" not in default_wire
    assert "dns_servers" not in default_wire

    frac_wire = args_cls(cpu_cores_limit=0.5).to_wire()
    assert frac_wire["cpu_millicores"] == 500
    assert frac_wire["cpu_cores_limit"] == 1

    tiny_wire = args_cls(cpu_cores_limit=0.05).to_wire()
    assert tiny_wire["cpu_millicores"] == 100
    assert tiny_wire["cpu_cores_limit"] == 1

    explicit_wire = args_cls(
        cpu_cores_limit=8.0,
        cpu_millicores=2500,
        scratch_quota_mb=1024,
        dns_servers=["1.1.1.1", "8.8.8.8"],
        apply_oci_config=False,
    ).to_wire()
    assert explicit_wire["cpu_millicores"] == 2500
    assert explicit_wire["cpu_cores_limit"] == 3
    assert explicit_wire["scratch_quota_mb"] == 1024
    assert explicit_wire["dns_servers"] == ["1.1.1.1", "8.8.8.8"]
    assert explicit_wire["apply_oci_config"] is False

    exact_wire = args_cls(cpu_millicores=2000).to_wire()
    assert exact_wire["cpu_millicores"] == 2000
    assert exact_wire["cpu_cores_limit"] == 2

    with pytest.raises(InvalidArgumentError):
        args_cls(cpu_millicores=0).to_wire()
    with pytest.raises(InvalidArgumentError):
        args_cls(cpu_millicores=-500).to_wire()
    with pytest.raises(InvalidArgumentError):
        args_cls(cpu_millicores=True).to_wire()  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError):
        args_cls(scratch_quota_mb=-1).to_wire()
    with pytest.raises(InvalidArgumentError):
        args_cls(scratch_quota_mb=True).to_wire()  # type: ignore[arg-type]


async def test_fncall_env_and_output_files_async_and_sync() -> None:
    state = StreamingMockState()
    transport = make_streaming_transport(state)

    fn_args = StrataBoxFnCallArgs(
        language="bash",
        run_cmd="echo hello > /workspace/out.txt",
        env={"TRIAL_ID": "t-1", "DEBUG": "1"},
        return_workspace_files=True,
    )
    wire = fn_args.to_wire(timeout=30.0)
    assert wire["env"] == {"TRIAL_ID": "t-1", "DEBUG": "1"}
    assert wire["return_workspace_files"] is True

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        res = await client.run_fncall(fn_args, timeout=30.0)
        assert isinstance(res, FnCallResult)
        assert res.ok
        assert "DEBUG" in res.stdout and "TRIAL_ID" in res.stdout
        assert res.output_files == {
            "logs/verifier/reward.txt": b"1.0\n",
            "artifacts/blob.bin": b"\x00\x01\xff\xfe",
        }

    minimal = FnCallResult.from_wire(
        {
            "exit_code": 0,
            "stdout": "",
            "stderr": "",
            "truncated": False,
            "compile_duration_ms": 0,
            "run_duration_ms": 1,
            "warm_hit": False,
            "edge_id": "edge-01",
        }
    )
    assert minimal.output_files_b64 == {}
    assert minimal.output_files == {}

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        sync_res = sync_client.run_fncall(fn_args, timeout=30.0)
        assert sync_res.output_files == {
            "logs/verifier/reward.txt": b"1.0\n",
            "artifacts/blob.bin": b"\x00\x01\xff\xfe",
        }


async def test_import_oci_layer_and_upload_layer_stream_async_and_sync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    state = StreamingMockState()
    transport = make_streaming_transport(state)

    archive_bytes = (b"STRATABOX-OCI-TAR-BLOCK-" * 60_000)[: 1_200_123]
    archive_path = tmp_path / "image.tar"
    archive_path.write_bytes(archive_bytes)

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=transport,
        max_retries=2,
    ) as client:
        imported = await client.import_oci_layer(
            "base:eval-py312",
            "docker:python:3.12-slim",
            image_ref="python:3.12-slim",
            multi_device=True,
            overwrite=True,
            pull_if_missing=True,
            timeout=300.0,
        )
        assert isinstance(imported, LayerInfo)
        assert imported.layer_id == "base:eval-py312"
        assert imported.kind == LayerKind.BASE
        assert imported.oci_config is not None
        assert imported.oci_config.working_dir == "/testbed"
        assert imported.oci_config.user == "appuser"
        assert imported.oci_config.env == {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
        assert imported.oci_config.entrypoint == ["/usr/bin/env"]
        assert imported.oci_config.cmd == ["bash"]

        last_method, last_path, _, last_body = state.requests[-1]
        assert last_method == "POST"
        assert last_path == ROUTE_LAYERS_IMPORT_OCI
        assert last_body == {
            "layer_id": "base:eval-py312",
            "source": "docker:python:3.12-slim",
            "image_ref": "python:3.12-slim",
            "multi_device": True,
            "overwrite": True,
            "pull_if_missing": True,
        }

        state.fail_upload_attempts = 1
        streamed = await client.upload_layer_stream(
            "base:uploaded-oci",
            archive_path,
            kind=LayerKind.BASE,
            format="oci_tar",
            overwrite=False,
            timeout=600.0,
        )
        assert state.upload_attempts == 2
        assert client.last_retry_count == 1
        assert streamed.layer_id == "base:uploaded-oci"
        assert streamed.kind == LayerKind.BASE
        assert streamed.size_bytes == len(archive_bytes)
        assert streamed.sha256 == hashlib.sha256(archive_bytes).hexdigest()
        assert state.uploaded_layer_bytes["base:uploaded-oci"] == archive_bytes
        assert streamed.oci_config is not None
        assert streamed.oci_config.working_dir == "/app"
        assert streamed.oci_config.env["PYTHONUNBUFFERED"] == "1"

        u_method, u_path, u_params, u_meta = state.requests[-1]
        assert u_method == "POST"
        assert u_path == ROUTE_LAYERS_UPLOAD
        assert u_params == {
            "layer_id": "base:uploaded-oci",
            "kind": "base",
            "format": "oci_tar",
            "overwrite": "false",
        }
        assert u_meta["content_type"] == "application/octet-stream"
        assert u_meta["timeout"]["read"] == pytest.approx(605.0)

        with pytest.raises(AlreadyExistsError):
            await client.upload_layer_stream(
                "base:uploaded-oci",
                archive_path,
                kind="base",
                format="oci_tar",
                overwrite=False,
            )

        with pytest.raises(InvalidArgumentError):
            await client.import_oci_layer("", "docker:alpine")
        with pytest.raises(InvalidArgumentError):
            await client.import_oci_layer("base:x", "   ")
        with pytest.raises(InvalidArgumentError):
            await client.upload_layer_stream("", archive_path)
        with pytest.raises(InvalidArgumentError):
            await client.upload_layer_stream("ws:x", archive_path, format="zip")
        with pytest.raises(FileNotFoundError):
            await client.upload_layer_stream("ws:x", tmp_path / "does_not_exist.tar")
        with pytest.raises(InvalidArgumentError):
            await client.upload_layer_stream("ws:x", tmp_path)

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        sync_imported = sync_client.import_oci_layer(
            "base:sync-oci",
            "docker:alpine:3.20",
            overwrite=True,
            pull_if_missing=False,
        )
        assert sync_imported.layer_id == "base:sync-oci"
        assert sync_imported.oci_config is not None
        assert sync_imported.oci_config.working_dir == "/testbed"

        sync_uploaded = sync_client.upload_layer_stream(
            "ws:sync-rootfs",
            archive_path,
            kind=LayerKind.WORKSPACE,
            format="rootfs_tar",
            overwrite=True,
        )
        assert sync_uploaded.layer_id == "ws:sync-rootfs"
        assert sync_uploaded.kind == LayerKind.WORKSPACE
        assert sync_uploaded.size_bytes == len(archive_bytes)
        assert sync_uploaded.oci_config is None
        assert state.uploaded_layer_bytes["ws:sync-rootfs"] == archive_bytes
