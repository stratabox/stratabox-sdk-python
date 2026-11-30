"""Unit tests for `download_tar`, safe tar extraction, and zero-temp-file `upload_layer_stream`."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import stat
import tempfile
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest

from stratabox import (
    DownloadTarResult,
    InvalidArgumentError,
    LayerInfo,
    LayerKind,
    SandboxState,
    StrataBoxClient,
    SyncStrataBoxClient,
)
from stratabox.archive import pack_tar_source, safe_extract_tar_bytes
from stratabox.constants import ROUTE_SANDBOX_FILES_DOWNLOAD_TAR

from ._extended_mock import ExtendedMockState, make_extended_transport, make_tar_gz


async def test_download_tar_async_sync_and_safe_extraction(tmp_path: Path) -> None:
    assert ROUTE_SANDBOX_FILES_DOWNLOAD_TAR == "/v1/sandboxes/{id}/files/download_tar"
    assert callable(pack_tar_source)
    assert callable(safe_extract_tar_bytes)

    archive = make_tar_gz(
        [
            ("dir", "nested", b"", 0o755),
            ("file", "nested/hello.txt", b"hello tar\n", 0o644),
            ("hardlink", "nested/hello_hard.txt", "nested/hello.txt", 0o644),
            ("file", "run.sh", b"#!/bin/sh\necho ok\n", 0o755),
            ("symlink", "link_to_hello.txt", "nested/hello.txt", 0o777),
        ]
    )

    dto = DownloadTarResult.from_wire(
        {
            "tar_b64": base64.b64encode(archive).decode("ascii"),
            "file_count": 3,
            "total_bytes": len(archive),
        }
    )
    assert dto.file_count == 3
    assert dto.total_bytes == len(archive)
    assert dto.tar_bytes() == archive

    state = ExtendedMockState(tar_by_source={"/workspace/out": archive})
    transport = make_extended_transport(state)

    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container() as sbx:
            await sbx.pause()
            assert sbx.state == SandboxState.PAUSED

            raw = await sbx.download_tar("/workspace/out", timeout=15.0)
            assert raw == archive
            assert sbx.state == SandboxState.RUNNING
            last_req = state.requests[-1]
            assert last_req[0] == "POST"
            assert last_req[1] == f"/v1/sandboxes/{sbx.id}/files/download_tar"
            assert last_req[4] == {"source_dir": "/workspace/out"}

            dest_async = tmp_path / "extracted_async"
            raw2 = await sbx.download_tar("/workspace/out", dest_dir=dest_async)
            assert raw2 == archive
            assert (dest_async / "nested" / "hello.txt").read_bytes() == b"hello tar\n"
            assert (dest_async / "nested" / "hello_hard.txt").read_bytes() == b"hello tar\n"
            assert stat.S_IMODE((dest_async / "run.sh").stat().st_mode) & 0o111 == 0o111
            link_path = dest_async / "link_to_hello.txt"
            assert link_path.is_symlink()
            assert link_path.read_bytes() == b"hello tar\n"

            with pytest.raises(InvalidArgumentError):
                await sbx.download_tar("   ")

    with SyncStrataBoxClient(transport=transport) as sync_client:
        with sync_client.run_container() as sbx:
            dest_sync = tmp_path / "extracted_sync"
            raw_sync = sbx.download_tar("/workspace/out", dest_dir=dest_sync)
            assert raw_sync == archive
            assert (dest_sync / "nested" / "hello.txt").read_bytes() == b"hello tar\n"


@pytest.mark.parametrize(
    ("label", "entries"),
    [
        ("dotdot_top", [("file", "../escape.txt", b"pwn", 0o644)]),
        ("dotdot_nested", [("file", "a/../../escape.txt", b"pwn", 0o644)]),
        ("abs_path", [("file", "/etc/evil.txt", b"pwn", 0o644)]),
        ("abs_symlink", [("symlink", "bad_link", "/etc/passwd", 0o777)]),
        ("rel_symlink_escape", [("symlink", "sub/bad_link", "../../outside.txt", 0o777)]),
        (
            "chained_symlink_escape",
            [
                ("dir", "sub", b"", 0o755),
                ("symlink", "sub/y", "x/..", 0o777),
                ("symlink", "sub/x", "..", 0o777),
            ],
        ),
        (
            "symlink_cycle",
            [
                ("symlink", "a", "b", 0o777),
                ("symlink", "b", "a", 0o777),
            ],
        ),
        ("hardlink_escape", [("hardlink", "hl", "../outside.txt", 0o644)]),
        ("fifo_special", [("fifo", "my_pipe", b"", 0o644)]),
    ],
)
async def test_download_tar_blocks_traversal_and_symlink_escapes(
    tmp_path: Path,
    label: str,
    entries: list[tuple[str, str, bytes | str, int]],
) -> None:
    malicious_tar = make_tar_gz(entries)
    state = ExtendedMockState(tar_by_source={"/evil": malicious_tar})
    transport = make_extended_transport(state)

    dest = tmp_path / f"safe_{label}"
    outside_probe = tmp_path / "escape.txt"
    assert not outside_probe.exists()

    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container() as sbx:
            with pytest.raises((InvalidArgumentError, ValueError)):
                await sbx.download_tar("/evil", dest_dir=dest)

    assert not outside_probe.exists()
    if label == "symlink_cycle":
        assert not (dest / "a").is_symlink()
        assert not (dest / "b").is_symlink()


async def test_download_tar_blocks_preexisting_symlink_ancestor_before_mkdir(tmp_path: Path) -> None:
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    dest = tmp_path / "dest"
    dest.mkdir()
    os.symlink(outside_dir, dest / "sub")

    tar_payload = make_tar_gz(
        [
            ("file", "sub/newdir/pwn.txt", b"escaped", 0o644),
        ]
    )
    state = ExtendedMockState(tar_by_source={"/escape_parent": tar_payload})
    transport = make_extended_transport(state)

    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container() as sbx:
            with pytest.raises(InvalidArgumentError):
                await sbx.download_tar("/escape_parent", dest_dir=dest)

    assert not (outside_dir / "newdir").exists()
    assert list(outside_dir.iterdir()) == []


async def test_upload_layer_stream_source_stream_zero_temp_files_async_and_sync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = ExtendedMockState()
    transport = make_extended_transport(state)

    chunks_data = [b"OCI-HDR-", b"CHUNK-1-" * 500, b"", b"CHUNK-2-" * 500, b"END"]
    expected_bytes = b"".join(chunks_data)

    def _forbid_tempfile(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("upload_layer_stream must not buffer to temp files")

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", _forbid_tempfile)
    monkeypatch.setattr(tempfile, "TemporaryFile", _forbid_tempfile)
    monkeypatch.setattr(tempfile, "mkstemp", _forbid_tempfile)

    async def async_chunks() -> AsyncIterator[bytes]:
        for c in chunks_data:
            await asyncio.sleep(0)
            yield c

    def sync_chunks() -> Iterator[bytes]:
        yield from chunks_data

    async with StrataBoxClient(transport=transport) as client:
        info_async = await client.upload_layer_stream(
            layer_id="base:stream-async",
            source_stream=async_chunks(),
            kind=LayerKind.BASE,
            format="oci_tar",
            overwrite=True,
        )
        assert isinstance(info_async, LayerInfo)
        assert info_async.layer_id == "base:stream-async"
        assert info_async.size_bytes == len(expected_bytes)
        assert info_async.sha256 == hashlib.sha256(expected_bytes).hexdigest()
        assert info_async.oci_config is not None
        assert info_async.oci_config.working_dir == "/app"
        assert state.uploaded_streams["base:stream-async"] == expected_bytes

        info_sync_iter = await client.upload_layer_stream(
            layer_id="ws:stream-sync-iter",
            source_stream=sync_chunks(),
            format="rootfs_tar",
        )
        assert info_sync_iter.size_bytes == len(expected_bytes)
        assert state.uploaded_streams["ws:stream-sync-iter"] == expected_bytes

        local_tar = tmp_path / "compat.tar"
        local_tar.write_bytes(expected_bytes)
        info_path = await client.upload_layer_stream("ws:compat-path", local_tar)
        assert info_path.size_bytes == len(expected_bytes)
        assert state.uploaded_streams["ws:compat-path"] == expected_bytes

        with pytest.raises(ValueError):
            await client.upload_layer_stream("ws:neither")
        with pytest.raises(ValueError):
            await client.upload_layer_stream(
                "ws:both", local_tar, source_stream=sync_chunks()
            )
        with pytest.raises(ValueError):
            await client.upload_layer_stream(
                "ws:raw-bytes", source_stream=b"not-an-iterator"  # type: ignore[arg-type]
            )

    with SyncStrataBoxClient(transport=transport) as sync_client:
        info_sync = sync_client.upload_layer_stream(
            layer_id="base:sync-stream",
            source_stream=sync_chunks(),
            kind=LayerKind.BASE,
            format="oci_tar",
        )
        assert info_sync.size_bytes == len(expected_bytes)
        assert state.uploaded_streams["base:sync-stream"] == expected_bytes

        with pytest.raises(ValueError):
            sync_client.upload_layer_stream("ws:sync-neither")
