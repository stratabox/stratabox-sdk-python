"""Tests for binary file roundtrips, interactive streaming, in-sandbox HTTP proxy, and `FnCall`."""

from __future__ import annotations

from typing import TYPE_CHECKING

import httpx
import pytest

from stratabox import (
    StrataBoxClient,
    StrataBoxFnCallArgs,
    GpuMode,
    StreamChannel,
    TimeoutError,
)

if TYPE_CHECKING:
    from .conftest import MockApiState


async def test_binary_file_roundtrip_list_stat_delete(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    _, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with await client.run_container() as sbx:
            # Full 256-byte non-UTF8 binary payload roundtrip
            binary_blob = bytes(range(256)) * 4
            w_res = await sbx.write_file("/workspace/bin/blob.dat", binary_blob, mode=0o755)
            assert w_res.bytes_written == 1024

            got_bytes = await sbx.read_file("/workspace/bin/blob.dat")
            assert got_bytes == binary_blob

            # Partial read with offset & max_bytes
            partial = await sbx.read_file_info(
                "/workspace/bin/blob.dat",
                offset=10,
                max_bytes=32,
            )
            assert partial.data == binary_blob[10:42]
            assert partial.size_bytes == 1024
            assert partial.truncated is True

            # Stat existing vs missing file
            st_ok = await sbx.stat_file("/workspace/bin/blob.dat")
            assert st_ok.exists is True
            assert st_ok.is_file is True
            assert st_ok.mode == 0o755
            assert st_ok.size_bytes == 1024

            st_missing = await sbx.stat_file("/workspace/bin/missing.dat")
            assert st_missing.exists is False

            # List directory (supports both list[FileEntry] and .entries/.path)
            await sbx.write_file("/workspace/bin/readme.txt", "hello UTF-8 世界")
            listing = await sbx.list_dir("/workspace/bin")
            assert listing.path == "/workspace/bin"
            assert len(listing) == 2
            assert len(listing.entries) == 2
            assert [e.name for e in listing] == ["blob.dat", "readme.txt"]
            assert await sbx.read_text("/workspace/bin/readme.txt") == "hello UTF-8 世界"

            # Recursive delete
            del_res = await sbx.delete_file("/workspace/bin", recursive=True)
            assert del_res.deleted is True
            assert len(await sbx.list_dir("/workspace/bin")) == 0


async def test_interactive_streaming_and_stream_shell_generator(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    _, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with await client.run_container() as sbx:
            frames = [
                f
                async for f in sbx.stream_shell(
                    "cat",
                    stdin="interactive-input\n",
                    pty=True,
                    wait_ms=100,
                )
            ]
            assert len(frames) == 3
            assert frames[0].channel == StreamChannel.STDOUT
            assert frames[0].text == "line1\ninteractive-input\n"
            assert frames[1].channel == StreamChannel.STDERR
            assert frames[1].data == b"warn\n"
            assert frames[2].channel == StreamChannel.EXIT
            assert frames[2].exit_code == 0
            assert frames[2].eof is True


async def test_stream_shell_timeout_raises_typed_timeout_error() -> None:
    async def never_done_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/sandboxes":
            return httpx.Response(
                200,
                json={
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
                    "created_at_ms": 1,
                    "last_active_at_ms": 1,
                },
            )
        if request.url.path.endswith("/stream/start"):
            return httpx.Response(200, json={"stream_id": "s-1", "session_id": "default"})
        if request.url.path.endswith("/stream/poll"):
            return httpx.Response(
                200,
                json={"stream_id": "s-1", "frames": [], "done": False, "truncated": False},
            )
        return httpx.Response(
            200,
            json={
                "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000001",
                "state": "STOPPED",
            },
        )

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(never_done_handler),
    ) as client:
        async with await client.run_container() as sbx:
            with pytest.raises(TimeoutError) as exc_info:
                async for _ in sbx.stream_shell("hang", timeout=0.03, poll_interval=0.01):
                    pass
            assert exc_info.value.code == "TIMEOUT"
            assert exc_info.value.edge_id == "edge-01"


async def test_http_proxy_and_stateless_fncall(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    state, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with await client.run_container() as sbx:
            # GET omits body_b64; POST base64-encodes binary/string body
            get_res = await sbx.http_request("get", "http://127.0.0.1:3000/ping")
            assert "body_b64" not in state.recorded[-1].json_body
            assert get_res.status_code == 200
            assert get_res.json()["method"] == "GET"

            post_res = await sbx.http_request(
                "post",
                "http://127.0.0.1:3000/upload",
                headers={"X-Test": "1"},
                body=b"\x00\xff\xfe\xfd",
                timeout=15.0,
            )
            assert state.recorded[-1].json_body["timeout_ms"] == 15_000
            assert post_res.json()["echo_len"] == 4

        # FnCall with warm Python, exclusive MIG GPU mode, and mixed text + binary files
        fn_args = StrataBoxFnCallArgs(
            language="python",
            code="import torch; print(42)",
            files={
                "helper.py": "VAL = 42\n",
                "weights.bin": b"\x01\x02\x03\x04",
            },
            compile_cmd="python -m py_compile helper.py",
            run_cmd="python main.py",
            stdin="input-line\n",
            use_warm_python=True,
            gpu_mode=GpuMode.EXCLUSIVE_MIG,
            project_id="root",
            task_id="kernel-bench-1",
        )
        fn_res = await client.run_fncall(fn_args, timeout=30.0)
        wire = state.recorded[-1].json_body
        assert wire["files"] == {"helper.py": "VAL = 42\n"}
        assert "weights.bin" in wire["files_b64"]
        assert wire["gpu_mode"] == "exclusive_mig"
        assert wire["timeout_ms"] == 30_000
        assert fn_res.ok
        assert fn_res.warm_hit is True
        assert fn_res.compile_duration_ms == 12
        assert fn_res.duration_ms == 16
        assert fn_res.edge_id == "edge-node-01"
