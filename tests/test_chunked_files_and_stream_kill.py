"""Unit tests for chunked file reads/writes, disk streaming helpers, and `kill_stream` / `stream_shell` cancellation."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from stratabox import (
    DEFAULT_EXEC_TIMEOUT_MS,
    FileWriteResult,
    InvalidArgumentError,
    NotFoundError,
    StrataBoxClient,
    StreamChannel,
    StreamKillResult,
    SyncStrataBoxClient,
    TimeoutError,
)

from ._streaming_mock import StreamingMockState, make_streaming_transport


async def test_run_shell_never_sends_zero_timeout_ms_async_and_sync() -> None:
    state = StreamingMockState()
    transport = make_streaming_transport(state)

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            res_none = await sbx.run_shell("echo none", timeout=None)
            assert res_none.stdout == f"timeout_ms={DEFAULT_EXEC_TIMEOUT_MS}\n"

            res_zero = await sbx.run_shell("echo zero", timeout=0)
            assert res_zero.stdout == f"timeout_ms={DEFAULT_EXEC_TIMEOUT_MS}\n"

            with pytest.raises(InvalidArgumentError):
                await sbx.run_shell("echo bad", timeout=-1.0)

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        with sync_client.run_container() as sbx:
            res_sync = sbx.run_shell("echo sync-none", timeout=None)
            assert res_sync.stdout == f"timeout_ms={DEFAULT_EXEC_TIMEOUT_MS}\n"


async def test_kill_stream_and_stream_shell_cancel_cleanup() -> None:
    state = StreamingMockState()
    transport = make_streaming_transport(state)

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            started = await sbx.start_stream("hang")
            killed = await sbx.kill_stream(started.stream_id)
            assert isinstance(killed, StreamKillResult)
            assert killed.stream_id == started.stream_id
            assert killed.killed is True
            assert state.killed_streams[-1] == (started.stream_id, 9)

            killed_again = await sbx.kill_stream(started.stream_id, signal=15)
            assert killed_again.killed is False
            assert state.killed_streams[-1] == (started.stream_id, 15)

            with pytest.raises(InvalidArgumentError):
                await sbx.kill_stream("")
            with pytest.raises(InvalidArgumentError):
                await sbx.kill_stream(started.stream_id, signal=0)
            with pytest.raises(InvalidArgumentError):
                await sbx.kill_stream(started.stream_id, signal=True)  # type: ignore[arg-type]

            kills_before = len(state.killed_streams)
            frames = [f async for f in sbx.stream_shell("echo ok")]
            assert any(f.channel == StreamChannel.EXIT and f.exit_code == 0 for f in frames)
            assert len(state.killed_streams) == kills_before

            kills_before = len(state.killed_streams)
            with pytest.raises(TimeoutError):
                async for _ in sbx.stream_shell(
                    "hang", timeout=0.03, poll_interval=0.005, kill_on_cancel=True
                ):
                    pass
            assert len(state.killed_streams) == kills_before + 1
            assert state.killed_streams[-1][1] == 9

            kills_before = len(state.killed_streams)
            with pytest.raises(TimeoutError):
                async for _ in sbx.stream_shell(
                    "hang", timeout=0.03, poll_interval=0.005, kill_on_cancel=False
                ):
                    pass
            assert len(state.killed_streams) == kills_before

            kills_before = len(state.killed_streams)
            got_first = asyncio.Event()

            async def _consume() -> None:
                async for frame in sbx.stream_shell(
                    "slow-cancel", timeout=10.0, kill_on_cancel=True
                ):
                    if frame.channel == StreamChannel.STDOUT:
                        got_first.set()

            task = asyncio.create_task(_consume())
            await got_first.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert len(state.killed_streams) == kills_before + 1
            assert state.killed_streams[-1][1] == 9

            kills_before = len(state.killed_streams)
            agen = sbx.stream_shell("slow-cancel", timeout=10.0, kill_on_cancel=True)
            first_frame = await agen.__anext__()
            assert first_frame.text == "tick\n"
            await agen.aclose()
            assert len(state.killed_streams) == kills_before + 1


def test_sync_kill_stream_and_stream_shell_cancel_cleanup() -> None:
    state = StreamingMockState()
    transport = make_streaming_transport(state)

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        with client.run_container() as sbx:
            started = sbx.start_stream("hang")
            res = sbx.kill_stream(started.stream_id, signal=15)
            assert res == StreamKillResult(stream_id=started.stream_id, killed=True)
            assert state.killed_streams[-1] == (started.stream_id, 15)

            kills_before = len(state.killed_streams)
            with pytest.raises(TimeoutError):
                for _ in sbx.stream_shell(
                    "hang", timeout=0.03, poll_interval=0.005, kill_on_cancel=True
                ):
                    pass
            assert len(state.killed_streams) == kills_before + 1

            kills_before = len(state.killed_streams)
            for frame in sbx.stream_shell("slow-cancel", timeout=10.0, kill_on_cancel=True):
                assert frame.text == "tick\n"
                break
            assert len(state.killed_streams) == kills_before + 1


async def test_chunked_write_file_and_paginated_read_file_boundaries() -> None:
    state = StreamingMockState()
    transport = make_streaming_transport(state)

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            exact = bytes(range(256)) * 4
            req_before = len(state.requests)
            w_exact = await sbx.write_file(
                "/workspace/exact.bin", exact, mode=0o640, chunk_size=1024
            )
            assert w_exact == FileWriteResult(path="/workspace/exact.bin", bytes_written=1024)
            write_reqs = [r for r in state.requests[req_before:] if r[1].endswith("/files/write")]
            assert len(write_reqs) == 1
            assert write_reqs[0][3]["append"] is False
            assert write_reqs[0][3]["mode"] == 0o640

            w_app = await sbx.write_file(
                "/workspace/exact.bin", b"TAIL", append=True, chunk_size=1024
            )
            assert w_app.bytes_written == 4
            assert await sbx.read_file("/workspace/exact.bin") == exact + b"TAIL"

            large = bytes((i * 37) % 256 for i in range(3 * 1024 + 17))
            req_before = len(state.requests)
            w_large = await sbx.write_file(
                "/workspace/large.bin",
                large,
                mode=0o755,
                create_dirs=True,
                chunk_size=1024,
            )
            assert w_large.bytes_written == len(large)
            write_reqs = [r for r in state.requests[req_before:] if r[1].endswith("/files/write")]
            assert len(write_reqs) == 4
            assert [r[3]["append"] for r in write_reqs] == [False, True, True, True]
            assert all(r[3]["mode"] == 0o755 for r in write_reqs)
            assert all(r[3]["create_dirs"] is True for r in write_reqs)

            extra = b"X" * 2500
            req_before = len(state.requests)
            w_extra = await sbx.write_file(
                "/workspace/large.bin", extra, append=True, chunk_size=1024
            )
            assert w_extra.bytes_written == len(extra)
            write_reqs = [r for r in state.requests[req_before:] if r[1].endswith("/files/write")]
            assert len(write_reqs) == 3
            assert [r[3]["append"] for r in write_reqs] == [True, True, True]

            expected_full = large + extra

            state.server_read_cap = 700
            req_before = len(state.requests)
            got_full = await sbx.read_file("/workspace/large.bin", chunk_size=1024)
            assert got_full == expected_full
            read_reqs = [r for r in state.requests[req_before:] if r[1].endswith("/files/read")]
            assert len(read_reqs) == (len(expected_full) + 699) // 700

            got_tail = await sbx.read_file("/workspace/large.bin", offset=500, chunk_size=1024)
            assert got_tail == expected_full[500:]

            req_before = len(state.requests)
            got_slice = await sbx.read_file(
                "/workspace/large.bin", offset=100, max_bytes=250, chunk_size=1024
            )
            assert got_slice == expected_full[100:350]
            read_reqs = [r for r in state.requests[req_before:] if r[1].endswith("/files/read")]
            assert len(read_reqs) == 1

            got_big_slice = await sbx.read_file(
                "/workspace/large.bin", offset=100, max_bytes=1800, chunk_size=1024
            )
            assert got_big_slice == expected_full[100:1900]

            assert await sbx.read_file("/workspace/large.bin", max_bytes=0) == b""

            with pytest.raises(InvalidArgumentError):
                await sbx.write_file("/workspace/a", b"x", chunk_size=0)
            with pytest.raises(InvalidArgumentError):
                await sbx.read_file("/workspace/large.bin", chunk_size=-1)
            with pytest.raises(InvalidArgumentError):
                await sbx.read_file("/workspace/large.bin", offset=-1)
            with pytest.raises(InvalidArgumentError):
                await sbx.read_file("/workspace/large.bin", max_bytes=-5)


async def test_upload_and_download_file_path_async_and_sync(tmp_path: Path) -> None:
    state = StreamingMockState(server_read_cap=1500)
    transport = make_streaming_transport(state)

    payload = bytes((i * 19 + 7) % 256 for i in range(10_000))
    src_file = tmp_path / "source.bin"
    src_file.write_bytes(payload)
    empty_file = tmp_path / "empty.bin"
    empty_file.write_bytes(b"")

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with client.run_container() as sbx:
            up_res = await sbx.upload_file_path(
                src_file,
                "/workspace/streamed/payload.bin",
                mode=0o750,
                create_dirs=True,
                chunk_size=2048,
            )
            assert up_res.path == "/workspace/streamed/payload.bin"
            assert up_res.bytes_written == len(payload)
            assert state.files[(sbx.id, "/workspace/streamed/payload.bin")] == (payload, 0o750)

            dst_file = tmp_path / "nested" / "out" / "downloaded.bin"
            dl_bytes = await sbx.download_file_path(
                "/workspace/streamed/payload.bin",
                dst_file,
                chunk_size=2048,
            )
            assert dl_bytes == len(payload)
            assert dst_file.read_bytes() == payload

            up_empty = await sbx.upload_file_path(
                empty_file, "/workspace/empty.bin", chunk_size=1024
            )
            assert up_empty.bytes_written == 0
            dst_empty = tmp_path / "empty_out.bin"
            assert await sbx.download_file_path("/workspace/empty.bin", dst_empty) == 0
            assert dst_empty.exists()
            assert dst_empty.read_bytes() == b""

            missing_dst = tmp_path / "should_not_exist.bin"
            with pytest.raises(NotFoundError):
                await sbx.download_file_path("/workspace/nope.bin", missing_dst)
            assert not missing_dst.exists()

            with pytest.raises(FileNotFoundError):
                await sbx.upload_file_path(tmp_path / "missing.bin", "/workspace/x")

    with SyncStrataBoxClient("http://127.0.0.1:18080", transport=transport) as sync_client:
        with sync_client.run_container() as sbx:
            sync_up = sbx.upload_file_path(
                src_file, "/workspace/sync_payload.bin", mode=0o600, chunk_size=2048
            )
            assert sync_up.bytes_written == len(payload)

            sync_dst = tmp_path / "sync_out" / "payload.bin"
            sync_dl = sbx.download_file_path(
                "/workspace/sync_payload.bin", sync_dst, chunk_size=2048
            )
            assert sync_dl == len(payload)
            assert sync_dst.read_bytes() == payload

            sbx.write_file("/workspace/sync_chunked.bin", payload, chunk_size=2048)
            sbx.write_file("/workspace/sync_chunked.bin", b"END", append=True, chunk_size=2048)
            assert sbx.read_file("/workspace/sync_chunked.bin", chunk_size=2048) == payload + b"END"
