"""Unit tests for bounded-concurrency batch operations on `SandboxGroup` and `SyncSandboxGroup`."""

from __future__ import annotations

import asyncio
import time

import pytest

from stratabox import (
    ExecResult,
    FileWriteResult,
    InvalidArgumentError,
    SandboxGroup,
    SandboxInfo,
    StrataBoxClient,
    StrataBoxError,
    SyncSandboxGroup,
    SyncStrataBoxClient,
)

from ._extended_mock import ExtendedMockState, make_extended_transport


async def test_sandbox_group_batch_methods_concurrency_and_exceptions() -> None:
    state = ExtendedMockState(op_delay=0.02)
    transport = make_extended_transport(state)

    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container_group(count=6, concurrency=6) as group:
            state.peak_in_flight = 0
            broadcast_res = await group.run_shell_all(
                "echo hi",
                cwd="/workspace",
                env={"STEP": "1"},
                timeout=10.0,
                concurrency=3,
            )
            assert len(broadcast_res) == 6
            assert 1 < state.peak_in_flight <= 3
            for idx, r in enumerate(broadcast_res):
                assert isinstance(r, ExecResult)
                assert r.stdout == f"{group[idx].id}:echo hi:/workspace:{{'STEP': '1'}}\n"

            per_cmds = [f"cmd-{i}" for i in range(6)]
            seq_res = await group.run_shell_all(per_cmds, concurrency=6)
            assert [
                r.stdout.split(":")[1] for r in seq_res if isinstance(r, ExecResult)
            ] == per_cmds

            with pytest.raises(ValueError):
                await group.run_shell_all(["only-one"])
            with pytest.raises(InvalidArgumentError):
                await group.run_shell_all(["a", "b"])

            w_broad = await group.write_file_all("/tmp/shared.txt", "hello", mode=0o644)
            assert all(isinstance(r, FileWriteResult) and r.bytes_written == 5 for r in w_broad)
            assert all(state.files[(s.id, "/tmp/shared.txt")] == (b"hello", 0o644) for s in group)

            per_contents: list[str | bytes] = [
                f"data-{i}" if i % 2 == 0 else bytes([i, i + 1]) for i in range(6)
            ]
            w_per_c = await group.write_file_all("/tmp/item.dat", per_contents, concurrency=4)
            assert len(w_per_c) == 6
            for idx, s in enumerate(group):
                item_content = per_contents[idx]
                exp = item_content.encode("utf-8") if isinstance(item_content, str) else item_content
                assert state.files[(s.id, "/tmp/item.dat")][0] == exp

            per_paths = [f"/tmp/p{i}.txt" for i in range(6)]
            await group.write_file_all(per_paths, b"BIN")
            for idx, s in enumerate(group):
                assert state.files[(s.id, f"/tmp/p{idx}.txt")][0] == b"BIN"

            await group.write_file_all(
                [f"/tmp/both_{i}.txt" for i in range(6)],
                [f"val-{i}" for i in range(6)],
            )
            for idx, s in enumerate(group):
                assert state.files[(s.id, f"/tmp/both_{idx}.txt")][0] == f"val-{idx}".encode()

            with pytest.raises(ValueError):
                await group.write_file_all(["/a", "/b"], "x")
            with pytest.raises(ValueError):
                await group.write_file_all("/a", ["x", "y"])

            refreshed = await group.refresh_all(concurrency=4)
            assert len(refreshed) == 6
            assert all(isinstance(info, SandboxInfo) for info in refreshed)
            assert all(state.refresh_counts[s.id] == 1 for s in group)

            failing_id = group[2].id
            state.fail_sandbox_ids.add(failing_id)

            res_exc = await group.run_shell_all("echo partial", return_exceptions=True)
            assert isinstance(res_exc[2], StrataBoxError)
            assert all(isinstance(res_exc[i], ExecResult) for i in range(6) if i != 2)
            with pytest.raises(StrataBoxError):
                await group.run_shell_all("echo fail", return_exceptions=False)

            w_exc = await group.write_file_all("/tmp/x", "y", return_exceptions=True)
            assert isinstance(w_exc[2], StrataBoxError)
            assert all(isinstance(w_exc[i], FileWriteResult) for i in range(6) if i != 2)
            with pytest.raises(StrataBoxError):
                await group.write_file_all("/tmp/x", "y", return_exceptions=False)

            rf_exc = await group.refresh_all(return_exceptions=True)
            assert isinstance(rf_exc[2], StrataBoxError)
            assert all(isinstance(rf_exc[i], SandboxInfo) for i in range(6) if i != 2)
            with pytest.raises(StrataBoxError):
                await group.refresh_all(return_exceptions=False)

        empty = SandboxGroup()
        assert await empty.run_shell_all("echo ok") == []
        assert await empty.run_shell_all([]) == []
        assert await empty.write_file_all("/tmp/a", "b") == []
        assert await empty.refresh_all() == []
        assert await empty.update_network_rules_all({"pypi": False}) == []
        assert await empty.list_modified_files_all() == []
        with pytest.raises(ValueError):
            await empty.run_shell_all(["extra"])


async def test_sandbox_group_forwards_run_shell_metadata_and_extra_batch_ops() -> None:
    state = ExtendedMockState()
    transport = make_extended_transport(state)

    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container_group(count=3, concurrency=3) as group:
            await group.run_shell_all(
                ["cmd-0", "cmd-1", "cmd-2"],
                max_output_bytes=2048,
                rollout_id=["r-0", "r-1", "r-2"],
                step_seq=[1, 2, 3],
                idempotency_key=["k-0", "k-1", "k-2"],
                stdin=["in-0", b"in-1", None],
                background=True,
            )
            exec_bodies = [req[4] for req in state.requests[-3:]]
            assert [b["max_output_bytes"] for b in exec_bodies] == [2048, 2048, 2048]
            assert [b["rollout_id"] for b in exec_bodies] == ["r-0", "r-1", "r-2"]
            assert [b["step_seq"] for b in exec_bodies] == [1, 2, 3]
            assert [b["idempotency_key"] for b in exec_bodies] == ["k-0", "k-1", "k-2"]
            assert [b.get("stdin") for b in exec_bodies] == ["in-0", "in-1", None]
            assert [b["background"] for b in exec_bodies] == [True, True, True]

            await group.run_shell_all(
                "echo scalar",
                max_output_bytes=512,
                rollout_id="shared-rollout",
                step_seq=9,
                idempotency_key="shared-idem",
            )
            scalar_bodies = [req[4] for req in state.requests[-3:]]
            assert all(b["max_output_bytes"] == 512 for b in scalar_bodies)
            assert all(b["rollout_id"] == "shared-rollout" for b in scalar_bodies)
            assert all(b["step_seq"] == 9 for b in scalar_bodies)
            assert all(b["idempotency_key"] == "shared-idem" for b in scalar_bodies)

            with pytest.raises(InvalidArgumentError):
                await group.run_shell_all("echo x", rollout_id=["only-one"])
            with pytest.raises(InvalidArgumentError):
                await group.run_shell_all("echo x", step_seq=[1, 2])
            with pytest.raises(InvalidArgumentError):
                await group.run_shell_all("echo x", idempotency_key=["a", "b"])

            net_res = await group.update_network_rules_all(
                {"pypi": False},
                custom_allowlist=["1.1.1.1:443"],
            )
            assert len(net_res) == 3
            assert all(
                not isinstance(r, BaseException)
                and r.network_rules == {"pypi": False}
                and r.custom_network_allowlist == ["1.1.1.1:443"]
                for r in net_res
            )

            per_net_res = await group.update_network_rules_all(
                [{"pypi": True}, {"pypi": False}, {}],
                custom_allowlist=[["10.0.0.1:80"], [], ["0.0.0.0/0"]],
            )
            assert [
                r.custom_network_allowlist
                for r in per_net_res
                if not isinstance(r, BaseException)
            ] == [
                ["10.0.0.1:80"],
                [],
                ["0.0.0.0/0"],
            ]

            state.fail_sandbox_ids.add(group[1].id)
            diff_res = await group.list_modified_files_all(return_exceptions=True)
            assert isinstance(diff_res[1], StrataBoxError)
            assert isinstance(diff_res[0], list) and diff_res[0][0].kind == "added"
            assert isinstance(diff_res[2], list) and diff_res[2][0].size_bytes == 42

            net_exc = await group.update_network_rules_all({}, return_exceptions=True)
            assert isinstance(net_exc[1], StrataBoxError)
            assert not isinstance(net_exc[0], BaseException)

    state_sync = ExtendedMockState()
    sync_transport = make_extended_transport(state_sync)
    with SyncStrataBoxClient(transport=sync_transport) as sync_client:
        with sync_client.run_container_group(count=2, concurrency=2) as sgroup:
            sgroup.run_shell_all(
                "echo sync",
                max_output_bytes=1024,
                rollout_id="sync-r",
                step_seq=4,
                idempotency_key=["sk-0", "sk-1"],
            )
            sync_exec = [req[4] for req in state_sync.requests[-2:]]
            assert [b["idempotency_key"] for b in sync_exec] == ["sk-0", "sk-1"]
            assert all(b["max_output_bytes"] == 1024 and b["step_seq"] == 4 for b in sync_exec)

            snet = sgroup.update_network_rules_all({"pypi": True}, ["2.2.2.2:443"])
            assert len(snet) == 2 and all(
                not isinstance(r, BaseException) and r.network_rules == {"pypi": True} for r in snet
            )
            sdiffs = sgroup.list_modified_files_all()
            assert len(sdiffs) == 2 and all(isinstance(d, list) and len(d) == 1 for d in sdiffs)


async def test_sync_sandbox_group_runs_batch_concurrently_on_single_event_loop() -> None:
    """Verify `SyncSandboxGroup` batch methods run concurrently on its background event loop."""
    assert asyncio.get_running_loop().is_running()
    state = ExtendedMockState(op_delay=0.04)
    transport = make_extended_transport(state)

    with SyncStrataBoxClient(transport=transport) as client:
        with client.run_container_group(count=6, concurrency=6) as group:
            assert isinstance(group, SyncSandboxGroup)

            state.peak_in_flight = 0
            t0 = time.monotonic()
            shell_out = group.run_shell_all([f"rollout-{i}" for i in range(6)], concurrency=6)
            elapsed = time.monotonic() - t0
            assert len(shell_out) == 6
            assert all(isinstance(r, ExecResult) for r in shell_out)
            assert state.peak_in_flight >= 3
            assert elapsed < 0.20

            state.peak_in_flight = 0
            write_out = group.write_file_all(
                "/workspace/sol.py",
                [f"x = {i}\n" for i in range(6)],
                concurrency=6,
            )
            assert all(isinstance(r, FileWriteResult) for r in write_out)
            assert state.peak_in_flight >= 3

            state.peak_in_flight = 0
            refresh_out = group.refresh_all(concurrency=6)
            assert all(isinstance(r, SandboxInfo) for r in refresh_out)
            assert state.peak_in_flight >= 3

            state.fail_sandbox_ids.add(group[4].id)
            partial = group.run_shell_all("echo test", return_exceptions=True)
            assert isinstance(partial[4], StrataBoxError)
            assert all(isinstance(partial[i], ExecResult) for i in range(6) if i != 4)
            with pytest.raises(StrataBoxError):
                group.run_shell_all("echo test", return_exceptions=False)
