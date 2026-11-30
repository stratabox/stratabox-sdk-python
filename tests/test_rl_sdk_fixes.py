"""Unit tests for `PauseResult` metrics, `SandboxId` prefix handling, retry backoff, and `SandboxGroup` rollback."""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from stratabox import (
    SANDBOX_ID_PREFIX,
    BackendKind,
    InvalidArgumentError,
    InvalidSandboxIdError,
    PauseResult,
    QuotaExceededError,
    ResourceExhaustedError,
    Sandbox,
    SandboxGroup,
    SandboxInfo,
    SandboxState,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxVmRunArgs,
    extract_edge_id,
    parse_sandbox_id,
)

if TYPE_CHECKING:
    from .conftest import MockApiState


def test_pause_result_from_wire_split_and_legacy_metrics() -> None:
    split_res = PauseResult.from_wire(
        {
            "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000001",
            "state": "PAUSED",
            "reclaimed_bytes": 16_777_216,
            "cgroup_reclaimed_bytes": 16_777_216,
            "advised_vma_bytes": 134_217_728,
        }
    )
    assert split_res.sandbox_id == "stratabox-edge-01-ctr-00000000000000000000000000000001"
    assert split_res.state == SandboxState.PAUSED
    assert split_res.reclaimed_bytes == 16_777_216
    assert split_res.cgroup_reclaimed_bytes == 16_777_216
    assert split_res.advised_vma_bytes == 134_217_728

    legacy_res = PauseResult.from_wire(
        {
            "sandbox_id": "stratabox-edge-02-ctr-00000000000000000000000000000002",
            "state": "paused",
            "reclaimed_bytes": 8_388_608,
        }
    )
    assert legacy_res.state == SandboxState.PAUSED
    assert legacy_res.reclaimed_bytes == 8_388_608
    assert legacy_res.cgroup_reclaimed_bytes == 8_388_608
    assert legacy_res.advised_vma_bytes == 0

    direct = PauseResult(
        sandbox_id="stratabox-edge-01-ctr-abc",
        state=SandboxState.PAUSED,
        reclaimed_bytes=4096,
    )
    assert direct.cgroup_reclaimed_bytes == 0
    assert direct.advised_vma_bytes == 0


def test_canonical_stratabox_sandbox_id_codec_enforces_prefix() -> None:
    assert SANDBOX_ID_PREFIX == "stratabox-"

    for short, expected_backend in [
        ("fn", BackendKind.FNCALL),
        ("ctr", BackendKind.CONTAINER),
        ("uvm", BackendKind.MICROVM),
        ("vm", BackendKind.FULLVM),
    ]:
        raw = f"{SANDBOX_ID_PREFIX}edge.rack-02_b-{short}-fedcba9876543210fedcba9876543210"
        parts = parse_sandbox_id(raw)
        assert parts.raw == raw
        assert parts.edge_id == "edge.rack-02_b"
        assert parts.backend == expected_backend
        assert parts.backend_code == short
        assert parts.uid == "fedcba9876543210fedcba9876543210"
        assert extract_edge_id(raw) == "edge.rack-02_b"

    normalized = parse_sandbox_id("stratabox-edge-node-07-container-abcdef0123")
    assert normalized.raw == "stratabox-edge-node-07-ctr-abcdef0123"
    assert normalized.edge_id == "edge-node-07"
    assert normalized.backend == BackendKind.CONTAINER

    with pytest.raises(InvalidSandboxIdError):
        parse_sandbox_id("v2:custom-id")
    with pytest.raises(InvalidSandboxIdError):
        parse_sandbox_id("legacy-edge-01-ctr-abcdef0123")


async def test_sandbox_trusts_server_sandbox_info_over_unknown_future_id_prefix() -> None:
    seen_paths: list[str] = []

    async def future_id_handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "v2:custom_id",
                    "edge_id": "edge-future-42",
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
        if request.url.path.endswith("/exec") and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "future-ok\n",
                    "stderr": "",
                    "truncated": False,
                    "duration_ms": 2,
                },
            )
        if request.method == "DELETE":
            return httpx.Response(200, json={"sandbox_id": "v2:custom_id", "state": "STOPPED"})
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "not found"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(future_id_handler),
    ) as client:
        async with await client.run_container() as sbx:
            assert sbx.id == "v2:custom_id"
            assert sbx.edge_id == "edge-future-42"
            assert sbx.backend == BackendKind.CONTAINER
            res = await sbx.run_shell("echo future-ok")
            assert res.stdout == "future-ok\n"
        assert sbx.state == SandboxState.STOPPED

        fallback_info = SandboxInfo.from_wire(
            {
                "sandbox_id": "stratabox-edge-fallback-03-uvm-0123456789abcdef",
                "edge_id": "",
                "backend": "microvm",
                "state": "RUNNING",
                "project_id": "root",
                "qos_class": "BE",
                "memory_limit_mb": 2048,
                "cpu_cores_limit": 2,
                "ttl_running_stop": 300,
                "ttl_max_lifetime": 14400,
                "init_user": "root",
            }
        )
        fb_sbx = Sandbox(client, fallback_info)
        assert fb_sbx.edge_id == "edge-fallback-03"
        assert fb_sbx.backend == BackendKind.MICROVM

        bad_info = SandboxInfo.from_wire(
            {
                "sandbox_id": "v2:custom_id",
                "edge_id": "",
                "backend": "container",
                "state": "RUNNING",
                "project_id": "root",
                "qos_class": "BE",
                "memory_limit_mb": 2048,
                "cpu_cores_limit": 2,
                "ttl_running_stop": 300,
                "ttl_max_lifetime": 14400,
                "init_user": "root",
            }
        )
        with pytest.raises(InvalidSandboxIdError):
            Sandbox(client, bad_info)

    assert "/v1/sandboxes/v2:custom_id/exec" in seen_paths
    assert "/v1/sandboxes/v2:custom_id" in seen_paths


async def test_client_pool_limits_and_backoff_jitter_across_503_429_and_connect_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plain = StrataBoxClient("http://127.0.0.1:18080")
    assert plain.max_retries == 4
    assert plain.retry_base_delay == pytest.approx(0.05)
    assert plain.retry_max_delay == pytest.approx(2.0)
    assert plain.retry_statuses == (429, 503)
    assert plain.max_connections == 1024
    assert plain.max_keepalive_connections == 256
    await plain.open()
    try:
        assert plain._http is not None
        pool = plain._http._transport._pool  # type: ignore[attr-defined]
        assert pool._max_connections == 1024
        assert pool._max_keepalive_connections == 256
    finally:
        await plain.close()

    recorded_sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_sleeps.append(delay)

    monkeypatch.setattr("stratabox.client.asyncio.sleep", fake_sleep)

    attempts = 0

    async def flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                503,
                json={"code": "RESOURCE_EXHAUSTED", "message": "edge busy 1"},
            )
        if attempts == 2:
            return httpx.Response(
                429,
                headers={"Retry-After": "0.125"},
                json={"code": "QUOTA_EXCEEDED", "message": "rate burst"},
            )
        if attempts == 3:
            raise httpx.ConnectError("transient syn backlog drop", request=request)
        if attempts == 4:
            raise httpx.PoolTimeout("transient pool wait", request=request)
        return httpx.Response(
            200,
            json={
                "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000009",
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

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(flaky_handler),
        max_retries=4,
        retry_base_delay=0.04,
        retry_max_delay=1.0,
    ) as client:
        sbx = await client.run_container()
        assert sbx.id == "stratabox-edge-01-ctr-00000000000000000000000000000009"
        assert sbx.edge_id == "edge-01"

    assert attempts == 5
    assert len(recorded_sleeps) == 4
    assert 0.02 <= recorded_sleeps[0] <= 0.04
    assert recorded_sleeps[1] == pytest.approx(0.125)
    assert 0.08 <= recorded_sleeps[2] <= 0.16
    assert 0.16 <= recorded_sleeps[3] <= 0.32


async def test_client_raises_resource_exhausted_and_quota_exceeded_after_max_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    calls_503 = 0

    async def always_503(_: httpx.Request) -> httpx.Response:
        nonlocal calls_503
        calls_503 += 1
        return httpx.Response(
            503,
            json={
                "code": "RESOURCE_EXHAUSTED",
                "message": "all edge slots full",
                "edge_id": "edge-09",
            },
        )

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(always_503),
        max_retries=3,
    ) as client:
        with pytest.raises(ResourceExhaustedError) as exc_503:
            await client.run_container()
        assert exc_503.value.status_code == 503
        assert exc_503.value.edge_id == "edge-09"
        assert exc_503.value.is_placement_retryable is True
    assert calls_503 == 4

    calls_429 = 0

    async def always_429(_: httpx.Request) -> httpx.Response:
        nonlocal calls_429
        calls_429 += 1
        return httpx.Response(
            429,
            json={"code": "QUOTA_EXCEEDED", "message": "project quota reached"},
        )

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(always_429),
        max_retries=2,
    ) as client:
        with pytest.raises(QuotaExceededError) as exc_429:
            await client.run_container()
        assert exc_429.value.status_code == 429
    assert calls_429 == 3


async def test_run_container_group_homogeneous_lifecycle_and_concurrency_cap() -> None:
    in_flight = 0
    peak_in_flight = 0
    next_seq = 0
    sandboxes: dict[str, dict[str, Any]] = {}
    delete_calls: list[str] = []

    async def group_handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak_in_flight, next_seq
        path = request.url.path
        if path == "/v1/sandboxes" and request.method == "POST":
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
            try:
                await asyncio.sleep(0.005)
                body = json.loads(request.content.decode("utf-8"))
                next_seq += 1
                sbx_id = f"stratabox-edge-01-ctr-{next_seq:032x}"
                doc = {
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-01",
                    "backend": body["backend"],
                    "state": "RUNNING",
                    "project_id": body.get("project_id") or "root",
                    "task_id": body.get("task_id"),
                    "qos_class": body["qos_class"],
                    "memory_limit_mb": body["memory_limit_mb"],
                    "cpu_cores_limit": body["cpu_cores_limit"],
                    "ttl_running_stop": body["ttl_running_stop"],
                    "ttl_max_lifetime": body["ttl_max_lifetime"],
                    "init_user": body["init_user"],
                    "created_at_ms": 1,
                    "last_active_at_ms": 1,
                }
                sandboxes[sbx_id] = doc
                return httpx.Response(200, json=doc)
            finally:
                in_flight -= 1

        sbx_id = path.removeprefix("/v1/sandboxes/").split("/")[0]
        if path.endswith("/pause") and request.method == "POST":
            sandboxes[sbx_id]["state"] = "PAUSED"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": sbx_id,
                    "state": "PAUSED",
                    "reclaimed_bytes": 16_777_216,
                    "cgroup_reclaimed_bytes": 16_777_216,
                    "advised_vma_bytes": 67_108_864,
                },
            )
        if path.endswith("/resume") and request.method == "POST":
            sandboxes[sbx_id]["state"] = "RUNNING"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": sbx_id,
                    "state": "RUNNING",
                    "auto_resumed": False,
                    "duration_ms": 3,
                },
            )
        if request.method == "DELETE":
            delete_calls.append(sbx_id)
            if sbx_id not in sandboxes:
                return httpx.Response(
                    404,
                    json={"code": "NOT_FOUND", "message": "already reaped"},
                )
            sandboxes[sbx_id]["state"] = "STOPPED"
            return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "unknown"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(group_handler),
    ) as client:
        args = StrataBoxContainerRunArgs(task_id="rl-rollout-homo")
        async with await client.run_container_group(args, count=16, concurrency=4) as group:
            assert isinstance(group, SandboxGroup)
            assert isinstance(group, list)
            assert len(group) == 16
            assert peak_in_flight <= 4
            first, *middle, last = group
            assert first is group[0]
            assert last is group[15]
            assert len(middle) == 14
            assert all(sbx.info.task_id == "rl-rollout-homo" for sbx in group)

            paused = await group.pause_all(concurrency=6)
            assert [p.sandbox_id for p in paused] == [s.id for s in group]
            assert all(p.cgroup_reclaimed_bytes == 16_777_216 for p in paused)
            assert all(p.advised_vma_bytes == 67_108_864 for p in paused)
            assert all(s.state == SandboxState.PAUSED for s in group)

            resumed = await group.resume_all(concurrency=6)
            assert [r.sandbox_id for r in resumed] == [s.id for s in group]
            assert all(s.state == SandboxState.RUNNING for s in group)

            del sandboxes[group[3].id]

        assert len(delete_calls) == 16
        assert all(s.state == SandboxState.STOPPED for s in group)

        again = await group.stop_all()
        assert len(again) == 16
        assert len(delete_calls) == 16


async def test_run_group_heterogeneous_order_preservation_and_vm_variants(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    _, transport = mock_api

    seq = 0

    async def out_of_order_handler(request: httpx.Request) -> httpx.Response:
        nonlocal seq
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            tid = body.get("task_id") or ""
            if tid == "task-0":
                await asyncio.sleep(0.02)
            elif tid == "task-1":
                await asyncio.sleep(0.01)
            seq += 1
            sbx_id = f"stratabox-edge-01-ctr-{seq:032x}"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-01",
                    "backend": body["backend"],
                    "state": "RUNNING",
                    "project_id": "root",
                    "task_id": tid,
                    "qos_class": body["qos_class"],
                    "memory_limit_mb": body["memory_limit_mb"],
                    "cpu_cores_limit": body["cpu_cores_limit"],
                    "ttl_running_stop": body["ttl_running_stop"],
                    "ttl_max_lifetime": body["ttl_max_lifetime"],
                    "init_user": body["init_user"],
                    "created_at_ms": 1,
                    "last_active_at_ms": 1,
                },
            )
        sbx_id = request.url.path.removeprefix("/v1/sandboxes/")
        return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(out_of_order_handler),
    ) as client:
        hetero_args = [StrataBoxContainerRunArgs(task_id=f"task-{i}") for i in range(5)]
        async with await client.run_container_group(hetero_args, concurrency=5) as group:
            assert [sbx.info.task_id for sbx in group] == [f"task-{i}" for i in range(5)]

    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        async with await client.run_microvm_group(
            [StrataBoxMicroVmRunArgs(task_id="uvm-a"), StrataBoxMicroVmRunArgs(task_id="uvm-b")]
        ) as uvm_group:
            assert len(uvm_group) == 2
            assert all(s.backend == BackendKind.MICROVM for s in uvm_group)

        async with await client.run_vm_group(count=2) as vm_group:
            assert len(vm_group) == 2
            assert all(s.backend == BackendKind.FULLVM for s in vm_group)

        empty_group = await client.run_container_group(count=0)
        assert len(empty_group) == 0

        with pytest.raises(InvalidArgumentError):
            await client.run_container_group()
        with pytest.raises(InvalidArgumentError):
            await client.run_container_group(count=-1)
        with pytest.raises(InvalidArgumentError):
            await client.run_container_group([StrataBoxContainerRunArgs()], count=2)


async def test_run_container_group_cleanup_on_error_rolls_back_created_sandboxes() -> None:
    live_states: dict[str, str] = {}
    seq = 0

    async def partial_failure_handler(request: httpx.Request) -> httpx.Response:
        nonlocal seq
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            if body.get("task_id") == "task-fail":
                await asyncio.sleep(0.01)
                return httpx.Response(
                    503,
                    json={
                        "code": "RESOURCE_EXHAUSTED",
                        "message": "node memory exhausted",
                        "edge_id": "edge-01",
                    },
                )
            seq += 1
            sbx_id = f"stratabox-edge-01-ctr-{seq:032x}"
            live_states[sbx_id] = "RUNNING"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": sbx_id,
                    "edge_id": "edge-01",
                    "backend": "container",
                    "state": "RUNNING",
                    "project_id": "root",
                    "task_id": body.get("task_id"),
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
        if request.method == "DELETE":
            sbx_id = request.url.path.removeprefix("/v1/sandboxes/")
            live_states[sbx_id] = "STOPPED"
            return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "not found"})

    batch = [
        *(StrataBoxContainerRunArgs(task_id=f"task-{i}") for i in range(6)),
        StrataBoxContainerRunArgs(task_id="task-fail"),
        *(StrataBoxContainerRunArgs(task_id=f"task-tail-{i}") for i in range(3)),
    ]

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(partial_failure_handler),
        max_retries=2,
        retry_base_delay=0.002,
        retry_max_delay=0.01,
    ) as client:
        with pytest.raises(ResourceExhaustedError):
            await client.run_container_group(batch, concurrency=4, cleanup_on_error=True)

    assert len(live_states) >= 3
    assert all(state == "STOPPED" for state in live_states.values())
