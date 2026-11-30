"""End-to-end unit tests for `trust_env=False`, sandbox lifecycle, pause/auto-resume, firewall updates, and `pack_diff`."""

from __future__ import annotations

from typing import TYPE_CHECKING

import httpx
import pytest

from stratabox import (
    BackendKind,
    InvalidArgumentError,
    LayerKind,
    QoSClass,
    SandboxState,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxVmRunArgs,
)

if TYPE_CHECKING:
    from .conftest import MockApiState


async def test_trust_env_defaults_false_blocking_host_proxy_hijack(
    monkeypatch: pytest.MonkeyPatch,
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:18888")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:18888")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:18888")

    plain_client = StrataBoxClient("http://127.0.0.1:18080")
    assert plain_client.trust_env is False
    await plain_client.open()
    try:
        assert plain_client._http is not None
        assert plain_client._http._trust_env is False
        assert plain_client._http._mounts == {}
    finally:
        await plain_client.close()
    assert not plain_client.is_open

    _, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080/", transport=transport) as client:
        assert client.endpoint == "http://127.0.0.1:18080"
        health = await client.healthz()
        assert health == {"status": "ok"}


async def test_container_full_rollout_lifecycle_flow(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    state, transport = mock_api
    client = StrataBoxClient(
        endpoint="http://127.0.0.1:18080",
        token="stratabox-root-token",
        transport=transport,
    )
    await client.open()

    args = StrataBoxContainerRunArgs(
        container_image="registry.example.internal/eval-python:v1",
        workspace_layers=["ws/swe-django-11099:v1"],
        toolkit_layers=["tk/eval-harness:v4.1"],
        memory_limit_mb=4096,
        cpu_cores_limit=4.0,
        qos_class="BE",
        ttl_running_stop=300,
        ttl_max_lifetime=14400,
        network_rules={"npm": False, "pypi": True},
        custom_network_allowlist=["10.20.0.0/16:443"],
        init_user="root",
        hardware_tags=["cpu"],
        project_id="root",
        task_id="swe-django-11099",
    )

    sandbox = await client.run_container(args, timeout=120.0)
    assert sandbox.id.startswith("stratabox-edge-node-01-ctr-")
    assert sandbox.sandbox_id == sandbox.id
    assert sandbox.edge_id == "edge-node-01"
    assert sandbox.backend == BackendKind.CONTAINER
    assert sandbox.backend == "container"
    assert sandbox.state == SandboxState.RUNNING
    assert sandbox.state == "RUNNING"
    assert sandbox.info.qos_class == QoSClass.BE

    create_req = state.recorded[-1]
    assert create_req.method == "POST"
    assert create_req.path == "/v1/sandboxes"
    assert create_req.json_body["backend"] == "container"
    assert create_req.json_body["cpu_cores_limit"] == 4
    assert isinstance(create_req.json_body["cpu_cores_limit"], int)
    assert create_req.json_body["create_timeout_ms"] == 120_000
    assert create_req.json_body["network_rules"] == {"npm": False, "pypi": True}
    assert create_req.json_body["custom_network_allowlist"] == ["10.20.0.0/16:443"]

    res = await sandbox.run_shell("echo hello world", session_id="default", timeout=60.0)
    assert res.ok
    assert res.exit_code == 0
    assert res.stdout == "hello world\n"
    assert res.truncated is False

    await sandbox.write_file("/workspace/patch.diff", "diff --git a/x b/x\n")
    patch_text = await sandbox.read_text("/workspace/patch.diff")
    assert patch_text == "diff --git a/x b/x\n"

    http_res = await sandbox.http_request("GET", "http://127.0.0.1:8000/health")
    assert http_res.status == 200
    assert http_res.json()["ok"] is True

    net_res = await sandbox.update_network_rules(
        {"pypi": False, "npm": False},
        custom_allowlist=["10.99.0.1:8080"],
    )
    patch_req = state.recorded[-1]
    assert patch_req.method == "PATCH"
    assert patch_req.path == f"/v1/sandboxes/{sandbox.id}/network_rules"
    assert patch_req.json_body == {
        "network_rules": {"pypi": False, "npm": False},
        "custom_network_allowlist": ["10.99.0.1:8080"],
    }
    assert net_res.network_rules == {"pypi": False, "npm": False}
    assert sandbox.info.custom_network_allowlist == ["10.99.0.1:8080"]

    pause_res = await sandbox.pause()
    assert pause_res.state == SandboxState.PAUSED
    assert pause_res.reclaimed_bytes == 33554432
    assert sandbox.state == SandboxState.PAUSED

    res2 = await sandbox.run_shell("pytest -q")
    assert res2.exit_code == 0
    assert sandbox.state == SandboxState.RUNNING
    refreshed = await sandbox.refresh()
    assert refreshed.state == SandboxState.RUNNING

    await sandbox.pause()
    assert sandbox.state == SandboxState.PAUSED
    resume_res = await sandbox.resume()
    assert resume_res.state == SandboxState.RUNNING
    assert sandbox.state == SandboxState.RUNNING

    packed1 = await sandbox.pack_diff(
        "ws/django-checkpoint:v2",
        layer_kind="workspace",
        scrub_paths=["/root/.secret", "/tmp/build_ans"],
        scrub_builder_uid=1001,
    )
    assert packed1.layer_id == "ws/django-checkpoint:v2"
    assert packed1.layer_kind == LayerKind.WORKSPACE
    assert packed1.scrubbed_entries == 2

    packed2 = await sandbox.pack_diff(scrub_paths=["/tmp/only"])
    assert packed2.layer_id == "ws/packed-auto-001"
    assert "layer_id" not in state.recorded[-1].json_body

    closed = await sandbox.close_session("default")
    assert closed.closed is True
    assert closed.killed_processes == 2

    stopped = await sandbox.stop()
    assert stopped.state == SandboxState.STOPPED
    assert sandbox.state == SandboxState.STOPPED
    await client.close()


async def test_microvm_fullvm_context_managers_and_command_log_replay(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    state, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        uvm_args = StrataBoxMicroVmRunArgs(
            base_layer="uvm/ubuntu:24.04",
            cpu_cores_limit=2.5,
            qos_class="LS",
            enable_docker_disk=True,
        )
        async with await client.run_microvm(uvm_args) as uvm:
            assert uvm.backend == BackendKind.MICROVM
            assert uvm.id.startswith("stratabox-edge-node-01-uvm-")
            assert state.recorded[-1].json_body["cpu_cores_limit"] == 3
            assert state.recorded[-1].json_body["enable_docker_disk"] is True
            assert state.recorded[-1].json_body["qos_class"] == "LS"

            first = await uvm.run_shell(
                "echo step1",
                rollout_id="roll-42",
                step_seq=1,
                idempotency_key="k-1",
            )
            assert first.replayed_from_log is False
            replayed = await uvm.run_shell(
                "echo step1",
                rollout_id="roll-42",
                step_seq=1,
                idempotency_key="k-1",
            )
            assert replayed.replayed_from_log is True
            assert replayed.stdout == first.stdout
        assert uvm.state == SandboxState.STOPPED

        async with await client.run_vm(StrataBoxVmRunArgs(vm_image="vm/android:14")) as vm:
            assert vm.backend == BackendKind.FULLVM
            assert vm.id.startswith("stratabox-edge-node-01-vm-")
            fetched = await client.get_sandbox(vm.id)
            assert fetched.id == vm.id
            await vm.stop()
            delete_count_before_exit = sum(1 for r in state.recorded if r.method == "DELETE")
        delete_count_after_exit = sum(1 for r in state.recorded if r.method == "DELETE")
        assert delete_count_after_exit == delete_count_before_exit


async def test_exec_options_and_client_side_arg_validation(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    state, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as client:
        sbx = await client.run_container()
        res = await sbx.run_shell(
            "cat",
            session_id="build-sess",
            timeout=12.5,
            cwd="/workspace",
            env={"FOO": "bar"},
            user="nobody",
            max_output_bytes=8192,
            stdin=b"hello-stdin",
            background=True,
        )
        exec_wire = state.recorded[-1].json_body
        assert exec_wire == {
            "session_id": "build-sess",
            "cmd": "cat",
            "cwd": "/workspace",
            "env": {"FOO": "bar"},
            "user": "nobody",
            "timeout_ms": 12_500,
            "max_output_bytes": 8192,
            "background": True,
            "stdin": "hello-stdin",
        }
        assert res.background_pid == 4242
        assert "stdin:hello-stdin" in res.stdout

        stopped = await client.stop_sandbox(sbx.id)
        assert stopped.state == SandboxState.STOPPED

        with pytest.raises(InvalidArgumentError):
            StrataBoxContainerRunArgs(qos_class="INVALID").to_wire()
        with pytest.raises(InvalidArgumentError):
            StrataBoxContainerRunArgs(cpu_cores_limit=0).to_wire()
        with pytest.raises(InvalidArgumentError):
            StrataBoxContainerRunArgs().to_wire(timeout=-1.0)


async def test_timeout_grace_adds_5s_http_headroom_while_preserving_wire_timeout_ms() -> None:
    observed: list[tuple[str, dict[str, float | None], dict[str, object]]] = []

    async def inspect_timeout_handler(request: httpx.Request) -> httpx.Response:
        import json as _json

        ext_timeout = dict(request.extensions.get("timeout", {}))
        body = _json.loads(request.content.decode("utf-8")) if request.content else {}
        observed.append((request.url.path, ext_timeout, body))

        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000099",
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
        if request.url.path.endswith("/exec"):
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "ok\n",
                    "stderr": "",
                    "truncated": False,
                    "duration_ms": 1,
                },
            )
        if request.url.path.endswith("/http"):
            return httpx.Response(200, json={"status": 200, "headers": {}, "body_b64": ""})
        if request.url.path == "/v1/fncall/invoke":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "",
                    "stderr": "",
                    "truncated": False,
                    "compile_duration_ms": 0,
                    "run_duration_ms": 1,
                    "warm_hit": False,
                    "edge_id": "edge-01",
                },
            )
        return httpx.Response(
            200,
            json={
                "sandbox_id": "stratabox-edge-01-ctr-00000000000000000000000000000099",
                "state": "STOPPED",
            },
        )

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(inspect_timeout_handler),
    ) as client:
        async with await client.run_container(timeout=120.0) as sbx:
            await sbx.run_shell("yes", timeout=0.2)
            await sbx.http_request("GET", "http://127.0.0.1:8000/", timeout=1.0)
        await client.run_fncall(StrataBoxFnCallArgs(code="print(1)"), timeout=5.0)

    assert observed[0][0] == "/v1/sandboxes"
    assert observed[0][2]["create_timeout_ms"] == 120_000
    assert observed[0][1]["read"] == pytest.approx(125.0)

    assert observed[1][0].endswith("/exec")
    assert observed[1][2]["timeout_ms"] == 200
    assert observed[1][1]["read"] == pytest.approx(5.2)

    assert observed[2][0].endswith("/http")
    assert observed[2][2]["timeout_ms"] == 1_000
    assert observed[2][1]["read"] == pytest.approx(6.0)

    assert observed[4][0] == "/v1/fncall/invoke"
    assert observed[4][2]["timeout_ms"] == 5_000
    assert observed[4][1]["read"] == pytest.approx(10.0)
