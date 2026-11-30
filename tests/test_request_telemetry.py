"""Unit tests for per-request diagnostic telemetry (`RequestTelemetry`, `last_retry_count`, `auto_resumed`, `placement_retries`)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from stratabox import (
    HEADER_AUTO_RESUMED,
    HEADER_AUTO_RESUME_MS,
    HEADER_PLACEMENT_RETRIES,
    BackendKind,
    ExecResult,
    FnCallResult,
    RequestTelemetry,
    ResourceExhaustedError,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxFnCallArgs,
    StrataBoxMicroVmRunArgs,
    StrataBoxSandboxRunArgs,
    StrataBoxVmRunArgs,
    SyncStrataBoxClient,
)


def _sandbox_wire(
    sbx_id: str,
    *,
    backend: str = "container",
    state: str = "RUNNING",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "sandbox_id": sbx_id,
        "edge_id": "edge-01",
        "backend": backend,
        "state": state,
        "project_id": "root",
        "qos_class": "BE",
        "memory_limit_mb": 4096,
        "cpu_cores_limit": 4,
        "ttl_running_stop": 300,
        "ttl_max_lifetime": 14400,
        "init_user": "root",
        "created_at_ms": 1700000000000,
        "last_active_at_ms": 1700000000000,
    }
    if extra:
        doc.update(extra)
    return doc


async def test_request_json_with_meta_and_backward_compat_plus_last_retry_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if request.url.path == "/v1/flaky":
            if calls <= 2:
                return httpx.Response(
                    503,
                    json={"code": "RESOURCE_EXHAUSTED", "message": "temporary overload"},
                )
            return httpx.Response(
                200,
                headers={
                    HEADER_PLACEMENT_RETRIES: "3",
                    HEADER_AUTO_RESUMED: "true",
                    HEADER_AUTO_RESUME_MS: "47",
                },
                json={"ok": True},
            )
        if request.url.path == "/v1/bad-headers":
            return httpx.Response(
                200,
                headers={
                    HEADER_PLACEMENT_RETRIES: "not-a-number",
                    HEADER_AUTO_RESUMED: "false",
                    HEADER_AUTO_RESUME_MS: "-5",
                },
                json={"ok": True},
            )
        if request.url.path == "/v1/always-503":
            return httpx.Response(
                503,
                json={"code": "RESOURCE_EXHAUSTED", "message": "still full"},
            )
        return httpx.Response(200, json={"status": "ok"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(handler),
        max_retries=2,
    ) as client:
        assert client.last_retry_count == 0

        data, meta = await client._request_json_with_meta("GET", "/v1/flaky")
        assert data == {"ok": True}
        assert meta == RequestTelemetry(
            retry_count=2,
            placement_retries=3,
            auto_resumed=True,
            auto_resume_ms=47,
        )
        assert client.last_retry_count == 2

        plain = await client._request_json("GET", "/healthz")
        assert plain == {"status": "ok"}
        assert client.last_retry_count == 0

        _, bad_meta = await client._request_json_with_meta("GET", "/v1/bad-headers")
        assert bad_meta == RequestTelemetry(
            retry_count=0,
            placement_retries=0,
            auto_resumed=False,
            auto_resume_ms=0,
        )

        with pytest.raises(ResourceExhaustedError):
            await client._request_json("GET", "/v1/always-503")
        assert client.last_retry_count == 2


async def test_exec_result_auto_resume_body_header_fallback_and_retry_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    sbx_id = "stratabox-edge-01-ctr-00000000000000000000000000000001"
    exec_attempt = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal exec_attempt
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(200, json=_sandbox_wire(sbx_id))
        if request.url.path == f"/v1/sandboxes/{sbx_id}/exec" and request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            cmd = body["cmd"]
            if cmd == "body-wins":
                return httpx.Response(
                    200,
                    headers={
                        HEADER_AUTO_RESUMED: "false",
                        HEADER_AUTO_RESUME_MS: "999",
                    },
                    json={
                        "exit_code": 0,
                        "stdout": "body\n",
                        "stderr": "",
                        "truncated": False,
                        "duration_ms": 50,
                        "auto_resumed": True,
                        "auto_resume_ms": 31,
                    },
                )
            if cmd == "header-fallback-with-retry":
                exec_attempt += 1
                if exec_attempt <= 2:
                    return httpx.Response(
                        503,
                        json={"code": "RESOURCE_EXHAUSTED", "message": "edge busy"},
                    )
                return httpx.Response(
                    200,
                    headers={
                        "x-stratabox-auto-resumed": "true",
                        "x-stratabox-auto-resume-ms": "64",
                    },
                    json={
                        "exit_code": 0,
                        "stdout": "fallback\n",
                        "stderr": "",
                        "truncated": False,
                        "duration_ms": 70,
                    },
                )
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "plain\n",
                    "stderr": "",
                    "truncated": False,
                    "duration_ms": 2,
                },
            )
        if request.method == "DELETE":
            return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "not found"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(handler),
        max_retries=3,
    ) as client:
        async with client.run_container() as sbx:
            r_body = await sbx.run_shell("body-wins")
            assert r_body.auto_resumed is True
            assert r_body.auto_resume_ms == 31
            assert r_body.retry_count == 0
            assert client.last_retry_count == 0

            r_hdr = await sbx.run_shell("header-fallback-with-retry")
            assert r_hdr.auto_resumed is True
            assert r_hdr.auto_resume_ms == 64
            assert r_hdr.retry_count == 2
            assert client.last_retry_count == 2

            r_plain = await sbx.run_shell("plain")
            assert r_plain.auto_resumed is False
            assert r_plain.auto_resume_ms == 0
            assert r_plain.retry_count == 0
            assert client.last_retry_count == 0

    direct = ExecResult.from_wire(
        {
            "exit_code": 0,
            "stdout": "ok",
            "stderr": "",
            "truncated": False,
            "duration_ms": 5,
            "auto_resumed": True,
            "auto_resume_ms": 12,
        }
    )
    assert direct.auto_resumed is True
    assert direct.auto_resume_ms == 12
    assert direct.retry_count == 0


async def test_sandbox_create_and_fncall_stamp_retry_count_and_placement_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    attempts_by_task: dict[str, int] = {}
    short_map = {"container": "ctr", "microvm": "uvm", "fullvm": "vm"}
    seq = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal seq
        body = json.loads(request.content.decode("utf-8")) if request.content else {}

        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            task_id = str(body.get("task_id") or "default")
            attempts_by_task[task_id] = attempts_by_task.get(task_id, 0) + 1
            attempt = attempts_by_task[task_id]

            required_failures = {
                "ctr": 1,
                "uvm": 2,
                "vm": 0,
                "unified": 3,
                "grp-0": 0,
                "grp-1": 2,
            }.get(task_id, 0)
            if attempt <= required_failures:
                return httpx.Response(
                    503,
                    json={"code": "RESOURCE_EXHAUSTED", "message": "retry me"},
                )

            placement_retries = {
                "ctr": "2",
                "uvm": "1",
                "vm": "4",
                "unified": "5",
                "grp-0": "1",
                "grp-1": "3",
            }.get(task_id, "0")
            seq += 1
            backend = body["backend"]
            sbx_id = f"stratabox-edge-01-{short_map[backend]}-{seq:032x}"
            return httpx.Response(
                200,
                headers={HEADER_PLACEMENT_RETRIES: placement_retries},
                json=_sandbox_wire(sbx_id, backend=backend, extra={"task_id": task_id}),
            )

        if request.url.path == "/v1/fncall/invoke" and request.method == "POST":
            task_id = str(body.get("task_id") or "fn")
            attempts_by_task[task_id] = attempts_by_task.get(task_id, 0) + 1
            if attempts_by_task[task_id] == 1:
                return httpx.Response(
                    429,
                    json={"code": "QUOTA_EXCEEDED", "message": "burst"},
                )
            return httpx.Response(
                200,
                headers={HEADER_PLACEMENT_RETRIES: "2"},
                json={
                    "exit_code": 0,
                    "stdout": "42\n",
                    "stderr": "",
                    "truncated": False,
                    "compile_duration_ms": 0,
                    "run_duration_ms": 3,
                    "warm_hit": True,
                    "edge_id": "edge-01",
                },
            )

        if request.method == "DELETE":
            sbx_id = request.url.path.removeprefix("/v1/sandboxes/")
            return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "unknown"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(handler),
        max_retries=4,
    ) as client:
        s_ctr = await client.run_container(StrataBoxContainerRunArgs(task_id="ctr"))
        assert s_ctr.info.retry_count == 1
        assert s_ctr.info.placement_retries == 2
        assert client.last_retry_count == 1

        s_uvm = await client.run_microvm(StrataBoxMicroVmRunArgs(task_id="uvm"))
        assert s_uvm.info.retry_count == 2
        assert s_uvm.info.placement_retries == 1
        assert client.last_retry_count == 2

        s_vm = await client.run_vm(StrataBoxVmRunArgs(task_id="vm"))
        assert s_vm.info.retry_count == 0
        assert s_vm.info.placement_retries == 4
        assert client.last_retry_count == 0

        s_unified = await client.run_sandbox(
            StrataBoxSandboxRunArgs(backend=BackendKind.CONTAINER, task_id="unified")
        )
        assert s_unified.info.retry_count == 3
        assert s_unified.info.placement_retries == 5
        assert client.last_retry_count == 3

        async with client.run_container_group(
            [StrataBoxContainerRunArgs(task_id="grp-0"), StrataBoxContainerRunArgs(task_id="grp-1")],
            concurrency=2,
        ) as grp:
            assert grp[0].info.retry_count == 0
            assert grp[0].info.placement_retries == 1
            assert grp[1].info.retry_count == 2
            assert grp[1].info.placement_retries == 3

        fn_res = await client.run_fncall(StrataBoxFnCallArgs(code="print(42)", task_id="fn-telemetry"))
        assert isinstance(fn_res, FnCallResult)
        assert fn_res.retry_count == 1
        assert fn_res.placement_retries == 2
        assert client.last_retry_count == 1


def test_sync_client_exposes_telemetry_and_last_retry_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def instant_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("stratabox.client.asyncio.sleep", instant_sleep)

    sbx_id = "stratabox-edge-01-ctr-00000000000000000000000000000077"
    create_calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal create_calls
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            create_calls += 1
            if create_calls == 1:
                return httpx.Response(503, json={"code": "RESOURCE_EXHAUSTED", "message": "busy"})
            return httpx.Response(
                200,
                headers={HEADER_PLACEMENT_RETRIES: "2"},
                json=_sandbox_wire(sbx_id),
            )
        if request.url.path.endswith("/exec") and request.method == "POST":
            return httpx.Response(
                200,
                headers={HEADER_AUTO_RESUMED: "true", HEADER_AUTO_RESUME_MS: "19"},
                json={
                    "exit_code": 0,
                    "stdout": "ok\n",
                    "stderr": "",
                    "truncated": False,
                    "duration_ms": 22,
                },
            )
        return httpx.Response(200, json={"sandbox_id": sbx_id, "state": "STOPPED"})

    with SyncStrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(handler),
        max_retries=2,
    ) as client:
        with client.run_container() as sbx:
            assert sbx.info.retry_count == 1
            assert sbx.info.placement_retries == 2
            assert client.last_retry_count == 1

            exec_res = sbx.run_shell("echo ok")
            assert exec_res.auto_resumed is True
            assert exec_res.auto_resume_ms == 19
            assert exec_res.retry_count == 0
            assert client.last_retry_count == 0
