"""Tests for multi-level nested IAM, Watcher/Placement fleet APIs, SandboxId codec, and all 9 ErrorCodes."""

from __future__ import annotations

import builtins
from typing import TYPE_CHECKING

import httpx
import pytest

from stratabox import (
    BackendKind,
    StrataBoxClient,
    StrataBoxError,
    ErrorCode,
    ForbiddenError,
    InternalError,
    InvalidArgumentError,
    InvalidSandboxIdError,
    NotFoundError,
    Permission,
    ProjectQuotas,
    QuotaExceededError,
    ResourceExhaustedError,
    SandboxFailedError,
    TimeoutError,
    TransportError,
    TransportTimeoutError,
    UnauthorizedError,
    extract_edge_id,
    parse_sandbox_id,
)

if TYPE_CHECKING:
    from .conftest import MockApiState


async def test_nested_iam_projects_quotas_tokens_and_fleet(
    mock_api: tuple[MockApiState, httpx.MockTransport],
) -> None:
    state, transport = mock_api
    async with StrataBoxClient("http://127.0.0.1:18080", transport=transport) as root_client:
        # Create child project under root with initial token & "fncall" alias normalization
        child_created = await root_client.create_project(
            name="rl-team",
            project_id="proj-rl",
            parent_project_id="root",
            quotas=ProjectQuotas(
                max_cpu_cores=64,
                max_memory_mb=131072,
                max_sandboxes_total=32,
                max_sandboxes_per_backend={"ctr": 32, BackendKind.FNCALL: 16},
            ),
            permissions=[Permission.CREATE, Permission.DELETE, Permission.MANAGE_SUBPROJECT, "fncall"],
            issue_initial_token=True,
        )
        wire_create = state.recorded[-1].json_body
        assert wire_create["permissions"] == [
            "create",
            "delete",
            "fn_call",
            "manage_subproject",
        ]
        assert wire_create["quotas"]["max_sandboxes_per_backend"] == {
            "container": 32,
            "fncall": 16,
        }
        assert child_created.initial_token == "tok-proj-rl-initial"
        assert Permission.FN_CALL in child_created.project.permissions

        # Authenticate as child principal and create nested grandchild project
        async with StrataBoxClient(
            "http://127.0.0.1:18080",
            token=child_created.initial_token,
            transport=transport,
        ) as child_client:
            grandchild = await child_client.create_project(
                name="swe-rollout-worker",
                project_id="proj-swe",
                parent_project_id="proj-rl",
                quotas={"max_cpu_cores": 16, "max_memory_mb": 32768, "max_sandboxes_total": 8},
                permissions=["create", "delete"],
            )
            assert grandchild.project.parent_project_id == "proj-rl"

            # Exceeding parent quota raises QuotaExceededError (429, non-retryable)
            with pytest.raises(QuotaExceededError) as exc_info:
                await child_client.create_project(
                    name="over-quota",
                    parent_project_id="proj-rl",
                    quotas=ProjectQuotas(
                        max_cpu_cores=999,
                        max_memory_mb=1024,
                        max_sandboxes_total=1,
                    ),
                )
            assert exc_info.value.code == "QUOTA_EXCEEDED"
            assert exc_info.value.status_code == 429
            assert exc_info.value.is_placement_retryable is False

        # Inspect & update quotas + issue scoped token
        fetched = await root_client.get_project("proj-rl")
        assert fetched.children_ids == ["proj-swe"]

        updated = await root_client.update_project_quotas(
            "proj-rl",
            ProjectQuotas(max_cpu_cores=128, max_memory_mb=262144, max_sandboxes_total=64),
        )
        assert updated.quotas.max_cpu_cores == 128

        issued = await root_client.issue_token(
            "proj-swe",
            principal="harness-worker-1",
            permissions=[Permission.CREATE],
            ttl_secs=3600,
        )
        assert issued.auth.principal == "harness-worker-1"
        assert issued.auth.expires_at_ms == 1800000000000

        # Watcher & Placement helpers
        fleet = await root_client.get_fleet_snapshot()
        assert fleet.version == 7
        assert len(fleet.edges) == 1
        assert fleet.edges[0].edge_id == "edge-node-01"
        assert fleet.edges[0].counts_by_group[0].task_id == "swe-1"

        reg = await root_client.register_edge("edge-02", "http://127.0.0.1:19002")
        assert reg.registered is True
        sel = await root_client.select_placement(
            backend="container",
            hardware_tags=["cpu"],
            memory_limit_mb=4096,
            cpu_cores_limit=4,
        )
        assert sel.edge_id == "edge-node-01"


@pytest.mark.parametrize(
    ("wire_code", "http_status", "expected_cls", "retryable"),
    [
        ("INVALID_ARGUMENT", 400, InvalidArgumentError, False),
        ("UNAUTHORIZED", 401, UnauthorizedError, False),
        ("FORBIDDEN", 403, ForbiddenError, False),
        ("NOT_FOUND", 404, NotFoundError, False),
        ("QUOTA_EXCEEDED", 429, QuotaExceededError, False),
        ("INTERNAL", 500, InternalError, False),
        ("SANDBOX_FAILED", 502, SandboxFailedError, False),
        ("RESOURCE_EXHAUSTED", 503, ResourceExhaustedError, True),
        ("TIMEOUT", 504, TimeoutError, False),
    ],
)
async def test_all_nine_api_error_codes_mapped_to_typed_subclasses(
    wire_code: str,
    http_status: int,
    expected_cls: type[StrataBoxError],
    retryable: bool,
) -> None:
    async def error_handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            http_status,
            json={
                "code": wire_code,
                "message": f"simulated {wire_code} failure",
                "edge_id": "edge-07",
                "details": {"hint": "check logs"},
            },
        )

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(error_handler),
    ) as client:
        with pytest.raises(expected_cls) as exc_info:
            await client.get_sandbox("stratabox-edge-07-ctr-abcdef0123456789abcdef0123456789")

        err = exc_info.value
        assert isinstance(err, StrataBoxError)
        assert err.code == wire_code
        assert err.code == ErrorCode(wire_code)
        assert err.status_code == http_status
        assert err.edge_id == "edge-07"
        assert err.message == f"simulated {wire_code} failure"
        assert err.details == {"hint": "check logs"}
        assert err.is_placement_retryable is retryable
        assert f"[{wire_code} @ edge-07]" in str(err)
        if expected_cls is TimeoutError:
            assert isinstance(err, builtins.TimeoutError)


async def test_non_json_error_and_transport_exceptions() -> None:
    async def gateway_502(_: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="Bad Gateway upstream")

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(gateway_502),
    ) as client:
        with pytest.raises(SandboxFailedError) as exc_info:
            await client.healthz()
        assert exc_info.value.code == "SANDBOX_FAILED"
        assert exc_info.value.status_code == 502

    async def timeout_transport(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("socket read timed out", request=req)

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(timeout_transport),
    ) as client:
        with pytest.raises(TransportTimeoutError) as exc_t:
            await client.healthz()
        assert isinstance(exc_t.value, TransportTimeoutError)
        assert isinstance(exc_t.value, TransportError)
        assert not isinstance(exc_t.value, builtins.TimeoutError)
        assert not isinstance(exc_t.value, TimeoutError)
        assert exc_t.value.code == "TIMEOUT"
        assert exc_t.value.status_code == 504

    async def broken_transport(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=req)

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(broken_transport),
    ) as client:
        with pytest.raises(TransportError) as exc_c:
            await client.healthz()
        assert isinstance(exc_c.value, StrataBoxError)
        assert exc_c.value.code == "INTERNAL"


def test_sandbox_id_codec_matches_stratabox_proto() -> None:
    for short, expected_backend in [
        ("fn", BackendKind.FNCALL),
        ("ctr", BackendKind.CONTAINER),
        ("uvm", BackendKind.MICROVM),
        ("vm", BackendKind.FULLVM),
    ]:
        raw = f"stratabox-edge.rack-01_a-{short}-0123456789abcdef0123456789abcdef"
        parts = parse_sandbox_id(raw)
        assert parts.edge_id == "edge.rack-01_a"
        assert parts.backend == expected_backend
        assert parts.backend_code == short
        assert parts.uid == "0123456789abcdef0123456789abcdef"
        assert extract_edge_id(raw) == "edge.rack-01_a"

    for bad_id in [
        "sbx-edge1-ctr-123",
        "stratabox--ctr-123",
        "stratabox-edge1-unknown-123",
        "stratabox-edge1-ctr-",
        "stratabox-edge/slash-ctr-123",
        "stratabox-edge1-ctr-bad$char",
    ]:
        with pytest.raises(InvalidSandboxIdError):
            parse_sandbox_id(bad_id)
        with pytest.raises(ValueError):
            extract_edge_id(bad_id)
