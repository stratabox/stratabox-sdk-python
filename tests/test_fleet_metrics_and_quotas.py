"""Unit tests for auto-pause fleet metrics, `ModifiedFileEntry.kind`, `BatchStopResult.stopped_count`, and `ProjectQuotas`."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from stratabox import (
    BackendKind,
    BatchStopResult,
    EdgeHeartbeatSnapshot,
    FileChangeKind,
    FleetSnapshot,
    ModifiedFileEntry,
    ProjectQuotas,
    SandboxInfo,
    StrataBoxClient,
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


async def test_sandbox_info_and_fleet_snapshot_auto_pause_telemetry_and_defaults() -> None:
    sbx_id = "stratabox-edge-01-ctr-00000000000000000000000000000088"

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/sandboxes/{sbx_id}" and request.method == "GET":
            return httpx.Response(
                200,
                json=_sandbox_wire(
                    sbx_id,
                    state="PAUSED",
                    extra={
                        "pause_count": 5,
                        "auto_pause_count": 3,
                        "resume_count": 4,
                        "auto_resume_count": 2,
                        "reclaimed_bytes": 268_435_456,
                        "total_paused_ms": 180_500,
                    },
                ),
            )
        if request.url.path == "/v1/watcher/fleet" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "version": 12,
                    "timestamp_ms": 1700000099000,
                    "on_prem_utilization": 0.35,
                    "total_paused_sandboxes": 14,
                    "total_auto_pause_count": 42,
                    "total_auto_resume_count": 30,
                    "total_reclaimed_bytes": 10_737_418_240,
                    "total_paused_gib_hours_saved": 12.75,
                    "edges": [
                        {
                            "edge_id": "edge-01",
                            "healthy": True,
                            "endpoint": "http://127.0.0.1:19001",
                            "is_cloud": False,
                            "supported_backends": ["container", "microvm"],
                            "hardware_tags": ["cpu"],
                            "cached_layers": ["base:default"],
                            "cpu_utilization": 0.30,
                            "cpu_cores_total": 64,
                            "memory_used_mb": 16384,
                            "memory_total_mb": 131072,
                            "active_sandboxes": 20,
                            "max_sandboxes": 256,
                            "counts_by_group": [],
                            "timestamp_ms": 1700000099000,
                            "paused_sandboxes": 14,
                            "auto_pause_count": 42,
                            "auto_resume_count": 30,
                            "reclaimed_bytes_total": 10_737_418_240,
                            "paused_gib_hours_saved": 12.75,
                        }
                    ],
                },
            )
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": "not found"})

    async with StrataBoxClient(
        "http://127.0.0.1:18080",
        transport=httpx.MockTransport(handler),
    ) as client:
        sbx = await client.get_sandbox(sbx_id)
        assert sbx.info.pause_count == 5
        assert sbx.info.auto_pause_count == 3
        assert sbx.info.resume_count == 4
        assert sbx.info.auto_resume_count == 2
        assert sbx.info.reclaimed_bytes == 268_435_456
        assert sbx.info.total_paused_ms == 180_500

        refreshed = await sbx.refresh()
        assert refreshed.pause_count == 5
        assert refreshed.total_paused_ms == 180_500

        fleet = await client.get_fleet_snapshot()
        assert isinstance(fleet, FleetSnapshot)
        assert fleet.total_paused_sandboxes == 14
        assert fleet.total_auto_pause_count == 42
        assert fleet.total_auto_resume_count == 30
        assert fleet.total_reclaimed_bytes == 10_737_418_240
        assert fleet.total_paused_gib_hours_saved == pytest.approx(12.75)

        edge = fleet.edges[0]
        assert isinstance(edge, EdgeHeartbeatSnapshot)
        assert edge.paused_sandboxes == 14
        assert edge.auto_pause_count == 42
        assert edge.auto_resume_count == 30
        assert edge.reclaimed_bytes_total == 10_737_418_240
        assert edge.paused_gib_hours_saved == pytest.approx(12.75)

    legacy_info = SandboxInfo.from_wire(_sandbox_wire(sbx_id))
    assert legacy_info.pause_count == 0
    assert legacy_info.auto_pause_count == 0
    assert legacy_info.resume_count == 0
    assert legacy_info.auto_resume_count == 0
    assert legacy_info.reclaimed_bytes == 0
    assert legacy_info.total_paused_ms == 0
    assert legacy_info.retry_count == 0
    assert legacy_info.placement_retries == 0

    legacy_fleet = FleetSnapshot.from_wire(
        {
            "version": 1,
            "timestamp_ms": 1,
            "on_prem_utilization": 0.1,
            "edges": [
                {
                    "edge_id": "edge-old",
                    "healthy": True,
                    "endpoint": "http://127.0.0.1:19001",
                    "is_cloud": False,
                    "supported_backends": ["container"],
                    "hardware_tags": [],
                    "cached_layers": [],
                    "cpu_utilization": 0.1,
                    "cpu_cores_total": 8,
                    "memory_used_mb": 1024,
                    "memory_total_mb": 8192,
                    "active_sandboxes": 1,
                    "max_sandboxes": 16,
                    "counts_by_group": [],
                    "timestamp_ms": 1,
                }
            ],
        }
    )
    assert legacy_fleet.total_paused_sandboxes == 0
    assert legacy_fleet.total_auto_pause_count == 0
    assert legacy_fleet.total_auto_resume_count == 0
    assert legacy_fleet.total_reclaimed_bytes == 0
    assert legacy_fleet.total_paused_gib_hours_saved == pytest.approx(0.0)
    assert legacy_fleet.edges[0].paused_sandboxes == 0
    assert legacy_fleet.edges[0].auto_pause_count == 0
    assert legacy_fleet.edges[0].auto_resume_count == 0
    assert legacy_fleet.edges[0].reclaimed_bytes_total == 0
    assert legacy_fleet.edges[0].paused_gib_hours_saved == pytest.approx(0.0)


def test_modified_file_entry_kind_alias() -> None:
    for change_kind in (
        FileChangeKind.ADDED,
        FileChangeKind.MODIFIED,
        FileChangeKind.DELETED,
        FileChangeKind.OPAQUE_DIR,
    ):
        entry = ModifiedFileEntry.from_wire(
            {"path": f"/workspace/{change_kind.value}", "change": change_kind.value, "size_bytes": 16}
        )
        assert entry.change == change_kind
        assert entry.kind == change_kind
        assert entry.kind is entry.change


def test_batch_stop_result_stopped_count() -> None:
    empty = BatchStopResult()
    assert empty.stopped_count == 0

    populated = BatchStopResult.from_wire(
        {
            "stopped_ids": ["stratabox-edge-01-ctr-1", "stratabox-edge-01-ctr-2", "stratabox-edge-01-ctr-3"],
            "failed": {"stratabox-edge-01-ctr-4": "timeout"},
        }
    )
    assert populated.stopped_count == 3
    assert populated.stopped_count == len(populated.stopped_ids)


def test_project_quotas_kw_only_rejects_positional_args_and_provides_unlimited() -> None:
    with pytest.raises(TypeError):
        ProjectQuotas(4)  # type: ignore[misc]
    with pytest.raises(TypeError):
        ProjectQuotas(4, 4096, 10)  # type: ignore[misc]
    with pytest.raises(TypeError):
        ProjectQuotas(4, 4096, 10, {})  # type: ignore[misc]

    default_q = ProjectQuotas()
    assert default_q.max_cpu_cores == 0
    assert default_q.max_memory_mb == 0
    assert default_q.max_sandboxes_total == 0
    assert default_q.max_sandboxes_per_backend == {}

    kw_q = ProjectQuotas(
        max_cpu_cores=32,
        max_memory_mb=65536,
        max_sandboxes_total=16,
        max_sandboxes_per_backend={BackendKind.CONTAINER: 16},
    )
    assert kw_q.to_wire() == {
        "max_cpu_cores": 32,
        "max_memory_mb": 65536,
        "max_sandboxes_total": 16,
        "max_sandboxes_per_backend": {"container": 16},
    }

    unlim = ProjectQuotas.unlimited()
    u32_half = (1 << 31) - 1
    u64_half = (1 << 63) - 1
    assert unlim.max_cpu_cores == u32_half
    assert unlim.max_memory_mb == u64_half
    assert unlim.max_sandboxes_total == u32_half
    assert unlim.max_sandboxes_per_backend == {
        BackendKind.FNCALL: u32_half,
        BackendKind.CONTAINER: u32_half,
        BackendKind.MICROVM: u32_half,
        BackendKind.FULLVM: u32_half,
    }
    wire = unlim.to_wire()
    assert wire["max_cpu_cores"] == u32_half
    assert wire["max_memory_mb"] == u64_half
    assert wire["max_sandboxes_total"] == u32_half
    assert wire["max_sandboxes_per_backend"] == {
        "fncall": u32_half,
        "container": u32_half,
        "microvm": u32_half,
        "fullvm": u32_half,
    }
