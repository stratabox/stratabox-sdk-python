"""Unit tests for client endpoint/token resolution, transport timeout classification, and `init_dirs`."""

from __future__ import annotations

import builtins
from collections.abc import AsyncIterator

import httpx
import pytest

import stratabox
from stratabox import (
    DEFAULT_ROOT_TOKEN,
    DEFAULT_STRATABOX_ENDPOINT,
    DEFAULT_STRATABOX_TOKEN,
    ENV_STRATABOX_ENDPOINT,
    ENV_STRATABOX_TOKEN,
    BackendKind,
    CreateSandboxArgs,
    InvalidArgumentError,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
    StrataBoxError,
    StrataBoxMicroVmRunArgs,
    StrataBoxSandboxRunArgs,
    StrataBoxTransportTimeoutError,
    StrataBoxVmRunArgs,
    SyncStrataBoxClient,
    TimeoutError,
    TransportError,
    TransportTimeoutError,
)

from ._extended_mock import ExtendedMockState, make_extended_transport


async def test_default_constants_and_zero_arg_env_resolution_async_and_sync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert DEFAULT_STRATABOX_ENDPOINT == "http://127.0.0.1:18080"
    assert DEFAULT_STRATABOX_TOKEN == "stratabox-root-token"
    assert DEFAULT_ROOT_TOKEN == DEFAULT_STRATABOX_TOKEN
    assert ENV_STRATABOX_ENDPOINT == "STRATABOX_ENDPOINT"
    assert ENV_STRATABOX_TOKEN == "STRATABOX_TOKEN"

    for sym in (
        "DEFAULT_STRATABOX_ENDPOINT",
        "DEFAULT_STRATABOX_TOKEN",
        "ENV_STRATABOX_ENDPOINT",
        "ENV_STRATABOX_TOKEN",
        "TransportTimeoutError",
        "StrataBoxTransportTimeoutError",
        "DownloadTarResult",
        "CreateSandboxArgs",
        "LocalCluster",
        "local_cluster",
    ):
        assert hasattr(stratabox, sym)
        assert sym in stratabox.__all__

    monkeypatch.delenv("STRATABOX_ENDPOINT", raising=False)
    monkeypatch.delenv("STRATABOX_TOKEN", raising=False)

    state = ExtendedMockState()
    transport = make_extended_transport(state)

    async with StrataBoxClient(transport=transport) as client:
        assert client.endpoint == "http://127.0.0.1:18080"
        assert client.token == "stratabox-root-token"
        health = await client.healthz()
        assert health["auth"] == "Bearer stratabox-root-token"

    with SyncStrataBoxClient(transport=transport) as sync_client:
        assert sync_client.endpoint == "http://127.0.0.1:18080"
        assert sync_client.token == "stratabox-root-token"
        assert sync_client.healthz()["auth"] == "Bearer stratabox-root-token"

    zero_async = StrataBoxClient()
    assert zero_async.endpoint == "http://127.0.0.1:18080"
    assert zero_async.token == "stratabox-root-token"
    with SyncStrataBoxClient() as zero_sync:
        assert zero_sync.endpoint == "http://127.0.0.1:18080"
        assert zero_sync.token == "stratabox-root-token"

    monkeypatch.setenv("STRATABOX_ENDPOINT", "   ")
    monkeypatch.setenv("STRATABOX_TOKEN", "\t\n ")
    ws_client = StrataBoxClient()
    assert ws_client.endpoint == "http://127.0.0.1:18080"
    assert ws_client.token == "stratabox-root-token"

    monkeypatch.setenv("STRATABOX_ENDPOINT", "  http://10.10.0.5:19090/  ")
    monkeypatch.setenv("STRATABOX_TOKEN", "  env-secret-token  ")

    async with StrataBoxClient(transport=transport) as env_client:
        assert env_client.endpoint == "http://10.10.0.5:19090"
        assert env_client.token == "env-secret-token"
        assert (await env_client.healthz())["auth"] == "Bearer env-secret-token"

    with SyncStrataBoxClient(transport=transport) as env_sync:
        assert env_sync.endpoint == "http://10.10.0.5:19090"
        assert env_sync.token == "env-secret-token"

    async with StrataBoxClient(
        endpoint="http://127.0.0.1:28080/",
        token="explicit-tok",
        transport=transport,
    ) as exp_client:
        assert exp_client.endpoint == "http://127.0.0.1:28080"
        assert exp_client.token == "explicit-tok"
        assert (await exp_client.healthz())["auth"] == "Bearer explicit-tok"

    with SyncStrataBoxClient(
        endpoint="http://127.0.0.1:28081/",
        token="explicit-sync-tok",
        transport=transport,
    ) as exp_sync:
        assert exp_sync.endpoint == "http://127.0.0.1:28081"
        assert exp_sync.token == "explicit-sync-tok"


@pytest.mark.parametrize(
    "httpx_exc_cls",
    [
        httpx.ConnectTimeout,
        httpx.ReadTimeout,
        httpx.WriteTimeout,
        httpx.PoolTimeout,
    ],
)
async def test_httpx_timeouts_raise_transport_timeout_error_not_builtin_timeout(
    httpx_exc_cls: type[httpx.TimeoutException],
) -> None:
    assert StrataBoxTransportTimeoutError is TransportTimeoutError
    assert issubclass(TransportTimeoutError, TransportError)
    assert issubclass(TransportTimeoutError, StrataBoxError)
    assert not issubclass(TransportTimeoutError, builtins.TimeoutError)
    assert not issubclass(TransportTimeoutError, TimeoutError)

    async def timeout_handler(req: httpx.Request) -> httpx.Response:
        raise httpx_exc_cls("simulated http transport timeout", request=req)

    async with StrataBoxClient(
        transport=httpx.MockTransport(timeout_handler),
        max_retries=0,
    ) as client:
        with pytest.raises(TransportTimeoutError) as exc_info:
            await client.healthz()
        err = exc_info.value
        assert isinstance(err, TransportTimeoutError)
        assert isinstance(err, TransportError)
        assert isinstance(err, StrataBoxError)
        assert not isinstance(err, builtins.TimeoutError)
        assert not isinstance(err, TimeoutError)
        assert err.code == "TIMEOUT"
        assert err.status_code == 504

        async def _one_chunk() -> AsyncIterator[bytes]:
            yield b"payload"

        with pytest.raises(TransportTimeoutError) as stream_exc:
            await client.upload_layer_stream("ws:timeout-test", source_stream=_one_chunk())
        assert isinstance(stream_exc.value, TransportTimeoutError)
        assert not isinstance(stream_exc.value, builtins.TimeoutError)


async def test_server_timeout_408_504_still_raises_stratabox_builtin_timeout_error() -> None:
    async def server_timeout_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/timeout-504":
            return httpx.Response(504, json={"code": "TIMEOUT", "message": "command timed out"})
        return httpx.Response(408, text="Request Timeout")

    async with StrataBoxClient(
        transport=httpx.MockTransport(server_timeout_handler),
        max_retries=0,
    ) as client:
        with pytest.raises(TimeoutError) as e504:
            await client._request_json("GET", "/v1/timeout-504")
        assert isinstance(e504.value, builtins.TimeoutError)
        assert not isinstance(e504.value, TransportTimeoutError)
        assert e504.value.code == "TIMEOUT"

        with pytest.raises(TimeoutError) as e408:
            await client._request_json("GET", "/v1/timeout-408")
        assert isinstance(e408.value, builtins.TimeoutError)
        assert not isinstance(e408.value, TransportTimeoutError)
        assert e408.value.status_code == 408


@pytest.mark.parametrize(
    "args_cls",
    [
        CreateSandboxArgs,
        StrataBoxSandboxRunArgs,
        StrataBoxContainerRunArgs,
        StrataBoxMicroVmRunArgs,
        StrataBoxVmRunArgs,
    ],
)
def test_init_dirs_wire_serialization_and_backward_compat(
    args_cls: type[
        StrataBoxSandboxRunArgs
        | StrataBoxContainerRunArgs
        | StrataBoxMicroVmRunArgs
        | StrataBoxVmRunArgs
    ],
) -> None:
    default_wire = args_cls().to_wire()
    assert "init_dirs" not in default_wire

    empty_wire = args_cls(init_dirs=[]).to_wire()
    assert "init_dirs" not in empty_wire

    pop_wire = args_cls(init_dirs=("/logs/agent", "/logs/verifier", "/artifacts")).to_wire()
    assert pop_wire["init_dirs"] == ["/logs/agent", "/logs/verifier", "/artifacts"]

    with pytest.raises(InvalidArgumentError):
        args_cls(init_dirs="/logs/agent").to_wire()  # type: ignore[arg-type]


async def test_init_dirs_kwarg_on_run_methods_async_and_sync() -> None:
    state = ExtendedMockState()
    transport = make_extended_transport(state)

    dirs = ["/logs/agent", "/logs/verifier", "/artifacts"]
    async with StrataBoxClient(transport=transport) as client:
        async with client.run_container(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        async with client.run_microvm(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        async with client.run_vm(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        async with client.run_sandbox(
            CreateSandboxArgs(backend=BackendKind.CONTAINER),
            init_dirs=dirs,
        ):
            assert state.requests[-1][4]["init_dirs"] == dirs
        async with client.run_sandbox():
            assert "init_dirs" not in state.requests[-1][4]

    with SyncStrataBoxClient(transport=transport) as sync_client:
        with sync_client.run_container(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        with sync_client.run_microvm(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        with sync_client.run_vm(init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
        with sync_client.run_sandbox(backend="container", init_dirs=dirs):
            assert state.requests[-1][4]["init_dirs"] == dirs
