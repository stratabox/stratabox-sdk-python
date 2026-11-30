"""Unit tests for `stratabox.local_cluster()` binary discovery, sync/async lifecycle, and cleanup."""

from __future__ import annotations

import json
import os
import sys
import textwrap
from pathlib import Path

import pytest

from stratabox import (
    LocalCluster,
    StrataBoxClient,
    SyncStrataBoxClient,
    TimeoutError,
    local_cluster,
)
from stratabox.local_cluster import discover_agent_binary, discover_daemon_binary


def _write_executable(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!{sys.executable}\n{textwrap.dedent(body)}", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def test_local_cluster_binary_discovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_daemon = _write_executable(tmp_path / "stratabox-daemon", "import sys; sys.exit(0)\n")
    fake_agent = _write_executable(tmp_path / "stratabox-agent", "import sys; sys.exit(0)\n")

    assert discover_daemon_binary(fake_daemon) == fake_daemon.resolve()
    assert discover_agent_binary(fake_agent) == fake_agent.resolve()

    with pytest.raises(FileNotFoundError):
        discover_daemon_binary(tmp_path / "missing-daemon")
    with pytest.raises(FileNotFoundError):
        discover_agent_binary(tmp_path / "missing-agent")

    monkeypatch.setenv("STRATABOX_DAEMON_BIN", str(fake_daemon))
    monkeypatch.setenv("STRATABOX_AGENT_BIN", str(fake_agent))
    assert discover_daemon_binary() == fake_daemon.resolve()
    assert discover_agent_binary() == fake_agent.resolve()

    monkeypatch.delenv("STRATABOX_DAEMON_BIN", raising=False)
    monkeypatch.delenv("STRATABOX_AGENT_BIN", raising=False)
    repo_root = tmp_path / "repo"
    musl_agent = _write_executable(
        repo_root / "target" / "x86_64-unknown-linux-musl" / "release" / "stratabox-agent",
        "import sys; sys.exit(0)\n",
    )
    rel_daemon = _write_executable(
        repo_root / "target" / "release" / "stratabox-daemon",
        "import sys; sys.exit(0)\n",
    )
    assert discover_agent_binary(daemon_path=rel_daemon) == musl_agent.resolve()


def test_local_cluster_sync_lifecycle_and_zero_leak_cleanup(tmp_path: Path) -> None:
    args_capture = tmp_path / "argv.json"
    fake_agent = _write_executable(tmp_path / "fake-agent", "import sys; sys.exit(0)\n")
    fake_daemon = _write_executable(
        tmp_path / "fake-daemon",
        f"""
        import json, pathlib, signal, sys, time

        pathlib.Path({str(args_capture)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
        args = sys.argv[1:]
        ready_path = pathlib.Path(args[args.index("--ready-file") + 1])
        token = args[args.index("--root-token") + 1]
        manifest = {{
            "endpoint": "http://127.0.0.1:43210",
            "listen_addr": "127.0.0.1:43210",
            "root_token": token,
            "edges": [{{"edge_id": "edge-01", "endpoint": "http://127.0.0.1:43211"}}],
        }}
        ready_path.write_text(json.dumps(manifest), encoding="utf-8")

        def _stop(signum, frame):
            sys.exit(0)

        signal.signal(signal.SIGTERM, _stop)
        while True:
            time.sleep(0.1)
        """,
    )

    with local_cluster(
        edges=3,
        listen="127.0.0.1:0",
        root_token="custom-root-tok",
        work_dir=tmp_path / "custom_work",
        daemon_bin=fake_daemon,
        agent_bin=fake_agent,
        startup_timeout=5.0,
        extra_args=("--poll-interval-ms", "250"),
    ) as cluster:
        assert isinstance(cluster, LocalCluster)
        assert cluster.is_running
        assert cluster.pid is not None
        pid = cluster.pid
        temp_dir = cluster._temp_dir
        assert temp_dir is not None and temp_dir.is_dir()

        assert cluster.endpoint == "http://127.0.0.1:43210"
        assert cluster.token == "custom-root-tok"
        assert cluster.ready_manifest["listen_addr"] == "127.0.0.1:43210"
        assert len(cluster.ready_manifest["edges"]) == 1

        async_cli = cluster.client()
        assert isinstance(async_cli, StrataBoxClient)
        assert async_cli.endpoint == "http://127.0.0.1:43210"
        assert async_cli.token == "custom-root-tok"

        with cluster.sync_client() as sync_cli:
            assert isinstance(sync_cli, SyncStrataBoxClient)
            assert sync_cli.endpoint == "http://127.0.0.1:43210"
            assert sync_cli.token == "custom-root-tok"

    assert not cluster.is_running
    assert not _is_pid_alive(pid)
    assert not temp_dir.exists()

    argv = json.loads(args_capture.read_text(encoding="utf-8"))
    assert argv[0] == "cluster"
    assert "--listen" in argv and argv[argv.index("--listen") + 1] == "127.0.0.1:0"
    assert "--edges" in argv and argv[argv.index("--edges") + 1] == "3"
    assert "--root-token" in argv and argv[argv.index("--root-token") + 1] == "custom-root-tok"
    assert "--work-dir" in argv and argv[argv.index("--work-dir") + 1] == str(tmp_path / "custom_work")
    assert "--agent-bin" in argv and argv[argv.index("--agent-bin") + 1] == str(fake_agent.resolve())
    assert "--poll-interval-ms" in argv and "250" in argv


async def test_local_cluster_async_lifecycle_sigkill_escalation_and_error_paths(
    tmp_path: Path,
) -> None:
    async_daemon = _write_executable(
        tmp_path / "async-daemon",
        """
        import json, pathlib, signal, sys, time

        args = sys.argv[1:]
        ready_path = pathlib.Path(args[args.index("--ready-file") + 1])
        time.sleep(0.05)
        ready_path.write_text(
            json.dumps({"control_url": "http://127.0.0.1:44444/", "root_token": "tok-async"}),
            encoding="utf-8",
        )
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
        while True:
            time.sleep(0.1)
        """,
    )

    async with local_cluster(daemon_bin=async_daemon, startup_timeout=5.0) as cluster:
        assert cluster.is_running
        pid = cluster.pid
        temp_dir = cluster._temp_dir
        assert pid is not None and temp_dir is not None
        assert cluster.endpoint == "http://127.0.0.1:44444"
        assert cluster.token == "tok-async"

    assert not _is_pid_alive(pid)
    assert not temp_dir.exists()

    stubborn_daemon = _write_executable(
        tmp_path / "stubborn-daemon",
        """
        import json, pathlib, signal, sys, time

        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        args = sys.argv[1:]
        ready_path = pathlib.Path(args[args.index("--ready-file") + 1])
        ready_path.write_text(json.dumps({"endpoint": "http://127.0.0.1:45555"}), encoding="utf-8")
        while True:
            time.sleep(0.1)
        """,
    )
    stubborn = local_cluster(daemon_bin=stubborn_daemon, startup_timeout=5.0)
    await stubborn.astart()
    stubborn_pid = stubborn.pid
    stubborn_tmp = stubborn._temp_dir
    assert stubborn_pid is not None and stubborn_tmp is not None
    await stubborn.astop(timeout=0.15)
    assert not _is_pid_alive(stubborn_pid)
    assert not stubborn_tmp.exists()

    crashing_daemon = _write_executable(
        tmp_path / "crashing-daemon",
        """
        import sys
        print("FATAL_BOOT_BOOM", file=sys.stderr, flush=True)
        sys.exit(42)
        """,
    )
    with pytest.raises(RuntimeError, match="FATAL_BOOT_BOOM"):
        async with local_cluster(daemon_bin=crashing_daemon, startup_timeout=5.0):
            pass

    hanging_daemon = _write_executable(
        tmp_path / "hanging-daemon",
        """
        import signal, sys, time
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
        while True:
            time.sleep(0.1)
        """,
    )
    hanging = local_cluster(daemon_bin=hanging_daemon, startup_timeout=0.2)
    with pytest.raises(TimeoutError):
        await hanging.astart()
    assert not hanging.is_running
    assert hanging._temp_dir is None
