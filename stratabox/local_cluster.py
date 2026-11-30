"""Zero-boilerplate local multi-edge StrataBox cluster manager (`stratabox.local_cluster()`)."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import json
import math
import os
import shutil
import signal
import subprocess
import tempfile
import time
import weakref
from collections.abc import Sequence
from pathlib import Path
from types import TracebackType
from typing import Any

from .client import StrataBoxClient
from .constants import DEFAULT_STRATABOX_TOKEN
from .errors import InvalidArgumentError, TimeoutError
from .sync_client import SyncStrataBoxClient

ENV_STRATABOX_DAEMON_BIN: str = "STRATABOX_DAEMON_BIN"
ENV_STRATABOX_AGENT_BIN: str = "STRATABOX_AGENT_BIN"

_DEFAULT_STOP_TIMEOUT_SECS: float = 5.0
_READY_POLL_INTERVAL_SECS: float = 0.025


def _dedup_paths(paths: Sequence[Path]) -> list[Path]:
    seen: set[str] = set()
    result: list[Path] = []
    for p in paths:
        key = str(p)
        if key not in seen:
            seen.add(key)
            result.append(p)
    return result


def _candidate_repo_roots(daemon_path: Path | None = None) -> list[Path]:
    cwd = Path.cwd().resolve()
    sdk_root = Path(__file__).resolve().parent.parent
    roots: list[Path] = []

    if daemon_path is not None:
        resolved = daemon_path.resolve()
        # Handle `<repo>/target/{release,debug}/stratabox-daemon`
        if len(resolved.parents) >= 3 and resolved.parents[1].name == "target":
            roots.append(resolved.parents[2])
        elif len(resolved.parents) >= 4 and resolved.parents[2].name == "target":
            roots.append(resolved.parents[3])

    roots.extend(
        [
            sdk_root.parent / "stratabox",
            cwd.parent / "stratabox",
            cwd,
            sdk_root,
        ]
    )
    for parent in list(cwd.parents)[:3]:
        roots.append(parent)
        roots.append(parent / "stratabox")

    return _dedup_paths(roots)


def discover_daemon_binary(daemon_bin: str | Path | None = None) -> Path:
    """Resolve `stratabox-daemon` binary path via explicit arg, env, PATH, sibling repo, or cwd."""
    if daemon_bin is not None:
        candidate = Path(daemon_bin).expanduser()
        if not candidate.is_file():
            raise FileNotFoundError(f"stratabox-daemon binary not found at explicit path: {candidate}")
        return candidate.resolve()

    env_val = os.environ.get(ENV_STRATABOX_DAEMON_BIN, "").strip()
    if env_val:
        candidate = Path(env_val).expanduser()
        if not candidate.is_file():
            raise FileNotFoundError(
                f"{ENV_STRATABOX_DAEMON_BIN} points to missing binary: {candidate}"
            )
        return candidate.resolve()

    on_path = shutil.which("stratabox-daemon")
    if on_path:
        return Path(on_path).resolve()

    for root in _candidate_repo_roots():
        for rel in (
            Path("target/release/stratabox-daemon"),
            Path("target/debug/stratabox-daemon"),
        ):
            candidate = root / rel
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return candidate.resolve()

    raise FileNotFoundError(
        "Could not locate 'stratabox-daemon' binary. Checked STRATABOX_DAEMON_BIN, PATH, "
        "sibling '../stratabox/target/{release,debug}/stratabox-daemon', and cwd 'target/...'. "
        "Build it with `make build` or pass `daemon_bin=...`."
    )


def discover_agent_binary(
    agent_bin: str | Path | None = None,
    *,
    daemon_path: Path | None = None,
) -> Path | None:
    """Resolve static musl `stratabox-agent` binary path if available."""
    if agent_bin is not None:
        candidate = Path(agent_bin).expanduser()
        if not candidate.is_file():
            raise FileNotFoundError(f"stratabox-agent binary not found at explicit path: {candidate}")
        return candidate.resolve()

    env_val = os.environ.get(ENV_STRATABOX_AGENT_BIN, "").strip()
    if env_val:
        candidate = Path(env_val).expanduser()
        if not candidate.is_file():
            raise FileNotFoundError(
                f"{ENV_STRATABOX_AGENT_BIN} points to missing binary: {candidate}"
            )
        return candidate.resolve()

    for root in _candidate_repo_roots(daemon_path=daemon_path):
        for rel in (
            Path("target/x86_64-unknown-linux-musl/release/stratabox-agent"),
            Path("target/x86_64-unknown-linux-musl/debug/stratabox-agent"),
            Path("target/aarch64-unknown-linux-musl/release/stratabox-agent"),
            Path("target/aarch64-unknown-linux-musl/debug/stratabox-agent"),
            Path("target/release/stratabox-agent"),
            Path("target/debug/stratabox-agent"),
        ):
            candidate = root / rel
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return candidate.resolve()

    on_path = shutil.which("stratabox-agent")
    if on_path:
        return Path(on_path).resolve()

    return None


def _parse_ready_manifest(ready_file: Path, fallback_token: str) -> tuple[dict[str, Any], str, str] | None:
    if not ready_file.is_file():
        return None
    try:
        raw = ready_file.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw:
        return None
    try:
        manifest = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(manifest, dict):
        return None

    raw_endpoint = manifest.get("endpoint") or manifest.get("control_url")
    if not raw_endpoint and manifest.get("listen_addr"):
        listen_addr = str(manifest["listen_addr"]).strip()
        if listen_addr:
            raw_endpoint = (
                listen_addr if listen_addr.startswith(("http://", "https://")) else f"http://{listen_addr}"
            )
    if not raw_endpoint or not str(raw_endpoint).strip():
        return None

    endpoint = str(raw_endpoint).strip().rstrip("/")
    raw_token = manifest.get("root_token") or manifest.get("token")
    token = str(raw_token).strip() if raw_token and str(raw_token).strip() else fallback_token
    return manifest, endpoint, token


def _read_log_tail(log_file: Path | None, max_chars: int = 4000) -> str:
    if log_file is None or not log_file.is_file():
        return ""
    try:
        text = log_file.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return ""
    if len(text) > max_chars:
        return text[-max_chars:]
    return text


def _cleanup_weak_cluster(ref: weakref.ref[LocalCluster]) -> None:
    cluster = ref()
    if cluster is not None:
        with contextlib.suppress(Exception):
            cluster.stop()


class LocalCluster:
    """Managed local `stratabox-daemon cluster` subprocess supporting both `with` and `async with`."""

    def __init__(
        self,
        *,
        edges: int = 2,
        listen: str = "127.0.0.1:0",
        root_token: str = DEFAULT_STRATABOX_TOKEN,
        work_dir: str | Path | None = None,
        daemon_bin: str | Path | None = None,
        agent_bin: str | Path | None = None,
        startup_timeout: float = 30.0,
        extra_args: Sequence[str] = (),
    ) -> None:
        if isinstance(edges, bool) or not isinstance(edges, int) or edges < 1:
            raise InvalidArgumentError(f"edges must be an integer >= 1, got {edges!r}")
        if (
            isinstance(startup_timeout, bool)
            or not isinstance(startup_timeout, (int, float))
            or math.isnan(startup_timeout)
            or math.isinf(startup_timeout)
            or startup_timeout <= 0
        ):
            raise InvalidArgumentError(
                f"startup_timeout must be a finite positive number, got {startup_timeout!r}"
            )

        self._edges: int = int(edges)
        self._listen: str = str(listen).strip() or "127.0.0.1:0"
        self._root_token: str = str(root_token).strip() or DEFAULT_STRATABOX_TOKEN
        self._work_dir: Path | None = Path(work_dir) if work_dir is not None else None
        self._daemon_bin_arg: str | Path | None = daemon_bin
        self._agent_bin_arg: str | Path | None = agent_bin
        self._startup_timeout: float = float(startup_timeout)
        self._extra_args: tuple[str, ...] = tuple(str(a) for a in extra_args)

        self._proc: subprocess.Popen[bytes] | None = None
        self._temp_dir: Path | None = None
        self._ready_file: Path | None = None
        self._log_file: Path | None = None
        self._endpoint: str | None = None
        self._token: str = self._root_token
        self._ready_manifest: dict[str, Any] | None = None
        self._atexit_registered: bool = False
        self._atexit_callback: Any = None

    @property
    def endpoint(self) -> str:
        """Actual bound HTTP control-plane endpoint URL (e.g. `http://127.0.0.1:41235`)."""
        if self._endpoint is None:
            raise RuntimeError("LocalCluster is not running; enter via `with` or `async with` first.")
        return self._endpoint

    @property
    def token(self) -> str:
        """Root bearer token configured for this local cluster."""
        return self._token

    @property
    def ready_manifest(self) -> dict[str, Any]:
        """Parsed JSON manifest written by `stratabox-daemon cluster --ready-file`."""
        if self._ready_manifest is None:
            raise RuntimeError("LocalCluster is not running; enter via `with` or `async with` first.")
        return dict(self._ready_manifest)

    @property
    def pid(self) -> int | None:
        """PID of the running `stratabox-daemon` process, or `None` when stopped."""
        return self._proc.pid if self._proc is not None else None

    @property
    def is_running(self) -> bool:
        """True if the managed daemon process is currently alive."""
        return self._proc is not None and self._proc.poll() is None

    def client(self, **kwargs: Any) -> StrataBoxClient:
        """Create an async `StrataBoxClient` bound to this cluster's endpoint and token."""
        return StrataBoxClient(endpoint=self.endpoint, token=self.token, **kwargs)

    def sync_client(self, **kwargs: Any) -> SyncStrataBoxClient:
        """Create a synchronous `SyncStrataBoxClient` bound to this cluster's endpoint and token."""
        return SyncStrataBoxClient(endpoint=self.endpoint, token=self.token, **kwargs)

    def _spawn_process(self) -> tuple[subprocess.Popen[bytes], Path, Path]:
        if self._proc is not None and self._proc.poll() is None:
            raise RuntimeError("LocalCluster is already running")

        daemon_path = discover_daemon_binary(self._daemon_bin_arg)
        agent_path = discover_agent_binary(self._agent_bin_arg, daemon_path=daemon_path)

        temp_dir = Path(tempfile.mkdtemp(prefix="stratabox-local-cluster-"))
        ready_file = temp_dir / "ready.json"
        log_file = temp_dir / "daemon.log"

        cmd: list[str] = [
            str(daemon_path),
            "cluster",
            "--listen",
            self._listen,
            "--edges",
            str(self._edges),
            "--root-token",
            self._root_token,
            "--ready-file",
            str(ready_file),
        ]
        if self._work_dir is not None:
            cmd.extend(["--work-dir", str(self._work_dir)])
        if agent_path is not None:
            cmd.extend(["--agent-bin", str(agent_path)])
        if self._extra_args:
            cmd.extend(self._extra_args)

        try:
            with log_file.open("wb") as log_fp:
                proc = subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=log_fp,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
        except Exception:
            shutil.rmtree(temp_dir, ignore_errors=True)
            raise

        self._proc = proc
        self._temp_dir = temp_dir
        self._ready_file = ready_file
        self._log_file = log_file
        self._endpoint = None
        self._ready_manifest = None

        if not self._atexit_registered:
            ref = weakref.ref(self)
            cb = lambda: _cleanup_weak_cluster(ref)  # noqa: E731
            atexit.register(cb)
            self._atexit_callback = cb
            self._atexit_registered = True

        return proc, ready_file, log_file

    def _cleanup_temp_dir(self) -> None:
        if self._ready_file is not None:
            with contextlib.suppress(OSError):
                self._ready_file.unlink(missing_ok=True)
            self._ready_file = None
        if self._temp_dir is not None:
            shutil.rmtree(self._temp_dir, ignore_errors=True)
            self._temp_dir = None
        self._log_file = None

    def _unregister_atexit(self) -> None:
        if self._atexit_registered and self._atexit_callback is not None:
            with contextlib.suppress(Exception):
                atexit.unregister(self._atexit_callback)
            self._atexit_registered = False
            self._atexit_callback = None

    def _terminate_and_reap_sync(self, proc: subprocess.Popen[bytes], timeout: float) -> None:
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.terminate()
            try:
                proc.wait(timeout=max(0.0, timeout))
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()
                with contextlib.suppress(ProcessLookupError, OSError):
                    os.killpg(proc.pid, signal.SIGKILL)
                with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                    proc.wait(timeout=5.0)
        else:
            with contextlib.suppress(OSError):
                proc.wait(timeout=0.5)

    async def _terminate_and_reap_async(self, proc: subprocess.Popen[bytes], timeout: float) -> None:
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.terminate()
            deadline = time.monotonic() + max(0.0, timeout)
            try:
                while proc.poll() is None and time.monotonic() < deadline:
                    remaining = deadline - time.monotonic()
                    await asyncio.sleep(min(0.02, max(0.001, remaining)))
            finally:
                if proc.poll() is None:
                    with contextlib.suppress(ProcessLookupError, OSError):
                        proc.kill()
                    with contextlib.suppress(ProcessLookupError, OSError):
                        os.killpg(proc.pid, signal.SIGKILL)
                    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                        proc.wait(timeout=5.0)
        else:
            with contextlib.suppress(OSError):
                proc.wait(timeout=0.5)

    def start(self) -> LocalCluster:
        """Start the local cluster synchronously and block until `ready_file` is written."""
        proc, ready_file, log_file = self._spawn_process()
        deadline = time.monotonic() + self._startup_timeout
        try:
            while True:
                parsed = _parse_ready_manifest(ready_file, self._root_token)
                if parsed is not None:
                    manifest, endpoint, token = parsed
                    self._ready_manifest = manifest
                    self._endpoint = endpoint
                    self._token = token
                    return self

                rc = proc.poll()
                if rc is not None:
                    # Check ready_file one final time in case of race before reporting exit
                    tail = _read_log_tail(log_file)
                    raise RuntimeError(
                        f"stratabox-daemon cluster exited prematurely with code {rc}"
                        + (f":\n{tail}" if tail else "")
                    )

                if time.monotonic() >= deadline:
                    tail = _read_log_tail(log_file)
                    raise TimeoutError(
                        f"stratabox-daemon cluster did not become ready within {self._startup_timeout:.1f}s"
                        + (f":\n{tail}" if tail else ""),
                        status_code=504,
                    )

                time.sleep(_READY_POLL_INTERVAL_SECS)
        except BaseException:
            self.stop()
            raise

    async def astart(self) -> LocalCluster:
        """Start the local cluster asynchronously without blocking the event loop."""
        proc, ready_file, log_file = self._spawn_process()
        deadline = time.monotonic() + self._startup_timeout
        try:
            while True:
                parsed = _parse_ready_manifest(ready_file, self._root_token)
                if parsed is not None:
                    manifest, endpoint, token = parsed
                    self._ready_manifest = manifest
                    self._endpoint = endpoint
                    self._token = token
                    return self

                rc = proc.poll()
                if rc is not None:
                    tail = _read_log_tail(log_file)
                    raise RuntimeError(
                        f"stratabox-daemon cluster exited prematurely with code {rc}"
                        + (f":\n{tail}" if tail else "")
                    )

                if time.monotonic() >= deadline:
                    tail = _read_log_tail(log_file)
                    raise TimeoutError(
                        f"stratabox-daemon cluster did not become ready within {self._startup_timeout:.1f}s"
                        + (f":\n{tail}" if tail else ""),
                        status_code=504,
                    )

                await asyncio.sleep(_READY_POLL_INTERVAL_SECS)
        except BaseException:
            await self.astop()
            raise

    def stop(self, timeout: float = _DEFAULT_STOP_TIMEOUT_SECS) -> None:
        """Stop the local cluster cleanly (`SIGTERM` -> 5s grace -> `SIGKILL`) and clean up temp files."""
        proc = self._proc
        self._proc = None
        self._endpoint = None
        self._ready_manifest = None
        try:
            if proc is not None:
                self._terminate_and_reap_sync(proc, timeout=timeout)
        finally:
            self._cleanup_temp_dir()
            self._unregister_atexit()

    async def astop(self, timeout: float = _DEFAULT_STOP_TIMEOUT_SECS) -> None:
        """Stop the local cluster asynchronously (`SIGTERM` -> 5s grace -> `SIGKILL`) and clean up temp files."""
        proc = self._proc
        self._proc = None
        self._endpoint = None
        self._ready_manifest = None
        try:
            if proc is not None:
                await self._terminate_and_reap_async(proc, timeout=timeout)
        finally:
            self._cleanup_temp_dir()
            self._unregister_atexit()

    def __enter__(self) -> LocalCluster:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.stop()

    async def __aenter__(self) -> LocalCluster:
        return await self.astart()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.astop()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            if self._proc is not None or self._temp_dir is not None:
                self.stop(timeout=1.0)


def local_cluster(
    *,
    edges: int = 2,
    listen: str = "127.0.0.1:0",
    root_token: str = DEFAULT_STRATABOX_TOKEN,
    work_dir: str | Path | None = None,
    daemon_bin: str | Path | None = None,
    agent_bin: str | Path | None = None,
    startup_timeout: float = 30.0,
    extra_args: Sequence[str] = (),
) -> LocalCluster:
    """Create a managed local StrataBox cluster supporting both `with` and `async with`.

    Example:
        ```python
        async with stratabox.local_cluster(edges=2) as cluster:
            async with cluster.client() as client:
                async with client.run_container() as sbx:
                    print((await sbx.run_shell("echo hello")).stdout)
        ```
    """
    return LocalCluster(
        edges=edges,
        listen=listen,
        root_token=root_token,
        work_dir=work_dir,
        daemon_bin=daemon_bin,
        agent_bin=agent_bin,
        startup_timeout=startup_timeout,
        extra_args=extra_args,
    )
