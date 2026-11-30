"""Stateful `Sandbox` and batch `SandboxGroup` handles for `stratabox`."""

from __future__ import annotations

from ._pty import PtySession
from ._sandbox_core import Sandbox
from ._sandbox_files import _fmt_sandbox_route
from ._sandbox_group import SandboxGroup, _BatchArgumentError

AsyncSandbox = Sandbox

__all__ = [
    "AsyncSandbox",
    "PtySession",
    "Sandbox",
    "SandboxGroup",
]
