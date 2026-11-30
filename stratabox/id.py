"""Client-side O(1) `SandboxId` codec matching `crates/stratabox-proto/src/id.rs`."""

from __future__ import annotations

from dataclasses import dataclass

from .constants import SANDBOX_ID_PREFIX
from .errors import InvalidSandboxIdError
from .models import BackendKind


def _is_valid_edge_id(edge_id: str) -> bool:
    if not edge_id:
        return False
    for ch in edge_id:
        code = ord(ch)
        is_alnum = (48 <= code <= 57) or (65 <= code <= 90) or (97 <= code <= 122)
        if not (is_alnum or ch in ("_", "-", ".")):
            return False
    return True


def _is_valid_uid(uid: str) -> bool:
    if not uid or "-" in uid:
        return False
    for ch in uid:
        code = ord(ch)
        is_alnum = (48 <= code <= 57) or (65 <= code <= 90) or (97 <= code <= 122)
        if not (is_alnum or ch == "_"):
            return False
    return True


@dataclass(frozen=True, slots=True)
class SandboxIdParts:
    """Decoded components of `stratabox-<edge_id>-<backend_code>-<uid>`."""

    raw: str
    edge_id: str
    backend: BackendKind
    backend_code: str
    uid: str


def parse_sandbox_id(sandbox_id: str) -> SandboxIdParts:
    """Parse `stratabox-<edge_id>-<backend_code>-<uid>` identically to `stratabox_proto::id::SandboxId`."""
    if not isinstance(sandbox_id, str) or not sandbox_id.startswith(SANDBOX_ID_PREFIX):
        raise InvalidSandboxIdError("sandbox id must start with 'stratabox-'")

    rest = sandbox_id[len(SANDBOX_ID_PREFIX) :]
    before_uid, sep1, uid = rest.rpartition("-")
    if not sep1:
        raise InvalidSandboxIdError(
            "sandbox id must have format 'stratabox-<edge_id>-<backend_code>-<uid>'"
        )
    if not _is_valid_uid(uid):
        raise InvalidSandboxIdError("empty uid, invalid hyphen, or invalid character in uid")

    edge_id, sep2, backend_code = before_uid.rpartition("-")
    if not sep2:
        raise InvalidSandboxIdError(
            "sandbox id must have format 'stratabox-<edge_id>-<backend_code>-<uid>'"
        )
    if not edge_id:
        raise InvalidSandboxIdError("empty edge_id in sandbox id")
    if not _is_valid_edge_id(edge_id):
        raise InvalidSandboxIdError("invalid character in sandbox id edge_id")

    try:
        backend = BackendKind.from_code(backend_code)
    except ValueError as exc:
        raise InvalidSandboxIdError(
            f"unknown backend code '{backend_code}' in sandbox id"
        ) from exc

    return SandboxIdParts(
        raw=f"{SANDBOX_ID_PREFIX}{edge_id}-{backend.short_code}-{uid}",
        edge_id=edge_id,
        backend=backend,
        backend_code=backend.short_code,
        uid=uid,
    )


def extract_edge_id(sandbox_id: str) -> str:
    """Stateless O(1) `edge_id` extraction from `stratabox-<edge_id>-<backend_code>-<uid>`."""
    return parse_sandbox_id(sandbox_id).edge_id
