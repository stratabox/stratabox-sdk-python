"""Typed error hierarchy mapping `stratabox_proto::error::ApiError` wire codes."""

from __future__ import annotations

import builtins
from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    """Canonical `ApiError` wire codes from `crates/stratabox-proto/src/error.rs`."""

    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    UNAUTHORIZED = "UNAUTHORIZED"
    FORBIDDEN = "FORBIDDEN"
    NOT_FOUND = "NOT_FOUND"
    ALREADY_EXISTS = "ALREADY_EXISTS"
    QUOTA_EXCEEDED = "QUOTA_EXCEEDED"
    INTERNAL = "INTERNAL"
    SANDBOX_FAILED = "SANDBOX_FAILED"
    RESOURCE_EXHAUSTED = "RESOURCE_EXHAUSTED"
    TIMEOUT = "TIMEOUT"

    @property
    def default_status_code(self) -> int:
        return _DEFAULT_HTTP_STATUS[self]

    @property
    def is_placement_retryable(self) -> bool:
        return self == ErrorCode.RESOURCE_EXHAUSTED

    @classmethod
    def from_http_status(cls, status_code: int) -> ErrorCode:
        """Fallback mapping from raw HTTP status when upstream omits a JSON body."""
        if status_code in (400, 422):
            return cls.INVALID_ARGUMENT
        if status_code == 401:
            return cls.UNAUTHORIZED
        if status_code == 403:
            return cls.FORBIDDEN
        if status_code == 404:
            return cls.NOT_FOUND
        if status_code == 409:
            return cls.ALREADY_EXISTS
        if status_code == 429:
            return cls.QUOTA_EXCEEDED
        if status_code == 502:
            return cls.SANDBOX_FAILED
        if status_code == 503:
            return cls.RESOURCE_EXHAUSTED
        if status_code in (408, 504):
            return cls.TIMEOUT
        return cls.INTERNAL


_DEFAULT_HTTP_STATUS: dict[ErrorCode, int] = {
    ErrorCode.INVALID_ARGUMENT: 400,
    ErrorCode.UNAUTHORIZED: 401,
    ErrorCode.FORBIDDEN: 403,
    ErrorCode.NOT_FOUND: 404,
    ErrorCode.ALREADY_EXISTS: 409,
    ErrorCode.QUOTA_EXCEEDED: 429,
    ErrorCode.INTERNAL: 500,
    ErrorCode.SANDBOX_FAILED: 502,
    ErrorCode.RESOURCE_EXHAUSTED: 503,
    ErrorCode.TIMEOUT: 504,
}


class StrataBoxError(Exception):
    """Base exception for all StrataBox SDK and control/data-plane API errors."""

    default_code: ErrorCode = ErrorCode.INTERNAL

    def __init__(
        self,
        message: str,
        *,
        code: str | ErrorCode | None = None,
        status_code: int | None = None,
        edge_id: str | None = None,
        details: Any | None = None,
    ) -> None:
        resolved_code_str = (str(code).upper() if code is not None else str(self.default_code))
        try:
            enum_code = ErrorCode(resolved_code_str)
            default_status = enum_code.default_status_code
            self.code: str = enum_code.value
        except ValueError:
            default_status = 500
            self.code = resolved_code_str

        self.message: str = message
        self.status_code: int = status_code if status_code is not None else default_status
        self.edge_id: str | None = edge_id
        self.details: Any | None = details
        super().__init__(self._format_message())

    def _format_message(self) -> str:
        if self.edge_id:
            return f"[{self.code} @ {self.edge_id}] {self.message}"
        return f"[{self.code}] {self.message}"

    @property
    def is_placement_retryable(self) -> bool:
        return self.code == ErrorCode.RESOURCE_EXHAUSTED.value


class InvalidArgumentError(StrataBoxError):
    """400 INVALID_ARGUMENT: Malformed request, unsupported backend, or invalid path."""

    default_code = ErrorCode.INVALID_ARGUMENT


class InvalidSandboxIdError(InvalidArgumentError, ValueError):
    """Raised when a sandbox ID string violates `stratabox-<edge_id>-<backend_code>-<uid>`."""


class UnauthorizedError(StrataBoxError):
    """401 UNAUTHORIZED: Missing, invalid, or expired bearer token."""

    default_code = ErrorCode.UNAUTHORIZED


class ForbiddenError(StrataBoxError):
    """403 FORBIDDEN: Authenticated principal lacks required permission or project scope."""

    default_code = ErrorCode.FORBIDDEN


class NotFoundError(StrataBoxError):
    """404 NOT_FOUND: Unknown sandbox_id, project_id, session_id, or file path."""

    default_code = ErrorCode.NOT_FOUND


class AlreadyExistsError(StrataBoxError):
    """409 ALREADY_EXISTS: Resource (such as an immutable layer) already exists."""

    default_code = ErrorCode.ALREADY_EXISTS


class QuotaExceededError(StrataBoxError):
    """429 QUOTA_EXCEEDED: Tenant or ancestor IAM project quota exceeded."""

    default_code = ErrorCode.QUOTA_EXCEEDED


class InternalError(StrataBoxError):
    """500 INTERNAL: Unexpected internal system or transport failure."""

    default_code = ErrorCode.INTERNAL


class TransportError(InternalError):
    """Client-side HTTP transport or connection failure before receiving a server response."""


class TransportTimeoutError(TransportError):
    """Client-side HTTP transport timeout (connect/read/write/pool) before receiving a server response.

    Inherits from `TransportError` (`StrataBoxError`) and intentionally does NOT inherit from
    `builtins.TimeoutError`, preventing callers that catch `builtins.TimeoutError` for command
    or phase timeouts from misclassifying HTTP transport timeouts.
    """

    default_code = ErrorCode.TIMEOUT


class SandboxFailedError(StrataBoxError):
    """502 SANDBOX_FAILED: Sandbox crashed or `aether` control channel disconnected."""

    default_code = ErrorCode.SANDBOX_FAILED


class ResourceExhaustedError(StrataBoxError):
    """503 RESOURCE_EXHAUSTED: Node-local `edge` admission rejected (placement retryable)."""

    default_code = ErrorCode.RESOURCE_EXHAUSTED


class TimeoutError(StrataBoxError, builtins.TimeoutError):
    """504 TIMEOUT: Command execution, HTTP proxy, or sandbox boot exceeded timeout."""

    default_code = ErrorCode.TIMEOUT


# Explicit StrataBox-prefixed aliases for caller convenience
StrataBoxInvalidArgumentError = InvalidArgumentError
StrataBoxUnauthorizedError = UnauthorizedError
StrataBoxForbiddenError = ForbiddenError
StrataBoxNotFoundError = NotFoundError
StrataBoxAlreadyExistsError = AlreadyExistsError
StrataBoxQuotaExceededError = QuotaExceededError
StrataBoxInternalError = InternalError
StrataBoxTransportError = TransportError
StrataBoxTransportTimeoutError = TransportTimeoutError
StrataBoxSandboxFailedError = SandboxFailedError
StrataBoxResourceExhaustedError = ResourceExhaustedError
StrataBoxTimeoutError = TimeoutError

_ERROR_CLASS_BY_CODE: dict[str, type[StrataBoxError]] = {
    ErrorCode.INVALID_ARGUMENT.value: InvalidArgumentError,
    ErrorCode.UNAUTHORIZED.value: UnauthorizedError,
    ErrorCode.FORBIDDEN.value: ForbiddenError,
    ErrorCode.NOT_FOUND.value: NotFoundError,
    ErrorCode.ALREADY_EXISTS.value: AlreadyExistsError,
    ErrorCode.QUOTA_EXCEEDED.value: QuotaExceededError,
    ErrorCode.INTERNAL.value: InternalError,
    ErrorCode.SANDBOX_FAILED.value: SandboxFailedError,
    ErrorCode.RESOURCE_EXHAUSTED.value: ResourceExhaustedError,
    ErrorCode.TIMEOUT.value: TimeoutError,
}


def error_from_wire(
    status_code: int,
    payload: Any,
    fallback_text: str = "",
    default_edge_id: str | None = None,
) -> StrataBoxError:
    """Construct the exact `StrataBoxError` subclass from an HTTP status and JSON body."""
    if isinstance(payload, dict) and "code" in payload:
        raw_code = str(payload.get("code") or "").strip().upper()
        message = str(payload.get("message") or fallback_text or f"HTTP {status_code}")
        raw_edge = payload.get("edge_id")
        edge_id = str(raw_edge) if raw_edge is not None else default_edge_id
        details = payload.get("details")
        err_cls = _ERROR_CLASS_BY_CODE.get(raw_code, StrataBoxError)
        return err_cls(
            message,
            code=raw_code or ErrorCode.from_http_status(status_code),
            status_code=status_code,
            edge_id=edge_id,
            details=details,
        )

    inferred_code = ErrorCode.from_http_status(status_code)
    err_cls = _ERROR_CLASS_BY_CODE.get(inferred_code.value, InternalError)
    if isinstance(payload, dict) and "message" in payload:
        msg = str(payload["message"])
    else:
        msg = fallback_text.strip() or f"HTTP {status_code} ({inferred_code.value})"
    return err_cls(
        msg,
        code=inferred_code,
        status_code=status_code,
        edge_id=default_edge_id,
        details=payload if isinstance(payload, dict) else None,
    )
