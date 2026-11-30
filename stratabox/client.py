"""Async `StrataBoxClient` entry point for StrataBox control-plane and data-plane APIs."""

from __future__ import annotations

import asyncio
import math
import os
import random
from collections.abc import AsyncIterator, Callable, Mapping
from types import TracebackType
from typing import Any

import httpx

from ._client_control import _ClientControlMixin, _fmt_layer_route, _iter_next_or_end
from ._client_sandboxes import (
    _ANY_RUN_ARGS_TYPES,
    _AnyRunArgs,
    _AsyncResourceHandle,
    _ClientSandboxesMixin,
    _apply_init_dirs,
)
from ._snapshots import _ClientSnapshotsMixin
from .constants import (
    DEFAULT_CLIENT_TIMEOUT_SECS,
    DEFAULT_STRATABOX_ENDPOINT,
    DEFAULT_STRATABOX_TOKEN,
    DEFAULT_TIMEOUT_GRACE_SECS,
    ENV_STRATABOX_ENDPOINT,
    ENV_STRATABOX_PREVIEW_DOMAIN,
    ENV_STRATABOX_TOKEN,
    HEADER_AUTO_RESUMED,
    HEADER_AUTO_RESUME_MS,
    HEADER_PLACEMENT_RETRIES,
    ROUTE_FNCALL_INVOKE,
    ROUTE_SANDBOXES,
)
from .errors import (
    InternalError,
    InvalidArgumentError,
    TransportError,
    TransportTimeoutError,
    error_from_wire,
)
from .models import RequestTelemetry

_IDEMPOTENT_HTTP_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})


def _resolve_endpoint(endpoint: str | None) -> str:
    if endpoint is not None:
        cleaned = endpoint.strip()
        if cleaned:
            return cleaned.rstrip("/")
    env_val = os.environ.get(ENV_STRATABOX_ENDPOINT, "").strip()
    if env_val:
        return env_val.rstrip("/")
    return DEFAULT_STRATABOX_ENDPOINT


def _resolve_token(token: str | None) -> str:
    if token is not None:
        cleaned = token.strip()
        if cleaned:
            return cleaned
    env_val = os.environ.get(ENV_STRATABOX_TOKEN, "").strip()
    if env_val:
        return env_val
    return DEFAULT_STRATABOX_TOKEN


def _resolve_preview_domain(preview_domain: str | None) -> str | None:
    if preview_domain is not None:
        cleaned = preview_domain.strip()
        return cleaned if cleaned else None
    env_val = os.environ.get(ENV_STRATABOX_PREVIEW_DOMAIN, "").strip()
    return env_val if env_val else None


def _parse_header_nonneg_int(headers: httpx.Headers, name: str) -> int:
    raw = headers.get(name)
    if raw is None:
        return 0
    try:
        parsed = int(raw.strip())
    except ValueError:
        return 0
    return parsed if parsed >= 0 else 0


def _parse_header_bool(headers: httpx.Headers, name: str) -> bool:
    raw = headers.get(name)
    if raw is None:
        return False
    return raw.strip().lower() in {"1", "true", "yes"}


def _parse_optional_header_bool(headers: httpx.Headers, name: str) -> bool | None:
    raw = headers.get(name)
    if raw is None:
        return None
    norm = raw.strip().lower()
    if norm in {"1", "true", "yes"}:
        return True
    if norm in {"0", "false", "no"}:
        return False
    return None


class StrataBoxClient(_ClientSandboxesMixin, _ClientControlMixin, _ClientSnapshotsMixin):
    """Unified async Python client for StrataBox (`stratabox`).

    `trust_env` defaults to `False` so host `HTTP_PROXY` environment variables
    do not intercept local or internal cluster traffic.
    """

    def __init__(
        self,
        endpoint: str | None = None,
        token: str | None = None,
        timeout: float = DEFAULT_CLIENT_TIMEOUT_SECS,
        transport: httpx.AsyncBaseTransport | None = None,
        trust_env: bool = False,
        max_retries: int = 4,
        retry_base_delay: float = 0.05,
        retry_max_delay: float = 2.0,
        retry_statuses: tuple[int, ...] = (429, 503),
        max_connections: int = 1024,
        max_keepalive_connections: int = 256,
        preview_domain: str | None = None,
    ) -> None:
        if max_retries < 0:
            raise InvalidArgumentError(f"max_retries must be >= 0, got {max_retries!r}")
        if retry_base_delay < 0:
            raise InvalidArgumentError(f"retry_base_delay must be >= 0, got {retry_base_delay!r}")
        if retry_max_delay < 0:
            raise InvalidArgumentError(f"retry_max_delay must be >= 0, got {retry_max_delay!r}")
        if max_connections < 1:
            raise InvalidArgumentError(f"max_connections must be >= 1, got {max_connections!r}")
        if max_keepalive_connections < 0:
            raise InvalidArgumentError(
                f"max_keepalive_connections must be >= 0, got {max_keepalive_connections!r}"
            )

        self.endpoint: str = _resolve_endpoint(endpoint)
        self.token: str = _resolve_token(token)
        self.preview_domain: str | None = _resolve_preview_domain(preview_domain)
        self.timeout: float = float(timeout)
        self.trust_env: bool = bool(trust_env)
        self.max_retries: int = int(max_retries)
        self.retry_base_delay: float = float(retry_base_delay)
        self.retry_max_delay: float = float(retry_max_delay)
        self.retry_statuses: tuple[int, ...] = tuple(int(s) for s in retry_statuses)
        self.max_connections: int = int(max_connections)
        self.max_keepalive_connections: int = int(max_keepalive_connections)
        self.last_retry_count: int = 0
        self._transport: httpx.AsyncBaseTransport | None = transport
        self._http: httpx.AsyncClient | None = None

    @property
    def is_open(self) -> bool:
        return self._http is not None and not self._http.is_closed

    async def open(self) -> StrataBoxClient:
        """Initialize the underlying `httpx.AsyncClient` connection pool."""
        if self._http is None or self._http.is_closed:
            headers: dict[str, str] = {"Accept": "application/json"}
            if self.token:
                headers["Authorization"] = f"Bearer {self.token}"
            limits = httpx.Limits(
                max_connections=self.max_connections,
                max_keepalive_connections=self.max_keepalive_connections,
            )
            self._http = httpx.AsyncClient(
                base_url=self.endpoint,
                headers=headers,
                timeout=httpx.Timeout(self.timeout),
                limits=limits,
                transport=self._transport,
                trust_env=self.trust_env,
            )
        return self

    async def close(self) -> None:
        """Close the underlying `httpx.AsyncClient` connection pool."""
        if self._http is not None:
            client = self._http
            self._http = None
            if not client.is_closed:
                await client.aclose()

    async def __aenter__(self) -> StrataBoxClient:
        return await self.open()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def _ensure_http(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            await self.open()
        assert self._http is not None
        return self._http

    def _compute_backoff_delay(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after is not None:
            raw = retry_after.strip()
            if raw:
                try:
                    parsed = float(raw)
                    if math.isfinite(parsed) and parsed >= 0:
                        return parsed
                except ValueError:
                    pass
        cap = min(self.retry_max_delay, self.retry_base_delay * (2 ** attempt))
        return cap * (0.5 + 0.5 * random.random())

    def _is_transport_retryable_op(
        self,
        method: str,
        path: str,
        json_body: Any | None,
    ) -> bool:
        norm_method = method.upper()
        if norm_method in _IDEMPOTENT_HTTP_METHODS:
            return True
        if path in (ROUTE_SANDBOXES, ROUTE_FNCALL_INVOKE):
            return True
        if path.endswith(("/pause", "/resume")):
            return True
        if isinstance(json_body, Mapping) and json_body.get("idempotency_key") is not None:
            return True
        return False

    async def _request_json_with_meta(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Any | None = None,
        timeout: float | None = None,
        add_timeout_grace: bool = False,
        default_edge_id: str | None = None,
        max_retries: int | None = None,
        retry_on_transport_error: bool | None = None,
    ) -> tuple[Any, RequestTelemetry]:
        client = await self._ensure_http()
        req_kwargs: dict[str, Any] = {}
        if params:
            req_kwargs["params"] = params
        if json_body is not None:
            req_kwargs["json"] = json_body
        if timeout is not None:
            effective_http_timeout = (
                timeout + DEFAULT_TIMEOUT_GRACE_SECS if add_timeout_grace else timeout
            )
            req_kwargs["timeout"] = httpx.Timeout(effective_http_timeout)

        effective_max_retries = (
            self.max_retries if max_retries is None else max(0, int(max_retries))
        )
        can_retry_transport = (
            self._is_transport_retryable_op(method, path, json_body)
            if retry_on_transport_error is None
            else bool(retry_on_transport_error)
        )

        for attempt in range(effective_max_retries + 1):
            try:
                resp = await client.request(method, path, **req_kwargs)
            except httpx.PoolTimeout as exc:
                if can_retry_transport and attempt < effective_max_retries:
                    await asyncio.sleep(self._compute_backoff_delay(attempt))
                    client = await self._ensure_http()
                    continue
                self.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"{method} {path} timed out acquiring connection from pool: {exc}",
                    status_code=504,
                    edge_id=default_edge_id,
                ) from exc
            except httpx.ConnectError as exc:
                if can_retry_transport and attempt < effective_max_retries:
                    await asyncio.sleep(self._compute_backoff_delay(attempt))
                    client = await self._ensure_http()
                    continue
                self.last_retry_count = attempt
                raise TransportError(
                    f"{method} {path} transport error: {exc}",
                    status_code=503,
                    edge_id=default_edge_id,
                ) from exc
            except httpx.TimeoutException as exc:
                self.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"{method} {path} timed out: {exc}",
                    status_code=504,
                    edge_id=default_edge_id,
                ) from exc
            except httpx.HTTPError as exc:
                self.last_retry_count = attempt
                raise TransportError(
                    f"{method} {path} transport error: {exc}",
                    status_code=503,
                    edge_id=default_edge_id,
                ) from exc

            if resp.status_code in self.retry_statuses and attempt < effective_max_retries:
                delay = self._compute_backoff_delay(
                    attempt,
                    retry_after=resp.headers.get("Retry-After"),
                )
                await asyncio.sleep(delay)
                continue

            parsed_json: Any = None
            has_json = False
            if resp.content:
                try:
                    parsed_json = resp.json()
                    has_json = True
                except ValueError:
                    has_json = False

            self.last_retry_count = attempt

            if resp.status_code >= 400:
                raise error_from_wire(
                    status_code=resp.status_code,
                    payload=parsed_json if has_json else None,
                    fallback_text=resp.text,
                    default_edge_id=default_edge_id,
                )

            telemetry = RequestTelemetry(
                retry_count=attempt,
                placement_retries=_parse_header_nonneg_int(resp.headers, HEADER_PLACEMENT_RETRIES),
                auto_resumed=_parse_header_bool(resp.headers, HEADER_AUTO_RESUMED),
                auto_resume_ms=_parse_header_nonneg_int(resp.headers, HEADER_AUTO_RESUME_MS),
                auto_resumed_header=_parse_optional_header_bool(resp.headers, HEADER_AUTO_RESUMED),
            )
            if has_json:
                return parsed_json, telemetry
            return {}, telemetry

        raise InternalError(f"{method} {path} exhausted retry loop unexpectedly")

    async def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Any | None = None,
        timeout: float | None = None,
        add_timeout_grace: bool = False,
        default_edge_id: str | None = None,
        max_retries: int | None = None,
        retry_on_transport_error: bool | None = None,
    ) -> Any:
        data, _ = await self._request_json_with_meta(
            method,
            path,
            params=params,
            json_body=json_body,
            timeout=timeout,
            add_timeout_grace=add_timeout_grace,
            default_edge_id=default_edge_id,
            max_retries=max_retries,
            retry_on_transport_error=retry_on_transport_error,
        )
        return data

    async def _request_stream_json_with_meta(
        self,
        method: str,
        path: str,
        *,
        content_factory: Callable[[], AsyncIterator[bytes]],
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        timeout: float | None = None,
        add_timeout_grace: bool = False,
        default_edge_id: str | None = None,
        max_retries: int | None = None,
    ) -> tuple[Any, RequestTelemetry]:
        client = await self._ensure_http()
        effective_max_retries = (
            self.max_retries if max_retries is None else max(0, int(max_retries))
        )
        base_kwargs: dict[str, Any] = {}
        if params:
            base_kwargs["params"] = params
        if headers:
            base_kwargs["headers"] = dict(headers)
        if timeout is not None:
            effective_http_timeout = (
                timeout + DEFAULT_TIMEOUT_GRACE_SECS if add_timeout_grace else timeout
            )
            base_kwargs["timeout"] = httpx.Timeout(effective_http_timeout)

        for attempt in range(effective_max_retries + 1):
            try:
                if method.upper() == "POST":
                    resp = await client.post(
                        path,
                        content=content_factory(),
                        **base_kwargs,
                    )
                else:
                    resp = await client.request(
                        method,
                        path,
                        content=content_factory(),
                        **base_kwargs,
                    )
            except httpx.PoolTimeout as exc:
                self.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"{method} {path} timed out acquiring connection from pool: {exc}",
                    status_code=504,
                    edge_id=default_edge_id,
                ) from exc
            except httpx.TimeoutException as exc:
                self.last_retry_count = attempt
                raise TransportTimeoutError(
                    f"{method} {path} timed out: {exc}",
                    status_code=504,
                    edge_id=default_edge_id,
                ) from exc
            except httpx.HTTPError as exc:
                self.last_retry_count = attempt
                raise TransportError(
                    f"{method} {path} transport error: {exc}",
                    status_code=503,
                    edge_id=default_edge_id,
                ) from exc

            if resp.status_code in self.retry_statuses and attempt < effective_max_retries:
                delay = self._compute_backoff_delay(
                    attempt,
                    retry_after=resp.headers.get("Retry-After"),
                )
                await asyncio.sleep(delay)
                continue

            parsed_json: Any = None
            has_json = False
            if resp.content:
                try:
                    parsed_json = resp.json()
                    has_json = True
                except ValueError:
                    has_json = False

            self.last_retry_count = attempt

            if resp.status_code >= 400:
                raise error_from_wire(
                    status_code=resp.status_code,
                    payload=parsed_json if has_json else None,
                    fallback_text=resp.text,
                    default_edge_id=default_edge_id,
                )

            telemetry = RequestTelemetry(
                retry_count=attempt,
                placement_retries=_parse_header_nonneg_int(resp.headers, HEADER_PLACEMENT_RETRIES),
                auto_resumed=_parse_header_bool(resp.headers, HEADER_AUTO_RESUMED),
                auto_resume_ms=_parse_header_nonneg_int(resp.headers, HEADER_AUTO_RESUME_MS),
                auto_resumed_header=_parse_optional_header_bool(resp.headers, HEADER_AUTO_RESUMED),
            )
            if has_json:
                return parsed_json, telemetry
            return {}, telemetry

        raise InternalError(f"{method} {path} exhausted retry loop unexpectedly")

    async def _request_stream_json(
        self,
        method: str,
        path: str,
        *,
        content_factory: Callable[[], AsyncIterator[bytes]],
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        timeout: float | None = None,
        add_timeout_grace: bool = False,
        default_edge_id: str | None = None,
        max_retries: int | None = None,
    ) -> Any:
        data, _ = await self._request_stream_json_with_meta(
            method,
            path,
            content_factory=content_factory,
            headers=headers,
            params=params,
            timeout=timeout,
            add_timeout_grace=add_timeout_grace,
            default_edge_id=default_edge_id,
            max_retries=max_retries,
        )
        return data


__all__ = [
    "StrataBoxClient",
    "_AnyRunArgs",
    "_ANY_RUN_ARGS_TYPES",
    "_AsyncResourceHandle",
    "_apply_init_dirs",
    "_fmt_layer_route",
    "_iter_next_or_end",
    "_parse_optional_header_bool",
]
