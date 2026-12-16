import asyncio
import hashlib
import hmac
import ipaddress
import json
import socket
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlparse

import httpx

from app.core.config import Settings

_RESERVED_HEADER_NAMES = frozenset(
    {
        "content-type",
        "x-coffee-timestamp",
        "x-coffee-event-id",
        "x-coffee-dispatch-id",
        "x-coffee-signature",
    }
)


@dataclass(frozen=True, slots=True)
class WebhookDeliveryResult:
    ok: bool
    retryable: bool
    http_status: int | None
    duration_ms: int
    error: str | None = None


def _is_ip_disallowed(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    return (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def _check_ip_allowed(ip_str: str, *, allow_private_networks: bool) -> None:
    if allow_private_networks:
        return
    ip_obj = ipaddress.ip_address(ip_str)
    if _is_ip_disallowed(ip_obj):
        raise ValueError(f"Webhook URL targets disallowed non-public IP address: {ip_str}")


def validate_webhook_url(
    url: str,
    *,
    allow_private_networks: bool = False,
    resolve_dns: bool = False,
) -> str:
    cleaned = url.strip()
    if not cleaned or len(cleaned) > 1024:
        raise ValueError("webhook_url must be 1..1024 characters")
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in {"http", "https"}:
        raise ValueError("webhook_url must use http or https scheme")
    if not parsed.hostname:
        raise ValueError("webhook_url must contain a valid hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("webhook_url must not contain embedded credentials")

    host = parsed.hostname.strip().lower()
    if not allow_private_networks and (host == "localhost" or host.endswith(".localhost")):
        raise ValueError("Webhook URL targets disallowed localhost address")

    try:
        ipaddress.ip_address(host)
    except ValueError:
        if resolve_dns and not allow_private_networks:
            try:
                infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
            except OSError as exc:
                raise ValueError(f"Failed to resolve webhook host '{host}': {exc}") from exc
            for info in infos:
                sockaddr = info[4]
                if sockaddr:
                    _check_ip_allowed(sockaddr[0], allow_private_networks=False)
    else:
        _check_ip_allowed(host, allow_private_networks=allow_private_networks)

    return cleaned


def build_webhook_headers(
    *,
    event_id: str,
    dispatch_id: str,
    raw_body: bytes,
    secret: str | None,
    extra_headers: dict[str, str] | None,
    timestamp: int | None = None,
) -> dict[str, str]:
    ts = int(time.time()) if timestamp is None else int(timestamp)
    headers: dict[str, str] = {}
    if extra_headers:
        for k, v in extra_headers.items():
            key_str = str(k).strip()
            if key_str and key_str.lower() not in _RESERVED_HEADER_NAMES:
                headers[key_str] = str(v)
    headers["Content-Type"] = "application/json"
    headers["X-Coffee-Timestamp"] = str(ts)
    headers["X-Coffee-Event-Id"] = event_id
    headers["X-Coffee-Dispatch-Id"] = dispatch_id
    if secret:
        signed_payload = f"{ts}.".encode("utf-8") + raw_body
        digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
        headers["X-Coffee-Signature"] = f"sha256={digest}"
    return headers


class WebhookPublisherProtocol(Protocol):
    async def post(
        self,
        *,
        url: str,
        payload: dict[str, Any],
        event_id: str,
        dispatch_id: str,
        secret: str | None,
        extra_headers: dict[str, str] | None,
        timeout_seconds: int,
    ) -> WebhookDeliveryResult: ...

    async def close(self) -> None: ...


class HttpxWebhookPublisher:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._client = httpx.AsyncClient(follow_redirects=False)

    async def post(
        self,
        *,
        url: str,
        payload: dict[str, Any],
        event_id: str,
        dispatch_id: str,
        secret: str | None,
        extra_headers: dict[str, str] | None,
        timeout_seconds: int,
    ) -> WebhookDeliveryResult:
        started = time.monotonic()
        try:
            validated_url = await asyncio.to_thread(
                validate_webhook_url,
                url,
                allow_private_networks=self.settings.webhook_allow_private_networks,
                resolve_dns=True,
            )
        except ValueError as exc:
            return WebhookDeliveryResult(
                ok=False,
                retryable=False,
                http_status=None,
                duration_ms=max(0, int((time.monotonic() - started) * 1000)),
                error=str(exc),
            )

        raw_body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        headers = build_webhook_headers(
            event_id=event_id,
            dispatch_id=dispatch_id,
            raw_body=raw_body,
            secret=secret,
            extra_headers=extra_headers,
        )
        try:
            response = await self._client.post(
                validated_url,
                content=raw_body,
                headers=headers,
                timeout=timeout_seconds,
            )
        except httpx.TimeoutException as exc:
            return WebhookDeliveryResult(
                ok=False,
                retryable=True,
                http_status=None,
                duration_ms=max(0, int((time.monotonic() - started) * 1000)),
                error=f"Timeout: {exc}",
            )
        except httpx.RequestError as exc:
            return WebhookDeliveryResult(
                ok=False,
                retryable=True,
                http_status=None,
                duration_ms=max(0, int((time.monotonic() - started) * 1000)),
                error=f"RequestError: {exc}",
            )

        duration_ms = max(0, int((time.monotonic() - started) * 1000))
        code = response.status_code
        if 200 <= code < 300:
            return WebhookDeliveryResult(
                ok=True,
                retryable=False,
                http_status=code,
                duration_ms=duration_ms,
            )
        if code == 429 or code >= 500:
            return WebhookDeliveryResult(
                ok=False,
                retryable=True,
                http_status=code,
                duration_ms=duration_ms,
                error=f"HTTP {code}",
            )
        return WebhookDeliveryResult(
            ok=False,
            retryable=False,
            http_status=code,
            duration_ms=duration_ms,
            error=f"HTTP {code}",
        )

    async def close(self) -> None:
        await self._client.aclose()


@dataclass
class RecordedWebhookCall:
    url: str
    payload: dict[str, Any]
    headers: dict[str, str]
    raw_body: bytes
    timeout_seconds: int


class InMemoryWebhookPublisher:
    def __init__(
        self,
        *,
        allow_private_networks: bool = False,
        handler: Callable[[RecordedWebhookCall], WebhookDeliveryResult | Awaitable[WebhookDeliveryResult]]
        | None = None,
    ) -> None:
        self.allow_private_networks = allow_private_networks
        self.handler = handler
        self.calls: list[RecordedWebhookCall] = []
        self.scripted_results: list[WebhookDeliveryResult] = []

    async def post(
        self,
        *,
        url: str,
        payload: dict[str, Any],
        event_id: str,
        dispatch_id: str,
        secret: str | None,
        extra_headers: dict[str, str] | None,
        timeout_seconds: int,
    ) -> WebhookDeliveryResult:
        try:
            validated_url = validate_webhook_url(
                url,
                allow_private_networks=self.allow_private_networks,
                resolve_dns=False,
            )
        except ValueError as exc:
            return WebhookDeliveryResult(
                ok=False,
                retryable=False,
                http_status=None,
                duration_ms=1,
                error=str(exc),
            )

        raw_body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        headers = build_webhook_headers(
            event_id=event_id,
            dispatch_id=dispatch_id,
            raw_body=raw_body,
            secret=secret,
            extra_headers=extra_headers,
        )
        call = RecordedWebhookCall(
            url=validated_url,
            payload=payload,
            headers=headers,
            raw_body=raw_body,
            timeout_seconds=timeout_seconds,
        )
        self.calls.append(call)
        if self.scripted_results:
            return self.scripted_results.pop(0)
        if self.handler is not None:
            res = self.handler(call)
            if isinstance(res, Awaitable):
                return await res
            return res
        return WebhookDeliveryResult(ok=True, retryable=False, http_status=200, duration_ms=5)

    async def close(self) -> None:
        return None
