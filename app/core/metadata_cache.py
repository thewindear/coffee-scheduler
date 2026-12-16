import asyncio
import json
import logging
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

from redis.asyncio import Redis
from redis.asyncio.client import PubSub

from app.core.logging import log_event

logger = logging.getLogger(__name__)

_MISSING = object()


class _TTLStore:
    """Bounded in-memory LRU/TTL store."""

    def __init__(self, max_entries: int) -> None:
        self.max_entries = max(1, max_entries)
        self._data: OrderedDict[Any, tuple[float, Any]] = OrderedDict()

    def get(self, key: Any, now: float) -> tuple[bool, Any]:
        entry = self._data.get(key)
        if entry is None:
            return False, None
        expires_at, value = entry
        if now >= expires_at:
            self._data.pop(key, None)
            return False, None
        self._data.move_to_end(key)
        return True, value

    def set(self, key: Any, value: Any, expires_at: float) -> None:
        if key in self._data:
            self._data.move_to_end(key)
        elif len(self._data) >= self.max_entries:
            self._data.popitem(last=False)
        self._data[key] = (expires_at, value)

    def delete(self, key: Any) -> None:
        self._data.pop(key, None)

    def clear(self) -> None:
        self._data.clear()


async def publish_cache_invalidation(
    redis: Redis, prefix: str, payload: dict[str, Any]
) -> None:
    """Publish a single metadata cache invalidation event to Redis Pub/Sub."""
    channel = f"{prefix}:cache:invalidate"
    try:
        await redis.publish(channel, json.dumps(payload, separators=(",", ":")))
    except Exception as exc:
        log_event(
            logger,
            logging.WARNING,
            "metadata_cache_publish_failed",
            channel=channel,
            scope=payload.get("scope"),
            error=type(exc).__name__,
        )


class MetadataCache:
    """Process-local short-TTL metadata cache with Redis Pub/Sub active invalidation."""

    def __init__(
        self,
        redis: Redis | None = None,
        *,
        prefix: str = "cs",
        ttl_seconds: int = 15,
        max_entries: int = 10000,
    ) -> None:
        self.redis = redis
        self.prefix = prefix
        self.ttl_seconds = max(0, ttl_seconds)
        self.max_entries = max(1, max_entries)
        self.channel = f"{prefix}:cache:invalidate"

        self._stores: dict[str, _TTLStore] = {
            "credentials": _TTLStore(self.max_entries),
            "event_types": _TTLStore(self.max_entries),
            "processing_queues": _TTLStore(16),
            "subscription_queues": _TTLStore(self.max_entries),
            "subscriptions": _TTLStore(self.max_entries),
            "queue_bindings": _TTLStore(self.max_entries),
        }
        self._service_credentials: dict[str, set[str]] = {}
        self._inflight: dict[tuple[str, Any], asyncio.Future[Any]] = {}
        self._key_versions: dict[tuple[str, Any], int] = {}
        self._global_version: int = 0
        self._service_inval_version: int = 0

        self._stop_event = asyncio.Event()
        self._pubsub: PubSub | None = None
        self._listener_task: asyncio.Task[None] | None = None

    @property
    def enabled(self) -> bool:
        return self.ttl_seconds > 0

    def _version_for(self, partition: str, key: Any) -> tuple[int, int, int]:
        return (
            self._global_version,
            self._key_versions.get((partition, key), 0),
            self._service_inval_version if partition == "credentials" else 0,
        )

    def _bump_key(self, partition: str, key: Any) -> None:
        k = (partition, key)
        self._key_versions[k] = self._key_versions.get(k, 0) + 1
        self._stores[partition].delete(key)

    async def get_or_load(
        self,
        partition: str,
        key: Any,
        loader: Callable[[], Awaitable[Any]],
    ) -> Any:
        if not self.enabled:
            return await loader()

        store = self._stores[partition]
        now = time.monotonic()
        hit, cached = store.get(key, now)
        if hit:
            return None if cached is _MISSING else cached

        inflight_key = (partition, key)
        existing_fut = self._inflight.get(inflight_key)
        if existing_fut is not None:
            result = await asyncio.shield(existing_fut)
            return None if result is _MISSING else result

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._inflight[inflight_key] = fut
        start_version = self._version_for(partition, key)
        try:
            loaded = await loader()
            stored_val = _MISSING if loaded is None else loaded
            if self._version_for(partition, key) == start_version:
                store.set(key, stored_val, time.monotonic() + self.ttl_seconds)
                if partition == "credentials" and loaded is not None:
                    _, _, identity = loaded
                    if identity is not None:
                        self._service_credentials.setdefault(identity.service_name, set()).add(
                            str(key)
                        )
            if not fut.done():
                fut.set_result(stored_val)
            return loaded
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
            raise
        finally:
            if self._inflight.get(inflight_key) is fut:
                self._inflight.pop(inflight_key, None)

    async def get_credential(
        self, credential_id: str, loader: Callable[[], Awaitable[Any]]
    ) -> Any:
        return await self.get_or_load("credentials", credential_id, loader)

    async def get_event_type(
        self, business_id: str, event_type: str, loader: Callable[[], Awaitable[Any]]
    ) -> Any:
        return await self.get_or_load("event_types", (business_id, event_type), loader)

    async def get_processing_queues(
        self, loader: Callable[[], Awaitable[frozenset[str]]]
    ) -> frozenset[str]:
        res = await self.get_or_load("processing_queues", "all", loader)
        return res if res is not None else frozenset()

    async def get_subscription_queue(
        self, queue: str, loader: Callable[[], Awaitable[tuple[str, str] | None]]
    ) -> tuple[str, str] | None:
        return await self.get_or_load("subscription_queues", queue, loader)

    async def get_subscriptions(
        self, business_id: str, event_type: str, loader: Callable[[], Awaitable[Any]]
    ) -> Any:
        return await self.get_or_load("subscriptions", (business_id, event_type), loader)

    async def get_queue_binding(
        self, queue: str, loader: Callable[[], Awaitable[tuple[str, str] | None]]
    ) -> tuple[str, str] | None:
        return await self.get_or_load("queue_bindings", queue, loader)

    def invalidate_credential(self, credential_id: str) -> None:
        self._bump_key("credentials", credential_id)

    def invalidate_service(self, service_name: str) -> None:
        self._service_inval_version += 1
        cids = self._service_credentials.pop(service_name, set())
        for cid in cids:
            self._bump_key("credentials", cid)

    def invalidate_event_type(self, business_id: str, event_type: str) -> None:
        self._bump_key("event_types", (business_id, event_type))
        self._bump_key("processing_queues", "all")

    def invalidate_subscription(self, business_id: str, event_type: str) -> None:
        self._bump_key("subscriptions", (business_id, event_type))

    def invalidate_subscription_queue(self, queue: str) -> None:
        self._bump_key("subscription_queues", queue)

    def invalidate_queue_binding(self, queue: str) -> None:
        self._bump_key("queue_bindings", queue)

    def clear(self) -> None:
        self._global_version += 1
        self._service_inval_version += 1
        self._service_credentials.clear()
        self._key_versions.clear()
        for store in self._stores.values():
            store.clear()

    def apply_invalidation(self, payload: dict[str, Any]) -> None:
        scope = payload.get("scope")
        if scope == "credential" and payload.get("credential_id"):
            self.invalidate_credential(str(payload["credential_id"]))
        elif scope == "service" and payload.get("service_name"):
            self.invalidate_service(str(payload["service_name"]))
        elif scope == "event_type":
            self.invalidate_event_type(
                str(payload.get("business_id", "")),
                str(payload.get("event_type", "")),
            )
        elif scope == "subscription":
            self.invalidate_subscription(
                str(payload.get("business_id", "")),
                str(payload.get("event_type", "")),
            )
        elif scope == "subscription_queue" and payload.get("queue"):
            self.invalidate_subscription_queue(str(payload["queue"]))
        elif scope == "queue_binding" and payload.get("queue"):
            self.invalidate_queue_binding(str(payload["queue"]))
        elif scope == "all":
            self.clear()

    async def publish_invalidation(self, **payload: Any) -> None:
        self.apply_invalidation(payload)
        if self.redis is not None:
            await publish_cache_invalidation(self.redis, self.prefix, payload)

    async def start(self) -> None:
        if self.redis is None or not self.enabled:
            return
        if self._listener_task is not None and not self._listener_task.done():
            return
        self._stop_event.clear()
        self._pubsub = self.redis.pubsub()
        await self._pubsub.subscribe(self.channel)
        self._listener_task = asyncio.create_task(
            self._listen_loop(), name="metadata-cache-invalidation"
        )

    async def stop(self) -> None:
        self._stop_event.set()
        if self._listener_task is not None:
            self._listener_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._listener_task
            self._listener_task = None
        if self._pubsub is not None:
            with suppress(Exception):
                await self._pubsub.unsubscribe(self.channel)
            with suppress(Exception):
                await self._pubsub.aclose()
            self._pubsub = None

    async def _listen_loop(self) -> None:
        assert self.redis is not None
        backoff = 0.2
        while not self._stop_event.is_set():
            try:
                if self._pubsub is None:
                    self._pubsub = self.redis.pubsub()
                    await self._pubsub.subscribe(self.channel)
                    self.clear()
                    backoff = 0.2
                msg = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
                if msg is not None and msg.get("type") == "message":
                    raw = msg.get("data")
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8")
                    if isinstance(raw, str):
                        try:
                            payload = json.loads(raw)
                            if isinstance(payload, dict):
                                self.apply_invalidation(payload)
                        except json.JSONDecodeError:
                            pass
                elif msg is None:
                    await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_event(
                    logger,
                    logging.WARNING,
                    "metadata_cache_pubsub_error",
                    channel=self.channel,
                    error=type(exc).__name__,
                )
                if self._pubsub is not None:
                    with suppress(Exception):
                        await self._pubsub.aclose()
                    self._pubsub = None
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=backoff)
                except TimeoutError:
                    pass
                backoff = min(backoff * 2, 5.0)
