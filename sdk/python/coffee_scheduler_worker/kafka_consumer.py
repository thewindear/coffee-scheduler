import asyncio
import importlib.util
import json
import logging
import signal
import ssl
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any, Literal

from .client import (
    EventEmitResult,
    KafkaConfigResponse,
    KafkaConnectionConfig,
    KafkaReceiptItem,
    KafkaSubscriptionItem,
    SchedulerClient,
)

logger = logging.getLogger(__name__)

KafkaHandler = Callable[["EventContext"], Awaitable[dict[str, Any] | None]]
ConsumerFactory = Callable[[KafkaConnectionConfig, str, str], Any]
ConcurrencyMode = Literal["per_partition", "multi_consumer", "serial"]
_VALID_CONCURRENCY_MODES = frozenset({"per_partition", "multi_consumer", "serial"})


def _build_offset_metadata(next_offset: int) -> Any:
    try:
        from aiokafka.structs import OffsetAndMetadata  # type: ignore[import-not-found]
    except ImportError:
        return next_offset
    return OffsetAndMetadata(next_offset, "")


async def _commit_message(consumer: Any, tp: Any | None, msg: Any) -> None:
    if tp is not None:
        offset = getattr(msg, "offset", None)
        if offset is not None:
            await consumer.commit({tp: _build_offset_metadata(int(offset) + 1)})
            return
    await consumer.commit()


def _ensure_aiokafka_installed() -> Any:
    if importlib.util.find_spec("aiokafka") is None:
        raise ImportError(
            "aiokafka is required for KafkaEventConsumer; install with: "
            "pip install 'coffee-scheduler-worker[kafka]'"
        )
    import aiokafka  # type: ignore[import-not-found]

    return aiokafka


def _default_consumer_factory(
    connection: KafkaConnectionConfig,
    topic: str,
    group_id: str,
) -> Any:
    aiokafka = _ensure_aiokafka_installed()
    kwargs: dict[str, Any] = {
        "bootstrap_servers": connection.bootstrap_servers,
        "group_id": group_id,
        "enable_auto_commit": False,
        "security_protocol": connection.security_protocol,
    }
    if connection.sasl_mechanism:
        kwargs["sasl_mechanism"] = connection.sasl_mechanism
    if connection.sasl_username is not None:
        kwargs["sasl_plain_username"] = connection.sasl_username
    if connection.sasl_password is not None:
        kwargs["sasl_plain_password"] = connection.sasl_password
    if connection.ssl_ca_pem:
        kwargs["ssl_context"] = ssl.create_default_context(cadata=connection.ssl_ca_pem)
    elif connection.security_protocol.upper() in {"SSL", "SASL_SSL"}:
        kwargs["ssl_context"] = ssl.create_default_context()
    return aiokafka.AIOKafkaConsumer(topic, **kwargs)


def parse_kafka_headers(raw_headers: Any) -> dict[str, str]:
    """Normalize Kafka message headers (sequence of pairs or mapping) into str->str."""
    if not raw_headers:
        return {}
    items = raw_headers.items() if isinstance(raw_headers, Mapping) else raw_headers
    parsed: dict[str, str] = {}
    for key, val in items:
        k_str = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
        if val is None:
            v_str = ""
        elif isinstance(val, bytes):
            v_str = val.decode("utf-8", errors="replace")
        else:
            v_str = str(val)
        parsed[k_str] = v_str
    return parsed


def should_process_message(
    headers: Mapping[str, str], *, service_name: str, step: str
) -> bool:
    """Return True if this subscription (service_name, step) should handle the message."""
    kind = headers.get("x-cs-dispatch-kind", "normal")
    if kind in ("rerun", "shared"):
        return (
            headers.get("x-cs-target-service") == service_name
            and headers.get("x-cs-target-step") == step
        )
    return True


@dataclass(slots=True)
class EventContext:
    """Context passed to Kafka event handlers with native DAG event emission."""

    event_id: str
    trace_id: str
    business_id: str
    event_type: str
    step: str
    depth: int = 0
    emitted_at_ms: int = 0
    summary: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)
    parent_event_id: str | None = None
    source_task_id: str | None = None
    business_request_id: str | None = None
    dispatch_id: str | None = None
    dispatch_kind: str = "normal"
    _client: SchedulerClient | None = field(default=None, repr=False)

    @classmethod
    def from_message(
        cls,
        raw_value: bytes | str | Mapping[str, Any],
        *,
        step: str,
        headers: Mapping[str, str],
        client: SchedulerClient | None = None,
    ) -> "EventContext":
        if isinstance(raw_value, bytes):
            payload = json.loads(raw_value.decode("utf-8"))
        elif isinstance(raw_value, str):
            payload = json.loads(raw_value)
        elif isinstance(raw_value, Mapping):
            payload = dict(raw_value)
        else:
            raise TypeError(f"Unsupported Kafka message value type: {type(raw_value).__name__}")

        return cls(
            event_id=str(payload["event_id"]),
            trace_id=str(payload["trace_id"]),
            business_id=str(payload["business_id"]),
            event_type=str(payload["event_type"]),
            step=step,
            depth=int(payload.get("depth", 0)),
            emitted_at_ms=int(payload.get("emitted_at_ms", 0)),
            summary=dict(payload.get("summary") or {}),
            artifacts=list(payload.get("artifacts") or []),
            extra=dict(payload.get("extra") or {}),
            parent_event_id=payload.get("parent_event_id"),
            source_task_id=payload.get("source_task_id"),
            business_request_id=payload.get("business_request_id"),
            dispatch_id=headers.get("x-cs-dispatch-id"),
            dispatch_kind=headers.get("x-cs-dispatch-kind", "normal"),
            _client=client,
        )

    async def emit_event(
        self,
        event_type: str,
        *,
        summary: dict[str, Any] | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        extra: dict[str, Any] | None = None,
        business_id: str | None = None,
        business_request_id: str | None = None,
        idempotency_key: str | None = None,
        producer_id: str | None = None,
        recipient_services: list[str] | None = None,
    ) -> EventEmitResult:
        """Emit a downstream event inheriting trace_id, parent_event_id, and depth + 1."""
        if self._client is None:
            raise RuntimeError("EventContext is not bound to a SchedulerClient")
        return await self._client.emit_event(
            event_type,
            summary=summary,
            artifacts=artifacts,
            extra=extra,
            business_id=business_id or self.business_id,
            business_request_id=business_request_id,
            idempotency_key=idempotency_key,
            producer_id=producer_id,
            recipient_services=recipient_services,
            trace_id=self.trace_id,
            parent_event_id=self.event_id,
            depth=self.depth + 1,
        )


class ReceiptBatcher:
    """Async micro-batch buffer for reporting Kafka consumption receipts to the scheduler."""

    def __init__(
        self,
        client: SchedulerClient,
        *,
        batch_size: int = 50,
        flush_interval: float = 1.0,
        max_queue_size: int = 5000,
        max_retries: int = 3,
        retry_base_delay: float = 0.2,
    ) -> None:
        self._client = client
        self.batch_size = max(1, batch_size)
        self.flush_interval = max(0.05, flush_interval)
        self.max_queue_size = max(1, max_queue_size)
        self.max_retries = max(0, max_retries)
        self.retry_base_delay = max(0.01, retry_base_delay)

        self._queue: deque[KafkaReceiptItem] = deque()
        self._wake = asyncio.Event()
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def pending_count(self) -> int:
        return len(self._queue)

    def enqueue(self, item: KafkaReceiptItem) -> None:
        if len(self._queue) >= self.max_queue_size:
            self._queue.popleft()
            logger.warning("ReceiptBatcher queue full (%d); dropped oldest receipt", self.max_queue_size)
        self._queue.append(item)
        if len(self._queue) >= self.batch_size:
            self._wake.set()

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="sdk-kafka-receipt-batcher")

    async def flush_once(self) -> int:
        if not self._queue:
            return 0
        total_sent = 0
        while self._queue:
            batch: list[KafkaReceiptItem] = []
            for _ in range(min(self.batch_size, len(self._queue))):
                batch.append(self._queue.popleft())
            sent = await self._send_with_retry(batch)
            if not sent:
                # Requeue failed batch at front so a later flush can retry
                for item in reversed(batch):
                    if len(self._queue) < self.max_queue_size:
                        self._queue.appendleft(item)
                break
            total_sent += len(batch)
        return total_sent

    async def _send_with_retry(self, batch: Sequence[KafkaReceiptItem]) -> bool:
        for attempt in range(self.max_retries + 1):
            try:
                await self._client.report_kafka_receipts_batch(batch)
                return True
            except Exception as exc:
                if attempt >= self.max_retries:
                    logger.warning(
                        "Failed to flush %d Kafka receipts after %d attempts: %s",
                        len(batch),
                        attempt + 1,
                        exc,
                    )
                    return False
                await asyncio.sleep(self.retry_base_delay * (2**attempt))
        return False

    async def _loop(self) -> None:
        while not self._stop.is_set():
            if len(self._queue) < self.batch_size:
                self._wake.clear()
                if len(self._queue) < self.batch_size and not self._stop.is_set():
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self._wake.wait(), timeout=self.flush_interval)
            await self.flush_once()

    async def flush_and_close(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._task is not None:
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self.flush_once()


class KafkaEventConsumer:
    """Zero-local-Kafka-config consumer runtime driven by Coffee Scheduler config API."""

    def __init__(
        self,
        *,
        client: SchedulerClient | None = None,
        base_url: str | None = None,
        token: str | None = None,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
        config_poll_interval: float = 15.0,
        receipt_batch_size: int = 50,
        receipt_flush_interval: float = 1.0,
        consumer_factory: ConsumerFactory | None = None,
        concurrency_mode: ConcurrencyMode = "per_partition",
        consumer_instances: int = 1,
    ) -> None:
        if concurrency_mode not in _VALID_CONCURRENCY_MODES:
            raise ValueError(
                f"Unsupported concurrency_mode: {concurrency_mode!r}; "
                "expected one of 'per_partition', 'multi_consumer', 'serial'"
            )
        if not isinstance(consumer_instances, int) or isinstance(consumer_instances, bool) or consumer_instances < 1:
            raise ValueError("consumer_instances must be an integer >= 1")
        if consumer_instances > 1 and concurrency_mode != "multi_consumer":
            raise ValueError(
                "consumer_instances > 1 is only allowed when concurrency_mode='multi_consumer'"
            )

        if client is None:
            if not base_url or not token:
                raise ValueError("Provide either 'client' or both 'base_url' and 'token'")
            self._client = SchedulerClient(base_url, token)
            self._owns_client = True
        else:
            self._client = client
            self._owns_client = False

        if consumer_factory is None:
            _ensure_aiokafka_installed()
            self._consumer_factory: ConsumerFactory = _default_consumer_factory
        else:
            self._consumer_factory = consumer_factory

        self.max_retries = max(0, max_retries)
        self.retry_base_delay = max(0.0, retry_base_delay)
        self.config_poll_interval = max(0.1, config_poll_interval)
        self.concurrency_mode: ConcurrencyMode = concurrency_mode
        self.consumer_instances: int = consumer_instances

        self._handlers: dict[tuple[str, str | None], KafkaHandler] = {}
        self._batcher = ReceiptBatcher(
            self._client,
            batch_size=receipt_batch_size,
            flush_interval=receipt_flush_interval,
        )

        self._stop = asyncio.Event()
        self._config_version: str | None = None
        self._service_name: str = ""
        self._connection: KafkaConnectionConfig | None = None
        # key: (group_id, topic, step) -> [(consumer_instance, asyncio.Task, KafkaSubscriptionItem), ...]
        self._active: dict[
            tuple[str, str, str],
            list[tuple[Any, asyncio.Task[None], KafkaSubscriptionItem]],
        ] = {}
        self._poll_task: asyncio.Task[None] | None = None
        self._inflight: set[asyncio.Task[None]] = set()

    def on(
        self, event_type: str, *, step: str | None = None
    ) -> Callable[[KafkaHandler], KafkaHandler]:
        """Register an async handler for (event_type, step) or fallback (event_type, None)."""

        def decorator(fn: KafkaHandler) -> KafkaHandler:
            self._handlers[(event_type, step)] = fn
            return fn

        return decorator

    def _resolve_handler(self, event_type: str, step: str) -> KafkaHandler | None:
        return self._handlers.get((event_type, step)) or self._handlers.get((event_type, None))

    async def sync_config_once(self) -> bool:
        """Poll /api/v1/sdk/kafka-config and reconcile running consumers if changed."""
        cfg = await self._client.get_kafka_config(version=self._config_version)
        if cfg is None:
            return False
        await self._apply_config(cfg)
        return True

    async def _apply_config(self, cfg: KafkaConfigResponse) -> None:
        self._service_name = cfg.service_name
        self._config_version = cfg.config_version

        if not cfg.kafka_configured or cfg.connection is None:
            await self._stop_all_consumers()
            self._connection = None
            return

        connection_changed = self._connection != cfg.connection
        self._connection = cfg.connection

        desired: dict[tuple[str, str, str], KafkaSubscriptionItem] = {
            (sub.group_id, sub.topic, sub.step): sub for sub in cfg.subscriptions
        }

        if connection_changed:
            await self._stop_all_consumers()
        else:
            removed_keys = [k for k in self._active if k not in desired]
            for key in removed_keys:
                await self._stop_consumer(key)

        for key, sub in desired.items():
            if key not in self._active:
                await self._start_consumer(key, cfg.connection, sub)

    async def _start_consumer(
        self,
        key: tuple[str, str, str],
        connection: KafkaConnectionConfig,
        sub: KafkaSubscriptionItem,
    ) -> None:
        count = self.consumer_instances if self.concurrency_mode == "multi_consumer" else 1
        entries: list[tuple[Any, asyncio.Task[None], KafkaSubscriptionItem]] = []
        try:
            for idx in range(count):
                consumer = self._consumer_factory(connection, sub.topic, sub.group_id)
                await consumer.start()
                coro = (
                    self._consume_loop_per_partition(consumer, sub)
                    if self.concurrency_mode == "per_partition"
                    else self._consume_loop(consumer, sub)
                )
                task_name = (
                    f"sdk-kafka-consumer-{sub.group_id}-{idx}"
                    if count > 1
                    else f"sdk-kafka-consumer-{sub.group_id}"
                )
                task = asyncio.create_task(coro, name=task_name)
                entries.append((consumer, task, sub))
        except Exception:
            for consumer, task, _ in entries:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
                await consumer.stop()
            raise
        self._active[key] = entries

    async def _stop_consumer(self, key: tuple[str, str, str]) -> None:
        entries = self._active.pop(key, None)
        if not entries:
            return
        for _, task, _ in entries:
            task.cancel()
        for _, task, _ in entries:
            with suppress(asyncio.CancelledError):
                await task
        for consumer, _, _ in entries:
            await consumer.stop()

    async def _stop_all_consumers(self) -> None:
        for key in list(self._active):
            await self._stop_consumer(key)

    async def _consume_loop(self, consumer: Any, sub: KafkaSubscriptionItem) -> None:
        while not self._stop.is_set():
            try:
                msg = await consumer.getone()
            except asyncio.CancelledError:
                raise
            except StopAsyncIteration:
                break
            if self._stop.is_set():
                break
            await self.process_message(consumer, sub, msg)

    async def _process_partition_records(
        self,
        consumer: Any,
        sub: KafkaSubscriptionItem,
        tp: Any,
        records: Sequence[Any],
    ) -> None:
        for msg in records:
            if self._stop.is_set():
                break
            await self.process_message(consumer, sub, msg, tp=tp)

    async def _consume_loop_per_partition(self, consumer: Any, sub: KafkaSubscriptionItem) -> None:
        if not hasattr(consumer, "getmany"):
            await self._consume_loop(consumer, sub)
            return
        while not self._stop.is_set():
            try:
                batch = await consumer.getmany(timeout_ms=500)
            except asyncio.CancelledError:
                raise
            except StopAsyncIteration:
                break
            if self._stop.is_set():
                break
            if not batch:
                continue
            tasks = [
                self._process_partition_records(consumer, sub, tp, records)
                for tp, records in batch.items()
                if records
            ]
            if tasks:
                await asyncio.gather(*tasks)

    async def process_message(
        self,
        consumer: Any,
        sub: KafkaSubscriptionItem,
        msg: Any,
        *,
        tp: Any | None = None,
    ) -> None:
        """Process a single Kafka message with Header filtering, retries, commit, and receipt."""
        headers = parse_kafka_headers(getattr(msg, "headers", None))
        if not should_process_message(headers, service_name=self._service_name, step=sub.step):
            await _commit_message(consumer, tp, msg)
            return

        ctx = EventContext.from_message(
            msg.value,
            step=sub.step,
            headers=headers,
            client=self._client,
        )
        handler = self._resolve_handler(ctx.event_type, sub.step)
        if handler is None:
            logger.warning(
                "No handler registered for event_type=%s step=%s; committing offset",
                ctx.event_type,
                sub.step,
            )
            await _commit_message(consumer, tp, msg)
            return

        start = time.monotonic()
        last_exc: Exception | None = None
        result: dict[str, Any] | None = None
        for attempt in range(self.max_retries + 1):
            try:
                result = await handler(ctx)
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries and self.retry_base_delay > 0:
                    await asyncio.sleep(self.retry_base_delay * (2**attempt))

        duration_ms = int((time.monotonic() - start) * 1000)
        consumed_at_ms = int(time.time() * 1000)
        await _commit_message(consumer, tp, msg)

        if last_exc is None:
            self._batcher.enqueue(
                KafkaReceiptItem(
                    event_id=ctx.event_id,
                    step=sub.step,
                    dispatch_id=ctx.dispatch_id,
                    status="CONSUMED",
                    consumed_at_ms=consumed_at_ms,
                    duration_ms=duration_ms,
                    receipt=result if isinstance(result, dict) else None,
                )
            )
        else:
            self._batcher.enqueue(
                KafkaReceiptItem(
                    event_id=ctx.event_id,
                    step=sub.step,
                    dispatch_id=ctx.dispatch_id,
                    status="FAILED",
                    consumed_at_ms=consumed_at_ms,
                    duration_ms=duration_ms,
                    error_message=str(last_exc)[:512] or type(last_exc).__name__,
                )
            )

    async def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.config_poll_interval)
                break
            except TimeoutError:
                pass
            try:
                await self.sync_config_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Kafka config poll failed: %s", exc)

    async def start(self) -> None:
        self._stop.clear()
        self._batcher.start()
        await self.sync_config_once()
        self._poll_task = asyncio.create_task(self._poll_loop(), name="sdk-kafka-config-poll")

    async def stop(self) -> None:
        self._stop.set()
        if self._poll_task is not None:
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None
        await self._stop_all_consumers()
        if self._inflight:
            await asyncio.gather(*self._inflight, return_exceptions=True)
        await self._batcher.flush_and_close()
        if self._owns_client:
            await self._client.aclose()

    async def run(self, *, install_signal_handlers: bool = True) -> None:
        """Start the consumer and run until stopped by stop() or SIGINT/SIGTERM."""
        loop = asyncio.get_running_loop()
        installed: list[signal.Signals] = []
        if install_signal_handlers:
            for sig in (signal.SIGINT, signal.SIGTERM):
                with suppress(NotImplementedError):
                    loop.add_signal_handler(sig, self._stop.set)
                    installed.append(sig)
        await self.start()
        try:
            await self._stop.wait()
        finally:
            for sig in installed:
                with suppress(NotImplementedError):
                    loop.remove_signal_handler(sig)
            await self.stop()

    async def __aenter__(self) -> "KafkaEventConsumer":
        await self.start()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.stop()
