import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields
from typing import Any
from urllib.parse import quote

import httpx

_TRANSIENT = {408, 429, 500, 502, 503, 504}


def _from_mapping(cls, entry: Mapping[str, Any]):
    """Build a dataclass from an API object, ignoring fields this SDK does not know."""
    return cls(**{f.name: entry[f.name] for f in fields(cls) if f.name in entry})


def _compact(body: dict[str, Any]) -> dict[str, Any]:
    """Drop unset optional fields so the server applies its own defaults."""
    return {key: value for key, value in body.items() if value is not None}


@dataclass(frozen=True, slots=True)
class Task:
    """A leased task. Event-dispatched tasks carry their upstream lineage."""

    task_id: str
    queue: str
    lease_generation: int
    lease_expire_at_ms: int
    payload: dict[str, Any]
    priority: int = 5
    retry_count: int = 0
    max_retries: int = 3
    scheduled_at_ms: int = 0
    trace_id: str | None = None
    trigger_event_id: str | None = None
    depth: int = 0
    step: str | None = None
    recipient_service: str | None = None
    artifacts: list[dict[str, Any]] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class EmitEvent:
    """An event emitted atomically with a task ACK.

    Return it from a Worker handler (or pass it to ``ack_task``) to publish a downstream
    event. The scheduler inherits ``trace_id`` and depth from the acknowledged task.
    """

    event_type: str
    summary: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)
    business_id: str | None = None
    business_request_id: str | None = None

    @classmethod
    def from_value(cls, value: "EmitEvent | Mapping[str, Any]") -> "EmitEvent":
        if isinstance(value, EmitEvent):
            return value
        if isinstance(value, Mapping):
            unknown = set(value) - {f.name for f in fields(cls)}
            if unknown:
                raise ValueError(f"Unknown emit_event fields: {sorted(unknown)}")
            return cls(**value)
        raise TypeError("emit_event must be an EmitEvent or a mapping")

    def to_payload(self) -> dict[str, Any]:
        return _compact(
            {
                "event_type": self.event_type,
                "business_id": self.business_id,
                "business_request_id": self.business_request_id,
                "summary": dict(self.summary),
                "artifacts": list(self.artifacts),
                "extra": dict(self.extra),
            }
        )


@dataclass(frozen=True, slots=True)
class TaskResult:
    """Structured task output returned by a Worker handler without hardcoding event_type."""

    summary: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)
    business_request_id: str | None = None
    suppress_default_event: bool = False


@dataclass(frozen=True, slots=True)
class EventEmitItem:
    """One autonomously emitted event, for ``emit_event`` / ``emit_events_batch``."""

    event_type: str
    summary: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)
    business_id: str | None = None
    business_request_id: str | None = None
    idempotency_key: str | None = None
    producer_id: str | None = None
    trace_id: str | None = None
    parent_event_id: str | None = None
    depth: int | None = None

    @classmethod
    def from_value(cls, value: "EventEmitItem | Mapping[str, Any]") -> "EventEmitItem":
        if isinstance(value, EventEmitItem):
            return value
        if isinstance(value, Mapping):
            unknown = set(value) - {f.name for f in fields(cls)}
            if unknown:
                raise ValueError(f"Unknown event fields: {sorted(unknown)}")
            return cls(**value)
        raise TypeError("events must be EventEmitItem instances or mappings")

    def to_payload(self) -> dict[str, Any]:
        return _compact(
            {
                "event_type": self.event_type,
                "business_id": self.business_id,
                "business_request_id": self.business_request_id,
                "producer_id": self.producer_id,
                "idempotency_key": self.idempotency_key,
                "summary": dict(self.summary),
                "artifacts": list(self.artifacts),
                "extra": dict(self.extra),
                "trace_id": self.trace_id,
                "parent_event_id": self.parent_event_id,
                "depth": self.depth,
            }
        )


@dataclass(frozen=True, slots=True)
class EventEmitResult:
    event_id: str
    event_type: str
    business_id: str
    trace_id: str
    depth: int = 0
    dispatch_count: int = 0
    deduplicated: bool = False


@dataclass(frozen=True, slots=True)
class KafkaConnectionConfig:
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    ssl_ca_pem: str | None = None


@dataclass(frozen=True, slots=True)
class KafkaSubscriptionItem:
    business_id: str
    event_type: str
    topic: str
    group_id: str
    step: str


@dataclass(frozen=True, slots=True)
class KafkaConfigResponse:
    service_name: str
    config_version: str
    kafka_configured: bool
    connection: KafkaConnectionConfig | None = None
    subscriptions: list[KafkaSubscriptionItem] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class QueueSubscriptionItem:
    business_id: str
    event_type: str
    step: str
    queue: str
    enabled: bool = True


@dataclass(frozen=True, slots=True)
class QueueSubscriptionsResponse:
    service_name: str
    config_version: str
    business_id: str | None = None
    subscriptions: list[QueueSubscriptionItem] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class EnsureQueueSubscriptionResult:
    business_id: str
    event_type: str
    recipient_service: str
    step: str
    queue: str
    enabled: bool = True
    created: bool = False


@dataclass(frozen=True, slots=True)
class KafkaReceiptItem:
    event_id: str
    step: str
    status: str
    dispatch_id: str | None = None
    consumed_at_ms: int | None = None
    duration_ms: int | None = None
    error_message: str | None = None
    receipt: dict[str, Any] | None = None

    @classmethod
    def from_value(cls, value: "KafkaReceiptItem | Mapping[str, Any]") -> "KafkaReceiptItem":
        if isinstance(value, KafkaReceiptItem):
            return value
        if isinstance(value, Mapping):
            unknown = set(value) - {f.name for f in fields(cls)}
            if unknown:
                raise ValueError(f"Unknown kafka receipt fields: {sorted(unknown)}")
            return cls(**value)
        raise TypeError("receipts must be KafkaReceiptItem instances or mappings")

    def to_payload(self) -> dict[str, Any]:
        return _compact(
            {
                "event_id": self.event_id,
                "step": self.step,
                "status": self.status,
                "dispatch_id": self.dispatch_id,
                "consumed_at_ms": self.consumed_at_ms,
                "duration_ms": self.duration_ms,
                "error_message": self.error_message,
                "receipt": self.receipt,
            }
        )


@dataclass(frozen=True, slots=True)
class KafkaReceiptBatchResult:
    updated_count: int
    deduplicated_count: int


@dataclass(frozen=True, slots=True)
class TaskSubmitItem:
    """One task for ``submit_tasks_batch``."""

    queue: str
    payload: dict[str, Any] = field(default_factory=dict)
    priority: int | None = None
    delay_seconds: int | None = None
    run_at_ms: int | None = None
    max_retries: int | None = None
    lease_seconds: int | None = None
    idempotency_key: str | None = None
    business_id: str | None = None
    trace_id: str | None = None

    @classmethod
    def from_value(cls, value: "TaskSubmitItem | Mapping[str, Any]") -> "TaskSubmitItem":
        if isinstance(value, TaskSubmitItem):
            return value
        if isinstance(value, Mapping):
            unknown = set(value) - {f.name for f in fields(cls)}
            if unknown:
                raise ValueError(f"Unknown task fields: {sorted(unknown)}")
            return cls(**value)
        raise TypeError("tasks must be TaskSubmitItem instances or mappings")

    def to_payload(self) -> dict[str, Any]:
        return _compact({f.name: getattr(self, f.name) for f in fields(self)})


@dataclass(frozen=True, slots=True)
class TaskSubmitResult:
    task_id: str
    queue: str
    status: str
    deduplicated: bool = False
    business_id: str | None = None
    trace_id: str | None = None


@dataclass(frozen=True, slots=True)
class TaskAckResult:
    """ACK outcome. ``event_id`` is set when the ACK emitted an event."""

    task_id: str
    status: str
    lease_generation: int | None = None
    replayed: bool = False
    event_id: str | None = None
    trace_id: str | None = None
    dispatch_count: int = 0


@dataclass(frozen=True, slots=True)
class TaskNackResult:
    task_id: str
    outcome: str
    retry_count: int
    next_run_at_ms: int | None = None


def transient(error: httpx.HTTPError) -> bool:
    return isinstance(error, httpx.TransportError) or (
        isinstance(error, httpx.HTTPStatusError) and error.response.status_code in _TRANSIENT
    )


def lease_lost(error: httpx.HTTPError) -> bool:
    return isinstance(error, httpx.HTTPStatusError) and error.response.status_code in (
        403,
        404,
        409,
    )


class SchedulerClient:
    """Client for the public JSON API. Use HTTPS for remote scheduler connections."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout: float = 10,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._http = httpx.AsyncClient(
            base_url=f"{base_url.rstrip('/')}/api/v1/",
            headers={"Authorization": f"Bearer {token}"},
            timeout=timeout,
            transport=transport,
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _request(self, method: str, path: str, body: Any = None) -> Any:
        response = await self._http.request(method, path, json=body)
        return response.raise_for_status().json()

    # ------------------------------------------------------------------ tasks

    async def submit_task(
        self,
        queue: str,
        payload: dict[str, Any] | None = None,
        *,
        priority: int | None = None,
        delay_seconds: int | None = None,
        run_at_ms: int | None = None,
        max_retries: int | None = None,
        lease_seconds: int | None = None,
        idempotency_key: str | None = None,
        business_id: str | None = None,
        trace_id: str | None = None,
    ) -> TaskSubmitResult:
        """Submit one task directly to ``queue`` (``POST /tasks``)."""
        item = TaskSubmitItem(
            queue=queue,
            payload=payload or {},
            priority=priority,
            delay_seconds=delay_seconds,
            run_at_ms=run_at_ms,
            max_retries=max_retries,
            lease_seconds=lease_seconds,
            idempotency_key=idempotency_key,
            business_id=business_id,
            trace_id=trace_id,
        )
        return _from_mapping(
            TaskSubmitResult, await self._request("POST", "tasks", item.to_payload())
        )

    async def submit_tasks_batch(
        self, tasks: Sequence[TaskSubmitItem | Mapping[str, Any]]
    ) -> list[TaskSubmitResult]:
        """Submit up to 500 queue tasks in one request (``POST /tasks/batch``)."""
        body = {"tasks": [TaskSubmitItem.from_value(task).to_payload() for task in tasks]}
        response = await self._request("POST", "tasks/batch", body)
        return [_from_mapping(TaskSubmitResult, entry) for entry in response]

    async def get_task(self, task_id: str) -> dict[str, Any]:
        return await self._request("GET", f"tasks/{quote(task_id, safe='')}")

    async def pull(self, queue: str, worker_id: str, *, batch_size: int = 1) -> list[Task]:
        response = await self._request(
            "POST",
            "tasks/pull",
            {"queue": queue, "worker_id": worker_id, "batch_size": batch_size},
        )
        return [_from_mapping(Task, entry) for entry in response["tasks"]]

    async def _task_action(
        self,
        action: str,
        task_id: str,
        *,
        queue: str,
        worker_id: str,
        lease_generation: int,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"tasks/{quote(task_id, safe='')}/{action}",
            {
                **body,
                "queue": queue,
                "worker_id": worker_id,
                "lease_generation": lease_generation,
            },
        )

    async def heartbeat(
        self, task: Task, worker_id: str, *, extend_seconds: int | None = None
    ) -> dict[str, Any]:
        return await self._task_action(
            "heartbeat",
            task.task_id,
            queue=task.queue,
            worker_id=worker_id,
            lease_generation=task.lease_generation,
            body={"extend_seconds": extend_seconds},
        )

    async def ack_task(
        self,
        task_id: str,
        *,
        queue: str,
        worker_id: str,
        lease_generation: int,
        duration_ms: int | None = None,
        receipt: dict[str, Any] | None = None,
        summary: dict[str, Any] | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        extra: dict[str, Any] | None = None,
        business_request_id: str | None = None,
        suppress_default_event: bool = False,
        emit_event: EmitEvent | Mapping[str, Any] | None = None,
        attempts: int = 3,
    ) -> TaskAckResult:
        """Complete a task, optionally emitting one downstream event in the same commit.

        Transient failures are retried with an identical body, so a lost response is
        replayed by the scheduler instead of completing the task twice.
        """
        if attempts < 1:
            raise ValueError("ACK attempts must be positive")
        body = _compact(
            {
                "duration_ms": duration_ms,
                "receipt": receipt,
                "summary": summary,
                "artifacts": artifacts,
                "extra": extra,
                "business_request_id": business_request_id,
                "suppress_default_event": True if suppress_default_event else None,
                "emit_event": (
                    None if emit_event is None else EmitEvent.from_value(emit_event).to_payload()
                ),
            }
        )
        for attempt in range(attempts):
            try:
                response = await self._task_action(
                    "ack",
                    task_id,
                    queue=queue,
                    worker_id=worker_id,
                    lease_generation=lease_generation,
                    body=body,
                )
                return _from_mapping(TaskAckResult, response)
            except httpx.HTTPError as exc:
                if attempt == attempts - 1 or not transient(exc):
                    raise
                await asyncio.sleep(min(0.1 * 2**attempt, 1))
        raise AssertionError("unreachable")

    async def ack(
        self,
        task: Task,
        worker_id: str,
        *,
        duration_ms: int | None = None,
        receipt: dict[str, Any] | None = None,
        summary: dict[str, Any] | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        extra: dict[str, Any] | None = None,
        business_request_id: str | None = None,
        suppress_default_event: bool = False,
        emit_event: EmitEvent | Mapping[str, Any] | None = None,
        attempts: int = 3,
    ) -> TaskAckResult:
        """Shorthand for ``ack_task`` using a pulled ``Task``."""
        return await self.ack_task(
            task.task_id,
            queue=task.queue,
            worker_id=worker_id,
            lease_generation=task.lease_generation,
            duration_ms=duration_ms,
            receipt=receipt,
            summary=summary,
            artifacts=artifacts,
            extra=extra,
            business_request_id=business_request_id,
            suppress_default_event=suppress_default_event,
            emit_event=emit_event,
            attempts=attempts,
        )

    async def nack(
        self,
        task: Task,
        worker_id: str,
        *,
        error_code: str = "EXECUTION_ERROR",
        error_message: str = "",
        retryable: bool = True,
    ) -> TaskNackResult:
        response = await self._task_action(
            "nack",
            task.task_id,
            queue=task.queue,
            worker_id=worker_id,
            lease_generation=task.lease_generation,
            body={
                "error_code": error_code,
                "error_message": error_message,
                "retryable": retryable,
            },
        )
        return _from_mapping(TaskNackResult, response)

    # ----------------------------------------------------------------- events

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
        trace_id: str | None = None,
        parent_event_id: str | None = None,
        depth: int | None = None,
    ) -> EventEmitResult:
        """Report one autonomous event (``POST /events``).

        Reusing ``idempotency_key`` with identical content returns the original event
        with ``deduplicated=True``; different content is rejected with HTTP 409.
        """
        item = EventEmitItem(
            event_type=event_type,
            summary=summary or {},
            artifacts=artifacts or [],
            extra=extra or {},
            business_id=business_id,
            business_request_id=business_request_id,
            idempotency_key=idempotency_key,
            producer_id=producer_id,
            trace_id=trace_id,
            parent_event_id=parent_event_id,
            depth=depth,
        )
        response = await self._request("POST", "events", item.to_payload())
        return _from_mapping(EventEmitResult, response)

    async def emit_events_batch(
        self, events: Sequence[EventEmitItem | Mapping[str, Any]]
    ) -> list[EventEmitResult]:
        """Report up to 500 autonomous events in one transaction (``POST /events/batch``)."""
        body = {"events": [EventEmitItem.from_value(event).to_payload() for event in events]}
        response = await self._request("POST", "events/batch", body)
        return [_from_mapping(EventEmitResult, entry) for entry in response]

    async def get_event(self, event_id: str) -> dict[str, Any]:
        return await self._request("GET", f"events/{quote(event_id, safe='')}")

    async def get_event_deliveries(self, event_id: str) -> dict[str, Any]:
        return await self._request("GET", f"events/{quote(event_id, safe='')}/deliveries")

    async def get_event_artifacts(self, event_id: str) -> dict[str, Any]:
        return await self._request("GET", f"events/{quote(event_id, safe='')}/artifacts")

    async def get_kafka_config(self, *, version: str | None = None) -> KafkaConfigResponse | None:
        """Fetch service-level Kafka connection and subscription config (None on 304)."""
        params = {"version": version} if version is not None else None
        response = await self._http.get("sdk/kafka-config", params=params)
        if response.status_code == 304:
            return None
        response.raise_for_status()
        data = response.json()
        conn_raw = data.get("connection")
        conn = _from_mapping(KafkaConnectionConfig, conn_raw) if conn_raw is not None else None
        subs = [_from_mapping(KafkaSubscriptionItem, item) for item in data.get("subscriptions", [])]
        return KafkaConfigResponse(
            service_name=data["service_name"],
            config_version=data["config_version"],
            kafka_configured=bool(data["kafka_configured"]),
            connection=conn,
            subscriptions=subs,
        )

    async def get_queue_subscriptions(
        self, *, version: str | None = None
    ) -> QueueSubscriptionsResponse | None:
        """Fetch service-level queue-mode event subscriptions (None on 304)."""
        params = {"version": version} if version is not None else None
        response = await self._http.get("sdk/queue-subscriptions", params=params)
        if response.status_code == 304:
            return None
        response.raise_for_status()
        data = response.json()
        subs = [_from_mapping(QueueSubscriptionItem, item) for item in data.get("subscriptions", [])]
        return QueueSubscriptionsResponse(
            service_name=data["service_name"],
            business_id=data.get("business_id"),
            config_version=data["config_version"],
            subscriptions=subs,
        )

    async def ensure_queue_subscription(
        self,
        event_type: str,
        *,
        business_id: str | None = None,
        step: str | None = None,
    ) -> EnsureQueueSubscriptionResult:
        """Idempotently ensure a default queue-mode subscription for this service."""
        body = _compact(
            {
                "event_type": event_type,
                "business_id": business_id,
                "step": step,
            }
        )
        data = await self._request("POST", "sdk/queue-subscriptions/ensure", body)
        return _from_mapping(EnsureQueueSubscriptionResult, data)

    async def report_kafka_receipts_batch(
        self, receipts: Sequence[KafkaReceiptItem | Mapping[str, Any]]
    ) -> KafkaReceiptBatchResult:
        """Report a micro-batch of Kafka consumption receipts."""
        body = {"receipts": [KafkaReceiptItem.from_value(item).to_payload() for item in receipts]}
        response = await self._request("POST", "events/kafka-receipts/batch", body)
        return _from_mapping(KafkaReceiptBatchResult, response)

    async def rerun_event_delivery(
        self,
        event_id: str,
        recipient_service: str,
        step: str,
        *,
        idempotency_key: str,
        priority: int | None = None,
    ) -> dict[str, Any]:
        event, recipient, step_name = (
            quote(part, safe="") for part in (event_id, recipient_service, step)
        )
        return await self._request(
            "POST",
            f"events/{event}/deliveries/{recipient}/{step_name}/rerun",
            _compact({"idempotency_key": idempotency_key, "priority": priority}),
        )

    async def get_trace(self, trace_id: str) -> dict[str, Any]:
        """Return the events, tasks and dispatches sharing ``trace_id``."""
        return await self._request("GET", f"traces/{quote(trace_id, safe='')}")
