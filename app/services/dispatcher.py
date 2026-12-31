import base64
import hashlib
import json
import logging
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException, status
from sqlalchemy import and_, delete, desc, or_, select, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Identity, forbidden
from app.core.config import Settings
from app.core.delivery_config import (
    default_kafka_topic,
    get_event_type,
    get_queue_binding,
    is_subscription_target_queue,
    resolve_event_emission,
)
from app.core.logging import log_event
from app.core.metrics import TASKS_ACKED, TASKS_NACKED, TASKS_PULLED, TASKS_SUBMITTED
from app.core.payload_codec import decode_redis_payload, encode_redis_payload
from app.core.redis_client import RedisLuaManager
from app.core.subscriptions import (
    get_subscription_queue,
    snapshot_recipients,
)
from app.core.uuidv7 import day_bounds_utc_naive, extract_uuid7_timestamp_ms, uuid7
from app.models.tables import (
    CronJob,
    DeliveryDispatch,
    EventKafkaOutbox,
    EventRecord,
    EventSubscription,
    QueueRecord,
    SubscriptionQueue,
    TaskRecord,
)
from app.schemas.events import (
    EventEmitRequest,
    EventEmitResponse,
)
from app.schemas.tasks import (
    ArtifactRef,
    DlqBatchDeleteRequest,
    DlqBatchDeleteResponse,
    DlqBatchRetryRequest,
    DlqRetryAllResponse,
    EmitEventPayload,
    PulledTask,
    QueuePurgeResponse,
    QueueStatsResponse,
    QueueType,
    TaskAckRequest,
    TaskAckResponse,
    TaskDeleteResponse,
    TaskDetailResponse,
    TaskHeartbeatRequest,
    TaskHeartbeatResponse,
    TaskListResponse,
    TaskNackRequest,
    TaskNackResponse,
    TaskPullRequest,
    TaskRetryRequest,
    TaskSubmitRequest,
    TaskSubmitResponse,
)
from app.services.flusher import AsyncFlusher

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache

logger = logging.getLogger(__name__)

TERMINAL_PRUNE_FIELDS: tuple[str, ...] = (
    "payload",
    "receipt",
    "lease_ttl",
    "max_retries",
    "priority",
    "scheduled_at",
    "retry_count",
    "pulled_at",
    "idempotency_key",
    "artifacts",
    "trace_id",
    "trigger_event_id",
    "depth",
    "step",
    "rerun_of_task_id",
)


def build_task_hash_fields(
    *,
    queue: str,
    priority: int,
    payload_value: str | bytes,
    scheduled_at: int,
    max_retries: int | None = None,
    lease_ttl: int | None = None,
    retry_count: int = 0,
    dlq_retry_count: int = 0,
    lease_generation: int = 0,
    idempotency_key: str | None = None,
    idemp_scope_key: str | None = None,
    business_id: str | None = None,
    trace_id: str | None = None,
    trigger_event_id: str | None = None,
    depth: int = 0,
    recipient_service: str | None = None,
    step: str | None = None,
    rerun_of_task_id: str | None = None,
    artifacts_json: str | None = None,
) -> dict[str, str | bytes]:
    fields: dict[str, str | bytes] = {
        "queue": queue,
        "priority": str(priority),
        "payload": payload_value,
        "scheduled_at": str(scheduled_at),
    }
    if max_retries is not None:
        fields["max_retries"] = str(max_retries)
    if lease_ttl is not None:
        fields["lease_ttl"] = str(lease_ttl)
    if retry_count:
        fields["retry_count"] = str(retry_count)
    if dlq_retry_count:
        fields["dlq_retry_count"] = str(dlq_retry_count)
    if lease_generation:
        fields["lease_generation"] = str(lease_generation)
    if depth:
        fields["depth"] = str(depth)
    for key, value in (
        ("idempotency_key", idempotency_key),
        ("idemp_scope_key", idemp_scope_key),
        ("business_id", business_id),
        ("trace_id", trace_id),
        ("trigger_event_id", trigger_event_id),
        ("recipient_service", recipient_service),
        ("step", step),
        ("rerun_of_task_id", rerun_of_task_id),
        ("artifacts", artifacts_json),
    ):
        if value:
            fields[key] = value
    return fields


def _now_ms() -> int:
    return int(time.time() * 1000)


def _ms_to_naive_utc(ts_ms: int) -> datetime:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC).replace(tzinfo=None)


def _decode(val: Any) -> str:
    if isinstance(val, bytes):
        return val.decode("utf-8")
    return str(val)


def _decode_task_hash(raw: dict[Any, Any]) -> tuple[dict[str, str], bytes | str | None]:
    decoded: dict[str, str] = {}
    raw_payload: bytes | str | None = None
    for k, v in raw.items():
        key = _decode(k)
        if key == "payload":
            raw_payload = v
        else:
            decoded[key] = _decode(v)
    return decoded, raw_payload


def _naive_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


def _encode_cursor(created_at: datetime, task_id: str) -> str:
    raw = f"{created_at.isoformat()}|{task_id}"
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii")


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        ts_str, tid = raw.split("|", 1)
        return _naive_utc(datetime.fromisoformat(ts_str)), tid
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid cursor"
        ) from exc


def _compute_receipt_hash(
    summary: dict[str, Any],
    artifacts: list[dict[str, Any]],
    extra: dict[str, Any],
    receipt: dict[str, Any] | None = None,
    emit_event: dict[str, Any] | None = None,
    *,
    suppress_default_event: bool = False,
    business_request_id: str | None = None,
) -> str:
    payload: dict[str, Any] = {
        "summary": summary,
        "artifacts": artifacts,
        "extra": extra,
        "receipt": receipt,
        "emit_event": emit_event,
    }
    if suppress_default_event:
        payload["suppress_default_event"] = True
    if business_request_id is not None:
        payload["business_request_id"] = business_request_id
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(slots=True)
class _PreparedSubmission:
    req: TaskSubmitRequest
    queue: str
    business_id: str | None
    task_id: str
    trace_id: str
    now_ms: int
    scheduled: int
    scope_key: str | None
    fields: dict[str, str | bytes]
    row_fields: dict[str, Any]


def _classify_queue_type(
    queue: str,
    event_queues: set[str],
    cron_queues: set[str],
) -> QueueType:
    if queue in event_queues:
        return "event"
    if queue in cron_queues:
        return "cron"
    return "task"


class TaskDispatcher:
    """Core service handling task submission, priority pulling, leases, receipts, and queries."""

    def __init__(
        self,
        redis_mgr: RedisLuaManager,
        flusher: AsyncFlusher,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        metadata_cache: "MetadataCache | None" = None,
    ) -> None:
        self.redis_mgr = redis_mgr
        self.redis = redis_mgr.redis
        self.flusher = flusher
        self.session_factory = session_factory
        self.settings = settings
        self.metadata_cache = metadata_cache

    def _encode_payload(self, payload: Any) -> bytes:
        return encode_redis_payload(
            payload,
            enabled=self.settings.redis_payload_compression_enabled,
            threshold_bytes=self.settings.redis_payload_compression_threshold_bytes,
            level=self.settings.redis_payload_compression_level,
        )

    async def _enqueue_task(
        self,
        task_id: str,
        queue: str,
        priority: int,
        now_ms: int,
        scheduled_at_ms: int,
        fields: dict[str, str | bytes],
        *,
        idempotency_key: str | None = None,
        mode: str = "submit",
    ) -> tuple[str, str, bool]:
        keys = [
            self.redis_mgr.task_key(task_id),
            self.redis_mgr.ready_key(queue),
            self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(task_id)),
            self.redis_mgr.active_queues_key(),
            self.redis_mgr.dlq_key(queue),
        ]
        if idempotency_key:
            keys.append(idempotency_key)
        result = await self.redis_mgr.get_script("enqueue")(
            keys=keys,
            args=[
                self.redis_mgr.prefix,
                task_id,
                queue,
                priority,
                now_ms,
                scheduled_at_ms,
                mode,
                self.settings.idempotency_ttl_seconds,
                *(value for pair in fields.items() for value in pair),
            ],
        )
        return _decode(result[0]), _decode(result[1]), bool(result[2])

    async def submission_route(
        self,
        req: TaskSubmitRequest,
        identity: Identity,
        session: AsyncSession | None,
        *,
        use_home_business: bool = True,
    ) -> tuple[str, str | None]:
        business_id = req.business_id or (identity.business_id if use_home_business else None)
        cache = self.metadata_cache
        queue = req.queue
        identity.require("submit", business_id, queue)
        if await is_subscription_target_queue(
            session, queue, cache=cache, session_factory=self.session_factory
        ):
            raise forbidden()
        return queue, business_id

    async def _enqueue_tasks_pipeline(
        self,
        specs: list[tuple[str, str, int, int, int, dict[str, str | bytes], str | None, str]],
    ) -> list[tuple[str, str, bool]]:
        if not specs:
            return []
        script = self.redis_mgr.get_script("enqueue")
        async with self.redis.pipeline(transaction=False) as pipe:
            for task_id, queue, priority, now_ms, scheduled_at_ms, fields, idemp_key, mode in specs:
                keys = [
                    self.redis_mgr.task_key(task_id),
                    self.redis_mgr.ready_key(queue),
                    self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(task_id)),
                    self.redis_mgr.active_queues_key(),
                    self.redis_mgr.dlq_key(queue),
                ]
                if idemp_key:
                    keys.append(idemp_key)
                await script(
                    keys=keys,
                    args=[
                        self.redis_mgr.prefix,
                        task_id,
                        queue,
                        priority,
                        now_ms,
                        scheduled_at_ms,
                        mode,
                        self.settings.idempotency_ttl_seconds,
                        *(value for pair in fields.items() for value in pair),
                    ],
                    client=pipe,
                )
            raw_results = await pipe.execute()
        return [(_decode(r[0]), _decode(r[1]), bool(r[2])) for r in raw_results]

    async def _read_queue_configs(self, queues: list[str]) -> dict[str, dict[str, str]]:
        unique_queues = list(dict.fromkeys(queues))
        if not unique_queues:
            return {}
        async with self.redis.pipeline(transaction=False) as pipe:
            for queue in unique_queues:
                pipe.hgetall(self.redis_mgr.queue_config_key(queue))
            raw_list = await pipe.execute()
        return {
            queue: {_decode(k): _decode(v) for k, v in raw.items()}
            for queue, raw in zip(unique_queues, raw_list, strict=True)
        }

    def _prepare_submission(
        self,
        req: TaskSubmitRequest,
        *,
        identity: Identity,
        route: tuple[str, str | None],
        queue_cfg: dict[str, str],
        now_ms: int,
        cron_occurrence: tuple[int, int] | None = None,
    ) -> _PreparedSubmission:
        queue, business_id = route
        if "max_retries" in req.model_fields_set:
            effective_max_retries = req.max_retries
        elif queue_cfg.get("default_max_retries"):
            effective_max_retries = int(queue_cfg["default_max_retries"])
        else:
            effective_max_retries = self.settings.default_max_retries

        if "lease_seconds" in req.model_fields_set:
            effective_lease_seconds = req.lease_seconds
        elif queue_cfg.get("default_lease_seconds"):
            effective_lease_seconds = int(queue_cfg["default_lease_seconds"])
        else:
            effective_lease_seconds = self.settings.default_lease_seconds

        task_id = uuid7(now_ms)
        trace_id = req.trace_id or task_id
        scheduled = (
            req.run_at_ms if req.run_at_ms is not None else now_ms + req.delay_seconds * 1000
        )

        scope_key = None
        if req.idempotency_key:
            scope = [business_id, identity.service_name, queue, req.idempotency_key]
            scope_key = hashlib.sha256(json.dumps(scope).encode()).hexdigest()
        if cron_occurrence is not None:
            scope_key = f"cron_occurrence:{cron_occurrence[0]}:{cron_occurrence[1]}"

        fields = build_task_hash_fields(
            queue=queue,
            priority=req.priority,
            payload_value=self._encode_payload(req.payload),
            scheduled_at=scheduled,
            max_retries=effective_max_retries,
            lease_ttl=effective_lease_seconds,
            idempotency_key=req.idempotency_key,
            idemp_scope_key=scope_key,
            business_id=business_id,
            trace_id=trace_id,
            depth=0,
        )
        row_fields = {
            "task_id": task_id,
            "queue": queue,
            "priority": req.priority,
            "status": "READY" if scheduled <= now_ms else "DELAYED",
            "idempotency_key": req.idempotency_key,
            "payload": req.payload,
            "receipt": None,
            "retry_count": 0,
            "dlq_retry_count": 0,
            "worker_id": None,
            "worker_service": None,
            "scheduled_at": scheduled,
            "pulled_at": None,
            "finished_at": None,
            "created_at": _ms_to_naive_utc(now_ms),
            "business_id": business_id,
            "lease_generation": 0,
            "lease_seconds": effective_lease_seconds,
            "max_retries": effective_max_retries,
            "trace_id": trace_id,
            "trigger_event_id": None,
            "depth": 0,
            "recipient_service": None,
            "step": None,
        }
        return _PreparedSubmission(
            req=req,
            queue=queue,
            business_id=business_id,
            task_id=task_id,
            trace_id=trace_id,
            now_ms=now_ms,
            scheduled=scheduled,
            scope_key=scope_key,
            fields=fields,
            row_fields=row_fields,
        )

    async def submit_task(
        self,
        req: TaskSubmitRequest,
        *,
        identity: Identity,
        cron_occurrence: tuple[int, int] | None = None,
        route: tuple[str, str | None] | None = None,
    ) -> TaskSubmitResponse:
        if route is None:
            if self.metadata_cache is not None and self.metadata_cache.enabled:
                route = await self.submission_route(req, identity, None)
            else:
                async with self.session_factory() as session:
                    route = await self.submission_route(req, identity, session)
        queue = route[0]
        queue_cfg = await self._read_queue_config(queue)
        prep = self._prepare_submission(
            req,
            identity=identity,
            route=route,
            queue_cfg=queue_cfg,
            now_ms=_now_ms(),
            cron_occurrence=cron_occurrence,
        )
        task_id, initial_status, created = await self._enqueue_task(
            prep.task_id,
            queue,
            req.priority,
            prep.now_ms,
            prep.scheduled,
            prep.fields,
            idempotency_key=self.redis_mgr.idemp_key(prep.scope_key) if prep.scope_key else None,
        )
        if created:
            await self.flusher.enqueue(prep.row_fields)
            TASKS_SUBMITTED.labels(queue=queue).inc()
        log_event(
            logger,
            logging.DEBUG,
            "task_submitted",
            task_id=task_id,
            queue=queue,
            business_id=prep.business_id,
            trace_id=prep.trace_id,
            service_name=identity.service_name,
            status=initial_status,
            deduplicated=not created,
        )
        return TaskSubmitResponse(
            task_id=task_id,
            queue=queue,
            status=initial_status,
            deduplicated=not created,
            business_id=prep.business_id,
            trace_id=prep.trace_id,
        )

    async def submit_batch(
        self, items: list[TaskSubmitRequest], *, identity: Identity
    ) -> list[TaskSubmitResponse]:
        if not items:
            return []
        if self.metadata_cache is not None and self.metadata_cache.enabled:
            routes = [await self.submission_route(item, identity, None) for item in items]
        else:
            async with self.session_factory() as session:
                routes = [await self.submission_route(item, identity, session) for item in items]

        queue_cfgs = await self._read_queue_configs([route[0] for route in routes])
        batch_now_ms = _now_ms()
        prepared = [
            self._prepare_submission(
                item,
                identity=identity,
                route=route,
                queue_cfg=queue_cfgs.get(route[0], {}),
                now_ms=batch_now_ms,
            )
            for item, route in zip(items, routes, strict=True)
        ]
        specs = [
            (
                p.task_id,
                p.queue,
                p.req.priority,
                p.now_ms,
                p.scheduled,
                p.fields,
                self.redis_mgr.idemp_key(p.scope_key) if p.scope_key else None,
                "submit",
            )
            for p in prepared
        ]
        results = await self._enqueue_tasks_pipeline(specs)
        created_rows: list[dict[str, Any]] = []
        responses: list[TaskSubmitResponse] = []
        for p, (tid, initial_status, created) in zip(prepared, results, strict=True):
            if created:
                created_rows.append(p.row_fields)
                TASKS_SUBMITTED.labels(queue=p.queue).inc()
            responses.append(
                TaskSubmitResponse(
                    task_id=tid,
                    queue=p.queue,
                    status=initial_status,
                    deduplicated=not created,
                    business_id=p.business_id,
                    trace_id=p.trace_id,
                )
            )
        if created_rows:
            await self.flusher.enqueue_many(created_rows)
        log_event(
            logger,
            logging.DEBUG,
            "task_batch_submitted",
            count=len(responses),
            service_name=identity.service_name,
        )
        return responses

    async def _emit_event_in_tx(
        self,
        session: AsyncSession,
        *,
        event_id: str,
        business_id: str,
        event_type: str,
        producer_service: str | None,
        producer_id: str,
        summary: dict[str, Any],
        artifacts: list[dict[str, Any]],
        extra: dict[str, Any],
        business_request_id: str | None,
        idempotency_key: str | None,
        trace_id: str,
        parent_event_id: str | None,
        source_task_id: str | None,
        depth: int,
        now_ms: int,
        receipt_hash: str,
    ) -> tuple[str, int]:
        recipients = await snapshot_recipients(
            session, business_id, event_type, cache=self.metadata_cache
        )
        cfg = await get_event_type(session, business_id, event_type, cache=self.metadata_cache)
        retention = cfg.artifact_retention_seconds if cfg else None
        resolved_topic = (
            (cfg.kafka_topic if cfg else None) or default_kafka_topic(business_id, event_type)
        )
        session.add(
            EventRecord(
                event_id=event_id,
                business_id=business_id,
                event_type=event_type,
                business_request_id=business_request_id,
                trace_id=trace_id,
                parent_event_id=parent_event_id,
                source_task_id=source_task_id,
                depth=depth,
                producer_service=producer_service,
                producer_id=producer_id,
                idempotency_key=idempotency_key,
                emitted_at_ms=now_ms,
                receipt_hash=receipt_hash,
                summary=summary,
                artifacts=artifacts,
                extra=extra,
                recipient_snapshot=[rule.model_dump() for rule in recipients],
                artifact_expires_at_ms=now_ms
                + (retention or self.settings.default_artifact_retention_seconds) * 1000,
                artifact_deleted=False,
            )
        )
        normal_kafka_outbox_added = False
        for rule in recipients:
            dedup = hashlib.sha256(
                json.dumps([event_id, rule.recipient_service, rule.step]).encode()
            ).hexdigest()
            disp_id = uuid7(now_ms)
            if rule.delivery_mode == "kafka":
                group_id = (
                    rule.kafka_group_id
                    or f"cs.{business_id}.{rule.recipient_service}.{rule.step}"
                )
                session.add(
                    DeliveryDispatch(
                        dispatch_id=disp_id,
                        event_id=event_id,
                        trace_id=trace_id,
                        business_id=business_id,
                        recipient_service=rule.recipient_service,
                        step=rule.step,
                        target_queue=None,
                        delivery_mode="kafka",
                        kafka_topic=resolved_topic,
                        kafka_group_id=group_id,
                        dispatch_kind="normal",
                        normal_dedup_key=dedup,
                        status="PENDING",
                        emitted_at_ms=now_ms,
                    )
                )
                if not normal_kafka_outbox_added:
                    session.add(
                        EventKafkaOutbox(
                            outbox_id=uuid7(now_ms),
                            event_id=event_id,
                            trace_id=trace_id,
                            business_id=business_id,
                            event_type=event_type,
                            topic=resolved_topic,
                            dispatch_kind="normal",
                            status="PENDING",
                        )
                    )
                    normal_kafka_outbox_added = True
            elif rule.delivery_mode == "webhook":
                session.add(
                    DeliveryDispatch(
                        dispatch_id=disp_id,
                        event_id=event_id,
                        trace_id=trace_id,
                        business_id=business_id,
                        recipient_service=rule.recipient_service,
                        step=rule.step,
                        target_queue=None,
                        delivery_mode="webhook",
                        webhook_url=rule.webhook_url,
                        dispatch_kind="normal",
                        normal_dedup_key=dedup,
                        status="PENDING",
                        emitted_at_ms=now_ms,
                    )
                )
            else:
                session.add(
                    DeliveryDispatch(
                        dispatch_id=disp_id,
                        event_id=event_id,
                        trace_id=trace_id,
                        business_id=business_id,
                        recipient_service=rule.recipient_service,
                        step=rule.step,
                        target_queue=rule.queue,
                        delivery_mode="queue",
                        dispatch_kind="normal",
                        normal_dedup_key=dedup,
                        status="PENDING",
                        emitted_at_ms=now_ms,
                    )
                )
        return event_id, len(recipients)

    async def emit_event(
        self, req: EventEmitRequest, *, identity: Identity
    ) -> EventEmitResponse:
        return (await self.emit_events_batch([req], identity=identity))[0]

    async def emit_events_batch(
        self, items: list[EventEmitRequest], *, identity: Identity
    ) -> list[EventEmitResponse]:
        if not items:
            return []
        now_ms = _now_ms()
        prepared: list[dict[str, Any]] = []
        session_ctx = (
            None
            if (self.metadata_cache and self.metadata_cache.enabled)
            else self.session_factory()
        )
        try:
            session = await session_ctx.__aenter__() if session_ctx is not None else None
            for item in items:
                business_id = item.business_id or identity.business_id
                await resolve_event_emission(
                    session,
                    identity,
                    business_id,
                    item.event_type,
                    cache=self.metadata_cache,
                    session_factory=self.session_factory,
                )
                ev_depth = item.depth if item.depth is not None else 0
                if ev_depth > self.settings.max_event_depth:
                    raise HTTPException(
                        422,
                        detail=f"Event depth {ev_depth} exceeds maximum allowed depth {self.settings.max_event_depth}",
                    )
                artifacts = [a.model_dump() for a in item.artifacts]
                rhash = _compute_receipt_hash(item.summary, artifacts, item.extra)
                event_id = uuid7(now_ms)
                prepared.append(
                    {
                        "req": item,
                        "business_id": business_id,
                        "artifacts": artifacts,
                        "receipt_hash": rhash,
                        "event_id": event_id,
                        "producer_id": item.producer_id or identity.service_name,
                    }
                )
        finally:
            if session_ctx is not None:
                await session_ctx.__aexit__(None, None, None)

        seen_idemp: dict[tuple[str, str, str], int] = {}
        intra_dup_of: dict[int, int] = {}
        unique_indices: list[int] = []
        for idx, p in enumerate(prepared):
            ikey = p["req"].idempotency_key
            if ikey:
                k = (p["business_id"], p["req"].event_type, ikey)
                if k in seen_idemp:
                    first_idx = seen_idemp[k]
                    if prepared[first_idx]["receipt_hash"] != p["receipt_hash"]:
                        raise HTTPException(409, "Event idempotency_key conflicts with earlier item")
                    intra_dup_of[idx] = first_idx
                    continue
                seen_idemp[k] = idx
            unique_indices.append(idx)

        responses: list[EventEmitResponse | None] = [None] * len(items)
        idemp_keys = [
            (
                prepared[idx]["business_id"],
                prepared[idx]["req"].event_type,
                prepared[idx]["req"].idempotency_key,
            )
            for idx in unique_indices
            if prepared[idx]["req"].idempotency_key
        ]

        async def _persist_batch() -> None:
            async with self.session_factory.begin() as session:
                existing_map: dict[tuple[str, str, str], EventRecord] = {}
                if idemp_keys:
                    existing_rows = (
                        await session.scalars(
                            select(EventRecord).where(
                                tuple_(
                                    EventRecord.business_id,
                                    EventRecord.event_type,
                                    EventRecord.idempotency_key,
                                ).in_(idemp_keys)
                            )
                        )
                    ).all()
                    for row in existing_rows:
                        if row.idempotency_key is not None:
                            existing_map[
                                (row.business_id, row.event_type, row.idempotency_key)
                            ] = row

                for idx in unique_indices:
                    p = prepared[idx]
                    req_item: EventEmitRequest = p["req"]
                    if req_item.idempotency_key:
                        k = (p["business_id"], req_item.event_type, req_item.idempotency_key)
                        existing = existing_map.get(k)
                        if existing is not None:
                            if existing.receipt_hash != p["receipt_hash"]:
                                raise HTTPException(
                                    409, "Event conflicts with previously emitted idempotent event"
                                )
                            responses[idx] = EventEmitResponse(
                                event_id=existing.event_id,
                                event_type=existing.event_type,
                                business_id=existing.business_id,
                                trace_id=existing.trace_id,
                                depth=existing.depth,
                                dispatch_count=len(existing.recipient_snapshot),
                                deduplicated=True,
                            )
                            continue
                    eid = p["event_id"]
                    ev_trace_id = req_item.trace_id or eid
                    ev_depth = req_item.depth if req_item.depth is not None else 0
                    _, dcount = await self._emit_event_in_tx(
                        session,
                        event_id=eid,
                        business_id=p["business_id"],
                        event_type=req_item.event_type,
                        producer_service=identity.service_name,
                        producer_id=p["producer_id"],
                        summary=req_item.summary,
                        artifacts=p["artifacts"],
                        extra=req_item.extra,
                        business_request_id=req_item.business_request_id,
                        idempotency_key=req_item.idempotency_key,
                        trace_id=ev_trace_id,
                        parent_event_id=req_item.parent_event_id,
                        source_task_id=None,
                        depth=ev_depth,
                        now_ms=now_ms,
                        receipt_hash=p["receipt_hash"],
                    )
                    responses[idx] = EventEmitResponse(
                        event_id=eid,
                        event_type=req_item.event_type,
                        business_id=p["business_id"],
                        trace_id=ev_trace_id,
                        depth=ev_depth,
                        dispatch_count=dcount,
                        deduplicated=False,
                    )

        try:
            await _persist_batch()
        except IntegrityError:
            responses = [None] * len(items)
            await _persist_batch()

        for dup_idx, first_idx in intra_dup_of.items():
            first_resp = responses[first_idx]
            assert first_resp is not None
            responses[dup_idx] = first_resp.model_copy(update={"deduplicated": True})

        final_responses = [r for r in responses if r is not None]
        log_event(
            logger,
            logging.INFO,
            "events_emitted",
            count=len(final_responses),
            service_name=identity.service_name,
        )
        return final_responses

    def _worker_activity_json(
        self, req, identity: Identity, scopes, now_ms: int, ip: str | None
    ) -> str:
        return json.dumps(
            {
                "queue": req.queue,
                "worker_id": req.worker_id,
                "service_name": identity.service_name,
                "last_seen_at": now_ms,
                "last_seen_ip": ip,
                "business_ids": sorted({grant.business_id for grant in scopes}),
            }
        )

    async def worker_activity(self, queue: str | None = None) -> list[dict]:
        now_ms = _now_ms()
        index_key = self.redis_mgr.worker_index_key()
        async with self.redis.pipeline(transaction=False) as pipe:
            pipe.zremrangebyscore(index_key, "-inf", now_ms)
            pipe.zrange(index_key, 0, -1)
            _, raw_keys = await pipe.execute()
        keys = [_decode(key) for key in raw_keys]
        if queue is not None:
            prefix = self.redis_mgr.worker_pattern(queue).removesuffix("*")
            keys = [key for key in keys if key.startswith(prefix)]
        if not keys:
            return []
        return [json.loads(value) for value in await self.redis.mget(keys) if value]

    async def pull_tasks(
        self,
        req: TaskPullRequest,
        *,
        identity: Identity,
        ip: str | None = None,
    ) -> list[PulledTask]:
        scopes = identity.queue_scopes("pull", req.queue)
        owner = await get_subscription_queue(
            req.queue,
            cache=self.metadata_cache,
            session_factory=self.session_factory,
        )
        if owner:
            owner_business_id, owner_service = owner
            if owner_service != identity.service_name:
                raise forbidden()
            scopes = tuple(
                g for g in scopes if not g.business_id or g.business_id == owner_business_id
            )
            if not scopes:
                raise forbidden()
        now_ms = _now_ms()
        queue_cfg = await self._read_queue_config(req.queue)
        if queue_cfg.get("paused") == "1":
            worker_key = self.redis_mgr.worker_key(req.queue, identity.service_name, req.worker_id)
            worker_payload = self._worker_activity_json(req, identity, scopes, now_ms, ip)
            ttl = self.settings.worker_heartbeat_ttl_seconds
            async with self.redis.pipeline(transaction=False) as pipe:
                pipe.set(worker_key, worker_payload, ex=ttl)
                pipe.zadd(self.redis_mgr.worker_index_key(), {worker_key: now_ms + ttl * 1000})
                await pipe.execute()
            return []
        filters = [[g.business_id] for g in scopes]
        if owner:
            filters = [[owner[0]] for g in scopes]
        raw_results = await self.redis_mgr.get_script("pull")(
            keys=[
                self.redis_mgr.ready_key(req.queue),
                self.redis_mgr.lease_key(req.queue),
                self.redis_mgr.worker_key(req.queue, identity.service_name, req.worker_id),
                self.redis_mgr.worker_index_key(),
            ],
            args=[
                self.redis_mgr.prefix,
                now_ms,
                req.batch_size,
                req.worker_id,
                self.settings.default_lease_seconds * 1000,
                self.settings.worker_heartbeat_ttl_seconds,
                identity.service_name,
                self._worker_activity_json(req, identity, scopes, now_ms, ip),
                "" if [""] in filters else json.dumps(filters),
                "1" if owner else "0",
                max(req.batch_size * 10, 512),
            ],
        )
        if not raw_results:
            return []

        async with self.redis.pipeline(transaction=False) as pipe:
            for row in raw_results:
                tid = _decode(row[0])
                pipe.hget(self.redis_mgr.task_key(tid), "artifacts")
            artifact_rows = await pipe.execute()

        tasks: list[PulledTask] = []
        for row, raw_artifacts in zip(raw_results, artifact_rows, strict=True):
            tid = _decode(row[0])
            queue = _decode(row[1])
            lease_gen = int(_decode(row[8])) if len(row) > 8 else 0
            trace_id = _decode(row[9]) or None if len(row) > 9 else None
            trigger_event_id = _decode(row[10]) or None if len(row) > 10 else None
            depth = int(_decode(row[11])) if len(row) > 11 and _decode(row[11]) else 0
            step = _decode(row[12]) or None if len(row) > 12 else None
            recipient_service = _decode(row[13]) or None if len(row) > 13 else None
            artifacts_raw = json.loads(_decode(raw_artifacts)) if raw_artifacts else []
            artifacts = [ArtifactRef.model_validate(a) for a in artifacts_raw]

            if trigger_event_id:
                await self.flusher.enqueue_running_state(
                    {
                        "task_id": tid,
                        "worker_id": req.worker_id,
                        "worker_service": identity.service_name,
                        "pulled_at": now_ms,
                        "retry_count": int(row[4]),
                        "lease_generation": lease_gen,
                    }
                )

            tasks.append(
                PulledTask(
                    task_id=tid,
                    queue=queue,
                    priority=int(_decode(row[2])),
                    payload=decode_redis_payload(row[3]),
                    retry_count=int(_decode(row[4])),
                    max_retries=int(_decode(row[5])),
                    lease_expire_at_ms=int(_decode(row[6])),
                    scheduled_at_ms=int(_decode(row[7])),
                    lease_generation=lease_gen,
                    trace_id=trace_id,
                    trigger_event_id=trigger_event_id,
                    depth=depth,
                    step=step,
                    recipient_service=recipient_service,
                    artifacts=artifacts,
                )
            )
        if tasks:
            TASKS_PULLED.labels(queue=req.queue).inc(len(tasks))
            log_event(
                logger,
                logging.DEBUG,
                "task_pulled",
                queue=req.queue,
                worker_id=req.worker_id,
                worker_service=identity.service_name,
                count=len(tasks),
                task_ids=[t.task_id for t in tasks],
            )
        return tasks

    async def _authorize_receipt(self, task_id: str, req, identity: Identity) -> dict[str, str]:
        identity.queue_scopes("pull", req.queue)
        auth_fields = (
            "queue",
            "business_id",
            "worker_service",
            "recipient_service",
            "trace_id",
            "trigger_event_id",
            "depth",
        )
        raw_vals = await self.redis.hmget(self.redis_mgr.task_key(task_id), *auth_fields)
        snapshot = {
            field: _decode(val)
            for field, val in zip(auth_fields, raw_vals, strict=True)
            if val is not None
        }
        if snapshot and "queue" in snapshot:
            queue = snapshot["queue"]
            business = snapshot.get("business_id") or None
            service = snapshot.get("worker_service")
            recipient = snapshot.get("recipient_service")
        else:
            snapshot = {}
            async with self.session_factory() as session:
                row = await self._find_task_record(session, task_id)
            if row is None:
                raise HTTPException(409, "Task has no active lease")
            queue, business = row.queue, row.business_id
            service, recipient = row.worker_service, row.recipient_service
        identity.require("pull", business, queue)
        if (
            queue != req.queue
            or (service and service != identity.service_name)
            or (recipient and recipient != identity.service_name)
        ):
            raise forbidden()
        return snapshot

    def _lease_args(self, task_id: str, req, identity: Identity, now_ms: int) -> list:
        return [
            task_id,
            req.queue,
            identity.service_name,
            req.worker_id,
            req.lease_generation,
            now_ms,
        ]

    @staticmethod
    def _check_lease_result(
        value: int,
        *,
        action: str,
        task_id: str,
        req: Any,
        identity: Identity,
    ) -> None:
        if value == -1:
            log_event(
                logger,
                logging.WARNING,
                "lease_rejected",
                action=action,
                task_id=task_id,
                queue=req.queue,
                worker_id=req.worker_id,
                worker_service=identity.service_name,
                lease_generation=req.lease_generation,
                reason="worker_mismatch",
            )
            raise forbidden()
        if value == 0:
            log_event(
                logger,
                logging.WARNING,
                "lease_rejected",
                action=action,
                task_id=task_id,
                queue=req.queue,
                worker_id=req.worker_id,
                worker_service=identity.service_name,
                lease_generation=req.lease_generation,
                reason="lease_expired_or_missing",
            )
            raise HTTPException(409, "Task has no active lease for this execution")

    async def heartbeat(
        self,
        task_id: str,
        req: TaskHeartbeatRequest,
        *,
        identity: Identity,
        ip: str | None = None,
    ) -> TaskHeartbeatResponse:
        await self._authorize_receipt(task_id, req, identity)
        now_ms = _now_ms()
        value = int(
            await self.redis_mgr.get_script("heartbeat")(
                keys=[
                    self.redis_mgr.lease_key(req.queue),
                    self.redis_mgr.task_key(task_id),
                    self.redis_mgr.worker_key(req.queue, identity.service_name, req.worker_id),
                    self.redis_mgr.worker_index_key(),
                ],
                args=[
                    *self._lease_args(task_id, req, identity, now_ms),
                    (req.extend_seconds or 0) * 1000,
                    self.settings.default_lease_seconds * 1000,
                    self.settings.worker_heartbeat_ttl_seconds,
                    self._worker_activity_json(
                        req, identity, identity.queue_scopes("pull", req.queue), now_ms, ip
                    ),
                ],
            )
        )
        self._check_lease_result(value, action="heartbeat", task_id=task_id, req=req, identity=identity)
        log_event(
            logger,
            logging.DEBUG,
            "task_heartbeat",
            task_id=task_id,
            queue=req.queue,
            worker_id=req.worker_id,
            worker_service=identity.service_name,
            lease_generation=req.lease_generation,
        )
        return TaskHeartbeatResponse(
            task_id=task_id, lease_expire_at_ms=value, lease_generation=req.lease_generation
        )

    async def _find_task_record(
        self, session: AsyncSession, task_id: str, *, lock: bool = False
    ) -> TaskRecord | None:
        ts_ms = extract_uuid7_timestamp_ms(task_id)
        conditions = [TaskRecord.task_id == task_id]
        if ts_ms is not None:
            day_start, day_end = day_bounds_utc_naive(ts_ms)
            conditions.extend([TaskRecord.created_at >= day_start, TaskRecord.created_at < day_end])
        stmt = select(TaskRecord).where(*conditions)
        if lock:
            if session.get_bind().dialect.name == "sqlite":
                await session.execute(
                    update(TaskRecord).where(*conditions).values(task_id=TaskRecord.task_id)
                )
            stmt = stmt.with_for_update()
        return (await session.execute(stmt)).scalar_one_or_none()

    async def ack_task(
        self, task_id: str, req: TaskAckRequest, *, identity: Identity
    ) -> TaskAckResponse:
        snapshot = await self._authorize_receipt(task_id, req, identity)
        artifacts = [a.model_dump() for a in req.artifacts]
        emit_cfg: EmitEventPayload | None = req.emit_event
        emit_dict = emit_cfg.model_dump(mode="json") if emit_cfg is not None else None
        receipt_obj = (
            req.receipt
            if req.receipt is not None
            else (req.summary if req.summary else None)
        )
        receipt = {
            "worker_id": req.worker_id,
            "duration_ms": req.duration_ms,
            "summary": req.summary,
            "artifacts": artifacts,
            "extra": req.extra,
            "receipt": receipt_obj,
            "emit_event": emit_dict,
            "business_request_id": req.business_request_id,
            "suppress_default_event": req.suppress_default_event,
        }
        receipt_hash = _compute_receipt_hash(
            req.summary,
            artifacts,
            req.extra,
            receipt_obj,
            emit_dict,
            suppress_default_event=req.suppress_default_event,
            business_request_id=req.business_request_id,
        )
        now_ms = _now_ms()
        keys = [self.redis_mgr.lease_key(req.queue), self.redis_mgr.task_key(task_id)]
        args = self._lease_args(task_id, req, identity, now_ms)
        ack_args = [
            self.settings.task_hash_ttl_seconds,
            receipt_hash,
        ]
        trigger_event_id = snapshot.get("trigger_event_id") or None
        queue_binding: tuple[str, str] | None = None
        if emit_cfg is None and not req.suppress_default_event:
            queue_binding = await get_queue_binding(
                None,
                req.queue,
                cache=self.metadata_cache,
                session_factory=self.session_factory,
            )
        need_sync_db = emit_cfg is not None or queue_binding is not None or bool(trigger_event_id)

        if not need_sync_db:
            replayed_event_id: str | None = None
            replayed_trace_id: str | None = None
            replayed_dispatch_count = 0
            if snapshot:
                full_snapshot = await self.redis.hgetall(self.redis_mgr.task_key(task_id))
                result = int(
                    await self.redis_mgr.get_script("ack")(keys=keys, args=[*args, *ack_args, "0"])
                )
                self._check_lease_result(
                    result, action="ack", task_id=task_id, req=req, identity=identity
                )
                if result == 1:
                    await self._enqueue_terminal_flush(
                        task_id, full_snapshot, "SUCCEEDED", receipt, req.worker_id, now_ms
                    )
                    TASKS_ACKED.labels(queue=req.queue).inc()
                elif result == 2:
                    async with self.session_factory() as session:
                        ev = (
                            await session.scalars(
                                select(EventRecord).where(EventRecord.source_task_id == task_id)
                            )
                        ).one_or_none()
                        if ev is not None:
                            replayed_event_id = ev.event_id
                            replayed_trace_id = ev.trace_id
                            replayed_dispatch_count = len(ev.recipient_snapshot)
            else:
                async with self.session_factory() as session:
                    row = await self._find_task_record(session, task_id)
                    self._require_same_ack(row, req, identity, receipt_hash)
                    ev = (
                        await session.scalars(
                            select(EventRecord).where(EventRecord.source_task_id == task_id)
                        )
                    ).one_or_none()
                    if ev is not None:
                        replayed_event_id = ev.event_id
                        replayed_trace_id = ev.trace_id
                        replayed_dispatch_count = len(ev.recipient_snapshot)
                result = 2
            log_event(
                logger,
                logging.DEBUG,
                "task_acked",
                task_id=task_id,
                queue=req.queue,
                worker_id=req.worker_id,
                worker_service=identity.service_name,
                lease_generation=req.lease_generation,
                replayed=result == 2,
                event_id=replayed_event_id,
                dispatch_count=replayed_dispatch_count,
            )
            return TaskAckResponse(
                task_id=task_id,
                status="SUCCEEDED",
                lease_generation=req.lease_generation,
                replayed=result == 2,
                event_id=replayed_event_id,
                trace_id=replayed_trace_id,
                dispatch_count=replayed_dispatch_count,
            )

        # Synchronous DB path: either emits an Event or completes an event-triggered Task.
        if emit_cfg is not None:
            task_depth = int(snapshot.get("depth") or 0)
            if task_depth >= self.settings.max_event_depth:
                log_event(
                    logger,
                    logging.ERROR,
                    "event_depth_exceeded",
                    task_id=task_id,
                    queue=req.queue,
                    depth=task_depth,
                    max_event_depth=self.settings.max_event_depth,
                    event_type=emit_cfg.event_type,
                )
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Event depth {task_depth} exceeds maximum allowed depth {self.settings.max_event_depth}",
                )

        emitted_event_id: str | None = None
        emitted_event_type: str | None = emit_cfg.event_type if emit_cfg is not None else None
        emitted_trace_id: str | None = None
        dispatch_count = 0
        async with self.session_factory.begin() as session:
            row = await self._find_task_record(session, task_id, lock=True)
            if row is None:
                # Task may still be in AsyncFlusher buffer for standalone tasks that now emit an event.
                full_snapshot = await self.redis.hgetall(self.redis_mgr.task_key(task_id))
                if not full_snapshot:
                    raise HTTPException(409, "Task has no active lease")
                decoded, raw_payload = _decode_task_hash(full_snapshot)
                if decoded.get("queue") != req.queue:
                    raise HTTPException(409, "Task has no active lease")
                created_ms = int(
                    decoded.get("created_at_ms") or extract_uuid7_timestamp_ms(task_id) or now_ms
                )
                row = TaskRecord(
                    task_id=task_id,
                    queue=decoded["queue"],
                    priority=int(decoded.get("priority", 5)),
                    status="RUNNING",
                    idempotency_key=decoded.get("idempotency_key") or None,
                    payload=decode_redis_payload(raw_payload),
                    receipt=None,
                    retry_count=int(decoded.get("retry_count", 0)),
                    dlq_retry_count=int(decoded.get("dlq_retry_count", 0)),
                    worker_id=req.worker_id,
                    worker_service=identity.service_name,
                    scheduled_at=int(decoded.get("scheduled_at", created_ms)),
                    pulled_at=int(decoded["pulled_at"]) if decoded.get("pulled_at") else now_ms,
                    finished_at=None,
                    created_at=_ms_to_naive_utc(created_ms),
                    business_id=decoded.get("business_id") or None,
                    lease_generation=0,
                    lease_seconds=int(decoded["lease_ttl"]) if decoded.get("lease_ttl") else None,
                    max_retries=int(decoded["max_retries"]) if decoded.get("max_retries") else None,
                    trace_id=decoded.get("trace_id") or task_id,
                    trigger_event_id=decoded.get("trigger_event_id") or None,
                    depth=int(decoded.get("depth", 0)),
                    recipient_service=decoded.get("recipient_service") or None,
                    step=decoded.get("step") or None,
                )
                session.add(row)
                await session.flush()

            if row.queue != req.queue:
                raise HTTPException(409, "Task has no active lease")
            identity.require("pull", row.business_id, row.queue)
            if row.worker_service and row.worker_service != identity.service_name:
                raise forbidden()
            if emit_cfg is not None and row.depth >= self.settings.max_event_depth:
                log_event(
                    logger,
                    logging.ERROR,
                    "event_depth_exceeded",
                    task_id=task_id,
                    queue=req.queue,
                    depth=row.depth,
                    max_event_depth=self.settings.max_event_depth,
                    event_type=emit_cfg.event_type,
                )
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Event depth {row.depth} exceeds maximum allowed depth {self.settings.max_event_depth}",
                )

            replayed = row.status == "SUCCEEDED"
            if replayed:
                self._require_same_ack(row, req, identity, receipt_hash)
                emitted_trace_id = row.trace_id
                ev = (
                    await session.scalars(
                        select(EventRecord).where(EventRecord.source_task_id == task_id)
                    )
                ).one_or_none()
                if ev is not None:
                    emitted_event_id = ev.event_id
                    emitted_event_type = ev.event_type
                    emitted_trace_id = ev.trace_id
                    dispatch_count = len(ev.recipient_snapshot)
                elif emit_cfg is not None:
                    raise HTTPException(409, "Event record is missing")
                now_ms = row.finished_at or now_ms
            else:
                if (
                    row.status == "DEAD"
                    or row.lease_generation > req.lease_generation
                    or (
                        row.lease_generation == req.lease_generation
                        and (row.status != "RUNNING" or row.worker_id != req.worker_id)
                    )
                ):
                    log_event(
                        logger,
                        logging.WARNING,
                        "lease_rejected",
                        action="ack",
                        task_id=task_id,
                        queue=req.queue,
                        worker_id=req.worker_id,
                        worker_service=identity.service_name,
                        lease_generation=req.lease_generation,
                        reason="db_lease_mismatch",
                    )
                    raise HTTPException(409, "Task has no active lease for this execution")
                now_ms = _now_ms()
                active = await self.redis_mgr.get_script("check_lease")(
                    keys=keys,
                    args=self._lease_args(task_id, req, identity, now_ms),
                )
                self._check_lease_result(
                    int(active), action="ack", task_id=task_id, req=req, identity=identity
                )
                if emit_cfg is not None:
                    ev_biz = emit_cfg.business_id or row.business_id or identity.business_id
                    await resolve_event_emission(
                        session,
                        identity,
                        ev_biz,
                        emit_cfg.event_type,
                        cache=self.metadata_cache,
                        session_factory=self.session_factory,
                    )
                    emitted_event_id = uuid7(now_ms)
                    emitted_trace_id = row.trace_id or task_id
                    ev_artifacts = [a.model_dump() for a in emit_cfg.artifacts]
                    ev_hash = _compute_receipt_hash(
                        emit_cfg.summary, ev_artifacts, emit_cfg.extra
                    )
                    _, dispatch_count = await self._emit_event_in_tx(
                        session,
                        event_id=emitted_event_id,
                        business_id=ev_biz,
                        event_type=emit_cfg.event_type,
                        producer_service=identity.service_name,
                        producer_id=req.worker_id,
                        summary=emit_cfg.summary,
                        artifacts=ev_artifacts,
                        extra=emit_cfg.extra,
                        business_request_id=emit_cfg.business_request_id,
                        idempotency_key=None,
                        trace_id=emitted_trace_id,
                        parent_event_id=row.trigger_event_id,
                        source_task_id=task_id,
                        depth=row.depth,
                        now_ms=now_ms,
                        receipt_hash=ev_hash,
                    )
                elif queue_binding is not None and not req.suppress_default_event:
                    bound_biz, bound_event_type = queue_binding
                    cfg = await get_event_type(
                        session,
                        bound_biz,
                        bound_event_type,
                        cache=self.metadata_cache,
                        session_factory=self.session_factory,
                    )
                    if cfg is None or not cfg.enabled:
                        log_event(
                            logger,
                            logging.WARNING,
                            "queue_default_event_skipped_disabled",
                            task_id=task_id,
                            queue=req.queue,
                            business_id=bound_biz,
                            event_type=bound_event_type,
                        )
                        emitted_trace_id = row.trace_id
                    else:
                        if row.depth >= self.settings.max_event_depth:
                            log_event(
                                logger,
                                logging.ERROR,
                                "event_depth_exceeded",
                                task_id=task_id,
                                queue=req.queue,
                                depth=row.depth,
                                max_event_depth=self.settings.max_event_depth,
                                event_type=bound_event_type,
                            )
                            raise HTTPException(
                                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"Event depth {row.depth} exceeds maximum allowed depth {self.settings.max_event_depth}",
                            )
                        identity.require_any(
                            ("event_emit", "submit"), bound_biz, event_type=bound_event_type
                        )
                        emitted_event_id = uuid7(now_ms)
                        emitted_event_type = bound_event_type
                        emitted_trace_id = row.trace_id or task_id
                        auto_summary = (
                            req.summary
                            if req.summary
                            else (req.receipt if isinstance(req.receipt, dict) else {})
                        )
                        ev_hash = _compute_receipt_hash(
                            auto_summary, artifacts, req.extra
                        )
                        _, dispatch_count = await self._emit_event_in_tx(
                            session,
                            event_id=emitted_event_id,
                            business_id=bound_biz,
                            event_type=bound_event_type,
                            producer_service=identity.service_name,
                            producer_id=req.worker_id,
                            summary=auto_summary,
                            artifacts=artifacts,
                            extra=req.extra,
                            business_request_id=req.business_request_id,
                            idempotency_key=None,
                            trace_id=emitted_trace_id,
                            parent_event_id=row.trigger_event_id,
                            source_task_id=task_id,
                            depth=row.depth,
                            now_ms=now_ms,
                            receipt_hash=ev_hash,
                        )
                else:
                    emitted_trace_id = row.trace_id
                row.status = "SUCCEEDED"
                row.worker_id = req.worker_id
                row.worker_service = identity.service_name
                row.lease_generation = req.lease_generation
                if row.pulled_at is None:
                    row.pulled_at = now_ms
                row.finished_at = now_ms
                row.receipt = receipt

        await self.redis_mgr.get_script("ack")(
            keys=keys,
            args=[*self._lease_args(task_id, req, identity, now_ms), *ack_args, "1"],
        )
        if not replayed:
            TASKS_ACKED.labels(queue=req.queue).inc()
            if emitted_event_id is not None:
                log_event(
                    logger,
                    logging.INFO,
                    "task_event_emitted",
                    task_id=task_id,
                    event_id=emitted_event_id,
                    trace_id=emitted_trace_id,
                    event_type=emitted_event_type,
                    dispatch_count=dispatch_count,
                    worker_service=identity.service_name,
                )
        log_event(
            logger,
            logging.DEBUG,
            "task_acked",
            task_id=task_id,
            queue=req.queue,
            worker_id=req.worker_id,
            worker_service=identity.service_name,
            lease_generation=req.lease_generation,
            replayed=replayed,
            event_id=emitted_event_id,
            dispatch_count=dispatch_count,
        )
        return TaskAckResponse(
            task_id=task_id,
            status="SUCCEEDED",
            lease_generation=req.lease_generation,
            replayed=replayed,
            event_id=emitted_event_id,
            trace_id=emitted_trace_id,
            dispatch_count=dispatch_count,
        )

    @staticmethod
    def _require_same_ack(row, req: TaskAckRequest, identity: Identity, receipt_hash: str) -> None:
        if row is not None and row.worker_service and row.worker_service != identity.service_name:
            raise forbidden()
        if (
            row is None
            or row.status != "SUCCEEDED"
            or row.worker_service != identity.service_name
            or row.worker_id != req.worker_id
            or row.lease_generation != req.lease_generation
        ):
            raise HTTPException(409, "Task has no accepted ACK for this execution")
        receipt = row.receipt or {}
        if (
            _compute_receipt_hash(
                receipt.get("summary", {}),
                receipt.get("artifacts", []),
                receipt.get("extra", {}),
                receipt.get("receipt"),
                receipt.get("emit_event"),
                suppress_default_event=bool(receipt.get("suppress_default_event", False)),
                business_request_id=receipt.get("business_request_id"),
            )
            != receipt_hash
        ):
            log_event(
                logger,
                logging.WARNING,
                "receipt_conflict",
                task_id=row.task_id,
                queue=req.queue,
                worker_id=req.worker_id,
                worker_service=identity.service_name,
                lease_generation=req.lease_generation,
            )
            raise HTTPException(409, "ACK conflicts with the accepted result")

    async def nack_task(
        self, task_id: str, req: TaskNackRequest, *, identity: Identity
    ) -> TaskNackResponse:
        snapshot = await self._authorize_receipt(task_id, req, identity)
        receipt = {
            "worker_id": req.worker_id,
            "error_code": req.error_code,
            "error_message": req.error_message,
            "retryable": req.retryable,
        }

        async def transition():
            now_ms = _now_ms()
            result = await self.redis_mgr.get_script("nack")(
                keys=[
                    self.redis_mgr.lease_key(req.queue),
                    self.redis_mgr.task_key(task_id),
                    self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(task_id)),
                    self.redis_mgr.dlq_key(req.queue),
                ],
                args=[
                    *self._lease_args(task_id, req, identity, now_ms),
                    "1" if req.retryable else "0",
                    self.settings.retry_base_delay_ms,
                    self.settings.task_hash_ttl_seconds,
                    json.dumps(receipt, ensure_ascii=False, separators=(",", ":")),
                ],
            )
            outcome, retry_count, timestamp = _decode(result[0]), int(result[1]), int(result[2])
            if outcome == "FORBIDDEN":
                log_event(
                    logger,
                    logging.WARNING,
                    "lease_rejected",
                    action="nack",
                    task_id=task_id,
                    queue=req.queue,
                    worker_id=req.worker_id,
                    worker_service=identity.service_name,
                    lease_generation=req.lease_generation,
                    reason="worker_mismatch",
                )
                raise forbidden()
            if outcome == "IGNORED":
                log_event(
                    logger,
                    logging.WARNING,
                    "lease_rejected",
                    action="nack",
                    task_id=task_id,
                    queue=req.queue,
                    worker_id=req.worker_id,
                    worker_service=identity.service_name,
                    lease_generation=req.lease_generation,
                    reason="lease_expired_or_missing",
                )
                raise HTTPException(409, "Task has no active lease for this execution")
            return outcome, retry_count, timestamp

        is_event_triggered = bool(snapshot.get("trigger_event_id"))
        if is_event_triggered:
            async with self.session_factory.begin() as session:
                row = await self._find_task_record(session, task_id, lock=True)
                if (
                    row is None
                    or row.status in ("SUCCEEDED", "DEAD")
                    or row.lease_generation > req.lease_generation
                    or (
                        row.lease_generation == req.lease_generation
                        and (row.status != "RUNNING" or row.worker_id != req.worker_id)
                    )
                ):
                    log_event(
                        logger,
                        logging.WARNING,
                        "lease_rejected",
                        action="nack",
                        task_id=task_id,
                        queue=req.queue,
                        worker_id=req.worker_id,
                        worker_service=identity.service_name,
                        lease_generation=req.lease_generation,
                        reason="db_lease_mismatch",
                    )
                    raise HTTPException(409, "Task has no active lease for this execution")
                outcome, retry_count, timestamp = await transition()
                row.worker_id = req.worker_id
                row.worker_service = identity.service_name
                row.lease_generation = req.lease_generation
                row.retry_count = retry_count
                row.receipt = receipt
                if outcome == "DEAD":
                    row.status = "DEAD"
                    row.finished_at = timestamp
                else:
                    row.status = "DELAYED"
                    row.scheduled_at = timestamp
        else:
            full_snapshot = (
                await self.redis.hgetall(self.redis_mgr.task_key(task_id)) if snapshot else {}
            )
            outcome, retry_count, timestamp = await transition()
            if outcome == "DEAD":
                await self._enqueue_terminal_flush(
                    task_id, full_snapshot, "DEAD", receipt, req.worker_id, timestamp, retry_count
                )
        TASKS_NACKED.labels(queue=req.queue, outcome=outcome).inc()
        log_event(
            logger,
            logging.WARNING,
            "task_nacked",
            task_id=task_id,
            queue=req.queue,
            worker_id=req.worker_id,
            worker_service=identity.service_name,
            lease_generation=req.lease_generation,
            outcome=outcome,
            retry_count=retry_count,
            error_code=req.error_code,
            retryable=req.retryable,
        )
        if outcome == "DEAD":
            log_event(
                logger,
                logging.INFO,
                "task_dead",
                task_id=task_id,
                queue=req.queue,
                worker_id=req.worker_id,
                retry_count=retry_count,
                reason="nack",
            )
        return TaskNackResponse(
            task_id=task_id,
            outcome=outcome,
            retry_count=retry_count,
            next_run_at_ms=timestamp if outcome == "RETRY" else None,
        )

    async def _enqueue_terminal_flush(
        self,
        task_id: str,
        snapshot: dict[Any, Any],
        final_status: str,
        receipt_dict: dict[str, Any],
        worker_id: str,
        finished_at_ms: int,
        retry_count: int | None = None,
    ) -> None:
        decoded, raw_payload = _decode_task_hash(snapshot)
        created_ms = int(
            decoded.get("created_at_ms") or extract_uuid7_timestamp_ms(task_id) or finished_at_ms
        )
        rc = retry_count if retry_count is not None else int(decoded.get("retry_count", 0))
        await self.flusher.enqueue(
            {
                "task_id": task_id,
                "queue": decoded.get("queue", "default"),
                "priority": int(decoded.get("priority", 5)),
                "status": final_status,
                "idempotency_key": decoded.get("idempotency_key") or None,
                "payload": decode_redis_payload(raw_payload),
                "receipt": receipt_dict,
                "retry_count": rc,
                "dlq_retry_count": int(decoded.get("dlq_retry_count", 0)),
                "worker_id": worker_id,
                "worker_service": decoded.get("worker_service") or None,
                "business_id": decoded.get("business_id") or None,
                "lease_generation": int(decoded.get("lease_generation", 0)),
                "lease_seconds": int(decoded["lease_ttl"]) if decoded.get("lease_ttl") else None,
                "max_retries": int(decoded["max_retries"]) if decoded.get("max_retries") else None,
                "trace_id": decoded.get("trace_id") or task_id,
                "trigger_event_id": decoded.get("trigger_event_id") or None,
                "depth": int(decoded.get("depth", 0)),
                "recipient_service": decoded.get("recipient_service") or None,
                "step": decoded.get("step") or None,
                "scheduled_at": int(decoded.get("scheduled_at", created_ms)),
                "pulled_at": int(decoded["pulled_at"]) if decoded.get("pulled_at") else None,
                "finished_at": finished_at_ms,
                "created_at": _ms_to_naive_utc(created_ms),
            }
        )

    def _row_to_detail(self, row: TaskRecord) -> TaskDetailResponse:
        return TaskDetailResponse(
            task_id=row.task_id,
            queue=row.queue,
            priority=row.priority,
            status=row.status,
            payload=row.payload,
            receipt=row.receipt,
            retry_count=row.retry_count,
            dlq_retry_count=row.dlq_retry_count,
            worker_id=row.worker_id,
            scheduled_at_ms=row.scheduled_at,
            pulled_at_ms=row.pulled_at,
            finished_at_ms=row.finished_at,
            created_at=row.created_at,
            source="db",
            business_id=row.business_id,
            lease_generation=row.lease_generation,
            trace_id=row.trace_id,
            trigger_event_id=row.trigger_event_id,
            depth=row.depth,
            recipient_service=row.recipient_service,
            step=row.step,
            rerun_of_task_id=row.rerun_of_task_id,
        )

    async def _get_task(self, task_id: str) -> TaskDetailResponse:
        raw = await self.redis.hgetall(self.redis_mgr.task_key(task_id))
        if raw:
            d, raw_payload = _decode_task_hash(raw)
            redis_status = d["status"]
            redis_gen = int(d.get("lease_generation", 0))
            db_row = None
            if redis_status in ("SUCCEEDED", "DEAD") or d.get("trigger_event_id"):
                async with self.session_factory() as session:
                    db_row = await self._find_task_record(session, task_id)
                if db_row is not None and (
                    (
                        db_row.status in ("SUCCEEDED", "DEAD")
                        and db_row.lease_generation >= redis_gen
                    )
                    or db_row.lease_generation > redis_gen
                ):
                    return self._row_to_detail(db_row)
            created_ms = int(d.get("created_at_ms") or extract_uuid7_timestamp_ms(task_id) or 0)
            if db_row is not None and redis_status in ("SUCCEEDED", "DEAD"):
                detail = self._row_to_detail(db_row)
                return detail.model_copy(
                    update={
                        "status": redis_status,
                        "worker_id": d.get("worker_id") or detail.worker_id,
                        "finished_at_ms": (
                            int(d["finished_at"])
                            if d.get("finished_at")
                            else detail.finished_at_ms
                        ),
                        "lease_generation": max(redis_gen, detail.lease_generation),
                        "source": "redis",
                    }
                )
            return TaskDetailResponse(
                task_id=task_id,
                queue=d["queue"],
                priority=int(d.get("priority", 5)),
                status=d["status"],
                payload=decode_redis_payload(raw_payload),
                receipt=json.loads(d["receipt"]) if d.get("receipt") else None,
                retry_count=int(d.get("retry_count", 0)),
                dlq_retry_count=int(d.get("dlq_retry_count", 0)),
                worker_id=d.get("worker_id") or None,
                scheduled_at_ms=int(d.get("scheduled_at", created_ms)),
                pulled_at_ms=int(d["pulled_at"]) if d.get("pulled_at") else None,
                finished_at_ms=int(d["finished_at"]) if d.get("finished_at") else None,
                created_at=_ms_to_naive_utc(created_ms) if created_ms else None,
                source="redis",
                business_id=d.get("business_id") or None,
                lease_generation=int(d.get("lease_generation", 0)),
                trace_id=d.get("trace_id") or None,
                trigger_event_id=d.get("trigger_event_id") or None,
                depth=int(d.get("depth", 0)),
                recipient_service=d.get("recipient_service") or None,
                step=d.get("step") or None,
                rerun_of_task_id=d.get("rerun_of_task_id") or None,
            )

        # Fallback to MySQL with UUIDv7 partition pruning
        async with self.session_factory() as session:
            row = await self._find_task_record(session, task_id)
            if row is None:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")
            return self._row_to_detail(row)

    async def get_task(self, task_id: str, identity: Identity) -> TaskDetailResponse:
        identity.scopes("task_read")
        detail = await self._get_task(task_id)
        identity.require("task_read", detail.business_id, detail.queue)
        return detail

    async def list_tasks(
        self,
        identity: Identity,
        queue: str | None = None,
        status_filter: str | None = None,
        worker_id: str | None = None,
        business_id: str | None = None,
        trace_id: str | None = None,
        trigger_event_id: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> TaskListResponse:
        now_utc = datetime.now(UTC).replace(tzinfo=None)
        eff_end = _naive_utc(end_time) if end_time is not None else now_utc
        eff_start = (
            _naive_utc(start_time) if start_time is not None else eff_end - timedelta(hours=24)
        )
        if eff_start > eff_end:
            raise HTTPException(status_code=400, detail="start_time must precede end_time")
        if (eff_end - eff_start) > timedelta(days=self.settings.max_query_span_days):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Query time span cannot exceed {self.settings.max_query_span_days} days",
            )

        if queue:
            identity.queue_scopes("task_read", queue)
        conditions = [
            TaskRecord.created_at >= eff_start,
            TaskRecord.created_at <= eff_end,
            identity.condition(
                "task_read",
                business=TaskRecord.business_id,
                queue=TaskRecord.queue,
            ),
        ]
        if queue:
            conditions.append(TaskRecord.queue == queue)
        if status_filter:
            conditions.append(TaskRecord.status == status_filter)
        if worker_id:
            conditions.append(TaskRecord.worker_id == worker_id)
        if business_id:
            conditions.append(TaskRecord.business_id == business_id)
        if trace_id:
            conditions.append(TaskRecord.trace_id == trace_id)
        if trigger_event_id:
            conditions.append(TaskRecord.trigger_event_id == trigger_event_id)
        if cursor:
            c_time, c_tid = _decode_cursor(cursor)
            conditions.append(
                or_(
                    TaskRecord.created_at < c_time,
                    and_(TaskRecord.created_at == c_time, TaskRecord.task_id < c_tid),
                )
            )

        stmt = (
            select(TaskRecord)
            .where(*conditions)
            .order_by(desc(TaskRecord.created_at), desc(TaskRecord.task_id))
            .limit(limit + 1)
        )
        async with self.session_factory() as session:
            rows = (await session.execute(stmt)).scalars().all()

        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [self._row_to_detail(r) for r in page_rows]
        next_cursor = (
            _encode_cursor(page_rows[-1].created_at, page_rows[-1].task_id) if has_more else None
        )
        return TaskListResponse(items=items, next_cursor=next_cursor)

    async def _scoped_details(self, ids, scopes, queue: str):
        seen = set()
        for tid in ids:
            task_id = _decode(tid)
            if task_id in seen:
                continue
            seen.add(task_id)
            try:
                detail = await self._get_task(task_id)
            except HTTPException as exc:
                if exc.status_code != 404:
                    raise
                continue
            if detail.queue == queue and any(
                not grant.business_id or detail.business_id == grant.business_id for grant in scopes
            ):
                yield detail

    async def _count_scoped_task_ids(
        self,
        task_ids: list[Any],
        businesses: set[str],
        queue: str,
        *,
        required_status: str | None = None,
    ) -> int:
        if not task_ids:
            return 0
        deduped: list[str] = []
        seen: set[str] = set()
        for raw_tid in task_ids:
            tid = _decode(raw_tid)
            if tid not in seen:
                seen.add(tid)
                deduped.append(tid)

        count = 0
        missing_tids: list[str] = []
        chunk_size = 200
        fields = ("queue", "business_id", "status") if required_status else ("queue", "business_id")
        for start in range(0, len(deduped), chunk_size):
            chunk = deduped[start : start + chunk_size]
            async with self.redis.pipeline(transaction=False) as pipe:
                for tid in chunk:
                    pipe.hmget(self.redis_mgr.task_key(tid), *fields)
                rows = await pipe.execute()
            for tid, vals in zip(chunk, rows, strict=True):
                q_raw, biz_raw = vals[0], vals[1]
                if q_raw is None:
                    missing_tids.append(tid)
                elif (
                    _decode(q_raw) == queue
                    and biz_raw is not None
                    and _decode(biz_raw) in businesses
                    and (
                        required_status is None
                        or (vals[2] is not None and _decode(vals[2]) == required_status)
                    )
                ):
                    count += 1

        if missing_tids:
            async with self.session_factory() as session:
                conds = [TaskRecord.task_id.in_(missing_tids)]
                ts_list = [extract_uuid7_timestamp_ms(tid) for tid in missing_tids]
                if all(ts is not None for ts in ts_list):
                    min_start, _ = day_bounds_utc_naive(
                        min(ts for ts in ts_list if ts is not None)
                    )
                    _, max_end = day_bounds_utc_naive(
                        max(ts for ts in ts_list if ts is not None)
                    )
                    conds.extend(
                        [TaskRecord.created_at >= min_start, TaskRecord.created_at < max_end]
                    )
                if required_status is not None:
                    db_rows = (
                        await session.execute(
                            select(TaskRecord.queue, TaskRecord.business_id, TaskRecord.status).where(
                                *conds
                            )
                        )
                    ).all()
                    for row_queue, row_biz, row_status in db_rows:
                        if (
                            row_queue == queue
                            and row_biz in businesses
                            and row_status == required_status
                        ):
                            count += 1
                else:
                    db_rows = (
                        await session.execute(
                            select(TaskRecord.queue, TaskRecord.business_id).where(*conds)
                        )
                    ).all()
                    for row_queue, row_biz in db_rows:
                        if row_queue == queue and row_biz in businesses:
                            count += 1
        return count

    async def _queue_business_owners(self, queues: list[str]) -> dict[str, str | None]:
        if not queues:
            return {}
        owners: dict[str, str | None] = {}
        remaining: list[str] = []
        if len(queues) > 1:
            async with self.session_factory() as session:
                sub_rows = (
                    await session.execute(
                        select(SubscriptionQueue.queue, SubscriptionQueue.business_id).where(
                            SubscriptionQueue.queue.in_(queues)
                        )
                    )
                ).all()
                for q_name, biz_id in sub_rows:
                    owners[q_name] = biz_id
            remaining = [q for q in queues if q not in owners]
        else:
            queue = queues[0]
            sub_owner = await get_subscription_queue(
                queue, cache=self.metadata_cache, session_factory=self.session_factory
            )
            if sub_owner is not None:
                owners[queue] = sub_owner[0]
            else:
                remaining.append(queue)
        if remaining:
            async with self.session_factory() as session:
                rows = (
                    await session.execute(
                        select(QueueRecord.queue, QueueRecord.business_id).where(
                            QueueRecord.queue.in_(remaining)
                        )
                    )
                ).all()
                for q_name, biz_id in rows:
                    owners[q_name] = biz_id
            for queue in remaining:
                owners.setdefault(queue, None)
        return owners

    @staticmethod
    def _count_workers_for_queue(
        workers: list[dict], queue: str, businesses: set[str]
    ) -> int:
        return sum(
            worker["queue"] == queue
            and ("" in businesses or bool(businesses.intersection(worker["business_ids"])))
            for worker in workers
        )

    async def _resolve_queue_type(self, queue: str) -> QueueType:
        is_event = await is_subscription_target_queue(
            None, queue, cache=self.metadata_cache, session_factory=self.session_factory
        )
        if is_event:
            return "event"
        async with self.session_factory() as session:
            has_cron = (
                await session.scalar(
                    select(CronJob.id).where(CronJob.queue == queue).limit(1)
                )
                is not None
            )
        return "cron" if has_cron else "task"

    async def get_queue_stats(
        self,
        queue: str,
        identity: Identity,
        *,
        _workers: list[dict] | None = None,
        _owner_business: str | None = None,
        _owner_resolved: bool = False,
        _queue_type: QueueType | None = None,
    ) -> QueueStatsResponse:
        scopes = identity.queue_scopes("monitor", queue)
        businesses = {g.business_id for g in scopes}
        if "" in businesses:
            use_fast_path = True
            always_zero = False
        else:
            owner_biz = (
                _owner_business
                if _owner_resolved
                else (await self._queue_business_owners([queue])).get(queue)
            )
            if owner_biz is not None:
                use_fast_path = owner_biz in businesses
                always_zero = not use_fast_path
            else:
                use_fast_path = False
                always_zero = False

        if always_zero:
            counts = [0, 0, 0]
        elif use_fast_path:
            async with self.redis.pipeline(transaction=False) as pipe:
                pipe.zcard(self.redis_mgr.ready_key(queue))
                pipe.zcard(self.redis_mgr.lease_key(queue))
                pipe.llen(self.redis_mgr.dlq_key(queue))
                counts = await pipe.execute()
        else:
            async with self.redis.pipeline(transaction=False) as pipe:
                pipe.zrange(self.redis_mgr.ready_key(queue), 0, -1)
                pipe.zrange(self.redis_mgr.lease_key(queue), 0, -1)
                pipe.lrange(self.redis_mgr.dlq_key(queue), 0, -1)
                id_lists = await pipe.execute()
            counts = [
                await self._count_scoped_task_ids(
                    ids,
                    businesses,
                    queue,
                    required_status="DEAD" if idx == 2 else None,
                )
                for idx, ids in enumerate(id_lists)
            ]

        workers = _workers if _workers is not None else await self.worker_activity(queue)
        worker_count = self._count_workers_for_queue(workers, queue, businesses)
        resolved_type: QueueType = (
            _queue_type if _queue_type is not None else await self._resolve_queue_type(queue)
        )
        return QueueStatsResponse(
            queue=queue,
            queue_type=resolved_type,
            ready_count=counts[0],
            running_count=counts[1],
            dlq_count=counts[2],
            worker_count=worker_count,
        )

    async def sync_queue_config(self, row: QueueRecord) -> None:
        await self.redis.hset(
            self.redis_mgr.queue_config_key(row.queue),
            mapping={
                "paused": "1" if row.paused else "0",
                "default_max_retries": (
                    "" if row.default_max_retries is None else str(row.default_max_retries)
                ),
                "default_lease_seconds": (
                    "" if row.default_lease_seconds is None else str(row.default_lease_seconds)
                ),
            },
        )

    async def delete_queue_config(self, queue: str) -> None:
        pipe = self.redis.pipeline(transaction=False)
        pipe.delete(self.redis_mgr.queue_config_key(queue))
        pipe.srem(self.redis_mgr.active_queues_key(), queue)
        await pipe.execute()

    async def sync_all_queue_configs(self) -> None:
        async with self.session_factory() as session:
            rows = (await session.scalars(select(QueueRecord))).all()
        for row in rows:
            await self.sync_queue_config(row)

    async def _read_queue_config(self, queue: str) -> dict[str, str]:
        raw = await self.redis.hgetall(self.redis_mgr.queue_config_key(queue))
        return {_decode(k): _decode(v) for k, v in raw.items()}

    async def list_queues_stats(
        self,
        identity: Identity,
        *,
        queue_type: QueueType | None = None,
        _known_queues: set[str] | None = None,
        _event_queues: set[str] | None = None,
        _cron_queues: set[str] | None = None,
    ) -> list[QueueStatsResponse]:
        scopes = identity.scopes("monitor")
        raw_active = await self.redis.smembers(self.redis_mgr.active_queues_key())
        candidates: set[str] = {_decode(raw_queue) for raw_queue in raw_active}
        sub_owners_map: dict[str, str] = {}
        queue_owners_map: dict[str, str | None] = {}
        owners_loaded = False
        if _known_queues is not None and _event_queues is not None and _cron_queues is not None:
            candidates.update(_known_queues)
            event_queues = _event_queues
            cron_queues = _cron_queues
        else:
            async with self.session_factory() as session:
                queue_rows = (
                    await session.execute(select(QueueRecord.queue, QueueRecord.business_id))
                ).all()
                for q_name, biz_id in queue_rows:
                    if q_name:
                        candidates.add(q_name)
                        queue_owners_map[q_name] = biz_id
                event_sub_rows = (
                    await session.scalars(select(EventSubscription.queue).distinct())
                ).all()
                candidates.update(q for q in event_sub_rows if q)
                cron_rows = (
                    await session.scalars(select(CronJob.queue).distinct())
                ).all()
                cron_queues = {q for q in cron_rows if q}
                candidates.update(cron_queues)
                sub_rows = (
                    await session.execute(
                        select(SubscriptionQueue.queue, SubscriptionQueue.business_id)
                    )
                ).all()
                event_queues = set()
                for q_name, biz_id in sub_rows:
                    if q_name:
                        event_queues.add(q_name)
                        candidates.add(q_name)
                        sub_owners_map[q_name] = biz_id
            owners_loaded = True
        for grant in scopes:
            if grant.queue:
                candidates.add(grant.queue)
        allowed = sorted(
            q
            for q in candidates
            if any(not g.queue or g.queue == q for g in scopes)
            and (
                queue_type is None
                or _classify_queue_type(q, event_queues, cron_queues) == queue_type
            )
        )
        if not allowed:
            return []

        all_workers = await self.worker_activity(None)
        workers_by_queue: dict[str, list[dict]] = {}
        for worker in all_workers:
            workers_by_queue.setdefault(worker["queue"], []).append(worker)

        businesses_by_queue = {
            q: {g.business_id for g in identity.queue_scopes("monitor", q)} for q in allowed
        }
        need_owner = [q for q in allowed if "" not in businesses_by_queue[q]]
        if not need_owner:
            owners: dict[str, str | None] = {}
        elif owners_loaded:
            owners = {
                q: sub_owners_map[q] if q in sub_owners_map else queue_owners_map.get(q)
                for q in need_owner
            }
        else:
            owners = await self._queue_business_owners(need_owner)

        fast_queues: list[tuple[str, set[str]]] = []
        fast_counts: dict[str, list[int]] = {}

        for q in allowed:
            businesses = businesses_by_queue[q]
            owner_biz = owners.get(q)
            if "" in businesses or (owner_biz is not None and owner_biz in businesses):
                fast_queues.append((q, businesses))
            elif owner_biz is not None:
                fast_counts[q] = [0, 0, 0]

        if fast_queues:
            async with self.redis.pipeline(transaction=False) as pipe:
                for q, _ in fast_queues:
                    pipe.zcard(self.redis_mgr.ready_key(q))
                    pipe.zcard(self.redis_mgr.lease_key(q))
                    pipe.llen(self.redis_mgr.dlq_key(q))
                raw_counts = await pipe.execute()
            for idx, (q, _) in enumerate(fast_queues):
                fast_counts[q] = [
                    raw_counts[idx * 3],
                    raw_counts[idx * 3 + 1],
                    raw_counts[idx * 3 + 2],
                ]

        results: list[QueueStatsResponse] = []
        for q in allowed:
            q_workers = workers_by_queue.get(q, [])
            q_type: QueueType = _classify_queue_type(q, event_queues, cron_queues)
            if q in fast_counts:
                businesses = businesses_by_queue[q]
                c = fast_counts[q]
                results.append(
                    QueueStatsResponse(
                        queue=q,
                        queue_type=q_type,
                        ready_count=c[0],
                        running_count=c[1],
                        dlq_count=c[2],
                        worker_count=self._count_workers_for_queue(q_workers, q, businesses),
                    )
                )
            else:
                results.append(
                    await self.get_queue_stats(
                        q,
                        identity,
                        _workers=q_workers,
                        _owner_business=owners.get(q),
                        _owner_resolved=True,
                        _queue_type=q_type,
                    )
                )
        return results

    async def _prune_dlq_entries(
        self,
        queue: str,
        stale_ids: Iterable[str],
        duplicate_counts: dict[str, int] | None = None,
    ) -> int:
        stale_set = {tid for tid in stale_ids if tid}
        dedup_items = [
            (tid, excess)
            for tid, excess in (duplicate_counts or {}).items()
            if tid and tid not in stale_set and excess > 0
        ]
        if not stale_set and not dedup_items:
            return 0
        script = self.redis_mgr.get_script("prune_dlq_entry")
        dlq_key = self.redis_mgr.dlq_key(queue)
        async with self.redis.pipeline(transaction=False) as pipe:
            for tid in stale_set:
                await script(
                    keys=[dlq_key, self.redis_mgr.task_key(tid)],
                    args=[tid, queue, "stale", "0"],
                    client=pipe,
                )
            for tid, excess in dedup_items:
                await script(
                    keys=[dlq_key, self.redis_mgr.task_key(tid)],
                    args=[tid, queue, "dedup", str(excess)],
                    client=pipe,
                )
            results = await pipe.execute()
        return sum(int(res or 0) for res in results)

    async def reconcile_dlq_queue(
        self, queue: str, *, max_scan: int | None = None
    ) -> int:
        key = self.redis_mgr.dlq_key(queue)
        stop = max_scan - 1 if max_scan is not None else -1
        raw_ids = await self.redis.lrange(key, 0, stop)
        if not raw_ids:
            return 0

        counts: dict[str, int] = {}
        for raw_tid in raw_ids:
            tid = _decode(raw_tid)
            counts[tid] = counts.get(tid, 0) + 1

        unique_ids = list(counts.keys())
        stale_ids: set[str] = set()
        missing_tids: list[str] = []

        chunk_size = 200
        for start in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[start : start + chunk_size]
            async with self.redis.pipeline(transaction=False) as pipe:
                for tid in chunk:
                    pipe.hmget(self.redis_mgr.task_key(tid), "status", "queue")
                rows = await pipe.execute()
            for tid, vals in zip(chunk, rows, strict=True):
                st_raw, q_raw = vals[0], vals[1]
                if st_raw is None:
                    missing_tids.append(tid)
                elif _decode(st_raw) != "DEAD" or (q_raw is not None and _decode(q_raw) != queue):
                    stale_ids.add(tid)

        if missing_tids:
            db_map: dict[str, tuple[str, str]] = {}
            db_chunk_size = 500
            async with self.session_factory() as session:
                for start in range(0, len(missing_tids), db_chunk_size):
                    chunk = missing_tids[start : start + db_chunk_size]
                    conds = [TaskRecord.task_id.in_(chunk)]
                    ts_list = [extract_uuid7_timestamp_ms(tid) for tid in chunk]
                    if all(ts is not None for ts in ts_list):
                        min_start, _ = day_bounds_utc_naive(
                            min(ts for ts in ts_list if ts is not None)
                        )
                        _, max_end = day_bounds_utc_naive(
                            max(ts for ts in ts_list if ts is not None)
                        )
                        conds.extend(
                            [TaskRecord.created_at >= min_start, TaskRecord.created_at < max_end]
                        )
                    db_rows = (
                        await session.execute(
                            select(TaskRecord.task_id, TaskRecord.queue, TaskRecord.status).where(
                                *conds
                            )
                        )
                    ).all()
                    for row_tid, row_queue, row_status in db_rows:
                        db_map[row_tid] = (row_queue, row_status)
            for tid in missing_tids:
                if tid not in db_map or db_map[tid] != (queue, "DEAD"):
                    stale_ids.add(tid)

        duplicate_counts = {
            tid: cnt - 1
            for tid, cnt in counts.items()
            if cnt > 1 and tid not in stale_ids
        }
        return await self._prune_dlq_entries(queue, stale_ids, duplicate_counts)

    async def reconcile_all_dlq_queues(
        self, *, max_scan_per_queue: int | None = None
    ) -> dict[str, int]:
        raw_active = await self.redis.smembers(self.redis_mgr.active_queues_key())
        candidates: set[str] = {_decode(raw_q) for raw_q in (raw_active or ())}
        async with self.session_factory() as session:
            queue_rows = (await session.scalars(select(QueueRecord.queue))).all()
        candidates.update(q for q in queue_rows if q)
        if not candidates:
            return {}

        sorted_queues = sorted(candidates)
        async with self.redis.pipeline(transaction=False) as pipe:
            for q in sorted_queues:
                pipe.llen(self.redis_mgr.dlq_key(q))
            lengths = await pipe.execute()

        removed_by_queue: dict[str, int] = {}
        for q, length in zip(sorted_queues, lengths, strict=True):
            if not length:
                continue
            removed = await self.reconcile_dlq_queue(q, max_scan=max_scan_per_queue)
            if removed > 0:
                removed_by_queue[q] = removed

        if removed_by_queue:
            log_event(
                logger,
                logging.INFO,
                "dlq_reconciled",
                total_removed=sum(removed_by_queue.values()),
                queues=removed_by_queue,
            )
        return removed_by_queue

    async def list_dlq(
        self, queue: str, limit: int, identity: Identity
    ) -> list[TaskDetailResponse]:
        scopes = identity.queue_scopes("dlq_read", queue)
        return await self._visible_dlq(queue, limit, scopes)

    async def _visible_dlq(self, queue: str, limit: int, scopes) -> list[TaskDetailResponse]:
        key = self.redis_mgr.dlq_key(queue)
        results: list[TaskDetailResponse] = []
        seen_ids: set[str] = set()
        stale_ids: set[str] = set()
        duplicate_counts: dict[str, int] = {}

        total_len = await self.redis.llen(key)
        for offset in range(0, total_len, 100):
            ids = await self.redis.lrange(key, offset, offset + 99)
            for raw_tid in ids:
                task_id = _decode(raw_tid)
                if task_id in seen_ids:
                    duplicate_counts[task_id] = duplicate_counts.get(task_id, 0) + 1
                    continue
                seen_ids.add(task_id)
                try:
                    detail = await self._get_task(task_id)
                except HTTPException as exc:
                    if exc.status_code != 404:
                        raise
                    stale_ids.add(task_id)
                    continue
                if detail.queue != queue or detail.status != "DEAD":
                    stale_ids.add(task_id)
                    continue
                if any(
                    not grant.business_id or detail.business_id == grant.business_id
                    for grant in scopes
                ):
                    results.append(detail)
                    if len(results) == limit:
                        break
            if len(results) == limit:
                break

        if stale_ids or duplicate_counts:
            await self._prune_dlq_entries(queue, stale_ids, duplicate_counts)
        return results

    async def retry_task(
        self, task_id: str, req: TaskRetryRequest, identity: Identity
    ) -> TaskSubmitResponse:
        detail = await self.get_task(task_id, identity)
        identity.require("task_retry", detail.business_id, detail.queue)
        return await self._retry_task(detail, req)

    async def _retry_task(
        self, detail: TaskDetailResponse, req: TaskRetryRequest
    ) -> TaskSubmitResponse:
        if detail.status != "DEAD" and not (
            detail.status == "SUCCEEDED" and not detail.trigger_event_id
        ):
            raise HTTPException(409, f"Cannot retry task in status {detail.status}")
        task_id = detail.task_id
        now_ms = _now_ms()
        priority = req.priority if req.priority is not None else detail.priority
        payload = req.payload if req.payload is not None else detail.payload
        scheduled_at = now_ms + req.delay_seconds * 1000
        created_ms = extract_uuid7_timestamp_ms(task_id) or int(
            detail.created_at.replace(tzinfo=UTC).timestamp() * 1000
        )
        async with self.session_factory.begin() as session:
            row = await self._find_task_record(session, task_id, lock=True)
            if row is not None and detail.trigger_event_id and row.status != "DEAD":
                raise HTTPException(409, f"Cannot retry task in status {row.status}")
            current_dlq_retries = (
                row.dlq_retry_count if row is not None else detail.dlq_retry_count
            )
            next_dlq_retry_count = (
                current_dlq_retries + 1 if detail.status == "DEAD" else current_dlq_retries
            )
            fields = build_task_hash_fields(
                queue=detail.queue,
                priority=priority,
                payload_value=self._encode_payload(payload),
                scheduled_at=scheduled_at,
                max_retries=row.max_retries if row and row.max_retries is not None else None,
                lease_ttl=row.lease_seconds if row and row.lease_seconds is not None else None,
                dlq_retry_count=next_dlq_retry_count,
                lease_generation=detail.lease_generation + 1,
                business_id=detail.business_id,
                trace_id=detail.trace_id,
                trigger_event_id=detail.trigger_event_id,
                depth=detail.depth,
                step=detail.step,
                recipient_service=detail.recipient_service,
                rerun_of_task_id=detail.rerun_of_task_id,
                artifacts_json=(
                    json.dumps(detail.payload.get("artifacts", []))
                    if detail.trigger_event_id
                    else None
                ),
            )
            _, new_status, enqueued = await self._enqueue_task(
                task_id,
                detail.queue,
                priority,
                now_ms,
                scheduled_at,
                fields,
                mode="retry",
            )
            if not enqueued:
                raise HTTPException(409, f"Cannot retry task in status {new_status}")
            if row:
                row.status, row.priority, row.payload, row.scheduled_at = (
                    new_status,
                    priority,
                    payload,
                    scheduled_at,
                )
                row.worker_id = row.worker_service = row.pulled_at = row.finished_at = None
                row.retry_count = 0
                row.dlq_retry_count = next_dlq_retry_count
                row.lease_generation = detail.lease_generation + 1
            else:
                session.add(
                    TaskRecord(
                        task_id=task_id,
                        queue=detail.queue,
                        status=new_status,
                        priority=priority,
                        payload=payload,
                        receipt=detail.receipt,
                        idempotency_key=None,
                        retry_count=0,
                        dlq_retry_count=next_dlq_retry_count,
                        scheduled_at=scheduled_at,
                        created_at=_ms_to_naive_utc(created_ms),
                        business_id=detail.business_id,
                        trace_id=detail.trace_id,
                        trigger_event_id=detail.trigger_event_id,
                        depth=detail.depth,
                        lease_generation=detail.lease_generation + 1,
                    )
                )
        log_event(
            logger,
            logging.INFO,
            "task_retried",
            task_id=task_id,
            queue=detail.queue,
            business_id=detail.business_id,
            trace_id=detail.trace_id,
            status=new_status,
            lease_generation=detail.lease_generation + 1,
            dlq_retry_count=next_dlq_retry_count,
        )
        return TaskSubmitResponse(
            task_id=task_id,
            queue=detail.queue,
            status=new_status,
            business_id=detail.business_id,
            trace_id=detail.trace_id,
        )

    async def retry_dlq_batch(
        self, queue: str, req: DlqBatchRetryRequest, identity: Identity
    ) -> list[TaskSubmitResponse]:
        scopes = identity.queue_scopes("dlq_retry", queue)
        if req.task_ids is not None:
            details = []
            for task_id in dict.fromkeys(req.task_ids):
                detail = await self._get_task(task_id)
                if detail.queue != queue:
                    raise forbidden()
                identity.require("dlq_retry", detail.business_id, detail.queue)
                if detail.status != "DEAD":
                    raise HTTPException(409, "Only dead-letter tasks can be retried in a batch")
                details.append(detail)
        else:
            details = await self._visible_dlq(queue, req.limit, scopes)

        results = []
        for detail in details:
            try:
                results.append(await self._retry_task(detail, TaskRetryRequest()))
            except HTTPException as exc:
                if exc.status_code != 409:
                    raise
        return results

    async def retry_dlq_all(self, queue: str, identity: Identity) -> DlqRetryAllResponse:
        scopes = identity.queue_scopes("dlq_retry", queue)
        key = self.redis_mgr.dlq_key(queue)
        raw_ids = await self.redis.lrange(key, 0, -1)
        counts: dict[str, int] = {}
        for raw_tid in raw_ids:
            tid = _decode(raw_tid)
            counts[tid] = counts.get(tid, 0) + 1
        snapshot_ids = list(counts.keys())

        retried_count = 0
        skipped_count = 0
        stale_ids: set[str] = set()
        batch_size = 100

        for start in range(0, len(snapshot_ids), batch_size):
            batch_ids = snapshot_ids[start : start + batch_size]
            if not batch_ids:
                continue
            for task_id in batch_ids:
                try:
                    detail = await self._get_task(task_id)
                except HTTPException as exc:
                    if exc.status_code != 404:
                        raise
                    stale_ids.add(task_id)
                    continue
                if detail.queue != queue or detail.status != "DEAD":
                    stale_ids.add(task_id)
                    if detail.queue == queue and any(
                        not grant.business_id or detail.business_id == grant.business_id
                        for grant in scopes
                    ):
                        skipped_count += 1
                    continue
                if not any(
                    not grant.business_id or detail.business_id == grant.business_id
                    for grant in scopes
                ):
                    continue
                try:
                    await self._retry_task(detail, TaskRetryRequest())
                    retried_count += 1
                except HTTPException as exc:
                    if exc.status_code == status.HTTP_409_CONFLICT:
                        skipped_count += 1
                        continue
                    raise

        duplicate_counts = {
            tid: cnt - 1
            for tid, cnt in counts.items()
            if cnt > 1 and tid not in stale_ids
        }
        if stale_ids or duplicate_counts:
            await self._prune_dlq_entries(queue, stale_ids, duplicate_counts)

        log_event(
            logger,
            logging.INFO,
            "dlq_retried_all",
            queue=queue,
            retried_count=retried_count,
            skipped_count=skipped_count,
            service_name=identity.service_name,
        )
        return DlqRetryAllResponse(
            queue=queue,
            retried_count=retried_count,
            skipped_count=skipped_count,
        )

    async def _exec_delete_task_lua(
        self, task_id: str, queue: str, *, mode: str = "ALL"
    ) -> str:
        script = self.redis_mgr.get_script("delete_task")
        raw = await script(
            keys=[
                self.redis_mgr.task_key(task_id),
                self.redis_mgr.ready_key(queue),
                self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(task_id)),
                self.redis_mgr.dlq_key(queue),
            ],
            args=[self.redis_mgr.prefix, task_id, mode],
        )
        return _decode(raw)

    async def _delete_task_records_db(
        self,
        items: Sequence[tuple[str, datetime | None]],
        *,
        allowed_statuses: tuple[str, ...],
    ) -> None:
        if not items:
            return
        async with self.session_factory.begin() as session:
            for tid, created_at in items:
                conditions = [
                    TaskRecord.task_id == tid,
                    TaskRecord.status.in_(allowed_statuses),
                ]
                if created_at is not None:
                    day_start = created_at.replace(hour=0, minute=0, second=0, microsecond=0)
                    day_end = day_start + timedelta(days=1)
                    conditions.extend(
                        [TaskRecord.created_at >= day_start, TaskRecord.created_at <= day_end]
                    )
                else:
                    ts_ms = extract_uuid7_timestamp_ms(tid)
                    if ts_ms is not None:
                        day_start, day_end = day_bounds_utc_naive(ts_ms)
                        conditions.extend(
                            [TaskRecord.created_at >= day_start, TaskRecord.created_at <= day_end]
                        )
                await session.execute(delete(TaskRecord).where(*conditions))

    def _has_grant_match(
        self, identity: Identity, operation: str, business_id: str | None, queue: str
    ) -> bool:
        if identity.administrator:
            return True
        return any(
            grant.operation == operation
            and (not grant.business_id or grant.business_id == business_id)
            and (not grant.queue or grant.queue == queue)
            for grant in identity.grants
        )

    async def delete_task(self, task_id: str, identity: Identity) -> TaskDeleteResponse:
        if not identity.administrator and not any(
            grant.operation in ("task_delete", "dlq_delete") for grant in identity.grants
        ):
            raise forbidden()

        detail = await self._get_task(task_id)
        if detail.status == "DEAD":
            identity.require_any(("task_delete", "dlq_delete"), detail.business_id, detail.queue)
        else:
            identity.require("task_delete", detail.business_id, detail.queue)

        if detail.status not in ("DELAYED", "READY", "DEAD"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Cannot delete task in status {detail.status}",
            )

        can_delete_pending = self._has_grant_match(
            identity, "task_delete", detail.business_id, detail.queue
        )
        mode = "ALL" if can_delete_pending else "DEAD"
        allowed_statuses: tuple[str, ...] = (
            ("DELAYED", "READY", "DEAD") if can_delete_pending else ("DEAD",)
        )

        outcome = await self._exec_delete_task_lua(task_id, detail.queue, mode=mode)
        created_at = detail.created_at
        if outcome.startswith("STATUS_CONFLICT:"):
            conflict_status = outcome.split(":", 1)[1]
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Cannot delete task in status {conflict_status}",
            )
        if outcome == "MISSING":
            async with self.session_factory() as session:
                row = await self._find_task_record(session, task_id)
            if row is None:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")
            if row.status not in allowed_statuses:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Cannot delete task in status {row.status}",
                )
            created_at = row.created_at

        await self.flusher.suppress_deleted([task_id])
        await self._delete_task_records_db(
            [(task_id, created_at)], allowed_statuses=allowed_statuses
        )
        log_event(
            logger,
            logging.INFO,
            "task_deleted",
            task_id=task_id,
            queue=detail.queue,
            business_id=detail.business_id,
            status=detail.status,
            service_name=identity.service_name,
        )
        return TaskDeleteResponse(task_id=task_id, queue=detail.queue, status=detail.status)

    async def delete_dlq_batch(
        self, queue: str, req: DlqBatchDeleteRequest, identity: Identity
    ) -> DlqBatchDeleteResponse:
        scopes = identity.queue_scopes("dlq_delete", queue)
        skipped_count = 0
        candidates: list[TaskDetailResponse] = []

        if req.task_ids is not None:
            for task_id in dict.fromkeys(req.task_ids):
                try:
                    detail = await self._get_task(task_id)
                except HTTPException as exc:
                    if exc.status_code == status.HTTP_404_NOT_FOUND:
                        skipped_count += 1
                        continue
                    raise
                if detail.queue != queue:
                    raise forbidden()
                identity.require("dlq_delete", detail.business_id, detail.queue)
                if detail.status != "DEAD":
                    skipped_count += 1
                    continue
                candidates.append(detail)
        else:
            candidates = await self._visible_dlq(queue, req.limit, scopes)

        deleted_items: list[tuple[str, datetime | None]] = []
        for detail in candidates:
            outcome = await self._exec_delete_task_lua(detail.task_id, queue, mode="DEAD")
            if outcome == "DELETED":
                deleted_items.append((detail.task_id, detail.created_at))
            elif outcome == "MISSING":
                async with self.session_factory() as session:
                    row = await self._find_task_record(session, detail.task_id)
                if row is not None and row.status == "DEAD":
                    deleted_items.append((detail.task_id, row.created_at))
                else:
                    skipped_count += 1
            else:
                skipped_count += 1

        deleted_ids = [tid for tid, _ in deleted_items]
        if deleted_items:
            await self.flusher.suppress_deleted(deleted_ids)
            await self._delete_task_records_db(deleted_items, allowed_statuses=("DEAD",))
            log_event(
                logger,
                logging.INFO,
                "dlq_batch_deleted",
                queue=queue,
                deleted_count=len(deleted_ids),
                skipped_count=skipped_count,
                service_name=identity.service_name,
            )
        return DlqBatchDeleteResponse(
            deleted_count=len(deleted_ids),
            skipped_count=skipped_count,
            deleted_task_ids=deleted_ids,
        )

    async def purge_queue(self, queue: str, identity: Identity) -> QueuePurgeResponse:
        if not identity.administrator:
            raise forbidden()

        batch_size = 200
        seen_ids: set[str] = set()
        deleted_count = 0
        skipped_running_count = 0
        pending_statuses = ("DELAYED", "READY")

        async def _purge_batch(batch: list[tuple[str, datetime | None]]) -> None:
            nonlocal deleted_count, skipped_running_count
            to_delete: list[tuple[str, datetime | None]] = []
            for tid, created_at in batch:
                outcome = await self._exec_delete_task_lua(tid, queue, mode="PENDING")
                if outcome == "DELETED":
                    to_delete.append((tid, created_at))
                elif outcome == "STATUS_CONFLICT:RUNNING":
                    skipped_running_count += 1
                elif outcome == "MISSING":
                    if created_at is not None:
                        to_delete.append((tid, created_at))
                    else:
                        async with self.session_factory() as session:
                            row = await self._find_task_record(session, tid)
                        if row is not None and row.status in pending_statuses:
                            to_delete.append((tid, row.created_at))
            if to_delete:
                await self.flusher.suppress_deleted([tid for tid, _ in to_delete])
                await self._delete_task_records_db(to_delete, allowed_statuses=pending_statuses)
                deleted_count += len(to_delete)

        # Phase A: MySQL keyset-paginated scan of DELAYED/READY records
        cursor: tuple[datetime, str] | None = None
        while True:
            conditions = [
                TaskRecord.queue == queue,
                TaskRecord.status.in_(pending_statuses),
            ]
            if cursor is not None:
                conditions.append(
                    tuple_(TaskRecord.created_at, TaskRecord.task_id) > cursor
                )
            async with self.session_factory() as session:
                rows = (
                    await session.execute(
                        select(TaskRecord.task_id, TaskRecord.created_at)
                        .where(*conditions)
                        .order_by(TaskRecord.created_at, TaskRecord.task_id)
                        .limit(batch_size)
                    )
                ).all()
            if not rows:
                break
            cursor = (rows[-1][1], rows[-1][0])
            batch = [(r[0], r[1]) for r in rows if r[0] not in seen_ids]
            for tid, _ in batch:
                seen_ids.add(tid)
            if batch:
                await _purge_batch(batch)

        # Phase B: Redis ready ZSET (catches un-flushed READY tasks)
        ready_key = self.redis_mgr.ready_key(queue)
        ready_ids = [_decode(m) for m in await self.redis.zrange(ready_key, 0, -1)]
        extra_ready = [(tid, None) for tid in ready_ids if tid not in seen_ids]
        for i in range(0, len(extra_ready), batch_size):
            chunk = extra_ready[i : i + batch_size]
            for tid, _ in chunk:
                seen_ids.add(tid)
            await _purge_batch(chunk)

        # Phase C: Redis delay ZSET shards (catches un-flushed DELAYED tasks)
        delay_candidates: list[tuple[str, datetime | None]] = []
        for shard in range(self.redis_mgr.delay_shard_count):
            delay_key = self.redis_mgr.delay_key(shard)
            shard_ids = [
                _decode(m)
                for m in await self.redis.zrange(delay_key, 0, -1)
                if _decode(m) not in seen_ids
            ]
            if not shard_ids:
                continue
            async with self.redis.pipeline(transaction=False) as pipe:
                for tid in shard_ids:
                    pipe.hget(self.redis_mgr.task_key(tid), "queue")
                raw_queues = await pipe.execute()
            for tid, raw_q in zip(shard_ids, raw_queues, strict=True):
                if raw_q is not None and _decode(raw_q) == queue:
                    seen_ids.add(tid)
                    delay_candidates.append((tid, None))
        for i in range(0, len(delay_candidates), batch_size):
            await _purge_batch(delay_candidates[i : i + batch_size])

        log_event(
            logger,
            logging.INFO,
            "queue_purged",
            queue=queue,
            deleted_count=deleted_count,
            skipped_running_count=skipped_running_count,
            service_name=identity.service_name,
        )
        return QueuePurgeResponse(
            queue=queue,
            deleted_count=deleted_count,
            skipped_running_count=skipped_running_count,
        )
