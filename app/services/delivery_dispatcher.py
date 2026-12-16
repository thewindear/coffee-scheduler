import asyncio
import hashlib
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import HTTPException, status
from sqlalchemy import and_, case, desc, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Identity, forbidden
from app.core.config import Settings
from app.core.crypto import decrypt_secret
from app.core.logging import log_event
from app.core.metrics import (
    KAFKA_EVENTS_PUBLISHED,
    KAFKA_PUBLISH_ERRORS,
    KAFKA_RECEIPTS_REPORTED,
    TASKS_SUBMITTED,
    WEBHOOK_DELIVERIES_TOTAL,
    WEBHOOK_DELIVERY_DURATION,
)
from app.core.redis_client import RedisLuaManager
from app.core.uuidv7 import day_bounds_utc_naive, extract_uuid7_timestamp_ms, uuid7
from app.models.tables import (
    DeliveryDispatch,
    EventKafkaOutbox,
    EventRecord,
    EventSubscription,
    EventTypeConfigRecord,
    TaskRecord,
)
from app.schemas.delivery import (
    BacklogSegment,
    DeliveryBacklogResponse,
    DeliveryStatsResponse,
    DispatchTraceItem,
    KafkaReceiptBatchRequest,
    KafkaReceiptBatchResponse,
    RerunStepRequest,
    RerunStepResponse,
    TargetTaskTrace,
)
from app.schemas.events import (
    EventArtifactsResponse,
    EventDeliveriesResponse,
    EventDetailResponse,
    EventListResponse,
    TraceResponse,
)
from app.schemas.tasks import ArtifactRef
from app.services.dispatcher import (
    TaskDispatcher,
    _decode_cursor,
    _encode_cursor,
    _ms_to_naive_utc,
    _naive_utc,
    build_task_hash_fields,
)
from app.services.kafka_publisher import KafkaClientProtocol, KafkaPublishError
from app.services.webhook_publisher import HttpxWebhookPublisher, WebhookPublisherProtocol

logger = logging.getLogger(__name__)


class DeliveryDispatcher:
    """Handles background result dispatch, Redis reconciliation, lineage queries, reruns, and stats."""

    def __init__(
        self,
        redis_mgr: RedisLuaManager,
        dispatcher: TaskDispatcher,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        kafka_client: KafkaClientProtocol | None = None,
        webhook_publisher: WebhookPublisherProtocol | None = None,
    ) -> None:
        self.redis_mgr = redis_mgr
        self.redis = redis_mgr.redis
        self.dispatcher = dispatcher
        self.session_factory = session_factory
        self.settings = settings
        self.kafka_client = kafka_client
        self.webhook_publisher: WebhookPublisherProtocol | None = (
            webhook_publisher
            if webhook_publisher is not None
            else (HttpxWebhookPublisher(settings) if settings.webhook_enabled else None)
        )

    @staticmethod
    def _event_to_detail(row: EventRecord, *, now_ms: int | None = None) -> EventDetailResponse:
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        expired = bool(
            row.artifact_expires_at_ms is not None and ts_ms > row.artifact_expires_at_ms
        )
        return EventDetailResponse(
            event_id=row.event_id,
            business_id=row.business_id,
            event_type=row.event_type,
            business_request_id=row.business_request_id,
            trace_id=row.trace_id,
            parent_event_id=row.parent_event_id,
            source_task_id=row.source_task_id,
            depth=row.depth,
            producer_service=row.producer_service,
            producer_id=row.producer_id,
            idempotency_key=row.idempotency_key,
            emitted_at_ms=row.emitted_at_ms,
            summary=row.summary or {},
            artifacts=[ArtifactRef.model_validate(a) for a in (row.artifacts or [])],
            extra=row.extra or {},
            recipient_snapshot=row.recipient_snapshot or [],
            artifact_expires_at_ms=row.artifact_expires_at_ms,
            artifact_expired=expired,
            artifact_deleted=row.artifact_deleted,
            created_at=row.created_at,
        )

    async def _project_tasks_to_redis(
        self,
        items: list[tuple[TaskRecord, list[dict[str, Any]] | None]],
    ) -> list[bool]:
        """Batch-project persistent event-triggered TaskRecords into Redis if not terminal or leased."""
        if not items:
            return []
        results = [False] * len(items)
        active_indices = [
            idx
            for idx, (task_row, _) in enumerate(items)
            if task_row.status not in ("SUCCEEDED", "DEAD")
        ]
        if not active_indices:
            return results

        async with self.redis.pipeline(transaction=False) as pipe:
            for idx in active_indices:
                task_row = items[idx][0]
                pipe.zscore(self.redis_mgr.lease_key(task_row.queue), task_row.task_id)
            lease_scores = await pipe.execute()

        now_ms = int(time.time() * 1000)
        eligible: list[int] = []
        for idx, lease_score in zip(active_indices, lease_scores, strict=True):
            if lease_score is not None and float(lease_score) > now_ms:
                continue
            eligible.append(idx)

        if not eligible:
            return results

        enqueue_script = self.redis_mgr.get_script("enqueue")
        async with self.redis.pipeline(transaction=False) as pipe:
            for idx in eligible:
                task_row, artifacts = items[idx]
                fields = build_task_hash_fields(
                    queue=task_row.queue,
                    priority=task_row.priority,
                    payload_json=json.dumps(
                        task_row.payload,
                        separators=(",", ":"),
                        ensure_ascii=False,
                    ),
                    scheduled_at=task_row.scheduled_at,
                    max_retries=(
                        task_row.max_retries
                        if task_row.max_retries is not None
                        else self.settings.default_max_retries
                    ),
                    lease_ttl=task_row.lease_seconds or self.settings.default_lease_seconds,
                    retry_count=task_row.retry_count,
                    lease_generation=task_row.lease_generation,
                    idempotency_key=task_row.idempotency_key,
                    business_id=task_row.business_id,
                    trace_id=task_row.trace_id,
                    trigger_event_id=task_row.trigger_event_id,
                    depth=task_row.depth,
                    recipient_service=task_row.recipient_service,
                    step=task_row.step,
                    rerun_of_task_id=task_row.rerun_of_task_id,
                    artifacts_json=(
                        json.dumps(artifacts, separators=(",", ":"), ensure_ascii=False)
                        if artifacts is not None
                        else None
                    ),
                )
                keys = [
                    self.redis_mgr.task_key(task_row.task_id),
                    self.redis_mgr.ready_key(task_row.queue),
                    self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(task_row.task_id)),
                    self.redis_mgr.active_queues_key(),
                    self.redis_mgr.dlq_key(task_row.queue),
                ]
                await enqueue_script(
                    keys=keys,
                    args=[
                        self.redis_mgr.prefix,
                        task_row.task_id,
                        task_row.queue,
                        task_row.priority,
                        now_ms,
                        task_row.scheduled_at,
                        "project",
                        self.settings.idempotency_ttl_seconds,
                        *(value for pair in fields.items() for value in pair),
                    ],
                    client=pipe,
                )
            await pipe.execute()

        for idx in eligible:
            results[idx] = True
        return results

    async def _project_task_to_redis(
        self,
        task_row: TaskRecord,
        artifacts: list[dict[str, Any]] | None = None,
    ) -> bool:
        """Project a single persistent TaskRecord into Redis if not terminal or leased."""
        return (await self._project_tasks_to_redis([(task_row, artifacts)]))[0]

    async def _dispatch_batch(self) -> tuple[int, int]:
        """Process one batch of pending dispatches and project to Redis."""
        projections: list[tuple[TaskRecord, list[dict[str, Any]] | None]] = []
        async with self.session_factory.begin() as session:
            pending = (
                DeliveryDispatch.status == "PENDING",
                DeliveryDispatch.delivery_mode == "queue",
            )
            if session.get_bind().dialect.name == "sqlite":
                await session.execute(
                    update(DeliveryDispatch)
                    .where(
                        DeliveryDispatch.dispatch_id
                        == select(DeliveryDispatch.dispatch_id)
                        .where(*pending)
                        .limit(1)
                        .scalar_subquery()
                    )
                    .values(dispatch_id=DeliveryDispatch.dispatch_id)
                )
            stmt = (
                select(DeliveryDispatch)
                .where(*pending)
                .order_by(DeliveryDispatch.created_at.asc())
                .limit(self.settings.delivery_batch_size)
                .with_for_update(skip_locked=True)
            )
            pending_rows = (await session.execute(stmt)).scalars().all()
            if not pending_rows:
                return 0, 0

            event_ids = {disp.event_id for disp in pending_rows}
            events_map = {
                ev.event_id: ev
                for ev in (
                    await session.scalars(
                        select(EventRecord).where(EventRecord.event_id.in_(event_ids))
                    )
                ).all()
            }

            target_ids = [disp.target_task_id for disp in pending_rows if disp.target_task_id]
            existing_tasks_map: dict[str, TaskRecord] = {}
            if target_ids:
                task_conds = [TaskRecord.task_id.in_(target_ids)]
                ts_list = [extract_uuid7_timestamp_ms(tid) for tid in target_ids]
                if all(ts is not None for ts in ts_list):
                    min_start, _ = day_bounds_utc_naive(min(ts for ts in ts_list if ts is not None))
                    _, max_end = day_bounds_utc_naive(max(ts for ts in ts_list if ts is not None))
                    task_conds.extend(
                        [TaskRecord.created_at >= min_start, TaskRecord.created_at < max_end]
                    )
                existing_tasks_map = {
                    row.task_id: row
                    for row in (await session.scalars(select(TaskRecord).where(*task_conds))).all()
                }

            new_tasks: list[TaskRecord] = []
            now_ms = int(time.time() * 1000)
            created_at = _ms_to_naive_utc(now_ms)
            for disp in pending_rows:
                ev = events_map.get(disp.event_id)
                if ev is None:
                    continue

                target_task_id = disp.target_task_id
                task_row = existing_tasks_map.get(target_task_id) if target_task_id else None

                if task_row is None:
                    target_task_id = target_task_id or uuid7(now_ms)
                    payload = {
                        "event_id": ev.event_id,
                        "trace_id": ev.trace_id,
                        "parent_event_id": ev.parent_event_id,
                        "source_task_id": ev.source_task_id,
                        "business_id": disp.business_id,
                        "business_request_id": ev.business_request_id,
                        "event_type": ev.event_type,
                        "recipient_service": disp.recipient_service,
                        "step": disp.step,
                        "summary": ev.summary,
                        "artifacts": ev.artifacts,
                        "extra": ev.extra,
                    }
                    task_row = TaskRecord(
                        task_id=target_task_id,
                        queue=disp.target_queue,
                        priority=5,
                        status="READY",
                        idempotency_key=None,
                        payload=payload,
                        receipt=None,
                        retry_count=0,
                        worker_id=None,
                        scheduled_at=now_ms,
                        pulled_at=None,
                        finished_at=None,
                        created_at=created_at,
                        business_id=disp.business_id,
                        lease_generation=0,
                        trace_id=ev.trace_id,
                        trigger_event_id=ev.event_id,
                        depth=ev.depth + 1,
                        recipient_service=disp.recipient_service,
                        step=disp.step,
                    )
                    new_tasks.append(task_row)

                disp.target_task_id = target_task_id
                disp.status = "DISPATCHED"
                projections.append((task_row, ev.artifacts))

            if new_tasks:
                session.add_all(new_tasks)

        if projections:
            await self._project_tasks_to_redis(projections)
            for task_row, _ in projections:
                TASKS_SUBMITTED.labels(queue=task_row.queue).inc()
                log_event(
                    logger,
                    logging.INFO,
                    "delivery_dispatched",
                    target_task_id=task_row.task_id,
                    event_id=task_row.trigger_event_id,
                    trace_id=task_row.trace_id,
                    recipient_service=task_row.recipient_service,
                    step=task_row.step,
                    target_queue=task_row.queue,
                    business_id=task_row.business_id,
                )
        return len(pending_rows), len(projections)

    async def dispatch_once(self) -> int:
        """Continuously drain pending HTTP dispatches in batches and project to Redis."""
        total = 0
        for _ in range(20):
            fetched, projected = await self._dispatch_batch()
            total += projected
            if fetched < self.settings.delivery_batch_size:
                break
        return total

    async def _publish_kafka_batch(self) -> tuple[int, int]:
        if self.kafka_client is None:
            return 0, 0
        async with self.session_factory() as session:
            stmt = (
                select(EventKafkaOutbox)
                .where(EventKafkaOutbox.status == "PENDING")
                .order_by(EventKafkaOutbox.created_at.asc())
                .limit(self.settings.delivery_batch_size)
            )
            outbox_rows = (await session.scalars(stmt)).all()
            if not outbox_rows:
                return 0, 0
            event_ids = {row.event_id for row in outbox_rows}
            events_map = {
                ev.event_id: ev
                for ev in (
                    await session.scalars(
                        select(EventRecord).where(EventRecord.event_id.in_(event_ids))
                    )
                ).all()
            }
            shared_dispatch_ids = {
                row.target_dispatch_id
                for row in outbox_rows
                if row.dispatch_kind == "shared" and row.target_dispatch_id
            }

        published = 0
        for outbox in outbox_rows:
            ev = events_map.get(outbox.event_id)
            if ev is None:
                continue
            envelope = {
                "event_id": ev.event_id,
                "trace_id": ev.trace_id,
                "parent_event_id": ev.parent_event_id,
                "source_task_id": ev.source_task_id,
                "business_id": ev.business_id,
                "business_request_id": ev.business_request_id,
                "event_type": ev.event_type,
                "depth": ev.depth,
                "emitted_at_ms": ev.emitted_at_ms,
                "summary": ev.summary or {},
                "artifacts": ev.artifacts or [],
                "extra": ev.extra or {},
            }
            headers = {
                "x-cs-event-id": ev.event_id,
                "x-cs-dispatch-kind": outbox.dispatch_kind,
                "x-cs-emitted-at-ms": str(ev.emitted_at_ms),
            }
            if outbox.dispatch_kind in ("rerun", "shared"):
                if outbox.target_service:
                    headers["x-cs-target-service"] = outbox.target_service
                if outbox.target_step:
                    headers["x-cs-target-step"] = outbox.target_step
                if outbox.target_dispatch_id:
                    headers["x-cs-dispatch-id"] = outbox.target_dispatch_id

            now_ms = int(time.time() * 1000)
            try:
                res = await self.kafka_client.publish(
                    outbox.topic,
                    key=ev.trace_id,
                    value=json.dumps(
                        envelope, separators=(",", ":"), ensure_ascii=False
                    ).encode("utf-8"),
                    headers=headers,
                )
            except (KafkaPublishError, Exception) as exc:
                err_msg = str(exc)[:512]
                KAFKA_PUBLISH_ERRORS.labels(topic=outbox.topic).inc()
                async with self.session_factory.begin() as session:
                    row = await session.get(EventKafkaOutbox, outbox.outbox_id)
                    if row is not None and row.status == "PENDING":
                        row.last_error = err_msg
                    await self._mark_kafka_dispatches(
                        session,
                        outbox,
                        shared_dispatch_ids=shared_dispatch_ids,
                        error=err_msg,
                    )
                continue

            async with self.session_factory.begin() as session:
                row = await session.get(EventKafkaOutbox, outbox.outbox_id)
                if row is not None and row.status == "PENDING":
                    row.status = "PUBLISHED"
                    row.partition = res.partition
                    row.offset = res.offset
                    row.published_at_ms = now_ms
                    row.last_error = None
                await self._mark_kafka_dispatches(
                    session,
                    outbox,
                    shared_dispatch_ids=shared_dispatch_ids,
                    published_at_ms=now_ms,
                )
            KAFKA_EVENTS_PUBLISHED.labels(
                topic=outbox.topic, dispatch_kind=outbox.dispatch_kind
            ).inc()
            published += 1
        return len(outbox_rows), published

    async def _mark_kafka_dispatches(
        self,
        session: AsyncSession,
        outbox: EventKafkaOutbox,
        *,
        shared_dispatch_ids: set[str],
        published_at_ms: int | None = None,
        error: str | None = None,
    ) -> None:
        if outbox.target_dispatch_id:
            disp = await session.get(DeliveryDispatch, outbox.target_dispatch_id)
            if disp is not None and disp.status == "PENDING":
                if published_at_ms is not None:
                    disp.status = "KAFKA_PUBLISHED"
                    disp.kafka_published_at_ms = published_at_ms
                    disp.last_error = None
                elif error is not None:
                    disp.last_error = error
            return

        conds = [
            DeliveryDispatch.event_id == outbox.event_id,
            DeliveryDispatch.delivery_mode == "kafka",
            DeliveryDispatch.dispatch_kind == "normal",
            DeliveryDispatch.status == "PENDING",
        ]
        if shared_dispatch_ids:
            conds.append(DeliveryDispatch.dispatch_id.notin_(shared_dispatch_ids))
        disps = (await session.scalars(select(DeliveryDispatch).where(*conds))).all()
        for disp in disps:
            if published_at_ms is not None:
                disp.status = "KAFKA_PUBLISHED"
                disp.kafka_published_at_ms = published_at_ms
                disp.last_error = None
            elif error is not None:
                disp.last_error = error

    async def publish_kafka_once(self) -> int:
        """Publish pending event Kafka outbox records in batches."""
        if self.kafka_client is None:
            return 0
        total = 0
        for _ in range(20):
            fetched, published = await self._publish_kafka_batch()
            total += published
            if fetched < self.settings.delivery_batch_size:
                break
        return total

    async def deliver_webhooks_once(self) -> int:
        """Deliver pending webhook dispatches concurrently with exponential backoff retries."""
        if self.webhook_publisher is None or not self.settings.webhook_enabled:
            return 0
        now_ms = int(time.time() * 1000)
        async with self.session_factory() as session:
            dispatches = (
                await session.scalars(
                    select(DeliveryDispatch)
                    .where(
                        DeliveryDispatch.delivery_mode == "webhook",
                        DeliveryDispatch.status == "PENDING",
                        or_(
                            DeliveryDispatch.webhook_next_retry_at_ms.is_(None),
                            DeliveryDispatch.webhook_next_retry_at_ms <= now_ms,
                        ),
                    )
                    .order_by(DeliveryDispatch.created_at.asc())
                    .limit(self.settings.delivery_batch_size)
                )
            ).all()
            if not dispatches:
                return 0
            event_ids = {d.event_id for d in dispatches}
            events = {
                ev.event_id: ev
                for ev in (
                    await session.scalars(
                        select(EventRecord).where(EventRecord.event_id.in_(event_ids))
                    )
                ).all()
            }
            sub_rows = (
                await session.scalars(
                    select(EventSubscription).where(
                        EventSubscription.delivery_mode == "webhook",
                        EventSubscription.business_id.in_({d.business_id for d in dispatches}),
                        EventSubscription.recipient_service.in_(
                            {d.recipient_service for d in dispatches}
                        ),
                    )
                )
            ).all()
            subs_map = {
                (s.business_id, s.event_type, s.recipient_service, s.step): s for s in sub_rows
            }

        enc_key = (
            self.settings.webhook_secret_encryption_key.strip()
            or self.settings.kafka_config_encryption_key.strip()
        )
        sem = asyncio.Semaphore(self.settings.webhook_concurrency)

        async def _send_one(disp: DeliveryDispatch):
            ev = events.get(disp.event_id)
            if ev is None:
                return disp, None, 0, None, "EventRecord missing"
            sub = subs_map.get(
                (disp.business_id, ev.event_type, disp.recipient_service, disp.step)
            )
            url = disp.webhook_url or (sub.webhook_url if sub else None)
            if not url:
                return disp, None, 0, None, "Webhook URL missing"
            timeout_s = (
                sub.webhook_timeout_seconds
                if sub and sub.webhook_timeout_seconds is not None
                else self.settings.webhook_default_timeout_seconds
            )
            max_retries = (
                sub.webhook_max_retries
                if sub and sub.webhook_max_retries is not None
                else self.settings.webhook_default_max_retries
            )
            secret: str | None = None
            if sub and sub.webhook_secret_encrypted:
                try:
                    secret = decrypt_secret(sub.webhook_secret_encrypted, enc_key)
                except ValueError as exc:
                    return disp, None, max_retries, None, f"Secret decrypt failed: {exc}"
            payload = {
                "event_id": ev.event_id,
                "event_type": ev.event_type,
                "business_id": ev.business_id,
                "business_request_id": ev.business_request_id,
                "trace_id": ev.trace_id,
                "parent_event_id": ev.parent_event_id,
                "source_task_id": ev.source_task_id,
                "depth": ev.depth,
                "emitted_at_ms": ev.emitted_at_ms,
                "dispatch_id": disp.dispatch_id,
                "dispatch_kind": disp.dispatch_kind,
                "recipient_service": disp.recipient_service,
                "step": disp.step,
                "summary": ev.summary or {},
                "artifacts": ev.artifacts or [],
                "extra": ev.extra or {},
            }
            async with sem:
                assert self.webhook_publisher is not None
                res = await self.webhook_publisher.post(
                    url=url,
                    payload=payload,
                    event_id=ev.event_id,
                    dispatch_id=disp.dispatch_id,
                    secret=secret,
                    extra_headers=sub.webhook_headers if sub else None,
                    timeout_seconds=timeout_s,
                )
            return disp, res, max_retries, url, None

        outcomes = await asyncio.gather(*(_send_one(d) for d in dispatches))
        finish_ms = int(time.time() * 1000)
        processed = 0
        async with self.session_factory.begin() as session:
            for disp, res, max_retries, _, pre_err in outcomes:
                row = await session.get(DeliveryDispatch, disp.dispatch_id, with_for_update=True)
                if row is None or row.status != "PENDING":
                    continue
                processed += 1
                if pre_err is not None or res is None:
                    row.status = "WEBHOOK_FAILED"
                    row.webhook_attempts = row.webhook_attempts + 1
                    row.consumed_at_ms = finish_ms
                    row.webhook_next_retry_at_ms = None
                    row.last_error = (pre_err or "Unknown webhook error")[:512]
                    WEBHOOK_DELIVERIES_TOTAL.labels(outcome="failed").inc()
                    continue

                WEBHOOK_DELIVERY_DURATION.observe(res.duration_ms / 1000.0)
                attempts = row.webhook_attempts + 1
                row.webhook_attempts = attempts
                row.webhook_http_status = res.http_status
                if res.ok:
                    row.status = "WEBHOOK_SUCCEEDED"
                    row.consumed_at_ms = finish_ms
                    row.duration_ms = res.duration_ms
                    row.webhook_next_retry_at_ms = None
                    row.last_error = None
                    WEBHOOK_DELIVERIES_TOTAL.labels(outcome="succeeded").inc()
                elif res.retryable and attempts <= max_retries:
                    delay_ms = self.settings.webhook_retry_base_delay_ms * (2 ** (attempts - 1))
                    row.webhook_next_retry_at_ms = finish_ms + delay_ms
                    row.last_error = (res.error or "Webhook delivery failed")[:512]
                    WEBHOOK_DELIVERIES_TOTAL.labels(outcome="retrying").inc()
                else:
                    row.status = "WEBHOOK_FAILED"
                    row.consumed_at_ms = finish_ms
                    row.duration_ms = res.duration_ms
                    row.webhook_next_retry_at_ms = None
                    row.last_error = (res.error or "Webhook delivery failed")[:512]
                    WEBHOOK_DELIVERIES_TOTAL.labels(outcome="failed").inc()
        return processed

    async def _reconcile_chunk(
        self, chunk: list[TaskRecord], remaining_budget: int
    ) -> int:
        if not chunk or remaining_budget <= 0:
            return 0
        async with self.redis.pipeline(transaction=False) as pipe:
            for row in chunk:
                pipe.hget(self.redis_mgr.task_key(row.task_id), "status")
                pipe.zscore(self.redis_mgr.ready_key(row.queue), row.task_id)
            raw = await pipe.execute()

        to_project: list[tuple[TaskRecord, list[dict[str, Any]] | None]] = []
        for idx, row in enumerate(chunk):
            status_val = raw[idx * 2]
            ready_score = raw[idx * 2 + 1]
            if status_val is not None and (
                status_val not in (b"READY", "READY") or ready_score is not None
            ):
                continue
            artifacts = row.payload.get("artifacts", []) if row.trigger_event_id else None
            to_project.append((row, artifacts))
            if len(to_project) >= remaining_budget:
                break

        if not to_project:
            return 0
        results = await self._project_tasks_to_redis(to_project)
        return sum(1 for ok in results if ok)

    async def reconcile_once(self) -> int:
        """Reconcile recent event-triggered READY/DELAYED/RUNNING tasks missing from Redis."""
        repaired = 0
        chunk_size = self.settings.delivery_batch_size
        cutoff = datetime.now(UTC).replace(tzinfo=None) - timedelta(
            hours=self.settings.delivery_reconcile_window_hours
        )
        async with self.session_factory() as session:
            stmt = (
                select(TaskRecord)
                .where(
                    TaskRecord.trigger_event_id.is_not(None),
                    TaskRecord.status.in_(["READY", "DELAYED", "RUNNING"]),
                    TaskRecord.created_at >= cutoff,
                )
                .order_by(TaskRecord.created_at, TaskRecord.task_id)
                .execution_options(yield_per=chunk_size)
            )
            records = await session.stream_scalars(stmt)
            chunk: list[TaskRecord] = []
            try:
                async for row in records:
                    chunk.append(row)
                    if len(chunk) >= chunk_size:
                        repaired += await self._reconcile_chunk(
                            chunk, chunk_size - repaired
                        )
                        chunk.clear()
                        if repaired >= chunk_size:
                            break
                if chunk and repaired < chunk_size:
                    repaired += await self._reconcile_chunk(chunk, chunk_size - repaired)
            finally:
                await records.close()
        if repaired:
            log_event(logger, logging.INFO, "delivery_reconciled", repaired_count=repaired)
        return repaired

    async def _load_event(
        self, session: AsyncSession, event_id: str, identity: Identity
    ) -> EventRecord:
        identity.scopes("task_read")
        row = await session.get(EventRecord, event_id)
        if row is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
        identity.require("task_read", row.business_id, event_type=row.event_type)
        return row

    async def _build_dispatch_items(
        self, session: AsyncSession, dispatches: list[DeliveryDispatch]
    ) -> list[DispatchTraceItem]:
        target_ids = [d.target_task_id for d in dispatches if d.target_task_id]
        target_map: dict[str, TaskRecord] = {}
        if target_ids:
            conds = [TaskRecord.task_id.in_(target_ids)]
            ts_list = [extract_uuid7_timestamp_ms(tid) for tid in target_ids]
            if all(ts is not None for ts in ts_list):
                min_start, _ = day_bounds_utc_naive(min(ts for ts in ts_list if ts is not None))
                _, max_end = day_bounds_utc_naive(max(ts for ts in ts_list if ts is not None))
                conds.extend([TaskRecord.created_at >= min_start, TaskRecord.created_at < max_end])
            target_map = {
                t.task_id: t
                for t in (await session.scalars(select(TaskRecord).where(*conds))).all()
            }

        kafka_event_ids = {d.event_id for d in dispatches if d.delivery_mode == "kafka"}
        outbox_by_dispatch: dict[str, EventKafkaOutbox] = {}
        normal_outbox_by_event: dict[str, EventKafkaOutbox] = {}
        if kafka_event_ids:
            outbox_rows = (
                await session.scalars(
                    select(EventKafkaOutbox).where(EventKafkaOutbox.event_id.in_(kafka_event_ids))
                )
            ).all()
            for row in outbox_rows:
                if row.target_dispatch_id is not None:
                    outbox_by_dispatch[row.target_dispatch_id] = row
                elif row.dispatch_kind == "normal":
                    normal_outbox_by_event[row.event_id] = row

        items: list[DispatchTraceItem] = []
        for disp in dispatches:
            target = target_map.get(disp.target_task_id) if disp.target_task_id else None
            target_trace = (
                TargetTaskTrace(
                    task_id=target.task_id,
                    status=target.status,
                    retry_count=target.retry_count,
                    worker_id=target.worker_id,
                    rerun_of_task_id=target.rerun_of_task_id,
                    receipt=target.receipt,
                    finished_at_ms=target.finished_at,
                )
                if target is not None
                else None
            )
            target_status = target.status if target is not None else disp.status
            kafka_partition: int | None = None
            kafka_offset: int | None = None
            if disp.delivery_mode == "kafka":
                outbox = outbox_by_dispatch.get(disp.dispatch_id)
                if outbox is None and disp.dispatch_kind == "normal":
                    outbox = normal_outbox_by_event.get(disp.event_id)
                if outbox is not None:
                    kafka_partition = outbox.partition
                    kafka_offset = outbox.offset
            items.append(
                DispatchTraceItem(
                    dispatch_id=disp.dispatch_id,
                    event_id=disp.event_id,
                    trace_id=disp.trace_id,
                    recipient_service=disp.recipient_service,
                    step=disp.step,
                    delivery_mode=disp.delivery_mode,
                    target_queue=disp.target_queue,
                    kafka_topic=disp.kafka_topic,
                    kafka_group_id=disp.kafka_group_id,
                    kafka_published_at_ms=disp.kafka_published_at_ms,
                    kafka_partition=kafka_partition,
                    kafka_offset=kafka_offset,
                    consumed_at_ms=disp.consumed_at_ms,
                    duration_ms=disp.duration_ms,
                    receipt=disp.receipt,
                    dispatch_kind=disp.dispatch_kind,
                    status=disp.status,
                    target_task_id=disp.target_task_id,
                    parent_dispatch_id=disp.parent_dispatch_id,
                    rerun_idempotency_key=disp.rerun_idempotency_key,
                    last_error=disp.last_error,
                    target_status=target_status,
                    target_task=target_trace,
                )
            )
        return items

    async def list_events(
        self,
        *,
        identity: Identity,
        business_id: str | None = None,
        event_type: str | None = None,
        trace_id: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> EventListResponse:
        conditions = [
            identity.condition(
                "task_read",
                business=EventRecord.business_id,
                event_type=EventRecord.event_type,
            )
        ]
        if business_id:
            conditions.append(EventRecord.business_id == business_id)
        if event_type:
            conditions.append(EventRecord.event_type == event_type)
        if trace_id:
            conditions.append(EventRecord.trace_id == trace_id)
        if cursor:
            c_time, c_eid = _decode_cursor(cursor)
            conditions.append(
                or_(
                    EventRecord.created_at < c_time,
                    and_(EventRecord.created_at == c_time, EventRecord.event_id < c_eid),
                )
            )
        stmt = (
            select(EventRecord)
            .where(*conditions)
            .order_by(desc(EventRecord.created_at), desc(EventRecord.event_id))
            .limit(limit + 1)
        )
        async with self.session_factory() as session:
            rows = (await session.scalars(stmt)).all()
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        now_ms = int(time.time() * 1000)
        items = [self._event_to_detail(r, now_ms=now_ms) for r in page_rows]
        next_cursor = (
            _encode_cursor(page_rows[-1].created_at, page_rows[-1].event_id)
            if has_more
            else None
        )
        return EventListResponse(items=items, next_cursor=next_cursor)

    async def get_event(self, event_id: str, identity: Identity) -> EventDetailResponse:
        async with self.session_factory() as session:
            row = await self._load_event(session, event_id, identity)
        return self._event_to_detail(row)

    async def get_event_deliveries(
        self, event_id: str, identity: Identity
    ) -> EventDeliveriesResponse:
        async with self.session_factory() as session:
            ev = await self._load_event(session, event_id, identity)
            dispatches = (
                await session.scalars(
                    select(DeliveryDispatch)
                    .where(DeliveryDispatch.event_id == event_id)
                    .order_by(DeliveryDispatch.created_at.asc())
                )
            ).all()
            items = await self._build_dispatch_items(session, list(dispatches))
        return EventDeliveriesResponse(
            event=self._event_to_detail(ev),
            deliveries=items,
        )

    async def get_event_artifacts(
        self, event_id: str, identity: Identity
    ) -> EventArtifactsResponse:
        async with self.session_factory() as session:
            ev = await self._load_event(session, event_id, identity)
        now_ms = int(time.time() * 1000)
        expired = bool(
            ev.artifact_expires_at_ms is not None and now_ms > ev.artifact_expires_at_ms
        )
        return EventArtifactsResponse(
            event_id=ev.event_id,
            trace_id=ev.trace_id,
            business_id=ev.business_id,
            artifacts=[ArtifactRef.model_validate(a) for a in (ev.artifacts or [])],
            artifact_expires_at_ms=ev.artifact_expires_at_ms,
            artifact_expired=expired,
            artifact_deleted=ev.artifact_deleted,
        )

    async def get_trace(self, trace_id: str, identity: Identity) -> TraceResponse:
        identity.scopes("task_read")
        async with self.session_factory() as session:
            events = (
                await session.scalars(
                    select(EventRecord)
                    .where(EventRecord.trace_id == trace_id)
                    .order_by(EventRecord.depth.asc(), EventRecord.emitted_at_ms.asc())
                )
            ).all()
            tasks = (
                await session.scalars(
                    select(TaskRecord)
                    .where(TaskRecord.trace_id == trace_id)
                    .order_by(TaskRecord.depth.asc(), TaskRecord.created_at.asc())
                )
            ).all()
            if not events and not tasks:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Trace not found")
            for ev in events:
                identity.require("task_read", ev.business_id, event_type=ev.event_type)
            for t in tasks:
                identity.require("task_read", t.business_id, t.queue)
            dispatches = (
                await session.scalars(
                    select(DeliveryDispatch)
                    .where(DeliveryDispatch.trace_id == trace_id)
                    .order_by(DeliveryDispatch.created_at.asc())
                )
            ).all()
            dispatch_items = await self._build_dispatch_items(session, list(dispatches))
        now_ms = int(time.time() * 1000)
        return TraceResponse(
            trace_id=trace_id,
            events=[self._event_to_detail(ev, now_ms=now_ms) for ev in events],
            tasks=[self.dispatcher._row_to_detail(t) for t in tasks],
            dispatches=dispatch_items,
        )

    async def rerun_step(
        self,
        event_id: str,
        recipient_service: str,
        step: str,
        req: RerunStepRequest,
        identity: Identity,
    ) -> RerunStepResponse:
        now_ms = int(time.time() * 1000)
        scoped_idemp_key = hashlib.sha256(
            json.dumps([event_id, recipient_service, step, req.idempotency_key]).encode()
        ).hexdigest()

        async with self.session_factory() as session:
            ev = await self._load_event(session, event_id, identity)
            orig_dispatch = (
                await session.execute(
                    select(DeliveryDispatch)
                    .where(
                        DeliveryDispatch.event_id == event_id,
                        DeliveryDispatch.recipient_service == recipient_service,
                        DeliveryDispatch.step == step,
                        DeliveryDispatch.dispatch_kind == "normal",
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if orig_dispatch is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"No dispatch found for ({recipient_service}, {step})",
                )

            if orig_dispatch.delivery_mode in ("kafka", "webhook"):
                identity.require(
                    "task_rerun", ev.business_id, event_type=ev.event_type
                )
            else:
                identity.require(
                    "task_rerun", ev.business_id, orig_dispatch.target_queue, ev.event_type
                )

            existing_rerun = (
                await session.execute(
                    select(DeliveryDispatch).where(
                        DeliveryDispatch.rerun_idempotency_key == scoped_idemp_key
                    )
                )
            ).scalar_one_or_none()
            if existing_rerun is not None:
                return RerunStepResponse(
                    dispatch_id=existing_rerun.dispatch_id,
                    target_task_id=existing_rerun.target_task_id or "",
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    recipient_service=recipient_service,
                    step=step,
                    status=existing_rerun.status,
                    deduplicated=True,
                )

            if ev.artifact_deleted:
                raise HTTPException(
                    status_code=status.HTTP_410_GONE,
                    detail={
                        "code": "ARTIFACT_DELETED",
                        "message": "Artifact has been deleted; cannot rerun step",
                    },
                )
            if ev.artifact_expires_at_ms is not None and now_ms > ev.artifact_expires_at_ms:
                raise HTTPException(
                    status_code=status.HTTP_410_GONE,
                    detail={
                        "code": "ARTIFACT_EXPIRED",
                        "message": "Artifact retention window expired; cannot rerun step",
                    },
                )

            new_dispatch_id = uuid7(now_ms)
            if orig_dispatch.delivery_mode == "kafka":
                new_disp = DeliveryDispatch(
                    dispatch_id=new_dispatch_id,
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    business_id=ev.business_id,
                    recipient_service=recipient_service,
                    step=step,
                    target_queue=None,
                    delivery_mode="kafka",
                    kafka_topic=orig_dispatch.kafka_topic,
                    kafka_group_id=orig_dispatch.kafka_group_id,
                    dispatch_kind="rerun",
                    normal_dedup_key=None,
                    rerun_idempotency_key=scoped_idemp_key,
                    status="PENDING",
                    target_task_id=None,
                    parent_dispatch_id=orig_dispatch.dispatch_id,
                    emitted_at_ms=ev.emitted_at_ms,
                )
                new_outbox = EventKafkaOutbox(
                    outbox_id=uuid7(now_ms),
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    business_id=ev.business_id,
                    event_type=ev.event_type,
                    topic=orig_dispatch.kafka_topic or "",
                    dispatch_kind="rerun",
                    target_service=recipient_service,
                    target_step=step,
                    target_dispatch_id=new_dispatch_id,
                    status="PENDING",
                )
                session.add(new_disp)
                session.add(new_outbox)
                try:
                    await session.commit()
                except IntegrityError:
                    await session.rollback()
                    dup = (
                        await session.execute(
                            select(DeliveryDispatch).where(
                                DeliveryDispatch.rerun_idempotency_key == scoped_idemp_key
                            )
                        )
                    ).scalar_one()
                    return RerunStepResponse(
                        dispatch_id=dup.dispatch_id,
                        target_task_id=dup.target_task_id or "",
                        event_id=event_id,
                        trace_id=ev.trace_id,
                        recipient_service=recipient_service,
                        step=step,
                        status=dup.status,
                        deduplicated=True,
                    )
                return RerunStepResponse(
                    dispatch_id=new_dispatch_id,
                    target_task_id="",
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    recipient_service=recipient_service,
                    step=step,
                    status="PENDING",
                    deduplicated=False,
                )

            if orig_dispatch.delivery_mode == "webhook":
                new_disp = DeliveryDispatch(
                    dispatch_id=new_dispatch_id,
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    business_id=ev.business_id,
                    recipient_service=recipient_service,
                    step=step,
                    target_queue=None,
                    delivery_mode="webhook",
                    webhook_url=orig_dispatch.webhook_url,
                    dispatch_kind="rerun",
                    normal_dedup_key=None,
                    rerun_idempotency_key=scoped_idemp_key,
                    status="PENDING",
                    target_task_id=None,
                    parent_dispatch_id=orig_dispatch.dispatch_id,
                    emitted_at_ms=ev.emitted_at_ms,
                )
                session.add(new_disp)
                try:
                    await session.commit()
                except IntegrityError:
                    await session.rollback()
                    dup = (
                        await session.execute(
                            select(DeliveryDispatch).where(
                                DeliveryDispatch.rerun_idempotency_key == scoped_idemp_key
                            )
                        )
                    ).scalar_one()
                    return RerunStepResponse(
                        dispatch_id=dup.dispatch_id,
                        target_task_id=dup.target_task_id or "",
                        event_id=event_id,
                        trace_id=ev.trace_id,
                        recipient_service=recipient_service,
                        step=step,
                        status=dup.status,
                        deduplicated=True,
                    )
                return RerunStepResponse(
                    dispatch_id=new_dispatch_id,
                    target_task_id="",
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    recipient_service=recipient_service,
                    step=step,
                    status="PENDING",
                    deduplicated=False,
                )

            new_target_task_id = uuid7(now_ms)
            priority = req.priority if req.priority is not None else 5
            payload = {
                "event_id": event_id,
                "trace_id": ev.trace_id,
                "parent_event_id": ev.parent_event_id,
                "source_task_id": ev.source_task_id,
                "business_id": ev.business_id,
                "business_request_id": ev.business_request_id,
                "event_type": ev.event_type,
                "recipient_service": recipient_service,
                "step": step,
                "summary": ev.summary,
                "artifacts": ev.artifacts,
                "extra": ev.extra,
                "rerun_of_task_id": orig_dispatch.target_task_id,
            }
            new_task = TaskRecord(
                task_id=new_target_task_id,
                queue=orig_dispatch.target_queue,
                priority=priority,
                status="READY",
                idempotency_key=None,
                payload=payload,
                receipt=None,
                retry_count=0,
                worker_id=None,
                scheduled_at=now_ms,
                pulled_at=None,
                finished_at=None,
                created_at=_ms_to_naive_utc(now_ms),
                business_id=ev.business_id,
                lease_generation=0,
                trace_id=ev.trace_id,
                trigger_event_id=event_id,
                depth=ev.depth + 1,
                recipient_service=recipient_service,
                step=step,
                rerun_of_task_id=orig_dispatch.target_task_id,
            )
            new_disp = DeliveryDispatch(
                dispatch_id=new_dispatch_id,
                event_id=event_id,
                trace_id=ev.trace_id,
                business_id=ev.business_id,
                recipient_service=recipient_service,
                step=step,
                target_queue=orig_dispatch.target_queue,
                dispatch_kind="rerun",
                normal_dedup_key=None,
                rerun_idempotency_key=scoped_idemp_key,
                status="DISPATCHED",
                target_task_id=new_target_task_id,
                parent_dispatch_id=orig_dispatch.dispatch_id,
                emitted_at_ms=ev.emitted_at_ms,
            )
            session.add(new_task)
            session.add(new_disp)
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                dup = (
                    await session.execute(
                        select(DeliveryDispatch).where(
                            DeliveryDispatch.rerun_idempotency_key == scoped_idemp_key
                        )
                    )
                ).scalar_one()
                return RerunStepResponse(
                    dispatch_id=dup.dispatch_id,
                    target_task_id=dup.target_task_id or "",
                    event_id=event_id,
                    trace_id=ev.trace_id,
                    recipient_service=recipient_service,
                    step=step,
                    status=dup.status,
                    deduplicated=True,
                )

        await self._project_task_to_redis(new_task, artifacts=ev.artifacts)
        log_event(
            logger,
            logging.INFO,
            "delivery_rerun",
            dispatch_id=new_dispatch_id,
            target_task_id=new_target_task_id,
            event_id=event_id,
            trace_id=ev.trace_id,
            recipient_service=recipient_service,
            step=step,
            deduplicated=False,
        )
        return RerunStepResponse(
            dispatch_id=new_dispatch_id,
            target_task_id=new_target_task_id,
            event_id=event_id,
            trace_id=ev.trace_id,
            recipient_service=recipient_service,
            step=step,
            status="DISPATCHED",
            deduplicated=False,
        )

    async def get_stats(
        self,
        business_id: str | None,
        recipient_service: str | None,
        start_time: datetime | None,
        end_time: datetime | None,
        identity: Identity,
        queue: str | None = None,
    ) -> DeliveryStatsResponse:
        scopes = identity.queue_scopes("monitor", queue) if queue else identity.scopes("monitor")
        if business_id and not any(
            not grant.business_id or grant.business_id == business_id for grant in scopes
        ):
            raise forbidden()
        now_utc = datetime.now(UTC).replace(tzinfo=None)
        eff_end = _naive_utc(end_time) if end_time is not None else now_utc
        eff_start = (
            _naive_utc(start_time) if start_time is not None else eff_end - timedelta(hours=24)
        )
        if eff_start > eff_end:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="start_time must precede end_time",
            )
        if (eff_end - eff_start) > timedelta(days=self.settings.max_query_span_days):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Query time span cannot exceed {self.settings.max_query_span_days} days",
            )

        now_ms = int(time.time() * 1000)
        start_ms = int(eff_start.replace(tzinfo=UTC).timestamp() * 1000)
        end_ms = int(eff_end.replace(tzinfo=UTC).timestamp() * 1000)
        proc_day_start = eff_start.replace(hour=0, minute=0, second=0, microsecond=0)

        async with self.session_factory() as session:
            ev_conds = [
                identity.condition("monitor", business=EventRecord.business_id),
                EventRecord.emitted_at_ms >= start_ms,
                EventRecord.emitted_at_ms <= end_ms,
            ]
            if business_id:
                ev_conds.append(EventRecord.business_id == business_id)
            event_emitted_count = (
                await session.scalar(
                    select(func.count(EventRecord.event_id)).where(*ev_conds)
                )
            ) or 0

            disp_conds = [
                identity.condition(
                    "monitor",
                    business=DeliveryDispatch.business_id,
                    queue=DeliveryDispatch.target_queue,
                ),
                DeliveryDispatch.emitted_at_ms >= start_ms,
                DeliveryDispatch.emitted_at_ms <= end_ms,
            ]
            if business_id:
                disp_conds.append(DeliveryDispatch.business_id == business_id)
            if queue:
                disp_conds.append(DeliveryDispatch.target_queue == queue)
            if recipient_service:
                disp_conds.append(DeliveryDispatch.recipient_service == recipient_service)

            timeout_ms_expr = (
                func.coalesce(
                    EventTypeConfigRecord.e2e_timeout_seconds,
                    self.settings.default_e2e_timeout_seconds,
                )
                * 1000
            )
            e2e_timeout_cond = or_(
                and_(
                    TaskRecord.status == "SUCCEEDED",
                    TaskRecord.finished_at.isnot(None),
                    (TaskRecord.finished_at - DeliveryDispatch.emitted_at_ms) > timeout_ms_expr,
                ),
                and_(
                    or_(TaskRecord.task_id.is_(None), TaskRecord.status != "SUCCEEDED"),
                    (now_ms - DeliveryDispatch.emitted_at_ms) > timeout_ms_expr,
                ),
            )
            agg_stmt = (
                select(
                    func.coalesce(
                        func.sum(case((DeliveryDispatch.dispatch_kind == "rerun", 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(case((TaskRecord.status == "SUCCEEDED", 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(case((TaskRecord.status == "DEAD", 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(
                            case(
                                (
                                    TaskRecord.task_id.isnot(None),
                                    func.coalesce(TaskRecord.retry_count, 0),
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                    func.coalesce(func.sum(case((e2e_timeout_cond, 1), else_=0)), 0),
                    func.coalesce(
                        func.sum(
                            case(
                                (
                                    and_(
                                        DeliveryDispatch.delivery_mode == "kafka",
                                        DeliveryDispatch.status == "KAFKA_PUBLISHED",
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                    func.coalesce(
                        func.sum(
                            case(
                                (
                                    and_(
                                        DeliveryDispatch.delivery_mode == "kafka",
                                        DeliveryDispatch.status == "CONSUMED",
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                    func.coalesce(
                        func.sum(
                            case(
                                (
                                    and_(
                                        DeliveryDispatch.delivery_mode == "kafka",
                                        DeliveryDispatch.status == "FAILED",
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                )
                .select_from(DeliveryDispatch)
                .outerjoin(
                    EventRecord, EventRecord.event_id == DeliveryDispatch.event_id
                )
                .outerjoin(
                    EventTypeConfigRecord,
                    and_(
                        EventTypeConfigRecord.business_id == DeliveryDispatch.business_id,
                        EventTypeConfigRecord.event_type == EventRecord.event_type,
                    ),
                )
                .outerjoin(
                    TaskRecord,
                    and_(
                        TaskRecord.task_id == DeliveryDispatch.target_task_id,
                        TaskRecord.created_at >= proc_day_start,
                    ),
                )
                .where(*disp_conds)
            )
            (
                manual_rerun,
                target_succeeded,
                target_failed,
                auto_retry,
                e2e_timeout,
                kafka_published,
                kafka_consumed,
                kafka_failed,
            ) = (await session.execute(agg_stmt)).one()

            return DeliveryStatsResponse(
                business_id=business_id,
                recipient_service=recipient_service,
                event_emitted_count=int(event_emitted_count),
                target_succeeded_count=int(target_succeeded),
                target_failed_count=int(target_failed),
                auto_retry_count=int(auto_retry),
                manual_rerun_count=int(manual_rerun),
                e2e_timeout_count=int(e2e_timeout),
                kafka_published_count=int(kafka_published),
                kafka_consumed_count=int(kafka_consumed),
                kafka_failed_count=int(kafka_failed),
            )

    async def report_kafka_receipts_batch(
        self, req: KafkaReceiptBatchRequest, identity: Identity
    ) -> KafkaReceiptBatchResponse:
        now_ms = int(time.time() * 1000)
        for item in req.receipts:
            if item.receipt is not None:
                encoded = json.dumps(item.receipt, separators=(",", ":"), ensure_ascii=False).encode(
                    "utf-8"
                )
                if len(encoded) > self.settings.max_receipt_bytes:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Receipt exceeds max_receipt_bytes ({self.settings.max_receipt_bytes})",
                    )

        updated_count = 0
        deduplicated_count = 0
        async with self.session_factory.begin() as session:
            for item in req.receipts:
                if item.dispatch_id is not None:
                    disp = await session.get(DeliveryDispatch, item.dispatch_id)
                else:
                    disp = (
                        await session.scalars(
                            select(DeliveryDispatch)
                            .where(
                                DeliveryDispatch.event_id == item.event_id,
                                DeliveryDispatch.recipient_service == identity.service_name,
                                DeliveryDispatch.step == item.step,
                                DeliveryDispatch.delivery_mode == "kafka",
                                DeliveryDispatch.dispatch_kind == "normal",
                            )
                            .limit(1)
                        )
                    ).first()

                if disp is None:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=f"Kafka dispatch not found for event {item.event_id} step {item.step}",
                    )
                if disp.recipient_service != identity.service_name or disp.delivery_mode != "kafka":
                    raise forbidden()

                if (
                    disp.status == item.status
                    and disp.last_error == item.error_message
                    and disp.receipt == item.receipt
                ):
                    deduplicated_count += 1
                    continue

                disp.status = item.status
                disp.consumed_at_ms = item.consumed_at_ms if item.consumed_at_ms is not None else now_ms
                disp.duration_ms = item.duration_ms
                disp.last_error = item.error_message
                disp.receipt = item.receipt
                KAFKA_RECEIPTS_REPORTED.labels(status=item.status).inc()
                updated_count += 1

        return KafkaReceiptBatchResponse(
            updated_count=updated_count,
            deduplicated_count=deduplicated_count,
        )

    async def get_backlog(
        self,
        business_id: str | None,
        identity: Identity,
        queue: str | None = None,
    ) -> DeliveryBacklogResponse:
        scopes = identity.queue_scopes("monitor", queue) if queue else identity.scopes("monitor")
        if business_id and not any(
            not grant.business_id or grant.business_id == business_id for grant in scopes
        ):
            raise forbidden()
        now_ms = int(time.time() * 1000)
        async with self.session_factory() as session:
            task_scope = [
                identity.condition(
                    "monitor", business=TaskRecord.business_id, queue=TaskRecord.queue
                )
            ]
            dispatch_scope = [
                identity.condition(
                    "monitor",
                    business=DeliveryDispatch.business_id,
                    queue=DeliveryDispatch.target_queue,
                )
            ]
            if business_id:
                task_scope.append(TaskRecord.business_id == business_id)
                dispatch_scope.append(DeliveryDispatch.business_id == business_id)
            if queue:
                task_scope.append(TaskRecord.queue == queue)
                dispatch_scope.append(DeliveryDispatch.target_queue == queue)

            async def summary(timestamp, *conditions) -> BacklogSegment:
                count, oldest = (
                    await session.execute(
                        select(func.count(), func.min(timestamp)).where(*conditions)
                    )
                ).one()
                return BacklogSegment(
                    count=count, oldest_wait_ms=max(now_ms - oldest, 0) if oldest is not None else 0
                )

            ready = [*task_scope, TaskRecord.status == "READY", TaskRecord.scheduled_at <= now_ms]
            targets = await summary(
                TaskRecord.scheduled_at, TaskRecord.trigger_event_id.is_not(None), *ready
            )
            pending = await summary(
                DeliveryDispatch.emitted_at_ms,
                DeliveryDispatch.status == "PENDING",
                *dispatch_scope,
            )
        return DeliveryBacklogResponse(
            dispatch_pending=pending,
            target_ready=targets,
        )
