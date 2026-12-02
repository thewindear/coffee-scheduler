import hashlib
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import HTTPException, status
from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Identity, forbidden, insert_once
from app.core.config import Settings
from app.core.logging import log_event
from app.core.metrics import TASKS_SUBMITTED
from app.core.redis_client import RedisLuaManager
from app.core.uuidv7 import day_bounds_utc_naive, extract_uuid7_timestamp_ms, uuid7
from app.models.tables import (
    DeliveryDispatch,
    SourceSubmission,
    TaskCompletion,
    TaskRecord,
    TaskTypeConfigRecord,
)
from app.schemas.delivery import (
    BacklogSegment,
    CompletionTrace,
    DeliveryBacklogResponse,
    DeliveryStatsResponse,
    DispatchTraceItem,
    ProcessingTaskTrace,
    RerunStepRequest,
    RerunStepResponse,
    SourceRerunRequest,
    TaskArtifactsResponse,
    TaskDeliveriesResponse,
)
from app.schemas.tasks import ArtifactRef, TaskSubmitResponse
from app.services.dispatcher import (
    TaskDispatcher,
    _ms_to_naive_utc,
    _naive_utc,
    _public_payload,
    build_task_hash_fields,
)

logger = logging.getLogger(__name__)


class DeliveryDispatcher:
    """Handles background result dispatch, Redis reconciliation, lineage queries, reruns, and stats."""

    def __init__(
        self,
        redis_mgr: RedisLuaManager,
        dispatcher: TaskDispatcher,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
    ) -> None:
        self.redis_mgr = redis_mgr
        self.redis = redis_mgr.redis
        self.dispatcher = dispatcher
        self.session_factory = session_factory
        self.settings = settings

    async def _project_tasks_to_redis(
        self,
        items: list[tuple[TaskRecord, list[dict[str, Any]] | None]],
    ) -> list[bool]:
        """Batch-project persistent source/processing TaskRecords into Redis if not terminal or leased."""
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
                        _public_payload(task_row.task_kind, task_row.payload),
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
                    task_kind=task_row.task_kind,
                    retry_count=task_row.retry_count,
                    lease_generation=task_row.lease_generation,
                    idempotency_key=task_row.idempotency_key,
                    business_id=task_row.business_id,
                    task_type=task_row.task_type,
                    business_request_id=task_row.business_request_id,
                    source_task_id=task_row.source_task_id,
                    completion_id=task_row.completion_id,
                    recipient_service=task_row.recipient_service,
                    step=task_row.step,
                    parent_task_id=task_row.parent_task_id,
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
                args = [
                    self.redis_mgr.prefix,
                    task_row.task_id,
                    task_row.queue,
                    task_row.priority,
                    now_ms,
                    task_row.scheduled_at,
                    "project",
                    self.settings.idempotency_ttl_seconds,
                    *(value for pair in fields.items() for value in pair),
                ]
                await enqueue_script(keys=keys, args=args, client=pipe)
            raw_results = await pipe.execute()

        for idx, res in zip(eligible, raw_results, strict=True):
            results[idx] = bool(res[2])
        return results

    async def _project_task_to_redis(
        self,
        task_row: TaskRecord,
        artifacts: list[dict[str, Any]] | None = None,
    ) -> bool:
        """Project a persistent source/processing TaskRecord into Redis if not terminal or leased."""
        return (await self._project_tasks_to_redis([(task_row, artifacts)]))[0]

    async def _dispatch_batch(self) -> tuple[int, int]:
        """Process one batch of pending HTTP dispatches and project to Redis."""
        projections: list[tuple[TaskRecord, list[dict[str, Any]] | None]] = []
        async with self.session_factory.begin() as session:
            pending = (
                DeliveryDispatch.status == "PENDING",
                DeliveryDispatch.delivery_mode == "http",
            )
            if session.get_bind().dialect.name == "sqlite":
                # SQLite serializes writers and has no SELECT FOR UPDATE.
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

            comp_ids = {disp.completion_id for disp in pending_rows}
            completions_map = {
                comp.completion_id: comp
                for comp in (
                    await session.scalars(
                        select(TaskCompletion).where(TaskCompletion.completion_id.in_(comp_ids))
                    )
                ).all()
            }

            proc_ids = [disp.processing_task_id for disp in pending_rows if disp.processing_task_id]
            existing_tasks_map: dict[str, TaskRecord] = {}
            if proc_ids:
                task_conds = [TaskRecord.task_id.in_(proc_ids)]
                ts_list = [extract_uuid7_timestamp_ms(pid) for pid in proc_ids]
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
                completion = completions_map.get(disp.completion_id)
                if completion is None:
                    continue

                proc_task_id = disp.processing_task_id
                task_row = existing_tasks_map.get(proc_task_id) if proc_task_id else None

                if task_row is None:
                    proc_task_id = proc_task_id or uuid7(now_ms)
                    payload = {
                        "source_task_id": disp.source_task_id,
                        "completion_id": disp.completion_id,
                        "business_id": disp.business_id,
                        "business_request_id": completion.business_request_id,
                        "task_type": completion.task_type,
                        "recipient_service": disp.recipient_service,
                        "step": disp.step,
                        "summary": completion.summary,
                        "artifacts": completion.artifacts,
                    }
                    task_row = TaskRecord(
                        task_id=proc_task_id,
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
                        task_kind="processing",
                        business_id=disp.business_id,
                        business_request_id=completion.business_request_id,
                        task_type=completion.task_type,
                        lease_generation=0,
                        source_task_id=disp.source_task_id,
                        completion_id=disp.completion_id,
                        recipient_service=disp.recipient_service,
                        step=disp.step,
                    )
                    new_tasks.append(task_row)

                disp.processing_task_id = proc_task_id
                disp.status = "DISPATCHED"
                projections.append((task_row, completion.artifacts))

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
                    processing_task_id=task_row.task_id,
                    source_task_id=task_row.source_task_id,
                    completion_id=task_row.completion_id,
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
            artifacts = row.payload.get("artifacts", []) if row.task_kind == "processing" else None
            to_project.append((row, artifacts))
            if len(to_project) >= remaining_budget:
                break

        if not to_project:
            return 0
        results = await self._project_tasks_to_redis(to_project)
        return sum(1 for ok in results if ok)

    async def reconcile_once(self) -> int:
        """Reconcile recent persistent READY/DELAYED/RUNNING tasks missing from Redis."""
        repaired = 0
        chunk_size = self.settings.delivery_batch_size
        cutoff = datetime.now(UTC).replace(tzinfo=None) - timedelta(
            hours=self.settings.delivery_reconcile_window_hours
        )
        async with self.session_factory() as session:
            stmt = (
                select(TaskRecord)
                .where(
                    TaskRecord.task_kind.in_(["source", "processing"]),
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

    async def _load_source(
        self, session: AsyncSession, task_id: str, identity: Identity
    ) -> TaskRecord:
        identity.scopes("task_read")
        row = await self.dispatcher._find_task_record(session, task_id)
        if row is None:
            raise HTTPException(404, "Source task not found")
        identity.require("task_read", row.business_id, row.queue, row.task_type)
        if row.task_kind != "source":
            raise HTTPException(404, "Source task not found")
        return row

    async def get_task_deliveries(
        self, source_task_id: str, identity: Identity
    ) -> TaskDeliveriesResponse:
        now_ms = int(time.time() * 1000)
        async with self.session_factory() as session:
            source = await self._load_source(session, source_task_id, identity)

            comp = (
                await session.execute(
                    select(TaskCompletion).where(TaskCompletion.source_task_id == source_task_id)
                )
            ).scalar_one_or_none()

            child_rows = (
                (
                    await session.execute(
                        select(TaskRecord.task_id).where(
                            TaskRecord.parent_task_id == source_task_id,
                            TaskRecord.task_kind == "source",
                        )
                    )
                )
                .scalars()
                .all()
            )

            dispatches = (
                (
                    await session.execute(
                        select(DeliveryDispatch)
                        .where(DeliveryDispatch.source_task_id == source_task_id)
                        .order_by(DeliveryDispatch.created_at.asc())
                    )
                )
                .scalars()
                .all()
            )

            items: list[DispatchTraceItem] = []
            for d in dispatches:
                proc_trace: ProcessingTaskTrace | None = None
                proc_status = "UNKNOWN"
                if d.delivery_mode == "http":
                    if d.processing_task_id:
                        p_row = await self.dispatcher._find_task_record(
                            session, d.processing_task_id
                        )
                        if p_row is not None:
                            proc_status = p_row.status
                            proc_trace = ProcessingTaskTrace(
                                task_id=p_row.task_id,
                                status=p_row.status,
                                retry_count=p_row.retry_count,
                                worker_id=p_row.worker_id,
                                parent_task_id=p_row.parent_task_id,
                                rerun_of_task_id=p_row.rerun_of_task_id,
                                processing_result=p_row.processing_result,
                                receipt=p_row.receipt,
                                finished_at_ms=p_row.finished_at,
                            )
                    else:
                        proc_status = "PENDING_DISPATCH"
                else:
                    proc_status = "UNKNOWN"

                items.append(
                    DispatchTraceItem(
                        dispatch_id=d.dispatch_id,
                        recipient_service=d.recipient_service,
                        step=d.step,
                        target_queue=d.target_queue,
                        delivery_mode=d.delivery_mode,
                        dispatch_kind=d.dispatch_kind,
                        status=d.status,
                        processing_task_id=d.processing_task_id,
                        parent_dispatch_id=d.parent_dispatch_id,
                        rerun_idempotency_key=d.rerun_idempotency_key,
                        kafka_delivery_id=d.kafka_delivery_id,
                        kafka_topic=d.kafka_topic,
                        kafka_published_at_ms=d.kafka_published_at_ms,
                        last_error=d.last_error,
                        processing_status=proc_status,
                        processing_task=proc_trace,
                    )
                )

            comp_trace: CompletionTrace | None = None
            if comp is not None:
                expired = bool(
                    comp.artifact_expires_at_ms is not None and now_ms > comp.artifact_expires_at_ms
                )
                comp_trace = CompletionTrace(
                    completion_id=comp.completion_id,
                    lease_generation=comp.lease_generation,
                    worker_id=comp.worker_id,
                    completed_at_ms=comp.completed_at_ms,
                    summary=comp.summary,
                    artifacts=[ArtifactRef.model_validate(a) for a in comp.artifacts],
                    artifact_expires_at_ms=comp.artifact_expires_at_ms,
                    artifact_expired=expired,
                    artifact_deleted=comp.artifact_deleted,
                )

            return TaskDeliveriesResponse(
                source_task_id=source_task_id,
                business_id=source.business_id,
                business_request_id=source.business_request_id,
                task_type=source.task_type,
                status=source.status,
                parent_task_id=source.parent_task_id,
                child_source_task_ids=list(child_rows),
                completion=comp_trace,
                deliveries=items,
            )

    async def get_task_artifacts(
        self, source_task_id: str, identity: Identity
    ) -> TaskArtifactsResponse:
        now_ms = int(time.time() * 1000)
        async with self.session_factory() as session:
            await self._load_source(session, source_task_id, identity)
            comp = (
                await session.execute(
                    select(TaskCompletion).where(TaskCompletion.source_task_id == source_task_id)
                )
            ).scalar_one_or_none()
            if comp is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Completion record not found for source task",
                )
            expired = bool(
                comp.artifact_expires_at_ms is not None and now_ms > comp.artifact_expires_at_ms
            )
            return TaskArtifactsResponse(
                source_task_id=source_task_id,
                completion_id=comp.completion_id,
                business_id=comp.business_id,
                artifacts=[ArtifactRef.model_validate(a) for a in comp.artifacts],
                artifact_expires_at_ms=comp.artifact_expires_at_ms,
                artifact_expired=expired,
                artifact_deleted=comp.artifact_deleted,
            )

    async def rerun_step(
        self,
        source_task_id: str,
        recipient_service: str,
        step: str,
        req: RerunStepRequest,
        identity: Identity,
    ) -> RerunStepResponse:
        now_ms = int(time.time() * 1000)
        legacy_key = f"{source_task_id}:{recipient_service}:{step}:{req.idempotency_key}"
        scoped_idemp_key = hashlib.sha256(
            json.dumps([source_task_id, recipient_service, step, req.idempotency_key]).encode()
        ).hexdigest()

        async with self.session_factory() as session:
            source = await self._load_source(session, source_task_id, identity)

            comp = (
                await session.execute(
                    select(TaskCompletion).where(TaskCompletion.source_task_id == source_task_id)
                )
            ).scalar_one_or_none()
            if comp is None:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Source task has not completed yet",
                )

            completion_id = comp.completion_id
            orig_dispatch = (
                await session.execute(
                    select(DeliveryDispatch)
                    .where(
                        DeliveryDispatch.completion_id == completion_id,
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

            identity.require(
                "task_rerun", source.business_id, orig_dispatch.target_queue, source.task_type
            )

            # Resolve the original target before applying the write grant.
            existing_rerun = (
                await session.execute(
                    select(DeliveryDispatch).where(
                        DeliveryDispatch.rerun_idempotency_key.in_([scoped_idemp_key, legacy_key])
                    )
                )
            ).scalar_one_or_none()
            if existing_rerun is not None:
                return RerunStepResponse(
                    dispatch_id=existing_rerun.dispatch_id,
                    processing_task_id=existing_rerun.processing_task_id or "",
                    source_task_id=source_task_id,
                    completion_id=completion_id,
                    recipient_service=recipient_service,
                    step=step,
                    status=existing_rerun.status,
                    deduplicated=True,
                )

            if comp.artifact_deleted:
                raise HTTPException(
                    status_code=status.HTTP_410_GONE,
                    detail={
                        "code": "ARTIFACT_DELETED",
                        "message": "Artifact has been deleted; please rerun the source task",
                    },
                )
            if comp.artifact_expires_at_ms is not None and now_ms > comp.artifact_expires_at_ms:
                raise HTTPException(
                    status_code=status.HTTP_410_GONE,
                    detail={
                        "code": "ARTIFACT_EXPIRED",
                        "message": "Artifact retention window expired; please rerun the source task",
                    },
                )

            new_dispatch_id = uuid7(now_ms)
            new_proc_task_id = uuid7(now_ms)
            priority = req.priority if req.priority is not None else 5
            payload = {
                "source_task_id": source_task_id,
                "completion_id": completion_id,
                "business_id": comp.business_id,
                "business_request_id": comp.business_request_id,
                "task_type": comp.task_type,
                "recipient_service": recipient_service,
                "step": step,
                "summary": comp.summary,
                "artifacts": comp.artifacts,
                "rerun_of_task_id": orig_dispatch.processing_task_id,
            }
            new_task = TaskRecord(
                task_id=new_proc_task_id,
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
                task_kind="processing",
                business_id=comp.business_id,
                business_request_id=comp.business_request_id,
                task_type=comp.task_type,
                lease_generation=0,
                source_task_id=source_task_id,
                completion_id=completion_id,
                recipient_service=recipient_service,
                step=step,
                parent_task_id=orig_dispatch.processing_task_id,
                rerun_of_task_id=orig_dispatch.processing_task_id,
            )
            new_disp = DeliveryDispatch(
                dispatch_id=new_dispatch_id,
                completion_id=completion_id,
                source_task_id=source_task_id,
                business_id=comp.business_id,
                recipient_service=recipient_service,
                step=step,
                target_queue=orig_dispatch.target_queue,
                delivery_mode="http",
                dispatch_kind="rerun",
                normal_dedup_key=None,
                rerun_idempotency_key=scoped_idemp_key,
                status="DISPATCHED",
                processing_task_id=new_proc_task_id,
                parent_dispatch_id=orig_dispatch.dispatch_id,
                completed_at_ms=comp.completed_at_ms,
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
                    processing_task_id=dup.processing_task_id or "",
                    source_task_id=source_task_id,
                    completion_id=completion_id,
                    recipient_service=recipient_service,
                    step=step,
                    status=dup.status,
                    deduplicated=True,
                )

        await self._project_task_to_redis(new_task, artifacts=comp.artifacts)
        log_event(
            logger,
            logging.INFO,
            "delivery_rerun",
            dispatch_id=new_dispatch_id,
            processing_task_id=new_proc_task_id,
            source_task_id=source_task_id,
            completion_id=completion_id,
            recipient_service=recipient_service,
            step=step,
            deduplicated=False,
        )
        return RerunStepResponse(
            dispatch_id=new_dispatch_id,
            processing_task_id=new_proc_task_id,
            source_task_id=source_task_id,
            completion_id=completion_id,
            recipient_service=recipient_service,
            step=step,
            status="DISPATCHED",
            deduplicated=False,
        )

    async def rerun_source(
        self,
        source_task_id: str,
        req: SourceRerunRequest,
        identity: Identity,
    ) -> TaskSubmitResponse:
        now_ms = int(time.time() * 1000)
        async with self.session_factory() as session:
            orig = await self._load_source(session, source_task_id, identity)
            identity.require("task_rerun", orig.business_id, orig.queue, orig.task_type)

            new_task_id = uuid7(now_ms)
            if req.idempotency_key:
                scope = ["rerun", identity.service_name, source_task_id, req.idempotency_key]
                key = hashlib.sha256(json.dumps(scope).encode()).hexdigest()
                await insert_once(
                    session, SourceSubmission, "scope_key", scope_key=key, task_id=new_task_id
                )
                submission = await session.get(SourceSubmission, key, with_for_update=True)
                if submission.task_id != new_task_id:
                    existing = await self.dispatcher._find_task_record(session, submission.task_id)
                    return TaskSubmitResponse(
                        task_id=existing.task_id,
                        queue=existing.queue,
                        status=existing.status,
                        deduplicated=True,
                        task_kind="source",
                        business_id=existing.business_id,
                        task_type=existing.task_type,
                    )
            priority = req.priority if req.priority is not None else orig.priority
            scheduled_at_ms = now_ms + req.delay_seconds * 1000
            initial_status = "DELAYED" if scheduled_at_ms > now_ms else "READY"
            new_row = TaskRecord(
                task_id=new_task_id,
                queue=orig.queue,
                priority=priority,
                status=initial_status,
                idempotency_key=req.idempotency_key,
                payload=orig.payload,
                receipt=None,
                retry_count=0,
                worker_id=None,
                scheduled_at=scheduled_at_ms,
                pulled_at=None,
                finished_at=None,
                created_at=_ms_to_naive_utc(now_ms),
                task_kind="source",
                business_id=orig.business_id,
                business_request_id=orig.business_request_id,
                task_type=orig.task_type,
                lease_generation=0,
                parent_task_id=source_task_id,
                requested_recipients=orig.requested_recipients,
                lease_seconds=orig.lease_seconds,
                max_retries=orig.max_retries,
            )
            session.add(new_row)
            await session.commit()

        await self._project_task_to_redis(new_row)
        log_event(
            logger,
            logging.INFO,
            "task_rerun",
            task_id=new_task_id,
            parent_task_id=source_task_id,
            queue=orig.queue,
            business_id=orig.business_id,
            task_type=orig.task_type,
            status=initial_status,
            deduplicated=False,
        )
        return TaskSubmitResponse(
            task_id=new_task_id,
            queue=orig.queue,
            status=initial_status,
            task_kind="source",
            business_id=orig.business_id,
            task_type=orig.task_type,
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
            comp_conds = [
                identity.condition(
                    "monitor", business=TaskCompletion.business_id, queue=TaskRecord.queue
                ),
                TaskCompletion.completed_at_ms >= start_ms,
                TaskCompletion.completed_at_ms <= end_ms,
            ]
            if business_id:
                comp_conds.append(TaskCompletion.business_id == business_id)
            if queue:
                comp_conds.append(TaskRecord.queue == queue)
            source_succeeded_count = (
                await session.scalar(
                    select(func.count(TaskCompletion.completion_id))
                    .join(TaskRecord, TaskRecord.task_id == TaskCompletion.source_task_id)
                    .where(*comp_conds)
                )
            ) or 0

            disp_conds = [
                identity.condition(
                    "monitor",
                    business=DeliveryDispatch.business_id,
                    queue=DeliveryDispatch.target_queue,
                ),
                DeliveryDispatch.completed_at_ms >= start_ms,
                DeliveryDispatch.completed_at_ms <= end_ms,
            ]
            if business_id:
                disp_conds.append(DeliveryDispatch.business_id == business_id)
            if queue:
                disp_conds.append(DeliveryDispatch.target_queue == queue)
            if recipient_service:
                disp_conds.append(DeliveryDispatch.recipient_service == recipient_service)

            timeout_ms_expr = (
                func.coalesce(
                    TaskTypeConfigRecord.e2e_timeout_seconds,
                    self.settings.default_e2e_timeout_seconds,
                )
                * 1000
            )
            is_kafka = DeliveryDispatch.delivery_mode == "kafka"
            is_http = ~is_kafka
            e2e_timeout_cond = or_(
                and_(
                    is_kafka,
                    DeliveryDispatch.status != "KAFKA_PUBLISHED",
                    (now_ms - DeliveryDispatch.completed_at_ms) > timeout_ms_expr,
                ),
                and_(
                    is_http,
                    TaskRecord.status == "SUCCEEDED",
                    TaskRecord.finished_at.isnot(None),
                    (TaskRecord.finished_at - DeliveryDispatch.completed_at_ms) > timeout_ms_expr,
                ),
                and_(
                    is_http,
                    or_(TaskRecord.task_id.is_(None), TaskRecord.status != "SUCCEEDED"),
                    (now_ms - DeliveryDispatch.completed_at_ms) > timeout_ms_expr,
                ),
            )
            agg_stmt = (
                select(
                    func.coalesce(
                        func.sum(case((DeliveryDispatch.dispatch_kind == "rerun", 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(
                            case(
                                (and_(is_kafka, DeliveryDispatch.status == "KAFKA_PUBLISHED"), 1),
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
                                        is_kafka,
                                        DeliveryDispatch.status != "KAFKA_PUBLISHED",
                                        DeliveryDispatch.last_error.isnot(None),
                                        DeliveryDispatch.last_error != "",
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                    func.coalesce(
                        func.sum(case((and_(is_http, TaskRecord.status == "SUCCEEDED"), 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(case((and_(is_http, TaskRecord.status == "DEAD"), 1), else_=0)),
                        0,
                    ),
                    func.coalesce(
                        func.sum(
                            case(
                                (
                                    and_(is_http, TaskRecord.task_id.isnot(None)),
                                    func.coalesce(TaskRecord.retry_count, 0),
                                ),
                                else_=0,
                            )
                        ),
                        0,
                    ),
                    func.coalesce(func.sum(case((e2e_timeout_cond, 1), else_=0)), 0),
                )
                .select_from(DeliveryDispatch)
                .outerjoin(
                    TaskCompletion, TaskCompletion.completion_id == DeliveryDispatch.completion_id
                )
                .outerjoin(
                    TaskTypeConfigRecord,
                    and_(
                        TaskTypeConfigRecord.business_id == DeliveryDispatch.business_id,
                        TaskTypeConfigRecord.task_type == TaskCompletion.task_type,
                    ),
                )
                .outerjoin(
                    TaskRecord,
                    and_(
                        TaskRecord.task_id == DeliveryDispatch.processing_task_id,
                        TaskRecord.created_at >= proc_day_start,
                    ),
                )
                .where(*disp_conds)
            )
            (
                manual_rerun,
                kafka_published,
                kafka_failed,
                proc_succeeded,
                proc_failed,
                auto_retry,
                e2e_timeout,
            ) = (await session.execute(agg_stmt)).one()

            return DeliveryStatsResponse(
                business_id=business_id,
                recipient_service=recipient_service,
                source_succeeded_count=int(source_succeeded_count),
                processing_succeeded_count=int(proc_succeeded),
                processing_failed_count=int(proc_failed),
                auto_retry_count=int(auto_retry),
                manual_rerun_count=int(manual_rerun),
                kafka_published_count=int(kafka_published),
                kafka_failed_count=int(kafka_failed),
                kafka_unknown_processing_count=int(kafka_published),
                e2e_timeout_count=int(e2e_timeout),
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
            sources = await summary(
                TaskRecord.scheduled_at, TaskRecord.task_kind == "source", *ready
            )
            processing = await summary(
                TaskRecord.scheduled_at, TaskRecord.task_kind == "processing", *ready
            )
            pending = await summary(
                DeliveryDispatch.completed_at_ms,
                DeliveryDispatch.status == "PENDING",
                *dispatch_scope,
            )
        return DeliveryBacklogResponse(
            source_ready=sources,
            dispatch_pending=pending,
            processing_ready=processing,
        )
