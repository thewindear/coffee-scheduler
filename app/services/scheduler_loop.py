import asyncio
import logging
import time
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import Any

from croniter import croniter
from fastapi import HTTPException
from redis.exceptions import LockNotOwnedError
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.access import load_identity
from app.core.config import Settings
from app.core.db import ensure_task_records_partitions
from app.core.logging import log_event
from app.core.metrics import TASKS_NACKED
from app.core.redis_client import RedisLuaManager
from app.core.system_settings import (
    DLQ_AUTO_RETRY_LOCK_SECONDS,
    EVENT_HISTORY_CLEANUP_LOCK_SECONDS,
    TASK_HISTORY_CLEANUP_LOCK_SECONDS,
    dlq_auto_retry_lock_key,
    event_cleanup_lock_key,
    get_dlq_auto_retry_policy,
    get_event_cleanup_policy,
    get_task_cleanup_policy,
    run_dlq_auto_retry,
    run_event_history_cleanup,
    run_task_history_cleanup,
    task_cleanup_lock_key,
)
from app.core.uuidv7 import day_bounds_utc_naive, extract_uuid7_timestamp_ms
from app.models.tables import CronJob, QueueRecord, ServiceIdentity, TaskRecord
from app.schemas.tasks import TaskSubmitRequest
from app.services.dispatcher import TERMINAL_PRUNE_FIELDS, TaskDispatcher, _decode
from app.services.flusher import AsyncFlusher

logger = logging.getLogger(__name__)
CRON_LOCK_SECONDS = 5
RETENTION_LOCK_SECONDS = 30
DLQ_RECONCILE_LOCK_SECONDS = 60
RETENTION_CANDIDATE_STATUSES = ("DELAYED", "READY", "DEAD")
RETENTION_EXPIRED_RECEIPT = {
    "error_code": "RETENTION_EXPIRED",
    "error_message": "Task exceeded retention window",
}


class SchedulerEngine:
    """Background engine running Delay Pump, Lease Reaper, Cron Scanner, and Partition Maintainer."""

    def __init__(
        self,
        redis_mgr: RedisLuaManager,
        dispatcher: TaskDispatcher,
        flusher: AsyncFlusher,
        engine: AsyncEngine,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        delivery_dispatcher: Any | None = None,
    ) -> None:
        self.redis_mgr = redis_mgr
        self.redis = redis_mgr.redis
        self.dispatcher = dispatcher
        self.flusher = flusher
        self.engine = engine
        self.session_factory = session_factory
        self.settings = settings
        self.delivery_dispatcher = delivery_dispatcher
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    async def pump_once(self) -> int:
        now_ms = int(time.time() * 1000)
        script = self.redis_mgr.get_script("pump")
        total = 0
        for shard in range(self.settings.delay_shard_count):
            moved = await script(
                keys=[self.redis_mgr.delay_key(shard)],
                args=[self.redis_mgr.prefix, str(now_ms), str(self.settings.pump_batch_size)],
            )
            total += int(moved)
        if total:
            log_event(logger, logging.DEBUG, "delay_pumped", moved_count=total)
        return total

    async def reap_once(self) -> int:
        now_ms = int(time.time() * 1000)
        queues = await self.redis.smembers(self.redis_mgr.active_queues_key())
        if not queues:
            return 0
        script = self.redis_mgr.get_script("reap_lease")
        reaped_total = 0
        timeout_receipt = {
            "error_code": "LEASE_TIMEOUT",
            "error_message": "Worker lease expired without heartbeat or ack",
        }
        for q_raw in queues:
            queue = _decode(q_raw)
            rows = await script(
                keys=[self.redis_mgr.lease_key(queue), self.redis_mgr.dlq_key(queue)],
                args=[
                    self.redis_mgr.prefix,
                    queue,
                    str(now_ms),
                    str(self.settings.pump_batch_size),
                    str(self.settings.retry_base_delay_ms),
                    str(self.settings.task_hash_ttl_seconds),
                    str(self.settings.delay_shard_count),
                ],
            )
            if not rows:
                continue

            async with self.redis.pipeline(transaction=False) as pipe:
                for row in rows:
                    tid = _decode(row[0])
                    outcome = _decode(row[1])
                    if outcome == "DEAD":
                        pipe.hgetall(self.redis_mgr.task_key(tid))
                    else:
                        pipe.hget(self.redis_mgr.task_key(tid), "trigger_event_id")
                meta_rows = await pipe.execute()

            persistent_updates: dict[str, tuple[str, int, str, int, int, str | None]] = {}
            standalone_dead: list[tuple[str, dict[Any, Any], str, int]] = []
            dead_tids: list[str] = []
            events: list[tuple[str, str, int, str]] = []

            for row, meta in zip(rows, meta_rows, strict=True):
                reaped_total += 1
                tid = _decode(row[0])
                outcome = _decode(row[1])
                rc = int(_decode(row[2]))
                wid = _decode(row[3]) or "unknown"
                gen = int(row[4])
                next_run_at = int(row[5])
                svc = _decode(row[6]) or None

                if outcome == "DEAD":
                    snapshot = meta or {}
                    raw_ev = snapshot.get(b"trigger_event_id") or snapshot.get("trigger_event_id")
                    has_trigger_event = bool(raw_ev)
                    dead_tids.append(tid)
                else:
                    snapshot = {}
                    has_trigger_event = bool(meta)

                if has_trigger_event:
                    persistent_updates[tid] = (outcome, rc, wid, gen, next_run_at, svc)
                elif outcome == "DEAD":
                    standalone_dead.append((tid, snapshot, wid, rc))
                events.append((tid, outcome, rc, wid))

            if persistent_updates:
                async with self.session_factory.begin() as session:
                    tids = list(persistent_updates.keys())
                    conds = [TaskRecord.task_id.in_(tids)]
                    ts_list = [extract_uuid7_timestamp_ms(tid) for tid in tids]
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
                    stmt = select(TaskRecord).where(*conds)
                    if session.get_bind().dialect.name != "sqlite":
                        stmt = stmt.with_for_update()
                    db_rows = (await session.scalars(stmt)).all()
                    for db_row in db_rows:
                        outcome, rc, wid, gen, next_run_at, svc = persistent_updates[db_row.task_id]
                        if (
                            db_row.status not in ("SUCCEEDED", "DEAD", "EXPIRED")
                            and db_row.lease_generation <= gen
                        ):
                            db_row.lease_generation = gen
                            db_row.worker_id = wid
                            db_row.worker_service = svc
                            db_row.retry_count = rc
                            db_row.receipt = timeout_receipt
                            if outcome == "DEAD":
                                db_row.status = "DEAD"
                                db_row.finished_at = now_ms
                            else:
                                db_row.status = "DELAYED"
                                db_row.scheduled_at = next_run_at

            for tid, snapshot, wid, rc in standalone_dead:
                await self.dispatcher._enqueue_terminal_flush(
                    tid,
                    snapshot,
                    "DEAD",
                    timeout_receipt,
                    wid,
                    now_ms,
                    retry_count=rc,
                )

            if dead_tids:
                async with self.redis.pipeline(transaction=False) as pipe:
                    for tid in dead_tids:
                        pipe.hdel(self.redis_mgr.task_key(tid), *TERMINAL_PRUNE_FIELDS)
                    await pipe.execute()

            for tid, outcome, rc, wid in events:
                TASKS_NACKED.labels(queue=queue, outcome=outcome).inc()
                log_event(
                    logger,
                    logging.INFO,
                    "lease_reaped",
                    task_id=tid,
                    queue=queue,
                    outcome=outcome,
                    retry_count=rc,
                    worker_id=wid,
                )
                if outcome == "DEAD":
                    log_event(
                        logger,
                        logging.INFO,
                        "task_dead",
                        task_id=tid,
                        queue=queue,
                        worker_id=wid,
                        retry_count=rc,
                        reason="lease_timeout",
                    )
        return reaped_total

    async def scan_cron_once(self) -> int:
        lock_key = f"{self.redis_mgr.prefix}:lock:cron_scanner"
        lock = self.redis.lock(lock_key, timeout=CRON_LOCK_SECONDS)
        if not await lock.acquire(blocking=False):
            return 0

        finished = asyncio.Event()

        async def renew_lock() -> None:
            while not finished.is_set():
                try:
                    await asyncio.wait_for(finished.wait(), timeout=CRON_LOCK_SECONDS / 3)
                except TimeoutError:
                    await lock.reacquire()

        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(renew_lock())
                try:
                    return await self._scan_due_jobs()
                finally:
                    finished.set()
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    async def _scan_due_jobs(self) -> int:
        now_ms = int(time.time() * 1000)
        now_dt = datetime.fromtimestamp(now_ms / 1000.0, tz=UTC)
        triggered = 0
        async with self.session_factory() as session:
            ids = (
                await session.scalars(
                    select(CronJob.id).where(
                        CronJob.enabled.is_(True), CronJob.next_run_at <= now_ms
                    )
                )
            ).all()
        for job_id in ids:
            async with self.session_factory.begin() as session:
                job = await session.get(CronJob, job_id, with_for_update=True)
                if job is None or not job.enabled or job.next_run_at > now_ms:
                    continue
                due_at = job.next_run_at
                next_dt = croniter(job.cron_expr, now_dt).get_next(datetime)
                job.next_run_at = int(next_dt.timestamp() * 1000)
                job.version += 1
                owner = (
                    await session.get(ServiceIdentity, job.owner_service, with_for_update=True)
                    if job.owner_service
                    else None
                )
                if owner is None:
                    log_event(
                        logger,
                        logging.WARNING,
                        "cron_permission_revoked",
                        cron_job_id=job.id,
                        cron_name=job.name,
                        owner_service=job.owner_service,
                        queue=job.queue,
                        reason="missing_owner",
                    )
                    continue
                identity = await load_identity(session, owner, lock=True)
                request = TaskSubmitRequest(
                    queue=job.queue,
                    business_id=job.business_id,
                    payload=job.payload,
                    priority=job.priority,
                    max_retries=job.max_retries,
                    lease_seconds=job.lease_seconds,
                )
                try:
                    route = await self.dispatcher.submission_route(
                        request, identity, session, use_home_business=False
                    )
                except HTTPException as exc:
                    if exc.status_code != 403:
                        raise
                    log_event(
                        logger,
                        logging.WARNING,
                        "cron_permission_revoked",
                        cron_job_id=job.id,
                        cron_name=job.name,
                        owner_service=job.owner_service,
                        queue=job.queue,
                        reason="submit_forbidden",
                    )
                    continue
                await self.dispatcher.submit_task(
                    request,
                    identity=identity,
                    cron_occurrence=(job.id, due_at),
                    route=route,
                )
                log_event(
                    logger,
                    logging.INFO,
                    "cron_triggered",
                    cron_job_id=job.id,
                    cron_name=job.name,
                    queue=job.queue,
                    business_id=job.business_id,
                    due_at_ms=due_at,
                )
                triggered += 1
        return triggered

    async def _run_periodic(self, name: str, interval_ms: int, coro_fn) -> None:
        interval_s = interval_ms / 1000.0
        while not self._stop_event.is_set():
            try:
                await coro_fn()
            except Exception as exc:
                log_event(
                    logger,
                    logging.ERROR,
                    "scheduler_loop_error",
                    exc_info=True,
                    loop_name=name,
                    error=type(exc).__name__,
                )
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_s)
            except TimeoutError:
                pass

    async def expire_retention_once(self) -> int:
        lock_key = f"{self.redis_mgr.prefix}:lock:task_retention"
        lock = self.redis.lock(lock_key, timeout=RETENTION_LOCK_SECONDS)
        if not await lock.acquire(blocking=False):
            return 0
        try:
            now_utc = datetime.now(UTC).replace(tzinfo=None)
            now_ms = int(time.time() * 1000)
            batch_limit = self.settings.task_retention_batch_size
            default_seconds = self.settings.default_task_retention_seconds
            default_action = self.settings.default_task_retention_action

            async with self.session_factory() as session:
                queue_rows = (
                    await session.execute(
                        select(
                            QueueRecord.queue,
                            QueueRecord.task_retention_seconds,
                            QueueRecord.task_retention_action,
                        )
                    )
                ).all()

                action_overrides: dict[str, str | None] = {}
                custom_retention_queues: dict[str, int] = {}
                for q_name, q_seconds, q_action in queue_rows:
                    action_overrides[q_name] = q_action
                    if q_seconds is not None:
                        custom_retention_queues[q_name] = q_seconds

                candidates: list[tuple[str, str, datetime]] = []
                remaining = batch_limit

                for q_name, q_seconds in custom_retention_queues.items():
                    if remaining <= 0:
                        break
                    if q_seconds <= 0:
                        continue
                    cutoff = now_utc - timedelta(seconds=q_seconds)
                    rows = (
                        await session.execute(
                            select(TaskRecord.task_id, TaskRecord.queue, TaskRecord.created_at)
                            .where(
                                TaskRecord.queue == q_name,
                                TaskRecord.status.in_(RETENTION_CANDIDATE_STATUSES),
                                TaskRecord.created_at <= cutoff,
                            )
                            .order_by(TaskRecord.created_at.asc())
                            .limit(remaining)
                        )
                    ).all()
                    candidates.extend((r[0], r[1], r[2]) for r in rows)
                    remaining -= len(rows)

                if remaining > 0 and default_seconds > 0:
                    cutoff = now_utc - timedelta(seconds=default_seconds)
                    conds = [
                        TaskRecord.status.in_(RETENTION_CANDIDATE_STATUSES),
                        TaskRecord.created_at <= cutoff,
                    ]
                    if custom_retention_queues:
                        conds.append(TaskRecord.queue.notin_(list(custom_retention_queues)))
                    rows = (
                        await session.execute(
                            select(TaskRecord.task_id, TaskRecord.queue, TaskRecord.created_at)
                            .where(*conds)
                            .order_by(TaskRecord.created_at.asc())
                            .limit(remaining)
                        )
                    ).all()
                    candidates.extend((r[0], r[1], r[2]) for r in rows)

            if not candidates:
                return 0

            script = self.redis_mgr.get_script("expire_task")
            to_expire: list[tuple[str, datetime]] = []
            to_delete: list[tuple[str, datetime]] = []
            queue_stats: dict[str, dict[str, Any]] = {}

            for tid, q_name, created_at in candidates:
                action = action_overrides.get(q_name) or default_action
                stats = queue_stats.setdefault(
                    q_name,
                    {"action": action, "evicted_count": 0, "skipped_running_count": 0},
                )
                raw_outcome = await script(
                    keys=[
                        self.redis_mgr.task_key(tid),
                        self.redis_mgr.ready_key(q_name),
                        self.redis_mgr.delay_key(self.redis_mgr.delay_shard_for(tid)),
                        self.redis_mgr.dlq_key(q_name),
                    ],
                    args=[tid, str(now_ms)],
                )
                outcome = _decode(raw_outcome)
                if outcome == "SKIPPED_RUNNING":
                    stats["skipped_running_count"] += 1
                    continue
                stats["evicted_count"] += 1
                if action == "delete":
                    to_delete.append((tid, created_at))
                else:
                    to_expire.append((tid, created_at))

            if to_expire or to_delete:
                async with self.session_factory.begin() as session:
                    for tid, created_at in to_expire:
                        await session.execute(
                            update(TaskRecord)
                            .where(
                                TaskRecord.task_id == tid,
                                TaskRecord.created_at == created_at,
                                TaskRecord.status.in_(RETENTION_CANDIDATE_STATUSES),
                            )
                            .values(
                                status="EXPIRED",
                                finished_at=now_ms,
                                receipt=RETENTION_EXPIRED_RECEIPT,
                            )
                        )
                    for tid, created_at in to_delete:
                        await session.execute(
                            delete(TaskRecord).where(
                                TaskRecord.task_id == tid,
                                TaskRecord.created_at == created_at,
                                TaskRecord.status.in_(RETENTION_CANDIDATE_STATUSES),
                            )
                        )

            total_evicted = 0
            for q_name, stats in queue_stats.items():
                total_evicted += stats["evicted_count"]
                if stats["evicted_count"] > 0 or stats["skipped_running_count"] > 0:
                    log_event(
                        logger,
                        logging.INFO,
                        "tasks_retention_expired",
                        queue=q_name,
                        action=stats["action"],
                        evicted_count=stats["evicted_count"],
                        skipped_running_count=stats["skipped_running_count"],
                    )
            return total_evicted
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    async def _maintain_partitions(self) -> None:
        await ensure_task_records_partitions(
            self.engine, days_ahead=self.settings.partition_precreate_days
        )

    async def cleanup_task_history_once(
        self, *, now_local: datetime | None = None
    ) -> dict[str, Any] | None:
        now = now_local or datetime.now().astimezone()
        today_str = now.date().isoformat()
        now_hhmm = now.strftime("%H:%M")

        policy = await get_task_cleanup_policy(self.session_factory)
        if not policy["enabled"]:
            return None
        if policy["last_scheduled_date"] == today_str:
            return None
        if now_hhmm < policy["schedule_time"]:
            return None

        lock = self.redis.lock(
            task_cleanup_lock_key(self.redis_mgr.prefix),
            timeout=TASK_HISTORY_CLEANUP_LOCK_SECONDS,
        )
        if not await lock.acquire(blocking=False):
            return None
        try:
            policy = await get_task_cleanup_policy(self.session_factory)
            if (
                not policy["enabled"]
                or policy["last_scheduled_date"] == today_str
                or now_hhmm < policy["schedule_time"]
            ):
                return None
            summary = await run_task_history_cleanup(
                self.engine,
                self.session_factory,
                policy=policy,
                triggered_by="scheduled",
                now_local=now,
                dispatcher=self.dispatcher,
            )
            if summary["error"] is None:
                log_event(
                    logger,
                    logging.INFO,
                    "task_history_cleanup_completed",
                    triggered_by="scheduled",
                    dropped_partitions=summary["dropped_partitions"],
                    skipped_partitions=summary["skipped_partitions"],
                    deleted_rows=summary["deleted_rows"],
                    duration_ms=summary["duration_ms"],
                )
            else:
                log_event(
                    logger,
                    logging.ERROR,
                    "task_history_cleanup_failed",
                    triggered_by="scheduled",
                    error=summary["error"],
                    duration_ms=summary["duration_ms"],
                )
            return summary
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    async def cleanup_event_history_once(
        self, *, now_local: datetime | None = None
    ) -> dict[str, Any] | None:
        now = now_local or datetime.now().astimezone()
        today_str = now.date().isoformat()
        now_hhmm = now.strftime("%H:%M")

        policy = await get_event_cleanup_policy(self.session_factory)
        if not policy["enabled"]:
            return None
        if policy["last_scheduled_date"] == today_str:
            return None
        if now_hhmm < policy["schedule_time"]:
            return None

        lock = self.redis.lock(
            event_cleanup_lock_key(self.redis_mgr.prefix),
            timeout=EVENT_HISTORY_CLEANUP_LOCK_SECONDS,
        )
        if not await lock.acquire(blocking=False):
            return None
        try:
            policy = await get_event_cleanup_policy(self.session_factory)
            if (
                not policy["enabled"]
                or policy["last_scheduled_date"] == today_str
                or now_hhmm < policy["schedule_time"]
            ):
                return None
            summary = await run_event_history_cleanup(
                self.session_factory,
                policy=policy,
                triggered_by="scheduled",
                now_local=now,
            )
            if summary["error"] is None:
                log_event(
                    logger,
                    logging.INFO,
                    "event_history_cleanup_completed",
                    triggered_by="scheduled",
                    deleted_outbox_rows=summary["deleted_outbox_rows"],
                    deleted_dispatch_rows=summary["deleted_dispatch_rows"],
                    deleted_event_rows=summary["deleted_event_rows"],
                    skipped_event_rows=summary["skipped_event_rows"],
                    duration_ms=summary["duration_ms"],
                )
            else:
                log_event(
                    logger,
                    logging.ERROR,
                    "event_history_cleanup_failed",
                    triggered_by="scheduled",
                    error=summary["error"],
                    duration_ms=summary["duration_ms"],
                )
            return summary
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    async def auto_retry_dlq_once(
        self, *, now_local: datetime | None = None
    ) -> dict[str, Any] | None:
        now = now_local or datetime.now().astimezone()
        today_str = now.date().isoformat()
        now_hhmm = now.strftime("%H:%M")

        policy = await get_dlq_auto_retry_policy(self.session_factory)
        if not policy["enabled"]:
            return None
        if policy["last_scheduled_date"] == today_str:
            return None
        if now_hhmm < policy["schedule_time"]:
            return None

        lock = self.redis.lock(
            dlq_auto_retry_lock_key(self.redis_mgr.prefix),
            timeout=DLQ_AUTO_RETRY_LOCK_SECONDS,
        )
        if not await lock.acquire(blocking=False):
            return None
        try:
            policy = await get_dlq_auto_retry_policy(self.session_factory)
            if (
                not policy["enabled"]
                or policy["last_scheduled_date"] == today_str
                or now_hhmm < policy["schedule_time"]
            ):
                return None
            summary = await run_dlq_auto_retry(
                self.dispatcher,
                self.session_factory,
                policy=policy,
                triggered_by="scheduled",
                now_local=now,
            )
            if summary["error"] is None:
                log_event(
                    logger,
                    logging.INFO,
                    "dlq_auto_retry_completed",
                    triggered_by="scheduled",
                    processed_queues=summary["processed_queues"],
                    skipped_paused_queues=summary["skipped_paused_queues"],
                    skipped_excluded_queues=summary["skipped_excluded_queues"],
                    retried_count=summary["retried_count"],
                    skipped_max_retries_count=summary["skipped_max_retries_count"],
                    duration_ms=summary["duration_ms"],
                )
            else:
                log_event(
                    logger,
                    logging.ERROR,
                    "dlq_auto_retry_failed",
                    triggered_by="scheduled",
                    error=summary["error"],
                    duration_ms=summary["duration_ms"],
                )
            return summary
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    async def reconcile_dlq_once(self) -> int:
        lock = self.redis.lock(
            f"{self.redis_mgr.prefix}:lock:dlq_reconcile",
            timeout=DLQ_RECONCILE_LOCK_SECONDS,
        )
        if not await lock.acquire(blocking=False):
            return 0
        try:
            removed_map = await self.dispatcher.reconcile_all_dlq_queues(
                max_scan_per_queue=self.settings.dlq_reconcile_max_scan_per_queue
            )
            return sum(removed_map.values())
        finally:
            with suppress(LockNotOwnedError):
                await lock.release()

    def start(self) -> None:
        if self._tasks:
            return
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(
                self._run_periodic("pump", self.settings.pump_interval_ms, self.pump_once),
                name="sched-pump",
            ),
            asyncio.create_task(
                self._run_periodic("reap", self.settings.lease_reap_interval_ms, self.reap_once),
                name="sched-reap",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "cron", self.settings.cron_scan_interval_ms, self.scan_cron_once
                ),
                name="sched-cron",
            ),
            asyncio.create_task(
                self._run_periodic("partitions", 3600_000, self._maintain_partitions),
                name="sched-partitions",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "retention",
                    self.settings.task_retention_interval_ms,
                    self.expire_retention_once,
                ),
                name="sched-retention",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "task-history-cleanup",
                    60_000,
                    self.cleanup_task_history_once,
                ),
                name="sched-task-history-cleanup",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "event-history-cleanup",
                    60_000,
                    self.cleanup_event_history_once,
                ),
                name="sched-event-history-cleanup",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "dlq-auto-retry",
                    60_000,
                    self.auto_retry_dlq_once,
                ),
                name="sched-dlq-auto-retry",
            ),
            asyncio.create_task(
                self._run_periodic(
                    "dlq-reconcile",
                    self.settings.dlq_reconcile_interval_ms,
                    self.reconcile_dlq_once,
                ),
                name="sched-dlq-reconcile",
            ),
        ]
        if self.delivery_dispatcher is not None:
            self._tasks.append(
                asyncio.create_task(
                    self._run_periodic(
                        "delivery-dispatch",
                        self.settings.delivery_dispatch_interval_ms,
                        self.delivery_dispatcher.dispatch_once,
                    ),
                    name="sched-delivery-dispatch",
                )
            )
            self._tasks.append(
                asyncio.create_task(
                    self._run_periodic(
                        "delivery-reconcile",
                        self.settings.delivery_reconcile_interval_ms,
                        self.delivery_dispatcher.reconcile_once,
                    ),
                    name="sched-delivery-reconcile",
                )
            )
            if getattr(self.delivery_dispatcher, "kafka_client", None) is not None:
                self._tasks.append(
                    asyncio.create_task(
                        self._run_periodic(
                            "kafka-publish",
                            self.settings.kafka_publish_interval_ms,
                            self.delivery_dispatcher.publish_kafka_once,
                        ),
                        name="sched-kafka-publish",
                    )
                )
            if (
                self.settings.webhook_enabled
                and getattr(self.delivery_dispatcher, "webhook_publisher", None) is not None
            ):
                self._tasks.append(
                    asyncio.create_task(
                        self._run_periodic(
                            "webhook-deliver",
                            self.settings.webhook_deliver_interval_ms,
                            self.delivery_dispatcher.deliver_webhooks_once,
                        ),
                        name="sched-webhook-deliver",
                    )
                )

    async def stop(self) -> None:
        self._stop_event.set()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
