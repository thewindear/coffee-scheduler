import asyncio
import logging
import time
from collections.abc import Iterable
from typing import Any

from sqlalchemy import bindparam, case, func
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.logging import log_event
from app.core.metrics import FLUSHER_BATCH_HISTOGRAM, FLUSHER_DURATION
from app.core.uuidv7 import day_bounds_utc_naive, extract_uuid7_timestamp_ms
from app.models.tables import TaskRecord

logger = logging.getLogger(__name__)


class AsyncFlusher:
    """Buffers task lifecycle events in memory and batch-upserts them to MySQL/SQLite."""

    def __init__(
        self,
        engine: AsyncEngine,
        session_factory: async_sessionmaker[AsyncSession],
        batch_size: int = 500,
        flush_interval_ms: int = 100,
    ) -> None:
        self.engine = engine
        self.session_factory = session_factory
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_ms / 1000.0
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=50000)
        self._running_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=50000)
        self._pending: list[dict[str, Any]] = []
        self._pending_running: list[dict[str, Any]] = []
        self._deleted_suppressions: dict[str, float] = {}
        self._flush_lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def _prune_suppressions(self, now: float | None = None) -> None:
        if not self._deleted_suppressions:
            return
        current = time.monotonic() if now is None else now
        expired = [tid for tid, expiry in self._deleted_suppressions.items() if expiry <= current]
        for tid in expired:
            self._deleted_suppressions.pop(tid, None)

    def _is_suppressed(self, task_id: str, now: float | None = None) -> bool:
        expiry = self._deleted_suppressions.get(task_id)
        if expiry is None:
            return False
        current = time.monotonic() if now is None else now
        if expiry <= current:
            self._deleted_suppressions.pop(task_id, None)
            return False
        return True

    def is_suppressed(self, task_id: str) -> bool:
        return self._is_suppressed(task_id)

    @staticmethod
    def _filter_asyncio_queue(
        q: asyncio.Queue[dict[str, Any]], excluded_ids: set[str]
    ) -> None:
        size = q.qsize()
        for _ in range(size):
            item = q.get_nowait()
            if item.get("task_id") not in excluded_ids:
                q.put_nowait(item)

    async def suppress_deleted(
        self, task_ids: Iterable[str], *, ttl_seconds: float = 60.0
    ) -> None:
        ids = {tid for tid in task_ids if tid}
        if not ids:
            return
        async with self._flush_lock:
            now = time.monotonic()
            self._prune_suppressions(now)
            expiry = now + ttl_seconds
            for tid in ids:
                self._deleted_suppressions[tid] = expiry
            if self._pending:
                self._pending = [
                    rec for rec in self._pending if rec.get("task_id") not in ids
                ]
            if self._pending_running:
                self._pending_running = [
                    rec for rec in self._pending_running if rec.get("task_id") not in ids
                ]
            self._filter_asyncio_queue(self.queue, ids)
            self._filter_asyncio_queue(self._running_queue, ids)

    async def enqueue(self, record: dict[str, Any]) -> None:
        if self._is_suppressed(record.get("task_id", "")):
            return
        await self.queue.put(record)
        self._wake.set()

    async def enqueue_many(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        now = time.monotonic()
        self._prune_suppressions(now)
        enqueued = False
        for record in records:
            if self._is_suppressed(record.get("task_id", ""), now):
                continue
            await self.queue.put(record)
            enqueued = True
        if enqueued:
            self._wake.set()

    async def enqueue_running_state(self, record: dict[str, Any]) -> None:
        if self._is_suppressed(record.get("task_id", "")):
            return
        await self._running_queue.put(record)
        self._wake.set()

    async def flush_batch(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        now = time.monotonic()
        self._prune_suppressions(now)
        # Deduplicate within batch by (task_id, created_at), keeping latest state
        merged: dict[tuple[str, Any], dict[str, Any]] = {}
        for rec in records:
            if self._is_suppressed(rec.get("task_id", ""), now):
                continue
            key = (rec["task_id"], rec["created_at"])
            if key not in merged or rec.get("lease_generation", 0) >= merged[key].get(
                "lease_generation", 0
            ):
                merged[key] = {**rec, "dlq_retry_count": rec.get("dlq_retry_count", 0)}

        rows = list(merged.values())
        if not rows:
            return
        FLUSHER_BATCH_HISTOGRAM.observe(len(rows))

        update_cols = [
            "priority",
            "payload",
            "receipt",
            "retry_count",
            "worker_id",
            "worker_service",
            "scheduled_at",
            "pulled_at",
            "finished_at",
            "status",
        ]
        dialect = self.engine.dialect.name
        with FLUSHER_DURATION.time():
            async with self.session_factory() as session:
                if dialect == "mysql":
                    stmt = mysql_insert(TaskRecord).values(rows)
                    incoming = stmt.inserted
                    can_update = (
                        (incoming.lease_generation > TaskRecord.lease_generation)
                        | (
                            (incoming.lease_generation == TaskRecord.lease_generation)
                            & TaskRecord.status.notin_(["SUCCEEDED", "DEAD", "EXPIRED"])
                        )
                    )
                    updates = [
                        (col, case((can_update, incoming[col]), else_=getattr(TaskRecord, col)))
                        for col in update_cols
                    ]
                    # MySQL evaluates assignments left-to-right. Change status and generation last.
                    updates.append(
                        (
                            "lease_generation",
                            func.greatest(
                                TaskRecord.lease_generation, incoming.lease_generation
                            ),
                        )
                    )
                    upsert_stmt = stmt.on_duplicate_key_update(updates)
                else:
                    stmt = sqlite_insert(TaskRecord).values(rows)
                    upsert_stmt = stmt.on_conflict_do_update(
                        index_elements=["task_id", "created_at"],
                        set_={
                            col: getattr(stmt.excluded, col)
                            for col in [*update_cols, "lease_generation"]
                        },
                        where=(
                            (stmt.excluded.lease_generation > TaskRecord.lease_generation)
                            | (
                                (stmt.excluded.lease_generation == TaskRecord.lease_generation)
                                & TaskRecord.status.notin_(["SUCCEEDED", "DEAD", "EXPIRED"])
                            )
                        ),
                    )
                await session.execute(upsert_stmt)
                await session.commit()
                log_event(logger, logging.DEBUG, "flusher_flushed", count=len(rows))

    async def flush_running_batch(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        now = time.monotonic()
        self._prune_suppressions(now)
        merged: dict[str, dict[str, Any]] = {}
        for rec in records:
            tid = rec["task_id"]
            if self._is_suppressed(tid, now):
                continue
            if tid not in merged or rec.get("lease_generation", 0) >= merged[tid].get(
                "lease_generation", 0
            ):
                merged[tid] = rec
        if not merged:
            return

        partitioned_params: list[dict[str, Any]] = []
        unpartitioned_params: list[dict[str, Any]] = []
        for rec in merged.values():
            tid = rec["task_id"]
            base = {
                "b_task_id": tid,
                "b_worker_id": rec["worker_id"],
                "b_worker_service": rec["worker_service"],
                "b_pulled_at": rec["pulled_at"],
                "b_retry_count": rec["retry_count"],
                "b_lease_generation": rec["lease_generation"],
            }
            ts_ms = extract_uuid7_timestamp_ms(tid)
            if ts_ms is not None:
                day_start, day_end = day_bounds_utc_naive(ts_ms)
                partitioned_params.append(
                    {**base, "b_day_start": day_start, "b_day_end": day_end}
                )
            else:
                unpartitioned_params.append(base)

        with FLUSHER_DURATION.time():
            async with self.session_factory.begin() as session:
                tbl = TaskRecord.__table__
                if partitioned_params:
                    upd_part = (
                        tbl.update()
                        .where(
                            tbl.c.task_id == bindparam("b_task_id"),
                            tbl.c.created_at >= bindparam("b_day_start"),
                            tbl.c.created_at < bindparam("b_day_end"),
                            tbl.c.status != "SUCCEEDED",
                            tbl.c.status != "DEAD",
                            tbl.c.status != "EXPIRED",
                            tbl.c.lease_generation < bindparam("b_lease_generation"),
                        )
                        .values(
                            status="RUNNING",
                            worker_id=bindparam("b_worker_id"),
                            worker_service=bindparam("b_worker_service"),
                            pulled_at=bindparam("b_pulled_at"),
                            retry_count=bindparam("b_retry_count"),
                            lease_generation=bindparam("b_lease_generation"),
                        )
                    )
                    await session.execute(upd_part, partitioned_params)
                if unpartitioned_params:
                    upd_unpart = (
                        tbl.update()
                        .where(
                            tbl.c.task_id == bindparam("b_task_id"),
                            tbl.c.status != "SUCCEEDED",
                            tbl.c.status != "DEAD",
                            tbl.c.status != "EXPIRED",
                            tbl.c.lease_generation < bindparam("b_lease_generation"),
                        )
                        .values(
                            status="RUNNING",
                            worker_id=bindparam("b_worker_id"),
                            worker_service=bindparam("b_worker_service"),
                            pulled_at=bindparam("b_pulled_at"),
                            retry_count=bindparam("b_retry_count"),
                            lease_generation=bindparam("b_lease_generation"),
                        )
                    )
                    await session.execute(upd_unpart, unpartitioned_params)
        log_event(logger, logging.DEBUG, "flusher_running_flushed", count=len(merged))

    async def drain_once(self) -> int:
        async with self._flush_lock:
            if not self._pending:
                for _ in range(min(self.batch_size, self.queue.qsize())):
                    self._pending.append(self.queue.get_nowait())
            if not self._pending_running:
                for _ in range(min(self.batch_size, self._running_queue.qsize())):
                    self._pending_running.append(self._running_queue.get_nowait())
            await self.flush_batch(self._pending)
            await self.flush_running_batch(self._pending_running)
            count = len(self._pending) + len(self._pending_running)
            self._pending.clear()
            self._pending_running.clear()
            return count

    async def _loop(self) -> None:
        loop = asyncio.get_running_loop()
        while (
            not self._stop_event.is_set()
            or not self.queue.empty()
            or self._pending
            or not self._running_queue.empty()
            or self._pending_running
        ):
            if (
                self.queue.empty()
                and not self._pending
                and self._running_queue.empty()
                and not self._pending_running
            ):
                self._wake.clear()
                await self._wake.wait()
                if self.queue.empty() and self._running_queue.empty():
                    continue

            deadline = loop.time() + self.flush_interval_s
            while (
                not self._pending
                and not self._pending_running
                and (self.queue.qsize() + self._running_queue.qsize()) < self.batch_size
                and not self._stop_event.is_set()
            ):
                self._wake.clear()
                try:
                    async with asyncio.timeout_at(deadline):
                        await self._wake.wait()
                except TimeoutError:
                    break

            try:
                await self.drain_once()
            except Exception as exc:
                if self._stop_event.is_set():
                    raise
                log_event(
                    logger,
                    logging.ERROR,
                    "flusher_flush_error",
                    exc_info=True,
                    pending_count=len(self._pending) + len(self._pending_running),
                    error=type(exc).__name__,
                )
                await asyncio.sleep(self.flush_interval_s)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._loop(), name="async-flusher")

    async def stop(self) -> None:
        self._stop_event.set()
        self._wake.set()
        if self._task is not None:
            await self._task
            self._task = None
