import re
import time
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException
from sqlalchemy import bindparam, delete, exists, func, select, text, tuple_
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.db import drop_expired_task_records_partitions, parse_task_partition_date
from app.models.tables import (
    DeliveryDispatch,
    EventKafkaOutbox,
    EventRecord,
    QueueRecord,
    SystemSetting,
    TaskRecord,
)
from app.schemas.tasks import TaskRetryRequest

if TYPE_CHECKING:
    from app.services.dispatcher import TaskDispatcher

TASK_HISTORY_CLEANUP_KEY = "task_history_cleanup"
TASK_HISTORY_CLEANUP_LAST_RUN_KEY = "task_history_cleanup_last_run"
TASK_HISTORY_CLEANUP_LOCK_SECONDS = 300
EVENT_HISTORY_CLEANUP_KEY = "event_history_cleanup"
EVENT_HISTORY_CLEANUP_LAST_RUN_KEY = "event_history_cleanup_last_run"
EVENT_HISTORY_CLEANUP_LOCK_SECONDS = 300
DLQ_AUTO_RETRY_KEY = "dlq_auto_retry"
DLQ_AUTO_RETRY_LAST_RUN_KEY = "dlq_auto_retry_last_run"
DLQ_AUTO_RETRY_LOCK_SECONDS = 300
ALLOWED_CLEANUP_STATUSES = ("SUCCEEDED", "EXPIRED", "DEAD")
PROTECTED_TASK_STATUSES = ("DELAYED", "READY", "RUNNING")
PROTECTED_DISPATCH_STATUSES = ("PENDING",)
PROTECTED_OUTBOX_STATUSES = ("PENDING",)
DEFAULT_CLEANUP_BATCH_SIZE = 1000
SCHEDULE_TIME_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")


def task_cleanup_lock_key(prefix: str) -> str:
    return f"{prefix}:lock:task_history_cleanup"


def event_cleanup_lock_key(prefix: str) -> str:
    return f"{prefix}:lock:event_history_cleanup"


def dlq_auto_retry_lock_key(prefix: str) -> str:
    return f"{prefix}:lock:dlq_auto_retry"


def default_task_cleanup_policy() -> dict[str, Any]:
    return {
        "enabled": False,
        "retention_days": 7,
        "schedule_time": "03:00",
        "statuses": ["SUCCEEDED", "EXPIRED"],
        "last_scheduled_date": None,
    }


def default_event_cleanup_policy() -> dict[str, Any]:
    return {
        "enabled": False,
        "retention_days": 30,
        "schedule_time": "03:30",
        "last_scheduled_date": None,
    }


def default_dlq_auto_retry_policy() -> dict[str, Any]:
    return {
        "enabled": False,
        "schedule_time": "04:00",
        "max_dlq_retries": 3,
        "excluded_queues": [],
        "last_scheduled_date": None,
    }


def validate_max_dlq_retries(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("max_dlq_retries must be an integer >= 1")
    return value


def validate_excluded_queues(queues: Sequence[str]) -> list[str]:
    deduped: list[str] = []
    seen: set[str] = set()
    for raw in queues:
        if not isinstance(raw, str):
            raise ValueError("excluded_queues items must be strings")
        name = raw.strip()
        if not name or name in seen:
            continue
        seen.add(name)
        deduped.append(name)
    return deduped


def validate_retention_days(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("retention_days must be an integer >= 1")
    return value


def validate_schedule_time(value: str) -> str:
    if not isinstance(value, str) or SCHEDULE_TIME_RE.match(value) is None:
        raise ValueError("schedule_time must be in 24-hour HH:MM format")
    return value


def validate_cleanup_statuses(statuses: Sequence[str]) -> list[str]:
    if not statuses:
        raise ValueError("statuses must not be empty")
    deduped: list[str] = []
    for raw in statuses:
        if raw in PROTECTED_TASK_STATUSES:
            raise ValueError(f"Protected active status cannot be cleaned: {raw}")
        if raw not in ALLOWED_CLEANUP_STATUSES:
            raise ValueError(
                f"Unsupported cleanup status: {raw}. Allowed: {', '.join(ALLOWED_CLEANUP_STATUSES)}"
            )
        if raw not in deduped:
            deduped.append(raw)
    return deduped


def normalize_task_cleanup_policy(raw: dict[str, Any] | None) -> dict[str, Any]:
    defaults = default_task_cleanup_policy()
    if not raw:
        return defaults
    enabled = bool(raw.get("enabled", defaults["enabled"]))
    retention_days = validate_retention_days(int(raw.get("retention_days", defaults["retention_days"])))
    schedule_time = validate_schedule_time(str(raw.get("schedule_time", defaults["schedule_time"])))
    statuses = validate_cleanup_statuses(list(raw.get("statuses", defaults["statuses"])))
    last_scheduled_date = raw.get("last_scheduled_date")
    if last_scheduled_date is not None:
        last_scheduled_date = str(last_scheduled_date)
    return {
        "enabled": enabled,
        "retention_days": retention_days,
        "schedule_time": schedule_time,
        "statuses": statuses,
        "last_scheduled_date": last_scheduled_date,
    }


async def get_system_setting(
    session_factory: async_sessionmaker[AsyncSession], key: str
) -> dict[str, Any] | None:
    async with session_factory() as session:
        row = await session.get(SystemSetting, key)
        if row is None or not isinstance(row.value, dict):
            return None
        return dict(row.value)


async def upsert_system_setting(
    session_factory: async_sessionmaker[AsyncSession], key: str, value: dict[str, Any]
) -> None:
    now_utc = datetime.now(UTC).replace(tzinfo=None)
    async with session_factory.begin() as session:
        dialect = session.get_bind().dialect.name
        if dialect == "mysql":
            stmt = mysql_insert(SystemSetting).values(key=key, value=value, updated_at=now_utc)
            stmt = stmt.on_duplicate_key_update(value=value, updated_at=now_utc)
        elif dialect == "sqlite":
            stmt = sqlite_insert(SystemSetting).values(key=key, value=value, updated_at=now_utc)
            stmt = stmt.on_conflict_do_update(
                index_elements=[SystemSetting.key],
                set_={"value": value, "updated_at": now_utc},
            )
        else:
            existing = await session.get(SystemSetting, key)
            if existing is None:
                session.add(SystemSetting(key=key, value=value, updated_at=now_utc))
            else:
                existing.value = value
                existing.updated_at = now_utc
            return
        await session.execute(stmt)


async def get_task_cleanup_policy(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any]:
    raw = await get_system_setting(session_factory, TASK_HISTORY_CLEANUP_KEY)
    return normalize_task_cleanup_policy(raw)


async def save_task_cleanup_policy(
    session_factory: async_sessionmaker[AsyncSession], policy: dict[str, Any]
) -> dict[str, Any]:
    normalized = normalize_task_cleanup_policy(policy)
    await upsert_system_setting(session_factory, TASK_HISTORY_CLEANUP_KEY, normalized)
    return normalized


async def get_task_cleanup_last_run(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any] | None:
    return await get_system_setting(session_factory, TASK_HISTORY_CLEANUP_LAST_RUN_KEY)


async def save_task_cleanup_last_run(
    session_factory: async_sessionmaker[AsyncSession], summary: dict[str, Any]
) -> None:
    await upsert_system_setting(session_factory, TASK_HISTORY_CLEANUP_LAST_RUN_KEY, summary)


async def _delete_mysql_partition_rows_batched(
    session_factory: async_sessionmaker[AsyncSession],
    partition_names: Sequence[str],
    statuses: Sequence[str],
    batch_size: int,
) -> int:
    stmt = text(
        "DELETE FROM task_records "
        "WHERE created_at >= :start AND created_at < :end "
        "AND status IN :statuses LIMIT :batch_size"
    ).bindparams(bindparam("statuses", expanding=True))
    status_list = list(statuses)
    total_deleted = 0
    for name in partition_names:
        part_date = parse_task_partition_date(name)
        if part_date is None:
            continue
        day_start = datetime(part_date.year, part_date.month, part_date.day)
        day_end = day_start + timedelta(days=1)
        while True:
            async with session_factory.begin() as session:
                result = await session.execute(
                    stmt,
                    {
                        "start": day_start,
                        "end": day_end,
                        "statuses": status_list,
                        "batch_size": batch_size,
                    },
                )
                deleted = int(result.rowcount or 0)
            total_deleted += deleted
            if deleted < batch_size:
                break
    return total_deleted


async def _delete_non_partitioned_rows_batched(
    session_factory: async_sessionmaker[AsyncSession],
    cutoff_utc: datetime,
    statuses: Sequence[str],
    batch_size: int,
) -> int:
    status_list = list(statuses)
    total_deleted = 0
    while True:
        async with session_factory.begin() as session:
            rows = (
                await session.execute(
                    select(TaskRecord.task_id, TaskRecord.created_at)
                    .where(
                        TaskRecord.created_at < cutoff_utc,
                        TaskRecord.status.in_(status_list),
                    )
                    .order_by(TaskRecord.created_at.asc())
                    .limit(batch_size)
                )
            ).all()
            if not rows:
                break
            keys = [(row[0], row[1]) for row in rows]
            await session.execute(
                delete(TaskRecord).where(tuple_(TaskRecord.task_id, TaskRecord.created_at).in_(keys))
            )
            deleted = len(keys)
        total_deleted += deleted
        if deleted < batch_size:
            break
    return total_deleted


async def run_task_history_cleanup(
    engine: AsyncEngine,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    policy: dict[str, Any] | None = None,
    triggered_by: str = "scheduled",
    batch_size: int = DEFAULT_CLEANUP_BATCH_SIZE,
    today_utc: date | None = None,
    now_local: datetime | None = None,
    dispatcher: "TaskDispatcher | None" = None,
) -> dict[str, Any]:
    local_start = now_local or datetime.now().astimezone()
    t0 = time.monotonic()
    active_policy = (
        normalize_task_cleanup_policy(policy)
        if policy is not None
        else await get_task_cleanup_policy(session_factory)
    )
    statuses = validate_cleanup_statuses(active_policy["statuses"])
    retention_days = validate_retention_days(active_policy["retention_days"])
    utc_today = today_utc or datetime.now(UTC).date()
    cutoff_utc = datetime(utc_today.year, utc_today.month, utc_today.day) - timedelta(
        days=retention_days
    )

    dropped_partitions: list[str] = []
    skipped_partitions: list[str] = []
    deleted_rows = 0
    error_message: str | None = None

    try:
        if engine.dialect.name == "mysql":
            dropped_partitions, skipped_partitions = await drop_expired_task_records_partitions(
                engine,
                retention_days,
                statuses,
                today_utc=utc_today,
            )
            if skipped_partitions:
                deleted_rows = await _delete_mysql_partition_rows_batched(
                    session_factory, skipped_partitions, statuses, batch_size
                )
        else:
            deleted_rows = await _delete_non_partitioned_rows_batched(
                session_factory, cutoff_utc, statuses, batch_size
            )
        if (
            dispatcher is not None
            and "DEAD" in statuses
            and (dropped_partitions or deleted_rows > 0)
        ):
            await dispatcher.reconcile_all_dlq_queues()
    except Exception as exc:
        error_message = f"{type(exc).__name__}: {exc}"

    local_finish = datetime.now().astimezone()
    duration_ms = int((time.monotonic() - t0) * 1000)
    summary: dict[str, Any] = {
        "triggered_by": triggered_by,
        "started_at": local_start.isoformat(timespec="seconds"),
        "finished_at": local_finish.isoformat(timespec="seconds"),
        "duration_ms": duration_ms,
        "dropped_partitions": dropped_partitions,
        "skipped_partitions": skipped_partitions,
        "deleted_rows": deleted_rows,
        "error": error_message,
    }
    await save_task_cleanup_last_run(session_factory, summary)
    if triggered_by == "scheduled" and error_message is None:
        updated_policy = dict(active_policy)
        updated_policy["last_scheduled_date"] = local_start.date().isoformat()
        await save_task_cleanup_policy(session_factory, updated_policy)
    return summary


def normalize_event_cleanup_policy(raw: dict[str, Any] | None) -> dict[str, Any]:
    defaults = default_event_cleanup_policy()
    if not raw:
        return defaults
    enabled = bool(raw.get("enabled", defaults["enabled"]))
    retention_days = validate_retention_days(
        int(raw.get("retention_days", defaults["retention_days"]))
    )
    schedule_time = validate_schedule_time(str(raw.get("schedule_time", defaults["schedule_time"])))
    last_scheduled_date = raw.get("last_scheduled_date")
    if last_scheduled_date is not None:
        last_scheduled_date = str(last_scheduled_date)
    return {
        "enabled": enabled,
        "retention_days": retention_days,
        "schedule_time": schedule_time,
        "last_scheduled_date": last_scheduled_date,
    }


async def get_event_cleanup_policy(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any]:
    raw = await get_system_setting(session_factory, EVENT_HISTORY_CLEANUP_KEY)
    return normalize_event_cleanup_policy(raw)


async def save_event_cleanup_policy(
    session_factory: async_sessionmaker[AsyncSession], policy: dict[str, Any]
) -> dict[str, Any]:
    normalized = normalize_event_cleanup_policy(policy)
    await upsert_system_setting(session_factory, EVENT_HISTORY_CLEANUP_KEY, normalized)
    return normalized


async def get_event_cleanup_last_run(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any] | None:
    return await get_system_setting(session_factory, EVENT_HISTORY_CLEANUP_LAST_RUN_KEY)


async def save_event_cleanup_last_run(
    session_factory: async_sessionmaker[AsyncSession], summary: dict[str, Any]
) -> None:
    await upsert_system_setting(session_factory, EVENT_HISTORY_CLEANUP_LAST_RUN_KEY, summary)


async def _delete_expired_outbox_batched(
    session_factory: async_sessionmaker[AsyncSession],
    cutoff_utc: datetime,
    batch_size: int,
) -> int:
    total_deleted = 0
    while True:
        async with session_factory.begin() as session:
            ids = list(
                (
                    await session.scalars(
                        select(EventKafkaOutbox.outbox_id)
                        .where(
                            EventKafkaOutbox.created_at < cutoff_utc,
                            EventKafkaOutbox.status == "PUBLISHED",
                        )
                        .order_by(EventKafkaOutbox.created_at.asc())
                        .limit(batch_size)
                    )
                ).all()
            )
            if not ids:
                break
            await session.execute(
                delete(EventKafkaOutbox).where(EventKafkaOutbox.outbox_id.in_(ids))
            )
            deleted = len(ids)
        total_deleted += deleted
        if deleted < batch_size:
            break
    return total_deleted


async def _delete_expired_dispatches_batched(
    session_factory: async_sessionmaker[AsyncSession],
    cutoff_utc: datetime,
    batch_size: int,
) -> int:
    total_deleted = 0
    while True:
        async with session_factory.begin() as session:
            ids = list(
                (
                    await session.scalars(
                        select(DeliveryDispatch.dispatch_id)
                        .where(
                            DeliveryDispatch.created_at < cutoff_utc,
                            DeliveryDispatch.status.notin_(PROTECTED_DISPATCH_STATUSES),
                        )
                        .order_by(DeliveryDispatch.created_at.asc())
                        .limit(batch_size)
                    )
                ).all()
            )
            if not ids:
                break
            await session.execute(
                delete(DeliveryDispatch).where(DeliveryDispatch.dispatch_id.in_(ids))
            )
            deleted = len(ids)
        total_deleted += deleted
        if deleted < batch_size:
            break
    return total_deleted


async def _delete_expired_events_batched(
    session_factory: async_sessionmaker[AsyncSession],
    cutoff_utc: datetime,
    batch_size: int,
) -> tuple[int, int]:
    has_dispatch = exists(
        select(1).where(DeliveryDispatch.event_id == EventRecord.event_id)
    )
    has_outbox = exists(
        select(1).where(EventKafkaOutbox.event_id == EventRecord.event_id)
    )
    total_deleted = 0
    while True:
        async with session_factory.begin() as session:
            ids = list(
                (
                    await session.scalars(
                        select(EventRecord.event_id)
                        .where(
                            EventRecord.created_at < cutoff_utc,
                            ~has_dispatch,
                            ~has_outbox,
                        )
                        .order_by(EventRecord.created_at.asc())
                        .limit(batch_size)
                    )
                ).all()
            )
            if not ids:
                break
            await session.execute(delete(EventRecord).where(EventRecord.event_id.in_(ids)))
            deleted = len(ids)
        total_deleted += deleted
        if deleted < batch_size:
            break

    async with session_factory() as session:
        skipped = int(
            await session.scalar(
                select(func.count())
                .select_from(EventRecord)
                .where(EventRecord.created_at < cutoff_utc)
            )
            or 0
        )
    return total_deleted, skipped


async def run_event_history_cleanup(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    policy: dict[str, Any] | None = None,
    triggered_by: str = "scheduled",
    batch_size: int = DEFAULT_CLEANUP_BATCH_SIZE,
    today_utc: date | None = None,
    now_local: datetime | None = None,
) -> dict[str, Any]:
    local_start = now_local or datetime.now().astimezone()
    t0 = time.monotonic()
    active_policy = (
        normalize_event_cleanup_policy(policy)
        if policy is not None
        else await get_event_cleanup_policy(session_factory)
    )
    retention_days = validate_retention_days(active_policy["retention_days"])
    utc_today = today_utc or datetime.now(UTC).date()
    cutoff_utc = datetime(utc_today.year, utc_today.month, utc_today.day) - timedelta(
        days=retention_days
    )

    deleted_outbox_rows = 0
    deleted_dispatch_rows = 0
    deleted_event_rows = 0
    skipped_event_rows = 0
    error_message: str | None = None

    try:
        deleted_outbox_rows = await _delete_expired_outbox_batched(
            session_factory, cutoff_utc, batch_size
        )
        deleted_dispatch_rows = await _delete_expired_dispatches_batched(
            session_factory, cutoff_utc, batch_size
        )
        deleted_event_rows, skipped_event_rows = await _delete_expired_events_batched(
            session_factory, cutoff_utc, batch_size
        )
    except Exception as exc:
        error_message = f"{type(exc).__name__}: {exc}"

    local_finish = datetime.now().astimezone()
    duration_ms = int((time.monotonic() - t0) * 1000)
    summary: dict[str, Any] = {
        "triggered_by": triggered_by,
        "started_at": local_start.isoformat(timespec="seconds"),
        "finished_at": local_finish.isoformat(timespec="seconds"),
        "duration_ms": duration_ms,
        "deleted_outbox_rows": deleted_outbox_rows,
        "deleted_dispatch_rows": deleted_dispatch_rows,
        "deleted_event_rows": deleted_event_rows,
        "skipped_event_rows": skipped_event_rows,
        "error": error_message,
    }
    await save_event_cleanup_last_run(session_factory, summary)
    if triggered_by == "scheduled" and error_message is None:
        updated_policy = dict(active_policy)
        updated_policy["last_scheduled_date"] = local_start.date().isoformat()
        await save_event_cleanup_policy(session_factory, updated_policy)
    return summary


def normalize_dlq_auto_retry_policy(raw: dict[str, Any] | None) -> dict[str, Any]:
    defaults = default_dlq_auto_retry_policy()
    if not raw:
        return defaults
    enabled = bool(raw.get("enabled", defaults["enabled"]))
    schedule_time = validate_schedule_time(str(raw.get("schedule_time", defaults["schedule_time"])))
    max_dlq_retries = validate_max_dlq_retries(
        raw.get("max_dlq_retries", defaults["max_dlq_retries"])
    )
    raw_excluded = raw.get("excluded_queues", defaults["excluded_queues"])
    if not isinstance(raw_excluded, Sequence) or isinstance(raw_excluded, (str, bytes)):
        raise ValueError("excluded_queues must be a list of strings")
    excluded_queues = validate_excluded_queues(raw_excluded)
    last_scheduled_date = raw.get("last_scheduled_date")
    if last_scheduled_date is not None:
        last_scheduled_date = str(last_scheduled_date)
    return {
        "enabled": enabled,
        "schedule_time": schedule_time,
        "max_dlq_retries": max_dlq_retries,
        "excluded_queues": excluded_queues,
        "last_scheduled_date": last_scheduled_date,
    }


async def get_dlq_auto_retry_policy(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any]:
    raw = await get_system_setting(session_factory, DLQ_AUTO_RETRY_KEY)
    return normalize_dlq_auto_retry_policy(raw)


async def save_dlq_auto_retry_policy(
    session_factory: async_sessionmaker[AsyncSession], policy: dict[str, Any]
) -> dict[str, Any]:
    normalized = normalize_dlq_auto_retry_policy(policy)
    await upsert_system_setting(session_factory, DLQ_AUTO_RETRY_KEY, normalized)
    return normalized


async def get_dlq_auto_retry_last_run(
    session_factory: async_sessionmaker[AsyncSession],
) -> dict[str, Any] | None:
    return await get_system_setting(session_factory, DLQ_AUTO_RETRY_LAST_RUN_KEY)


async def save_dlq_auto_retry_last_run(
    session_factory: async_sessionmaker[AsyncSession], summary: dict[str, Any]
) -> None:
    await upsert_system_setting(session_factory, DLQ_AUTO_RETRY_LAST_RUN_KEY, summary)


async def run_dlq_auto_retry(
    dispatcher: "TaskDispatcher",
    session_factory: async_sessionmaker[AsyncSession],
    *,
    policy: dict[str, Any] | None = None,
    triggered_by: str = "scheduled",
    now_local: datetime | None = None,
    batch_size: int = 100,
) -> dict[str, Any]:
    local_start = now_local or datetime.now().astimezone()
    t0 = time.monotonic()
    active_policy = (
        normalize_dlq_auto_retry_policy(policy)
        if policy is not None
        else await get_dlq_auto_retry_policy(session_factory)
    )
    max_dlq_retries = validate_max_dlq_retries(active_policy["max_dlq_retries"])
    excluded_set = set(validate_excluded_queues(active_policy["excluded_queues"]))

    processed_queues: list[str] = []
    skipped_paused_queues: list[str] = []
    skipped_excluded_queues: list[str] = []
    retried_count = 0
    skipped_max_retries_count = 0
    error_message: str | None = None

    try:
        async with session_factory() as session:
            queue_rows = (
                await session.execute(select(QueueRecord.queue, QueueRecord.paused))
            ).all()
        paused_map: dict[str, bool] = {row[0]: bool(row[1]) for row in queue_rows}

        raw_active = await dispatcher.redis.smembers(dispatcher.redis_mgr.active_queues_key())
        active_queues = {
            q.decode() if isinstance(q, bytes) else str(q) for q in (raw_active or ())
        }
        candidate_queues = sorted(set(paused_map.keys()) | active_queues)

        for queue in candidate_queues:
            if queue in excluded_set:
                skipped_excluded_queues.append(queue)
                continue
            if paused_map.get(queue, False):
                skipped_paused_queues.append(queue)
                continue

            raw_ids = await dispatcher.redis.lrange(dispatcher.redis_mgr.dlq_key(queue), 0, -1)
            if not raw_ids:
                continue

            processed_queues.append(queue)
            counts: dict[str, int] = {}
            for tid in raw_ids:
                decoded = tid.decode() if isinstance(tid, bytes) else str(tid)
                counts[decoded] = counts.get(decoded, 0) + 1
            snapshot_ids = list(counts.keys())
            stale_ids: set[str] = set()
            for start in range(0, len(snapshot_ids), batch_size):
                batch_ids = snapshot_ids[start : start + batch_size]
                for tid in batch_ids:
                    try:
                        detail = await dispatcher._get_task(tid)
                    except HTTPException as exc:
                        if exc.status_code == 404:
                            stale_ids.add(tid)
                            continue
                        raise
                    if detail.queue != queue or detail.status != "DEAD":
                        stale_ids.add(tid)
                        continue
                    if detail.dlq_retry_count >= max_dlq_retries:
                        skipped_max_retries_count += 1
                        continue
                    try:
                        await dispatcher._retry_task(detail, TaskRetryRequest())
                        retried_count += 1
                    except HTTPException as exc:
                        if exc.status_code == 409:
                            continue
                        raise
            duplicate_counts = {
                tid: cnt - 1
                for tid, cnt in counts.items()
                if cnt > 1 and tid not in stale_ids
            }
            if stale_ids or duplicate_counts:
                await dispatcher._prune_dlq_entries(queue, stale_ids, duplicate_counts)
    except Exception as exc:
        error_message = f"{type(exc).__name__}: {exc}"

    local_finish = datetime.now().astimezone()
    duration_ms = int((time.monotonic() - t0) * 1000)
    summary: dict[str, Any] = {
        "triggered_by": triggered_by,
        "started_at": local_start.isoformat(timespec="seconds"),
        "finished_at": local_finish.isoformat(timespec="seconds"),
        "duration_ms": duration_ms,
        "processed_queues": processed_queues,
        "skipped_paused_queues": skipped_paused_queues,
        "skipped_excluded_queues": skipped_excluded_queues,
        "retried_count": retried_count,
        "skipped_max_retries_count": skipped_max_retries_count,
        "error": error_message,
    }
    await save_dlq_auto_retry_last_run(session_factory, summary)
    if triggered_by == "scheduled" and error_message is None:
        updated_policy = dict(active_policy)
        updated_policy["last_scheduled_date"] = local_start.date().isoformat()
        await save_dlq_auto_retry_policy(session_factory, updated_policy)
    return summary
