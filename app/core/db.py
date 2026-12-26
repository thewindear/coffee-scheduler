import re
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import Connection, bindparam, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings
from app.models.tables import Base

TASK_PARTITIONS_LOCK_NAME = "SHA2(CONCAT(DATABASE(), '/coffee_task_partitions'), 256)"
_TASK_PARTITION_NAME_RE = re.compile(r"^p(\d{8})$")


def parse_task_partition_date(partition_name: str) -> date | None:
    match = _TASK_PARTITION_NAME_RE.match(partition_name)
    if match is None:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y%m%d").date()
    except ValueError:
        return None


def create_db_engine(settings: Settings) -> AsyncEngine:
    kwargs: dict = {"echo": False, "pool_pre_ping": settings.db_pool_pre_ping}
    if not settings.mysql_dsn.startswith("sqlite"):
        kwargs["pool_size"] = settings.db_pool_size
        kwargs["max_overflow"] = settings.db_max_overflow
        if settings.db_pool_recycle_seconds > 0:
            kwargs["pool_recycle"] = settings.db_pool_recycle_seconds
    return create_async_engine(settings.mysql_dsn, **kwargs)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def task_record_partition_definitions(days_ahead: int) -> dict[str, str]:
    today = datetime.now(UTC).date()
    definitions = {}
    for offset in range(days_ahead + 1):
        day = today + timedelta(days=offset)
        name = f"p{day:%Y%m%d}"
        definitions[name] = (
            f"PARTITION {name} VALUES LESS THAN ('{day + timedelta(days=1):%Y-%m-%d} 00:00:00')"
        )
    return definitions


def partition_task_records_sql(definitions: dict[str, str]) -> str:
    return f"ALTER TABLE task_records PARTITION BY RANGE COLUMNS(created_at) ({', '.join(definitions.values())})"


def ensure_mysql_task_records_partitions(conn: Connection, days_ahead: int) -> None:
    definitions = task_record_partition_definitions(days_ahead)
    if conn.scalar(text(f"SELECT GET_LOCK({TASK_PARTITIONS_LOCK_NAME}, 10)")) != 1:
        raise RuntimeError("Could not acquire task partition maintenance lock")
    try:
        existing = set(
            conn.scalars(
                text(
                    "SELECT PARTITION_NAME FROM information_schema.PARTITIONS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_records' "
                    "AND PARTITION_NAME IS NOT NULL"
                )
            )
        )
        if not existing:
            conn.execute(text(partition_task_records_sql(definitions)))
            return
        for name, definition in definitions.items():
            if name not in existing:
                conn.execute(text(f"ALTER TABLE task_records ADD PARTITION ({definition})"))
    finally:
        conn.execute(text(f"SELECT RELEASE_LOCK({TASK_PARTITIONS_LOCK_NAME})"))


def drop_expired_mysql_task_records_partitions(
    conn: Connection,
    retention_days: int,
    allowed_statuses: Sequence[str],
    *,
    today_utc: date | None = None,
) -> tuple[list[str], list[str]]:
    """Drop clean expired pYYYYMMDD partitions; return (dropped, skipped)."""
    if conn.scalar(text(f"SELECT GET_LOCK({TASK_PARTITIONS_LOCK_NAME}, 10)")) != 1:
        raise RuntimeError("Could not acquire task partition maintenance lock")
    dropped: list[str] = []
    skipped: list[str] = []
    try:
        existing = list(
            conn.scalars(
                text(
                    "SELECT PARTITION_NAME FROM information_schema.PARTITIONS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_records' "
                    "AND PARTITION_NAME IS NOT NULL"
                )
            )
        )
        if len(existing) <= 1:
            return dropped, skipped

        cutoff_date = (today_utc or datetime.now(UTC).date()) - timedelta(days=retention_days)
        candidates: list[tuple[date, str]] = []
        for name in existing:
            part_date = parse_task_partition_date(name)
            if part_date is not None and part_date < cutoff_date:
                candidates.append((part_date, name))
        candidates.sort(key=lambda item: item[0])

        status_list = list(allowed_statuses)
        protected_stmt = text(
            "SELECT 1 FROM task_records "
            "WHERE created_at >= :start AND created_at < :end "
            "AND status NOT IN :statuses LIMIT 1"
        ).bindparams(bindparam("statuses", expanding=True))

        remaining = len(existing)
        for part_date, name in candidates:
            if remaining <= 1:
                break
            day_start = datetime(part_date.year, part_date.month, part_date.day)
            day_end = day_start + timedelta(days=1)
            has_protected = conn.scalar(
                protected_stmt,
                {"start": day_start, "end": day_end, "statuses": status_list},
            )
            if has_protected is not None:
                skipped.append(name)
                continue
            conn.execute(text(f"ALTER TABLE task_records DROP PARTITION {name}"))
            dropped.append(name)
            remaining -= 1
    finally:
        conn.execute(text(f"SELECT RELEASE_LOCK({TASK_PARTITIONS_LOCK_NAME})"))
    return dropped, skipped


async def ensure_task_records_partitions(engine: AsyncEngine, days_ahead: int = 7) -> None:
    if engine.dialect.name == "mysql":
        async with engine.begin() as conn:
            await conn.run_sync(ensure_mysql_task_records_partitions, days_ahead)


async def drop_expired_task_records_partitions(
    engine: AsyncEngine,
    retention_days: int,
    allowed_statuses: Sequence[str],
    *,
    today_utc: date | None = None,
) -> tuple[list[str], list[str]]:
    if engine.dialect.name != "mysql":
        return [], []
    async with engine.begin() as conn:
        return await conn.run_sync(
            drop_expired_mysql_task_records_partitions,
            retention_days,
            allowed_statuses,
            today_utc=today_utc,
        )


async def init_db(engine: AsyncEngine, days_ahead: int = 7) -> None:
    """Create tables if missing and ensure MySQL daily partitions."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await ensure_task_records_partitions(engine, days_ahead=days_ahead)
