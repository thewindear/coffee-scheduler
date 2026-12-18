import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Identity, forbidden
from app.models.tables import (
    EventSubscription,
    EventTypeConfigRecord,
    QueueRecord,
    SubscriptionQueue,
)

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache

_KAFKA_TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def default_kafka_topic(business_id: str, event_type: str) -> str:
    return f"cs.events.{business_id}.{event_type}"


def validate_kafka_topic(topic: str) -> str:
    stripped = topic.strip()
    if not stripped or len(stripped) > 128 or not _KAFKA_TOPIC_RE.match(stripped):
        raise ValueError(
            "kafka_topic must be 1..128 characters matching [A-Za-z0-9._-]"
        )
    return stripped


class EventTypeConflictError(ValueError):
    """Raised when an event type configuration conflicts with existing routes or subscriptions."""


class EventTypeConfig(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=64)
    business_id: str = Field(..., min_length=1, max_length=64)
    enabled: bool = True
    kafka_topic: str | None = Field(default=None, min_length=1, max_length=128)
    kafka_partitions: int | None = Field(default=None, ge=1, le=128)
    artifact_retention_seconds: int | None = Field(default=None, ge=1)
    e2e_timeout_seconds: int | None = Field(default=None, ge=1)

    @field_validator("kafka_topic")
    @classmethod
    def check_kafka_topic(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_kafka_topic(value)


def record_to_event_type_config(row: EventTypeConfigRecord) -> EventTypeConfig:
    return EventTypeConfig(
        business_id=row.business_id,
        event_type=row.event_type,
        enabled=row.enabled,
        kafka_topic=row.kafka_topic,
        kafka_partitions=row.kafka_partitions,
        artifact_retention_seconds=row.artifact_retention_seconds,
        e2e_timeout_seconds=row.e2e_timeout_seconds,
    )


async def get_event_type(
    session: AsyncSession | None,
    business_id: str,
    event_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> EventTypeConfig | None:
    async def _load() -> EventTypeConfig | None:
        if session is not None:
            row = await session.get(EventTypeConfigRecord, (business_id, event_type))
            return record_to_event_type_config(row) if row is not None else None
        assert session_factory is not None
        async with session_factory() as new_session:
            row = await new_session.get(EventTypeConfigRecord, (business_id, event_type))
            return record_to_event_type_config(row) if row is not None else None

    if cache is not None:
        return await cache.get_event_type(business_id, event_type, _load)
    return await _load()


async def resolve_event_emission(
    session: AsyncSession | None,
    identity: Identity,
    business_id: str | None,
    event_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> EventTypeConfig:
    if not business_id:
        raise forbidden()
    cfg = await get_event_type(
        session, business_id, event_type, cache=cache, session_factory=session_factory
    )
    if cfg is None or not cfg.enabled:
        raise forbidden()
    identity.require_any(("event_emit", "submit"), business_id, event_type=event_type)
    return cfg


async def is_subscription_target_queue(
    session: AsyncSession | None,
    queue: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> bool:
    async def _load() -> tuple[str, str] | None:
        if session is not None:
            row = await session.get(SubscriptionQueue, queue)
            return (row.business_id, row.recipient_service) if row is not None else None
        assert session_factory is not None
        async with session_factory() as new_session:
            row = await new_session.get(SubscriptionQueue, queue)
            return (row.business_id, row.recipient_service) if row is not None else None

    if cache is not None:
        return (await cache.get_subscription_queue(queue, _load)) is not None
    return (await _load()) is not None


async def list_event_queues(session: AsyncSession) -> set[str]:
    """Return all queue names configured as event delivery targets."""
    sub_queues = (await session.scalars(select(SubscriptionQueue.queue))).all()
    return {q for q in sub_queues if q}


async def upsert_event_type(
    session: AsyncSession, cfg: EventTypeConfig
) -> EventTypeConfigRecord:
    now = datetime.now(UTC).replace(tzinfo=None)

    row = await session.get(EventTypeConfigRecord, (cfg.business_id, cfg.event_type))
    if row is None:
        row = EventTypeConfigRecord(
            business_id=cfg.business_id,
            event_type=cfg.event_type,
            enabled=cfg.enabled,
            kafka_topic=cfg.kafka_topic,
            kafka_partitions=cfg.kafka_partitions,
            artifact_retention_seconds=cfg.artifact_retention_seconds,
            e2e_timeout_seconds=cfg.e2e_timeout_seconds,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
    else:
        row.enabled = cfg.enabled
        row.kafka_topic = cfg.kafka_topic
        row.kafka_partitions = cfg.kafka_partitions
        row.artifact_retention_seconds = cfg.artifact_retention_seconds
        row.e2e_timeout_seconds = cfg.e2e_timeout_seconds
        row.updated_at = now
    await session.flush()
    return row


async def list_event_types(
    session: AsyncSession,
    *,
    business_id: str | None = None,
    event_type: str | None = None,
) -> list[EventTypeConfigRecord]:
    stmt = select(EventTypeConfigRecord)
    if business_id is not None:
        stmt = stmt.where(EventTypeConfigRecord.business_id == business_id)
    if event_type is not None:
        stmt = stmt.where(EventTypeConfigRecord.event_type == event_type)
    stmt = stmt.order_by(
        EventTypeConfigRecord.business_id.asc(), EventTypeConfigRecord.event_type.asc()
    )
    return list((await session.scalars(stmt)).all())


async def get_queue_binding(
    session: AsyncSession | None,
    queue: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[str, str] | None:
    async def _load() -> tuple[str, str] | None:
        if session is not None:
            row = await session.get(QueueRecord, queue)
        else:
            assert session_factory is not None
            async with session_factory() as new_session:
                row = await new_session.get(QueueRecord, queue)
        if row is None or not row.business_id or not row.default_event_type:
            return None
        return (row.business_id, row.default_event_type)

    if cache is not None:
        return await cache.get_queue_binding(queue, _load)
    return await _load()


async def delete_event_type(session: AsyncSession, business_id: str, event_type: str) -> None:
    row = await session.get(EventTypeConfigRecord, (business_id, event_type))
    if row is None:
        raise LookupError("Event type config does not exist")
    sub = await session.scalar(
        select(EventSubscription)
        .where(
            EventSubscription.business_id == business_id,
            EventSubscription.event_type == event_type,
        )
        .limit(1)
    )
    if sub is not None:
        raise EventTypeConflictError("Cannot delete event type while subscriptions exist")
    bound_queue = await session.scalar(
        select(QueueRecord.queue)
        .where(
            QueueRecord.business_id == business_id,
            QueueRecord.default_event_type == event_type,
        )
        .limit(1)
    )
    if bound_queue is not None:
        raise EventTypeConflictError(
            f"Cannot delete event type while bound to queue '{bound_queue}'"
        )
    await session.delete(row)
    await session.flush()
