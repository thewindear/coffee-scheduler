import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

from fastapi import HTTPException
from pydantic import BaseModel, Field, field_validator, model_validator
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


class RecipientRule(BaseModel):
    recipient_service: str = Field(..., min_length=1, max_length=64)
    step: str = Field(..., min_length=1, max_length=64)
    delivery_mode: Literal["queue", "kafka", "webhook"] = "queue"
    queue: str | None = Field(default=None, min_length=1, max_length=64)
    kafka_group_id: str | None = Field(default=None, min_length=1, max_length=128)
    webhook_url: str | None = Field(default=None, min_length=1, max_length=1024)
    webhook_secret_encrypted: str | None = None
    webhook_headers: dict[str, str] | None = None
    webhook_timeout_seconds: int | None = Field(default=None, ge=1, le=60)
    webhook_max_retries: int | None = Field(default=None, ge=0, le=20)
    enabled: bool = True

    @model_validator(mode="after")
    def validate_delivery_fields(self) -> "RecipientRule":
        if self.delivery_mode == "queue":
            if not self.queue:
                raise ValueError("queue is required when delivery_mode is 'queue'")
            if self.kafka_group_id is not None:
                raise ValueError("kafka_group_id is only allowed when delivery_mode is 'kafka'")
            if self.webhook_url is not None:
                raise ValueError("webhook_url is only allowed when delivery_mode is 'webhook'")
        elif self.delivery_mode == "kafka":
            if self.queue is not None:
                raise ValueError("queue must be omitted when delivery_mode is 'kafka'")
            if self.webhook_url is not None:
                raise ValueError("webhook_url is only allowed when delivery_mode is 'webhook'")
        else:
            if not self.webhook_url:
                raise ValueError("webhook_url is required when delivery_mode is 'webhook'")
            if self.queue is not None:
                raise ValueError("queue must be omitted when delivery_mode is 'webhook'")
            if self.kafka_group_id is not None:
                raise ValueError("kafka_group_id must be omitted when delivery_mode is 'webhook'")
        return self


class EventTypeConfig(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=64)
    business_id: str = Field(..., min_length=1, max_length=64)
    enabled: bool = True
    kafka_topic: str | None = Field(default=None, min_length=1, max_length=128)
    kafka_partitions: int | None = Field(default=None, ge=1, le=128)
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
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
        default_services=[RecipientRule.model_validate(item) for item in (row.default_services or [])],
        shared_grants=[RecipientRule.model_validate(item) for item in (row.shared_grants or [])],
        artifact_retention_seconds=row.artifact_retention_seconds,
        e2e_timeout_seconds=row.e2e_timeout_seconds,
    )


def configured_recipients(
    cfg: EventTypeConfig | None, requested: list[str] | None
) -> list[RecipientRule]:
    if cfg is None or not cfg.enabled:
        return []
    return [r for r in cfg.default_services if r.enabled] + [
        r for r in cfg.shared_grants if r.enabled and r.recipient_service in (requested or [])
    ]


def validate_recipients(cfg: EventTypeConfig, requested: list[str] | None) -> None:
    allowed = {
        r.recipient_service for r in [*cfg.default_services, *cfg.shared_grants] if r.enabled
    }
    if requested and (not cfg.enabled or set(requested) - allowed):
        raise HTTPException(403, "An additional recipient is outside the configured grants")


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
    exclude: tuple[str, str] | None = None,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> bool:
    if exclude is None and cache is not None:

        async def _load_all() -> frozenset[str]:
            if session is not None:
                rows = (await session.scalars(select(EventTypeConfigRecord.shared_grants))).all()
            else:
                assert session_factory is not None
                async with session_factory() as new_session:
                    rows = (
                        await new_session.scalars(select(EventTypeConfigRecord.shared_grants))
                    ).all()
            queues: set[str] = set()
            for raw_grants in rows:
                for raw_rule in raw_grants or []:
                    rule = RecipientRule.model_validate(raw_rule)
                    if rule.delivery_mode == "queue" and rule.queue:
                        queues.add(rule.queue)
            return frozenset(queues)

        return queue in await cache.get_processing_queues(_load_all)

    if session is not None:
        rows = (await session.scalars(select(EventTypeConfigRecord))).all()
    else:
        assert session_factory is not None
        async with session_factory() as new_session:
            rows = (await new_session.scalars(select(EventTypeConfigRecord))).all()
    for row in rows:
        if exclude is not None and (row.business_id, row.event_type) == exclude:
            continue
        for raw_rule in row.shared_grants or []:
            rule = RecipientRule.model_validate(raw_rule)
            if rule.delivery_mode == "queue" and rule.queue == queue:
                return True
    return False


async def list_event_queues(session: AsyncSession) -> set[str]:
    """Return all queue names configured as event delivery targets."""
    sub_queues = (await session.scalars(select(SubscriptionQueue.queue))).all()
    event_queues: set[str] = {q for q in sub_queues if q}
    grant_rows = (await session.scalars(select(EventTypeConfigRecord.shared_grants))).all()
    for raw_grants in grant_rows:
        for raw_rule in raw_grants or []:
            rule = RecipientRule.model_validate(raw_rule)
            if rule.delivery_mode == "queue" and rule.queue:
                event_queues.add(rule.queue)
    return event_queues


async def subscription_queue_allowed(
    session: AsyncSession,
    queue: str,
    business_id: str,
    service: str,
    *,
    exclude: tuple[str, str] | None = None,
) -> bool:
    rows = (await session.scalars(select(EventTypeConfigRecord))).all()
    for row in rows:
        if exclude is not None and (row.business_id, row.event_type) == exclude:
            continue
        for raw_rule in row.shared_grants or []:
            rule = RecipientRule.model_validate(raw_rule)
            if (
                rule.delivery_mode == "queue"
                and rule.queue == queue
                and (row.business_id != business_id or rule.recipient_service != service)
            ):
                return False
    return True


async def validate_event_type_config(session: AsyncSession, cfg: EventTypeConfig) -> None:
    if cfg.default_services:
        raise ValueError("Register default recipients with the subscription API")
    seen: set[tuple[str, str]] = set()
    for rule in [*cfg.default_services, *cfg.shared_grants]:
        pair = (rule.recipient_service, rule.step)
        if pair in seen:
            raise ValueError(f"Duplicate recipient/step {pair} for {cfg.event_type}")
        seen.add(pair)

    exclude = (cfg.business_id, cfg.event_type)
    http_owners: dict[str, str] = {}
    for rule in cfg.shared_grants:
        if rule.delivery_mode != "queue":
            continue
        assert rule.queue is not None
        if not await subscription_queue_allowed(
            session, rule.queue, cfg.business_id, rule.recipient_service, exclude=exclude
        ):
            raise EventTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to another route"
            )
        sub_owner = await session.get(SubscriptionQueue, rule.queue)
        if sub_owner is not None and (
            sub_owner.business_id,
            sub_owner.recipient_service,
        ) != (cfg.business_id, rule.recipient_service):
            raise EventTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to another business or recipient service"
            )
        if http_owners.setdefault(rule.queue, rule.recipient_service) != rule.recipient_service:
            raise EventTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to multiple services"
            )


async def upsert_event_type(
    session: AsyncSession, cfg: EventTypeConfig
) -> EventTypeConfigRecord:
    await validate_event_type_config(session, cfg)
    now = datetime.now(UTC).replace(tzinfo=None)
    default_services = [rule.model_dump() for rule in cfg.default_services]
    shared_grants = [rule.model_dump() for rule in cfg.shared_grants]

    row = await session.get(EventTypeConfigRecord, (cfg.business_id, cfg.event_type))
    if row is None:
        row = EventTypeConfigRecord(
            business_id=cfg.business_id,
            event_type=cfg.event_type,
            enabled=cfg.enabled,
            kafka_topic=cfg.kafka_topic,
            kafka_partitions=cfg.kafka_partitions,
            default_services=default_services,
            shared_grants=shared_grants,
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
        row.default_services = default_services
        row.shared_grants = shared_grants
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
