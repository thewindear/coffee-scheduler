from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

from fastapi import HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Identity, forbidden
from app.models.tables import ResultSubscription, SubscriptionQueue, TaskTypeConfigRecord

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache


class TaskTypeConflictError(ValueError):
    """Raised when a task type configuration conflicts with existing routes or subscriptions."""


class RecipientRule(BaseModel):
    recipient_service: str = Field(..., min_length=1, max_length=64)
    step: str = Field(..., min_length=1, max_length=64)
    queue: str = Field(..., min_length=1, max_length=64)
    delivery_mode: Literal["http", "kafka"] = "http"
    kafka_topic: str | None = Field(default=None, max_length=128)
    kafka_handoff_confirmed: bool = False
    enabled: bool = True


class TaskTypeConfig(BaseModel):
    task_type: str = Field(..., min_length=1, max_length=64)
    business_id: str = Field(..., min_length=1, max_length=64)
    queue: str = Field(..., min_length=1, max_length=64)
    delivery_enabled: bool = True
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = Field(default=None, ge=1)
    e2e_timeout_seconds: int | None = Field(default=None, ge=1)


def record_to_task_type_config(row: TaskTypeConfigRecord) -> TaskTypeConfig:
    return TaskTypeConfig(
        business_id=row.business_id,
        task_type=row.task_type,
        queue=row.queue,
        delivery_enabled=row.delivery_enabled,
        default_services=[RecipientRule.model_validate(item) for item in (row.default_services or [])],
        shared_grants=[RecipientRule.model_validate(item) for item in (row.shared_grants or [])],
        artifact_retention_seconds=row.artifact_retention_seconds,
        e2e_timeout_seconds=row.e2e_timeout_seconds,
    )


def configured_recipients(
    cfg: TaskTypeConfig | None, requested: list[str] | None
) -> list[RecipientRule]:
    if cfg is None or not cfg.delivery_enabled:
        return []
    return [r for r in cfg.default_services if r.enabled] + [
        r for r in cfg.shared_grants if r.enabled and r.recipient_service in (requested or [])
    ]


def validate_recipients(cfg: TaskTypeConfig, requested: list[str] | None) -> None:
    allowed = {
        r.recipient_service for r in [*cfg.default_services, *cfg.shared_grants] if r.enabled
    }
    if requested and (not cfg.delivery_enabled or set(requested) - allowed):
        raise HTTPException(403, "An additional recipient is outside the configured grants")


async def get_task_type(
    session: AsyncSession | None,
    business_id: str,
    task_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> TaskTypeConfig | None:
    async def _load() -> TaskTypeConfig | None:
        if session is not None:
            row = await session.get(TaskTypeConfigRecord, (business_id, task_type))
            return record_to_task_type_config(row) if row is not None else None
        assert session_factory is not None
        async with session_factory() as new_session:
            row = await new_session.get(TaskTypeConfigRecord, (business_id, task_type))
            return record_to_task_type_config(row) if row is not None else None

    if cache is not None:
        return await cache.get_task_type(business_id, task_type, _load)
    return await _load()


async def resolve_submission(
    session: AsyncSession | None,
    identity: Identity,
    business_id: str | None,
    task_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> TaskTypeConfig:
    cfg = await get_task_type(
        session, business_id or "", task_type, cache=cache, session_factory=session_factory
    )
    if cfg is None:
        raise forbidden()
    identity.require("submit", business_id, cfg.queue, task_type)
    return cfg


async def is_processing_queue(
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
                rows = (await session.scalars(select(TaskTypeConfigRecord.shared_grants))).all()
            else:
                assert session_factory is not None
                async with session_factory() as new_session:
                    rows = (
                        await new_session.scalars(select(TaskTypeConfigRecord.shared_grants))
                    ).all()
            queues: set[str] = set()
            for raw_grants in rows:
                for raw_rule in raw_grants or []:
                    rule = RecipientRule.model_validate(raw_rule)
                    if rule.delivery_mode == "http":
                        queues.add(rule.queue)
            return frozenset(queues)

        return queue in await cache.get_processing_queues(_load_all)

    if session is not None:
        rows = (await session.scalars(select(TaskTypeConfigRecord))).all()
    else:
        assert session_factory is not None
        async with session_factory() as new_session:
            rows = (await new_session.scalars(select(TaskTypeConfigRecord))).all()
    for row in rows:
        if exclude is not None and (row.business_id, row.task_type) == exclude:
            continue
        for raw_rule in row.shared_grants or []:
            rule = RecipientRule.model_validate(raw_rule)
            if rule.delivery_mode == "http" and rule.queue == queue:
                return True
    return False


async def subscription_queue_allowed(
    session: AsyncSession,
    queue: str,
    business_id: str,
    service: str,
    *,
    exclude: tuple[str, str] | None = None,
) -> bool:
    rows = (await session.scalars(select(TaskTypeConfigRecord))).all()
    for row in rows:
        if exclude is not None and (row.business_id, row.task_type) == exclude:
            continue
        if row.queue == queue:
            return False
        for raw_rule in row.shared_grants or []:
            rule = RecipientRule.model_validate(raw_rule)
            if (
                rule.delivery_mode == "http"
                and rule.queue == queue
                and (row.business_id != business_id or rule.recipient_service != service)
            ):
                return False
    return True


async def validate_task_type_config(session: AsyncSession, cfg: TaskTypeConfig) -> None:
    if any(rule.delivery_mode == "http" for rule in cfg.default_services):
        raise ValueError("Register default HTTP recipients with the subscription CLI")
    seen: set[tuple[str, str]] = set()
    for rule in [*cfg.default_services, *cfg.shared_grants]:
        pair = (rule.recipient_service, rule.step)
        if pair in seen:
            raise ValueError(f"Duplicate recipient/step {pair} for {cfg.task_type}")
        seen.add(pair)
        if (
            rule.delivery_mode == "kafka"
            and rule.enabled
            and not (rule.kafka_topic and rule.kafka_handoff_confirmed)
        ):
            raise ValueError(
                f"Kafka delivery for {pair} requires a topic and confirmed handoff"
            )

    exclude = (cfg.business_id, cfg.task_type)
    if await session.get(SubscriptionQueue, cfg.queue) is not None:
        raise TaskTypeConflictError(f"Source queue {cfg.queue} is assigned to a subscription queue")
    if await is_processing_queue(session, cfg.queue, exclude=exclude):
        raise TaskTypeConflictError(f"Source queue {cfg.queue} is assigned to an HTTP recipient")

    http_owners: dict[str, str] = {}
    for rule in cfg.shared_grants:
        if rule.delivery_mode != "http":
            continue
        if rule.queue == cfg.queue or not await subscription_queue_allowed(
            session, rule.queue, cfg.business_id, rule.recipient_service, exclude=exclude
        ):
            raise TaskTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to another route"
            )
        sub_owner = await session.get(SubscriptionQueue, rule.queue)
        if sub_owner is not None and (
            sub_owner.business_id,
            sub_owner.recipient_service,
        ) != (cfg.business_id, rule.recipient_service):
            raise TaskTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to another business or recipient service"
            )
        if http_owners.setdefault(rule.queue, rule.recipient_service) != rule.recipient_service:
            raise TaskTypeConflictError(
                f"HTTP recipient queue {rule.queue} is assigned to multiple services"
            )


async def upsert_task_type(session: AsyncSession, cfg: TaskTypeConfig) -> TaskTypeConfigRecord:
    await validate_task_type_config(session, cfg)
    now = datetime.now(UTC).replace(tzinfo=None)
    default_services = [rule.model_dump() for rule in cfg.default_services]
    shared_grants = [rule.model_dump() for rule in cfg.shared_grants]

    row = await session.get(TaskTypeConfigRecord, (cfg.business_id, cfg.task_type))
    if row is None:
        row = TaskTypeConfigRecord(
            business_id=cfg.business_id,
            task_type=cfg.task_type,
            queue=cfg.queue,
            delivery_enabled=cfg.delivery_enabled,
            default_services=default_services,
            shared_grants=shared_grants,
            artifact_retention_seconds=cfg.artifact_retention_seconds,
            e2e_timeout_seconds=cfg.e2e_timeout_seconds,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
    else:
        row.queue = cfg.queue
        row.delivery_enabled = cfg.delivery_enabled
        row.default_services = default_services
        row.shared_grants = shared_grants
        row.artifact_retention_seconds = cfg.artifact_retention_seconds
        row.e2e_timeout_seconds = cfg.e2e_timeout_seconds
        row.updated_at = now
    await session.flush()
    return row


async def list_task_types(
    session: AsyncSession,
    *,
    business_id: str | None = None,
    task_type: str | None = None,
) -> list[TaskTypeConfigRecord]:
    stmt = select(TaskTypeConfigRecord)
    if business_id is not None:
        stmt = stmt.where(TaskTypeConfigRecord.business_id == business_id)
    if task_type is not None:
        stmt = stmt.where(TaskTypeConfigRecord.task_type == task_type)
    stmt = stmt.order_by(TaskTypeConfigRecord.business_id.asc(), TaskTypeConfigRecord.task_type.asc())
    return list((await session.scalars(stmt)).all())


async def delete_task_type(session: AsyncSession, business_id: str, task_type: str) -> None:
    row = await session.get(TaskTypeConfigRecord, (business_id, task_type))
    if row is None:
        raise LookupError("Task type config does not exist")
    sub = await session.scalar(
        select(ResultSubscription)
        .where(
            ResultSubscription.business_id == business_id,
            ResultSubscription.task_type == task_type,
        )
        .limit(1)
    )
    if sub is not None:
        raise TaskTypeConflictError("Cannot delete task type while subscriptions exist")
    await session.delete(row)
    await session.flush()
