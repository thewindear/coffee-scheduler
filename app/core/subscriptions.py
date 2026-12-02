from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Grant, insert_once, set_grant
from app.core.delivery_config import (
    RecipientRule,
    configured_recipients,
    get_event_type,
    subscription_queue_allowed,
)
from app.models.tables import (
    EventSubscription,
    ServiceIdentity,
    SubscriptionQueue,
    SubscriptionScope,
)

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache


async def get_subscription_queue(
    queue: str,
    *,
    cache: "MetadataCache | None" = None,
    session: AsyncSession | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[str, str] | None:
    async def _load() -> tuple[str, str] | None:
        if session is not None:
            row = await session.get(SubscriptionQueue, queue)
            return (row.business_id, row.recipient_service) if row is not None else None
        assert session_factory is not None
        async with session_factory() as new_session:
            row = await new_session.get(SubscriptionQueue, queue)
            return (row.business_id, row.recipient_service) if row is not None else None

    if cache is not None:
        return await cache.get_subscription_queue(queue, _load)
    return await _load()


async def get_enabled_subscriptions(
    business_id: str,
    event_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session: AsyncSession | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[RecipientRule, ...]:
    async def _load() -> tuple[RecipientRule, ...]:
        stmt = select(EventSubscription).where(
            EventSubscription.business_id == business_id,
            EventSubscription.event_type == event_type,
            EventSubscription.enabled.is_(True),
        )
        if session is not None:
            rows = (await session.scalars(stmt)).all()
        else:
            assert session_factory is not None
            async with session_factory() as new_session:
                rows = (await new_session.scalars(stmt)).all()
        return tuple(
            RecipientRule(
                recipient_service=r.recipient_service,
                step=r.step,
                queue=r.queue,
                delivery_mode=r.delivery_mode,
                kafka_topic=r.kafka_topic,
            )
            for r in rows
        )

    if cache is not None:
        res = await cache.get_subscriptions(business_id, event_type, _load)
        return res if res is not None else ()
    return await _load()


async def lock_subscription_scope(session: AsyncSession, business_id: str, event_type: str) -> None:
    # Admin mutation serialization only; never called on hot emission/ACK paths.
    await insert_once(
        session, SubscriptionScope, "business_id", business_id=business_id, event_type=event_type
    )


async def open_subscription(
    session: AsyncSession,
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    queue: str,
    *,
    delivery_mode: str = "http",
    kafka_topic: str | None = None,
) -> EventSubscription:
    if "/" in recipient_service or "/" in step:
        raise ValueError("Recipient service and step must each fit in one HTTP path segment")
    if delivery_mode not in {"http", "kafka"}:
        raise ValueError("Unsupported delivery_mode")
    if delivery_mode == "kafka" and not kafka_topic:
        raise ValueError("Kafka subscription requires kafka_topic")
    cfg = await get_event_type(session, business_id, event_type)
    if not cfg or not cfg.enabled:
        raise ValueError("Event type must be configured and enabled")
    await lock_subscription_scope(session, business_id, event_type)
    key = (business_id, event_type, recipient_service, step)
    existing = await session.get(EventSubscription, key, with_for_update=True)
    if existing is not None:
        if existing.queue != queue:
            raise ValueError("This subscription already uses a different queue")
        return existing
    if await session.get(ServiceIdentity, recipient_service) is None:
        raise ValueError("Recipient service does not exist")
    if not await subscription_queue_allowed(session, queue, business_id, recipient_service):
        raise ValueError("Queue is assigned to another route")
    await insert_once(
        session,
        SubscriptionQueue,
        "queue",
        queue=queue,
        business_id=business_id,
        recipient_service=recipient_service,
    )
    owner = await session.get(SubscriptionQueue, queue, with_for_update=True)
    if (owner.business_id, owner.recipient_service) != (business_id, recipient_service):
        raise ValueError("Queue is assigned to another business or recipient service")
    row = EventSubscription(
        business_id=business_id,
        event_type=event_type,
        recipient_service=recipient_service,
        step=step,
        queue=queue,
        delivery_mode=delivery_mode,
        kafka_topic=kafka_topic,
        enabled=True,
    )
    session.add(row)
    await set_grant(session, recipient_service, Grant("pull", business_id, queue))
    return row


async def set_subscription_enabled(
    session: AsyncSession,
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    *,
    enabled: bool,
) -> EventSubscription:
    await lock_subscription_scope(session, business_id, event_type)
    row = await session.get(
        EventSubscription,
        (business_id, event_type, recipient_service, step),
        with_for_update=True,
    )
    if row is None:
        raise ValueError("Subscription does not exist")
    row.enabled = enabled
    return row


async def snapshot_recipients(
    session: AsyncSession,
    business_id: str,
    event_type: str,
    requested: list[str] | None,
    *,
    cache: "MetadataCache | None" = None,
) -> list[RecipientRule]:
    cfg = await get_event_type(session, business_id, event_type, cache=cache)
    rules = {
        (r.recipient_service, r.step): r for r in configured_recipients(cfg, requested)
    }
    enabled_subs = await get_enabled_subscriptions(
        business_id, event_type, cache=cache, session=session
    )
    for sub in enabled_subs:
        rules[(sub.recipient_service, sub.step)] = sub
    return list(rules.values())
