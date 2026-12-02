from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Grant, insert_once, set_grant
from app.core.delivery_config import (
    RecipientRule,
    configured_recipients,
    get_task_type,
    subscription_queue_allowed,
)
from app.models.tables import (
    ResultSubscription,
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
    task_type: str,
    *,
    cache: "MetadataCache | None" = None,
    session: AsyncSession | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[RecipientRule, ...]:
    async def _load() -> tuple[RecipientRule, ...]:
        stmt = select(ResultSubscription).where(
            ResultSubscription.business_id == business_id,
            ResultSubscription.task_type == task_type,
            ResultSubscription.enabled.is_(True),
        )
        if session is not None:
            rows = (await session.scalars(stmt)).all()
        else:
            assert session_factory is not None
            async with session_factory() as new_session:
                rows = (await new_session.scalars(stmt)).all()
        return tuple(
            RecipientRule(recipient_service=r.recipient_service, step=r.step, queue=r.queue)
            for r in rows
        )

    if cache is not None:
        res = await cache.get_subscriptions(business_id, task_type, _load)
        return res if res is not None else ()
    return await _load()


async def lock_subscription_scope(session: AsyncSession, business_id: str, task_type: str) -> None:
    # The upsert takes a write lock for both existing and newly configured routes until commit.
    await insert_once(
        session, SubscriptionScope, "business_id", business_id=business_id, task_type=task_type
    )


async def open_subscription(
    session: AsyncSession,
    business_id: str,
    task_type: str,
    recipient_service: str,
    step: str,
    queue: str,
) -> ResultSubscription:
    if "/" in recipient_service or "/" in step:
        raise ValueError("Recipient service and step must each fit in one HTTP path segment")
    cfg = await get_task_type(session, business_id, task_type)
    if not cfg or not cfg.delivery_enabled:
        raise ValueError("Task type must be configured with result delivery enabled")
    await lock_subscription_scope(session, business_id, task_type)
    key = (business_id, task_type, recipient_service, step)
    existing = await session.get(ResultSubscription, key, with_for_update=True)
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
    row = ResultSubscription(
        business_id=business_id,
        task_type=task_type,
        recipient_service=recipient_service,
        step=step,
        queue=queue,
        enabled=True,
    )
    session.add(row)
    await set_grant(session, recipient_service, Grant("pull", business_id, queue))
    return row


async def set_subscription_enabled(
    session: AsyncSession,
    business_id: str,
    task_type: str,
    recipient_service: str,
    step: str,
    *,
    enabled: bool,
) -> ResultSubscription:
    await lock_subscription_scope(session, business_id, task_type)
    row = await session.get(
        ResultSubscription,
        (business_id, task_type, recipient_service, step),
        with_for_update=True,
    )
    if row is None:
        raise ValueError("Subscription does not exist")
    row.enabled = enabled
    return row


async def snapshot_recipients(
    session: AsyncSession,
    business_id: str,
    task_type: str,
    requested: list[str] | None,
    *,
    cache: "MetadataCache | None" = None,
) -> list[RecipientRule]:
    cfg = await get_task_type(session, business_id, task_type, cache=cache)
    rules = {
        (r.recipient_service, r.step): r for r in configured_recipients(cfg, requested)
    }
    rows = (
        await session.scalars(
            select(ResultSubscription).where(
                ResultSubscription.business_id == business_id,
                ResultSubscription.task_type == task_type,
            )
        )
    ).all()
    for row in rows:
        key = (row.recipient_service, row.step)
        if row.enabled:
            rules[key] = RecipientRule(
                recipient_service=row.recipient_service, step=row.step, queue=row.queue
            )
        else:
            rules.pop(key, None)
    return list(rules.values())
