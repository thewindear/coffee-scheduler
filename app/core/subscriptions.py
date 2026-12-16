from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Grant, insert_once, set_grant
from app.core.config import Settings
from app.core.crypto import encrypt_secret
from app.core.delivery_config import (
    RecipientRule,
    configured_recipients,
    default_kafka_topic,
    get_event_type,
    subscription_queue_allowed,
)
from app.models.tables import (
    EventSubscription,
    QueueRecord,
    ServiceIdentity,
    SubscriptionQueue,
    SubscriptionScope,
)
from app.services.webhook_publisher import validate_webhook_url

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache
    from app.services.kafka_publisher import KafkaClientProtocol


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
                delivery_mode=r.delivery_mode,
                queue=r.queue,
                kafka_group_id=r.kafka_group_id,
                webhook_url=r.webhook_url,
                webhook_secret_encrypted=r.webhook_secret_encrypted,
                webhook_headers=r.webhook_headers,
                webhook_timeout_seconds=r.webhook_timeout_seconds,
                webhook_max_retries=r.webhook_max_retries,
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
    queue: str | None = None,
    *,
    delivery_mode: str = "queue",
    kafka_group_id: str | None = None,
    webhook_url: str | None = None,
    webhook_secret: str | None = None,
    webhook_headers: dict[str, str] | None = None,
    webhook_timeout_seconds: int | None = None,
    webhook_max_retries: int | None = None,
    kafka_client: "KafkaClientProtocol | None" = None,
    settings: Settings | None = None,
) -> EventSubscription:
    if "/" in recipient_service or "/" in step:
        raise ValueError("Recipient service and step must each fit in one HTTP path segment")
    if delivery_mode not in ("queue", "kafka", "webhook"):
        raise ValueError("delivery_mode must be 'queue', 'kafka', or 'webhook'")
    if delivery_mode == "queue":
        if not queue:
            raise ValueError("queue is required when delivery_mode is 'queue'")
        if kafka_group_id is not None:
            raise ValueError("kafka_group_id is only allowed when delivery_mode is 'kafka'")
        if webhook_url is not None:
            raise ValueError("webhook_url is only allowed when delivery_mode is 'webhook'")
    elif delivery_mode == "kafka":
        if queue is not None:
            raise ValueError("queue must not be provided when delivery_mode is 'kafka'")
        if webhook_url is not None:
            raise ValueError("webhook_url is only allowed when delivery_mode is 'webhook'")
        kafka_group_id = kafka_group_id or f"cs.{business_id}.{recipient_service}.{step}"
    else:
        if queue is not None:
            raise ValueError("queue must not be provided when delivery_mode is 'webhook'")
        if kafka_group_id is not None:
            raise ValueError("kafka_group_id must not be provided when delivery_mode is 'webhook'")
        if not webhook_url:
            raise ValueError("webhook_url is required when delivery_mode is 'webhook'")
        allow_private = settings.webhook_allow_private_networks if settings else False
        webhook_url = validate_webhook_url(
            webhook_url, allow_private_networks=allow_private, resolve_dns=False
        )

    cfg = await get_event_type(session, business_id, event_type)
    if not cfg or not cfg.enabled:
        raise ValueError("Event type must be configured and enabled")
    await lock_subscription_scope(session, business_id, event_type)
    key = (business_id, event_type, recipient_service, step)
    existing = await session.get(EventSubscription, key, with_for_update=True)
    if existing is not None:
        if existing.delivery_mode != delivery_mode:
            raise ValueError("This subscription already uses a different delivery_mode")
        if delivery_mode == "queue" and existing.queue != queue:
            raise ValueError("This subscription already uses a different queue")
        if delivery_mode == "kafka" and existing.kafka_group_id != kafka_group_id:
            raise ValueError("This subscription already uses a different kafka_group_id")
        if delivery_mode == "webhook" and existing.webhook_url != webhook_url:
            raise ValueError("This subscription already uses a different webhook_url")
        return existing
    if await session.get(ServiceIdentity, recipient_service) is None:
        raise ValueError("Recipient service does not exist")

    if delivery_mode == "queue":
        assert queue is not None
        bound_queue = await session.get(QueueRecord, queue)
        if (
            bound_queue is not None
            and bound_queue.business_id == business_id
            and bound_queue.default_event_type == event_type
        ):
            raise ValueError(
                f"Direct self-loop: queue '{queue}' already emits '{event_type}' as its default event"
            )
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
            delivery_mode="queue",
            kafka_group_id=None,
            enabled=True,
        )
        session.add(row)
        await set_grant(session, recipient_service, Grant("pull", business_id, queue))
        return row

    if delivery_mode == "webhook":
        encrypted_secret: str | None = None
        if webhook_secret:
            enc_key = ""
            if settings is not None:
                enc_key = (
                    settings.webhook_secret_encryption_key.strip()
                    or settings.kafka_config_encryption_key.strip()
                )
            if not enc_key:
                raise ValueError(
                    "WEBHOOK_SECRET_ENCRYPTION_KEY or KAFKA_CONFIG_ENCRYPTION_KEY is required to store webhook_secret"
                )
            encrypted_secret = encrypt_secret(webhook_secret, enc_key)
        row = EventSubscription(
            business_id=business_id,
            event_type=event_type,
            recipient_service=recipient_service,
            step=step,
            queue=None,
            delivery_mode="webhook",
            kafka_group_id=None,
            webhook_url=webhook_url,
            webhook_secret_encrypted=encrypted_secret,
            webhook_headers=webhook_headers,
            webhook_timeout_seconds=webhook_timeout_seconds,
            webhook_max_retries=webhook_max_retries,
            enabled=True,
        )
        session.add(row)
        return row

    # delivery_mode == "kafka"
    existing_kafka = await session.scalar(
        select(EventSubscription.step)
        .where(
            EventSubscription.business_id == business_id,
            EventSubscription.event_type == event_type,
            EventSubscription.delivery_mode == "kafka",
        )
        .limit(1)
    )
    if existing_kafka is None and kafka_client is not None:
        topic = cfg.kafka_topic or default_kafka_topic(business_id, event_type)
        num_partitions = (
            cfg.kafka_partitions
            if cfg.kafka_partitions is not None
            else (settings.kafka_default_partitions if settings else 3)
        )
        rep_factor = settings.kafka_default_replication_factor if settings else 1
        auto_create = settings.kafka_auto_create_topics if settings else True
        await kafka_client.ensure_topic(
            topic,
            num_partitions=num_partitions,
            replication_factor=rep_factor,
            create_if_missing=auto_create,
        )

    row = EventSubscription(
        business_id=business_id,
        event_type=event_type,
        recipient_service=recipient_service,
        step=step,
        queue=None,
        delivery_mode="kafka",
        kafka_group_id=kafka_group_id,
        enabled=True,
    )
    session.add(row)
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


async def snapshot_recipient_deliveries(
    session: AsyncSession,
    business_id: str,
    event_type: str,
    requested: list[str] | None,
    *,
    cache: "MetadataCache | None" = None,
) -> list[tuple[RecipientRule, bool]]:
    """Return (rule, is_shared_only) pairs for event emission."""
    cfg = await get_event_type(session, business_id, event_type, cache=cache)
    rules: dict[tuple[str, str], tuple[RecipientRule, bool]] = {
        (r.recipient_service, r.step): (r, True) for r in configured_recipients(cfg, requested)
    }
    enabled_subs = await get_enabled_subscriptions(
        business_id, event_type, cache=cache, session=session
    )
    for sub in enabled_subs:
        rules[(sub.recipient_service, sub.step)] = (sub, False)
    return list(rules.values())
