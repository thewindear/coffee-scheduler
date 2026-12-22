import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.access import Grant, insert_once, set_grant
from app.core.config import Settings
from app.core.crypto import encrypt_secret
from app.core.delivery_config import (
    default_kafka_topic,
    get_event_type,
)
from app.models.tables import (
    CronJob,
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


_MAX_QUEUE_LENGTH = 64
_EVENT_STATUS_SUFFIX_RE = re.compile(
    r"\.(completed|complete|created|finished|done|succeeded)$", re.IGNORECASE
)
_SERVICE_SUFFIX_RE = re.compile(r"[-_]service$", re.IGNORECASE)


def _normalize_segment(raw: str) -> str:
    value = re.sub(r"[/\s]+", "_", raw.strip())
    value = re.sub(r"_+", "_", value)
    value = re.sub(r"\.+", ".", value)
    return re.sub(r"^[._]+|[._]+$", "", value)


def _strip_trailing_dots_and_underscores(value: str) -> str:
    return re.sub(r"[._]+$", "", value)


def suggest_subscription_queue_name(
    business_id: str,
    recipient_service: str,
    event_type: str,
    step: str,
    *,
    collision_index: int = 0,
) -> str:
    biz = _normalize_segment(business_id)
    svc_raw = _normalize_segment(recipient_service)
    evt_raw = _normalize_segment(event_type)
    step_part = _normalize_segment(step)

    if not biz or not svc_raw or not evt_raw or not step_part:
        raise ValueError(
            "business_id, recipient_service, event_type, and step must be non-empty"
        )

    stripped_svc = _SERVICE_SUFFIX_RE.sub("", svc_raw)
    service_short = _normalize_segment(stripped_svc) or svc_raw

    stripped_evt = _EVENT_STATUS_SUFFIX_RE.sub("", evt_raw)
    event_topic = _normalize_segment(stripped_evt) or evt_raw

    candidate = f"{biz}.{service_short}.{event_topic}.{step_part}"
    if len(candidate) > _MAX_QUEUE_LENGTH:
        fixed_length = len(biz) + len(service_short) + len(step_part) + 3
        available_for_event = _MAX_QUEUE_LENGTH - fixed_length
        if available_for_event > 0:
            event_topic = _strip_trailing_dots_and_underscores(
                event_topic[:available_for_event]
            )
            candidate = (
                f"{biz}.{service_short}.{event_topic}.{step_part}"
                if event_topic
                else f"{biz}.{service_short}.{step_part}"
            )

    if len(candidate) > _MAX_QUEUE_LENGTH:
        candidate = _strip_trailing_dots_and_underscores(candidate[:_MAX_QUEUE_LENGTH])

    candidate = candidate.replace("/", "_")
    if not candidate or candidate in (".", ".."):
        raise ValueError("Unable to derive a valid queue name")

    if collision_index > 0:
        seed = f"{business_id}:{recipient_service}:{event_type}:{step}"
        if collision_index > 1:
            seed = f"{seed}:{collision_index}"
        hash6 = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:6]
        suffix = f"_{hash6}"
        base = _strip_trailing_dots_and_underscores(
            candidate[: _MAX_QUEUE_LENGTH - len(suffix)]
        )
        candidate = f"{base}{suffix}" if base else f"q{suffix}"

    return candidate


async def allocate_subscription_queue_name(
    session: AsyncSession,
    business_id: str,
    recipient_service: str,
    event_type: str,
    step: str,
) -> str:
    for collision_index in range(16):
        candidate = suggest_subscription_queue_name(
            business_id,
            recipient_service,
            event_type,
            step,
            collision_index=collision_index,
        )
        owner = await session.get(SubscriptionQueue, candidate)
        if owner is not None and (owner.business_id, owner.recipient_service) != (
            business_id,
            recipient_service,
        ):
            continue
        bound_queue = await session.get(QueueRecord, candidate)
        if bound_queue is not None:
            if bound_queue.business_id is not None and bound_queue.business_id != business_id:
                continue
            if (
                bound_queue.business_id == business_id
                and bound_queue.default_event_type == event_type
            ):
                continue
        return candidate
    raise ValueError("Unable to allocate a non-conflicting queue name")


class SubscriptionRule(BaseModel):
    recipient_service: str = Field(..., min_length=1, max_length=64)
    step: str = Field(..., min_length=1, max_length=64)
    delivery_mode: Literal["queue", "kafka", "webhook"] = "queue"
    queue: str | None = Field(default=None, min_length=1, max_length=64)
    kafka_group_id: str | None = Field(default=None, min_length=1, max_length=128)
    webhook_url: str | None = Field(default=None, min_length=1, max_length=1024)
    webhook_secret_encrypted: str | None = None
    webhook_headers: dict[str, Any] | None = None
    webhook_timeout_seconds: int | None = Field(default=None, ge=1, le=60)
    webhook_max_retries: int | None = Field(default=None, ge=0, le=20)
    enabled: bool = True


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
) -> tuple[SubscriptionRule, ...]:
    async def _load() -> tuple[SubscriptionRule, ...]:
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
            SubscriptionRule(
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
    queue_description: str | None = None,
    queue_default_max_retries: int | None = None,
    queue_default_lease_seconds: int | None = None,
    on_queue_created: Callable[[QueueRecord], None] | None = None,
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
        if (
            queue_description is not None
            or queue_default_max_retries is not None
            or queue_default_lease_seconds is not None
        ):
            raise ValueError(
                "queue configuration fields are only allowed when delivery_mode is 'queue'"
            )
        kafka_group_id = kafka_group_id or f"cs.{business_id}.{recipient_service}.{step}"
    else:
        if queue is not None:
            raise ValueError("queue must not be provided when delivery_mode is 'webhook'")
        if kafka_group_id is not None:
            raise ValueError("kafka_group_id must not be provided when delivery_mode is 'webhook'")
        if (
            queue_description is not None
            or queue_default_max_retries is not None
            or queue_default_lease_seconds is not None
        ):
            raise ValueError(
                "queue configuration fields are only allowed when delivery_mode is 'queue'"
            )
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
        bound_queue = await session.get(QueueRecord, queue, with_for_update=True)
        if (
            bound_queue is not None
            and bound_queue.business_id == business_id
            and bound_queue.default_event_type == event_type
        ):
            raise ValueError(
                f"Direct self-loop: queue '{queue}' already emits '{event_type}' as its default event"
            )
        if (
            bound_queue is not None
            and bound_queue.business_id is not None
            and bound_queue.business_id != business_id
        ):
            raise ValueError(
                f"Queue '{queue}' belongs to another business '{bound_queue.business_id}'"
            )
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
        if bound_queue is None:
            resolved_description = (
                (queue_description or "").strip()
                or f"订阅 {event_type} ({recipient_service}/{step})"
            )[:256]
            created_queue = QueueRecord(
                queue=queue,
                business_id=business_id,
                default_event_type=None,
                description=resolved_description,
                default_max_retries=queue_default_max_retries,
                default_lease_seconds=queue_default_lease_seconds,
                paused=False,
            )
            session.add(created_queue)
            await session.flush()
            if on_queue_created is not None:
                on_queue_created(created_queue)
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
    *,
    cache: "MetadataCache | None" = None,
) -> list[SubscriptionRule]:
    return list(
        await get_enabled_subscriptions(
            business_id, event_type, cache=cache, session=session
        )
    )


@dataclass(frozen=True)
class SubscriptionDeleteResult:
    deleted: bool
    queue_unbound: bool
    queue_deleted: bool
    queue: str | None


class SubscriptionDeleteConflictError(ValueError):
    def __init__(self, queue: str, blockers: list[str]) -> None:
        self.queue = queue
        self.blockers = blockers
        super().__init__(
            f"Queue '{queue}' cannot be deleted while referenced or non-empty: {', '.join(blockers)}"
        )


async def delete_subscription(
    session: AsyncSession,
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    *,
    cleanup_queue: bool = False,
    queue_stats_blockers: list[str] | None = None,
) -> SubscriptionDeleteResult:
    await lock_subscription_scope(session, business_id, event_type)
    sub = await session.get(
        EventSubscription,
        (business_id, event_type, recipient_service, step),
        with_for_update=True,
    )
    if sub is None:
        raise ValueError("Subscription does not exist")

    target_queue = sub.queue
    delivery_mode = sub.delivery_mode
    await session.delete(sub)
    await session.flush()

    queue_unbound = False
    queue_deleted = False

    if delivery_mode == "queue" and target_queue is not None:
        has_other_ref = (
            await session.scalar(
                select(EventSubscription.step)
                .where(EventSubscription.queue == target_queue)
                .limit(1)
            )
            is not None
        )
        if not has_other_ref:
            sq = await session.get(SubscriptionQueue, target_queue, with_for_update=True)
            if sq is not None:
                await session.delete(sq)
            await set_grant(
                session,
                recipient_service,
                Grant("pull", business_id, target_queue),
                revoke=True,
            )
            queue_unbound = True

            if cleanup_queue:
                q_row = await session.get(QueueRecord, target_queue, with_for_update=True)
                blockers = list(queue_stats_blockers or [])
                if (
                    await session.scalar(
                        select(CronJob.id).where(CronJob.queue == target_queue).limit(1)
                    )
                    is not None
                ):
                    blockers.append("cron_jobs")
                if blockers:
                    raise SubscriptionDeleteConflictError(target_queue, blockers)
                if q_row is not None:
                    await session.delete(q_row)
                    queue_deleted = True

    return SubscriptionDeleteResult(
        deleted=True,
        queue_unbound=queue_unbound,
        queue_deleted=queue_deleted,
        queue=target_queue,
    )
