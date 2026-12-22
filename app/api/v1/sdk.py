import hashlib
import json

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import (
    AuthenticatedRoute,
    get_app_settings,
    get_dispatcher,
    get_identity,
    get_metadata_cache,
    get_session_factory,
)
from app.core.access import Identity
from app.core.config import Settings
from app.core.crypto import decrypt_secret
from app.core.delivery_config import default_kafka_topic, get_event_type
from app.core.metadata_cache import MetadataCache
from app.core.subscriptions import (
    allocate_subscription_queue_name,
    lock_subscription_scope,
    open_subscription,
)
from app.models.tables import (
    EventSubscription,
    EventTypeConfigRecord,
    QueueRecord,
    ServiceKafkaConfig,
    SubscriptionScope,
)
from app.services.dispatcher import TaskDispatcher

router = APIRouter(
    prefix="/api/v1/sdk",
    tags=["sdk"],
    route_class=AuthenticatedRoute,
)


class SdkKafkaConnectionConfig(BaseModel):
    bootstrap_servers: str
    security_protocol: str
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    ssl_ca_pem: str | None = None


class SdkKafkaSubscriptionItem(BaseModel):
    business_id: str
    event_type: str
    topic: str
    group_id: str
    step: str


class SdkKafkaConfigResponse(BaseModel):
    service_name: str
    config_version: str
    kafka_configured: bool
    connection: SdkKafkaConnectionConfig | None = None
    subscriptions: list[SdkKafkaSubscriptionItem] = Field(default_factory=list)


class SdkQueueSubscriptionItem(BaseModel):
    business_id: str
    event_type: str
    step: str
    queue: str
    enabled: bool


class SdkQueueSubscriptionsResponse(BaseModel):
    service_name: str
    business_id: str | None = None
    config_version: str
    subscriptions: list[SdkQueueSubscriptionItem] = Field(default_factory=list)


class SdkEnsureQueueSubscriptionRequest(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=128)
    business_id: str | None = Field(default=None, min_length=1, max_length=64)
    step: str | None = Field(default=None, min_length=1, max_length=64)


class SdkEnsureQueueSubscriptionResponse(BaseModel):
    business_id: str
    event_type: str
    recipient_service: str
    step: str
    queue: str
    enabled: bool
    created: bool


@router.get("/queue-subscriptions", response_model=SdkQueueSubscriptionsResponse)
async def get_sdk_queue_subscriptions(
    version: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> SdkQueueSubscriptionsResponse | Response:
    async with session_factory() as session:
        sub_rows = (
            await session.scalars(
                select(EventSubscription)
                .where(
                    EventSubscription.recipient_service == identity.service_name,
                    EventSubscription.delivery_mode == "queue",
                    EventSubscription.queue.is_not(None),
                )
                .order_by(
                    EventSubscription.business_id,
                    EventSubscription.event_type,
                    EventSubscription.step,
                )
            )
        ).all()

    subscriptions = [
        SdkQueueSubscriptionItem(
            business_id=row.business_id,
            event_type=row.event_type,
            step=row.step,
            queue=row.queue,
            enabled=bool(row.enabled),
        )
        for row in sub_rows
        if row.queue is not None
    ]

    version_payload = {
        "service_name": identity.service_name,
        "business_id": identity.business_id,
        "subscriptions": [item.model_dump() for item in subscriptions],
    }
    config_version = hashlib.sha256(
        json.dumps(version_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]

    if version is not None and version == config_version:
        return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers={"ETag": config_version})

    return SdkQueueSubscriptionsResponse(
        service_name=identity.service_name,
        business_id=identity.business_id,
        config_version=config_version,
        subscriptions=subscriptions,
    )


@router.post("/queue-subscriptions/ensure", response_model=SdkEnsureQueueSubscriptionResponse)
async def ensure_sdk_queue_subscription(
    req: SdkEnsureQueueSubscriptionRequest,
    response: Response,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> SdkEnsureQueueSubscriptionResponse:
    event_type = req.event_type.strip()
    if not event_type:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="event_type must be a non-empty string",
        )
    req_step = req.step.strip() if req.step is not None else None
    if req.step is not None and not req_step:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="step must be a non-empty string when provided",
        )
    if req_step is not None and "/" in req_step:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="step must not contain '/'",
        )

    resolved_business_id = (
        req.business_id.strip() if req.business_id is not None else None
    ) or identity.business_id
    if not resolved_business_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="business_id is required when service identity has no default business_id",
        )
    if not identity.administrator and identity.business_id != resolved_business_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"Service '{identity.service_name}' cannot manage subscriptions "
                f"for business '{resolved_business_id}'"
            ),
        )

    created_queue: QueueRecord | None = None
    created = False

    def _capture_created_queue(record: QueueRecord) -> None:
        nonlocal created_queue
        created_queue = record

    async with session_factory.begin() as session:
        cfg = await get_event_type(session, resolved_business_id, event_type)
        if cfg is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=(
                    f"Event type '{event_type}' does not exist in business "
                    f"'{resolved_business_id}'"
                ),
            )
        if not cfg.enabled:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"Event type '{event_type}' is disabled in business "
                    f"'{resolved_business_id}'"
                ),
            )

        await lock_subscription_scope(session, resolved_business_id, event_type)
        await session.get(
            SubscriptionScope, (resolved_business_id, event_type), with_for_update=True
        )

        existing_rows = (
            await session.scalars(
                select(EventSubscription)
                .where(
                    EventSubscription.business_id == resolved_business_id,
                    EventSubscription.event_type == event_type,
                    EventSubscription.recipient_service == identity.service_name,
                )
                .order_by(EventSubscription.step)
            )
        ).all()

        if req_step is not None:
            matched = next((row for row in existing_rows if row.step == req_step), None)
            if matched is not None:
                if matched.delivery_mode == "queue" and matched.queue is not None:
                    return SdkEnsureQueueSubscriptionResponse(
                        business_id=matched.business_id,
                        event_type=matched.event_type,
                        recipient_service=matched.recipient_service,
                        step=matched.step,
                        queue=matched.queue,
                        enabled=bool(matched.enabled),
                        created=False,
                    )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Subscription ({resolved_business_id}, {event_type}, "
                        f"{identity.service_name}, step={req_step!r}) is already configured "
                        f"with delivery_mode={matched.delivery_mode!r}; use the corresponding "
                        "consumer mode instead of queue auto-subscribe."
                    ),
                )
        else:
            queue_rows = [
                row
                for row in existing_rows
                if row.delivery_mode == "queue" and row.queue is not None
            ]
            non_queue_rows = [
                row for row in existing_rows if row.delivery_mode in ("kafka", "webhook")
            ]
            if len(queue_rows) == 1:
                row = queue_rows[0]
                assert row.queue is not None
                return SdkEnsureQueueSubscriptionResponse(
                    business_id=row.business_id,
                    event_type=row.event_type,
                    recipient_service=row.recipient_service,
                    step=row.step,
                    queue=row.queue,
                    enabled=bool(row.enabled),
                    created=False,
                )
            if len(queue_rows) > 1:
                candidates = ", ".join(repr(row.step) for row in queue_rows)
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Multiple queue subscriptions exist for ({resolved_business_id}, "
                        f"{event_type}, {identity.service_name}): steps [{candidates}]. "
                        "Specify 'step' to disambiguate."
                    ),
                )
            if non_queue_rows:
                modes = ", ".join(sorted({repr(row.delivery_mode) for row in non_queue_rows}))
                steps = ", ".join(
                    f"{row.step}({row.delivery_mode})" for row in non_queue_rows
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Subscription for ({resolved_business_id}, {event_type}, "
                        f"{identity.service_name}) is already configured with delivery_mode "
                        f"{modes} [{steps}]; use the corresponding consumer mode instead of "
                        "queue auto-subscribe."
                    ),
                )

        resolved_step = req_step or "default"
        try:
            target_queue = await allocate_subscription_queue_name(
                session,
                resolved_business_id,
                identity.service_name,
                event_type,
                resolved_step,
            )
            row = await open_subscription(
                session,
                resolved_business_id,
                event_type,
                identity.service_name,
                resolved_step,
                target_queue,
                delivery_mode="queue",
                on_queue_created=_capture_created_queue,
            )
        except ValueError as exc:
            msg = str(exc)
            if (
                "different queue" in msg
                or "different delivery_mode" in msg
                or "assigned to another" in msg
                or "belongs to another business" in msg
                or "Direct self-loop" in msg
                or "non-conflicting queue name" in msg
            ):
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=msg) from exc
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=msg) from exc

        assert row.queue is not None
        resp = SdkEnsureQueueSubscriptionResponse(
            business_id=row.business_id,
            event_type=row.event_type,
            recipient_service=row.recipient_service,
            step=row.step,
            queue=row.queue,
            enabled=bool(row.enabled),
            created=True,
        )
        created = True

    if created:
        response.status_code = status.HTTP_201_CREATED
        if created_queue is not None:
            await dispatcher.sync_queue_config(created_queue)
        if cache is not None:
            await cache.publish_invalidation(
                scope="subscription", business_id=resp.business_id, event_type=resp.event_type
            )
            await cache.publish_invalidation(scope="subscription_queue", queue=resp.queue)
            if created_queue is not None:
                await cache.publish_invalidation(scope="queue_binding", queue=resp.queue)
            await cache.publish_invalidation(scope="service", service_name=identity.service_name)
    return resp


@router.get("/kafka-config", response_model=SdkKafkaConfigResponse)
async def get_sdk_kafka_config(
    version: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    settings: Settings = Depends(get_app_settings),
) -> SdkKafkaConfigResponse | Response:
    async with session_factory() as session:
        kafka_cfg = await session.get(ServiceKafkaConfig, identity.service_name)
        sub_rows = (
            await session.scalars(
                select(EventSubscription)
                .where(
                    EventSubscription.recipient_service == identity.service_name,
                    EventSubscription.delivery_mode == "kafka",
                    EventSubscription.enabled.is_(True),
                )
                .order_by(
                    EventSubscription.business_id,
                    EventSubscription.event_type,
                    EventSubscription.step,
                )
            )
        ).all()

        event_pairs = {(row.business_id, row.event_type) for row in sub_rows}
        topic_map: dict[tuple[str, str], str | None] = {}
        if event_pairs:
            et_rows = (
                await session.scalars(
                    select(EventTypeConfigRecord).where(
                        EventTypeConfigRecord.business_id.in_({p[0] for p in event_pairs}),
                        EventTypeConfigRecord.event_type.in_({p[1] for p in event_pairs}),
                    )
                )
            ).all()
            for et in et_rows:
                topic_map[(et.business_id, et.event_type)] = et.kafka_topic

    subscriptions = [
        SdkKafkaSubscriptionItem(
            business_id=row.business_id,
            event_type=row.event_type,
            topic=topic_map.get((row.business_id, row.event_type))
            or default_kafka_topic(row.business_id, row.event_type),
            group_id=row.kafka_group_id
            or f"cs.{row.business_id}.{row.recipient_service}.{row.step}",
            step=row.step,
        )
        for row in sub_rows
    ]

    version_payload = {
        "service_cfg_version": kafka_cfg.config_version if kafka_cfg is not None else 0,
        "subscriptions": [item.model_dump() for item in subscriptions],
    }
    config_version = hashlib.sha256(
        json.dumps(version_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]

    if version is not None and version == config_version:
        return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers={"ETag": config_version})

    connection: SdkKafkaConnectionConfig | None = None
    if kafka_cfg is not None:
        decrypted_password: str | None = None
        if kafka_cfg.sasl_password_encrypted:
            try:
                decrypted_password = decrypt_secret(
                    kafka_cfg.sasl_password_encrypted, settings.kafka_config_encryption_key
                )
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail=str(exc),
                ) from exc
        connection = SdkKafkaConnectionConfig(
            bootstrap_servers=kafka_cfg.bootstrap_servers,
            security_protocol=kafka_cfg.security_protocol,
            sasl_mechanism=kafka_cfg.sasl_mechanism,
            sasl_username=kafka_cfg.sasl_username,
            sasl_password=decrypted_password,
            ssl_ca_pem=kafka_cfg.ssl_ca_pem,
        )

    return SdkKafkaConfigResponse(
        service_name=identity.service_name,
        config_version=config_version,
        kafka_configured=kafka_cfg is not None,
        connection=connection,
        subscriptions=subscriptions,
    )
