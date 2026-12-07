import hashlib
import json

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_app_settings, get_identity, get_session_factory
from app.core.access import Identity
from app.core.config import Settings
from app.core.crypto import decrypt_secret
from app.core.delivery_config import default_kafka_topic
from app.models.tables import EventSubscription, EventTypeConfigRecord, ServiceKafkaConfig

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
