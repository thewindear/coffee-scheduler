from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import (
    AuthenticatedRoute,
    get_app_settings,
    get_identity,
    get_kafka_client,
    get_metadata_cache,
    get_session_factory,
)
from app.core.access import Identity, forbidden
from app.core.config import Settings
from app.core.delivery_config import (
    EventTypeConfig,
    EventTypeConflictError,
    RecipientRule,
    default_kafka_topic,
    delete_event_type,
    get_event_type,
    list_event_types,
    upsert_event_type,
)
from app.core.metadata_cache import MetadataCache
from app.models.tables import EventSubscription, EventTypeConfigRecord, QueueRecord
from app.services.kafka_publisher import KafkaAdminError, KafkaClientProtocol

router = APIRouter(
    prefix="/api/v1/admin/event-types",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


class EventTypeUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    kafka_topic: str | None = Field(default=None, min_length=1, max_length=128)
    kafka_partitions: int | None = Field(default=None, ge=1, le=128)
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = Field(default=None, ge=1)
    e2e_timeout_seconds: int | None = Field(default=None, ge=1)


class EventTypeConfigResponse(BaseModel):
    business_id: str
    event_type: str
    enabled: bool
    kafka_topic: str | None = None
    kafka_partitions: int | None = None
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = None
    e2e_timeout_seconds: int | None = None
    bound_queues: list[str] = Field(default_factory=list)
    delivery_modes: list[str] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class EventTypeDeleteResponse(BaseModel):
    deleted: bool = True
    business_id: str
    event_type: str


def _row_to_response(
    row: EventTypeConfigRecord,
    *,
    bound_queues: list[str] | None = None,
    delivery_modes: list[str] | None = None,
) -> EventTypeConfigResponse:
    default_rules = [RecipientRule.model_validate(item) for item in (row.default_services or [])]
    modes: set[str] = set(delivery_modes or [])
    for rule in default_rules:
        if rule.enabled:
            modes.add(rule.delivery_mode)
    return EventTypeConfigResponse(
        business_id=row.business_id,
        event_type=row.event_type,
        enabled=row.enabled,
        kafka_topic=row.kafka_topic,
        kafka_partitions=row.kafka_partitions,
        default_services=default_rules,
        shared_grants=[RecipientRule.model_validate(item) for item in (row.shared_grants or [])],
        artifact_retention_seconds=row.artifact_retention_seconds,
        e2e_timeout_seconds=row.e2e_timeout_seconds,
        bound_queues=sorted(bound_queues or []),
        delivery_modes=sorted(modes),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


async def _load_event_type_relations(
    session: AsyncSession,
    rows: list[EventTypeConfigRecord],
) -> tuple[dict[tuple[str, str], list[str]], dict[tuple[str, str], list[str]]]:
    if not rows:
        return {}, {}
    biz_set = {r.business_id for r in rows}
    evt_set = {r.event_type for r in rows}
    queue_rows = (
        await session.scalars(
            select(QueueRecord).where(
                QueueRecord.business_id.in_(biz_set),
                QueueRecord.default_event_type.in_(evt_set),
            )
        )
    ).all()
    bound_map: dict[tuple[str, str], list[str]] = {}
    for q in queue_rows:
        if q.business_id and q.default_event_type:
            bound_map.setdefault((q.business_id, q.default_event_type), []).append(q.queue)

    sub_rows = (
        await session.scalars(
            select(EventSubscription).where(
                EventSubscription.business_id.in_(biz_set),
                EventSubscription.event_type.in_(evt_set),
                EventSubscription.enabled.is_(True),
            )
        )
    ).all()
    mode_map: dict[tuple[str, str], set[str]] = {}
    for sub in sub_rows:
        mode_map.setdefault((sub.business_id, sub.event_type), set()).add(sub.delivery_mode)

    return bound_map, {k: sorted(v) for k, v in mode_map.items()}


def _require_admin(identity: Identity) -> None:
    if not identity.administrator:
        raise forbidden()


@router.get("", response_model=list[EventTypeConfigResponse])
async def list_event_type_configs(
    business_id: str | None = None,
    event_type: str | None = None,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> list[EventTypeConfigResponse]:
    _require_admin(identity)
    async with session_factory() as session:
        rows = await list_event_types(session, business_id=business_id, event_type=event_type)
        bound_map, mode_map = await _load_event_type_relations(session, rows)
    return [
        _row_to_response(
            row,
            bound_queues=bound_map.get((row.business_id, row.event_type)),
            delivery_modes=mode_map.get((row.business_id, row.event_type)),
        )
        for row in rows
    ]


@router.get("/{business_id}/{event_type}", response_model=EventTypeConfigResponse)
async def get_event_type_config(
    business_id: str,
    event_type: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> EventTypeConfigResponse:
    _require_admin(identity)
    async with session_factory() as session:
        cfg = await get_event_type(session, business_id, event_type)
        if cfg is None:
            raise HTTPException(404, "Event type config not found")
        row = await session.get(EventTypeConfigRecord, (business_id, event_type))
        assert row is not None
        bound_map, mode_map = await _load_event_type_relations(session, [row])
        return _row_to_response(
            row,
            bound_queues=bound_map.get((business_id, event_type)),
            delivery_modes=mode_map.get((business_id, event_type)),
        )


def _involves_kafka(req: EventTypeUpsertRequest) -> bool:
    return (
        req.kafka_topic is not None
        or req.kafka_partitions is not None
        or any(r.delivery_mode == "kafka" for r in (*req.default_services, *req.shared_grants))
    )


@router.put("/{business_id}/{event_type}", response_model=EventTypeConfigResponse)
async def put_event_type_config(
    business_id: str,
    event_type: str,
    req: EventTypeUpsertRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
    kafka_client: KafkaClientProtocol | None = Depends(get_kafka_client),
    settings: Settings = Depends(get_app_settings),
) -> EventTypeConfigResponse:
    _require_admin(identity)
    cfg = EventTypeConfig(
        business_id=business_id,
        event_type=event_type,
        enabled=req.enabled,
        kafka_topic=req.kafka_topic,
        kafka_partitions=req.kafka_partitions,
        default_services=req.default_services,
        shared_grants=req.shared_grants,
        artifact_retention_seconds=req.artifact_retention_seconds,
        e2e_timeout_seconds=req.e2e_timeout_seconds,
    )
    if kafka_client is not None:
        if not settings.kafka_auto_create_topics:
            if _involves_kafka(req):
                topic = cfg.kafka_topic or default_kafka_topic(business_id, event_type)
                desired_partitions = (
                    cfg.kafka_partitions
                    if cfg.kafka_partitions is not None
                    else settings.kafka_default_partitions
                )
                try:
                    current_partitions = await kafka_client.get_topic_partition_count(topic)
                except KafkaAdminError as exc:
                    raise HTTPException(502, str(exc)) from exc
                if current_partitions is None:
                    raise HTTPException(
                        400,
                        f"Kafka topic '{topic}' does not exist and auto-creation is disabled; "
                        f"please pre-create topic '{topic}' with {desired_partitions} partition(s) on your Kafka platform",
                    )
                if req.kafka_partitions is not None and req.kafka_partitions != current_partitions:
                    raise HTTPException(
                        400,
                        f"Kafka topic '{topic}' has {current_partitions} partition(s) on broker, "
                        f"which does not match requested {req.kafka_partitions} (auto-creation is disabled); "
                        "please update partitions on your Kafka platform or adjust this value",
                    )
        elif req.kafka_partitions is not None:
            topic = cfg.kafka_topic or default_kafka_topic(business_id, event_type)
            try:
                current_partitions = await kafka_client.get_topic_partition_count(topic)
            except KafkaAdminError as exc:
                raise HTTPException(502, str(exc)) from exc
            if current_partitions is not None:
                if req.kafka_partitions < current_partitions:
                    raise HTTPException(
                        400,
                        f"Kafka does not support reducing topic partitions (current={current_partitions}, requested={req.kafka_partitions})",
                    )
                if req.kafka_partitions > current_partitions:
                    try:
                        await kafka_client.increase_partitions(topic, req.kafka_partitions)
                    except KafkaAdminError as exc:
                        raise HTTPException(502, str(exc)) from exc
    async with session_factory.begin() as session:
        try:
            row = await upsert_event_type(session, cfg)
        except EventTypeConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        bound_map, mode_map = await _load_event_type_relations(session, [row])
        resp = _row_to_response(
            row,
            bound_queues=bound_map.get((business_id, event_type)),
            delivery_modes=mode_map.get((business_id, event_type)),
        )
    if cache is not None:
        await cache.publish_invalidation(
            scope="event_type", business_id=business_id, event_type=event_type
        )
    return resp


@router.delete("/{business_id}/{event_type}", response_model=EventTypeDeleteResponse)
async def delete_event_type_config(
    business_id: str,
    event_type: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> EventTypeDeleteResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        try:
            await delete_event_type(session, business_id, event_type)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except EventTypeConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
    if cache is not None:
        await cache.publish_invalidation(
            scope="event_type", business_id=business_id, event_type=event_type
        )
    return EventTypeDeleteResponse(business_id=business_id, event_type=event_type)
