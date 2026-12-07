from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_identity, get_metadata_cache, get_session_factory
from app.core.access import Identity, forbidden
from app.core.delivery_config import (
    EventTypeConfig,
    EventTypeConflictError,
    RecipientRule,
    delete_event_type,
    get_event_type,
    list_event_types,
    upsert_event_type,
)
from app.core.metadata_cache import MetadataCache
from app.models.tables import EventTypeConfigRecord

router = APIRouter(
    prefix="/api/v1/admin/event-types",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


class EventTypeUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    kafka_topic: str | None = Field(default=None, min_length=1, max_length=128)
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = Field(default=None, ge=1)
    e2e_timeout_seconds: int | None = Field(default=None, ge=1)


class EventTypeConfigResponse(BaseModel):
    business_id: str
    event_type: str
    enabled: bool
    kafka_topic: str | None = None
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = None
    e2e_timeout_seconds: int | None = None
    created_at: datetime
    updated_at: datetime


class EventTypeDeleteResponse(BaseModel):
    deleted: bool = True
    business_id: str
    event_type: str


def _row_to_response(row: EventTypeConfigRecord) -> EventTypeConfigResponse:
    return EventTypeConfigResponse(
        business_id=row.business_id,
        event_type=row.event_type,
        enabled=row.enabled,
        kafka_topic=row.kafka_topic,
        default_services=[
            RecipientRule.model_validate(item) for item in (row.default_services or [])
        ],
        shared_grants=[RecipientRule.model_validate(item) for item in (row.shared_grants or [])],
        artifact_retention_seconds=row.artifact_retention_seconds,
        e2e_timeout_seconds=row.e2e_timeout_seconds,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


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
    return [_row_to_response(row) for row in rows]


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
        return _row_to_response(row)


@router.put("/{business_id}/{event_type}", response_model=EventTypeConfigResponse)
async def put_event_type_config(
    business_id: str,
    event_type: str,
    req: EventTypeUpsertRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> EventTypeConfigResponse:
    _require_admin(identity)
    cfg = EventTypeConfig(
        business_id=business_id,
        event_type=event_type,
        enabled=req.enabled,
        kafka_topic=req.kafka_topic,
        default_services=req.default_services,
        shared_grants=req.shared_grants,
        artifact_retention_seconds=req.artifact_retention_seconds,
        e2e_timeout_seconds=req.e2e_timeout_seconds,
    )
    async with session_factory.begin() as session:
        try:
            row = await upsert_event_type(session, cfg)
        except EventTypeConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        resp = _row_to_response(row)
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
