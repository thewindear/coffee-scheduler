from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_identity, get_metadata_cache, get_session_factory
from app.core.access import Identity, forbidden
from app.core.metadata_cache import MetadataCache
from app.core.subscriptions import open_subscription, set_subscription_enabled
from app.models.tables import EventSubscription

router = APIRouter(
    prefix="/api/v1/admin/subscriptions",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


class SubscriptionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_id: str = Field(..., min_length=1, max_length=64)
    event_type: str = Field(..., min_length=1, max_length=64)
    recipient_service: str = Field(..., min_length=1, max_length=64)
    step: str = Field(..., min_length=1, max_length=64)
    queue: str = Field(..., min_length=1, max_length=64)
    delivery_mode: Literal["http", "kafka"] = "http"
    kafka_topic: str | None = Field(default=None, max_length=128)


class SubscriptionUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class SubscriptionResponse(BaseModel):
    business_id: str
    event_type: str
    recipient_service: str
    step: str
    queue: str
    delivery_mode: str = "http"
    kafka_topic: str | None = None
    enabled: bool


def _require_admin(identity: Identity) -> None:
    if not identity.administrator:
        raise forbidden()


def _row_to_response(row: EventSubscription) -> SubscriptionResponse:
    return SubscriptionResponse(
        business_id=row.business_id,
        event_type=row.event_type,
        recipient_service=row.recipient_service,
        step=row.step,
        queue=row.queue,
        delivery_mode=row.delivery_mode,
        kafka_topic=row.kafka_topic,
        enabled=row.enabled,
    )


@router.get("", response_model=list[SubscriptionResponse])
async def list_subscriptions(
    business_id: str | None = Query(default=None),
    event_type: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> list[SubscriptionResponse]:
    _require_admin(identity)
    conditions = []
    if business_id is not None:
        conditions.append(EventSubscription.business_id == business_id)
    if event_type is not None:
        conditions.append(EventSubscription.event_type == event_type)
    stmt = (
        select(EventSubscription)
        .where(*conditions)
        .order_by(
            EventSubscription.business_id,
            EventSubscription.event_type,
            EventSubscription.recipient_service,
            EventSubscription.step,
        )
    )
    async with session_factory() as session:
        rows = (await session.scalars(stmt)).all()
    return [_row_to_response(row) for row in rows]


@router.post("", response_model=SubscriptionResponse, status_code=status.HTTP_201_CREATED)
async def create_subscription(
    req: SubscriptionCreateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> SubscriptionResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        try:
            row = await open_subscription(
                session,
                req.business_id,
                req.event_type,
                req.recipient_service,
                req.step,
                req.queue,
                delivery_mode=req.delivery_mode,
                kafka_topic=req.kafka_topic,
            )
        except ValueError as exc:
            msg = str(exc)
            if "different queue" in msg or "assigned to another" in msg:
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=msg) from exc
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=msg) from exc
        resp = _row_to_response(row)
    if cache is not None:
        await cache.publish_invalidation(
            scope="subscription", business_id=req.business_id, event_type=req.event_type
        )
        await cache.publish_invalidation(scope="subscription_queue", queue=req.queue)
        await cache.publish_invalidation(scope="service", service_name=req.recipient_service)
    return resp


@router.patch(
    "/{business_id}/{event_type}/{recipient_service}/{step}",
    response_model=SubscriptionResponse,
)
async def update_subscription(
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    req: SubscriptionUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> SubscriptionResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        try:
            row = await set_subscription_enabled(
                session,
                business_id,
                event_type,
                recipient_service,
                step,
                enabled=req.enabled,
            )
        except ValueError as exc:
            msg = str(exc)
            if "does not exist" in msg:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=msg) from exc
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=msg) from exc
        resp = _row_to_response(row)
    if cache is not None:
        await cache.publish_invalidation(
            scope="subscription", business_id=business_id, event_type=event_type
        )
    return resp
