from datetime import datetime

from fastapi import APIRouter, Depends, Query, Request

from app.api.deps import AuthenticatedRoute, get_identity
from app.core.access import Identity
from app.schemas.delivery import DeliveryBacklogResponse, DeliveryStatsResponse
from app.services.delivery_dispatcher import DeliveryDispatcher

router = APIRouter(prefix="/api/v1", tags=["deliveries"], route_class=AuthenticatedRoute)


def get_delivery_dispatcher(request: Request) -> DeliveryDispatcher:
    return request.app.state.delivery_dispatcher


@router.get("/deliveries/stats", response_model=DeliveryStatsResponse)
async def get_delivery_stats(
    business_id: str | None = Query(default=None),
    recipient_service: str | None = Query(default=None),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    queue: str | None = Query(default=None),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> DeliveryStatsResponse:
    return await delivery_dispatcher.get_stats(
        business_id, recipient_service, start_time, end_time, identity, queue
    )


@router.get("/deliveries/backlog", response_model=DeliveryBacklogResponse)
async def get_delivery_backlog(
    business_id: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    queue: str | None = Query(default=None),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> DeliveryBacklogResponse:
    return await delivery_dispatcher.get_backlog(business_id, identity, queue)
