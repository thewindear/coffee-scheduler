from fastapi import APIRouter, Depends, Query, Request

from app.api.deps import AuthenticatedRoute, get_artifact_storage, get_dispatcher, get_identity
from app.core.access import Identity
from app.schemas.artifacts import (
    ArtifactAccessRequest,
    ArtifactDownloadUrlResponse,
    ArtifactPreviewResponse,
)
from app.schemas.delivery import (
    KafkaReceiptBatchRequest,
    KafkaReceiptBatchResponse,
    RerunStepRequest,
    RerunStepResponse,
)
from app.schemas.events import (
    EventArtifactsResponse,
    EventBatchEmitRequest,
    EventDeliveriesResponse,
    EventDetailResponse,
    EventEmitRequest,
    EventEmitResponse,
    EventListResponse,
    TraceResponse,
)
from app.services.artifact_storage import ArtifactStorageService, find_owned_artifact
from app.services.delivery_dispatcher import DeliveryDispatcher
from app.services.dispatcher import TaskDispatcher

router = APIRouter(prefix="/api/v1", tags=["events"], route_class=AuthenticatedRoute)


def get_delivery_dispatcher(request: Request) -> DeliveryDispatcher:
    return request.app.state.delivery_dispatcher


@router.post("/events", response_model=EventEmitResponse)
async def emit_event(
    req: EventEmitRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> EventEmitResponse:
    return await dispatcher.emit_event(req, identity=identity)


@router.post("/events/batch", response_model=list[EventEmitResponse])
async def emit_events_batch(
    req: EventBatchEmitRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[EventEmitResponse]:
    return await dispatcher.emit_events_batch(req.events, identity=identity)


@router.get("/events", response_model=EventListResponse)
async def list_events(
    business_id: str | None = Query(default=None),
    event_type: str | None = Query(default=None),
    trace_id: str | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=100),
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> EventListResponse:
    return await delivery_dispatcher.list_events(
        identity=identity,
        business_id=business_id,
        event_type=event_type,
        trace_id=trace_id,
        cursor=cursor,
        limit=limit,
    )


@router.get("/events/{event_id}", response_model=EventDetailResponse)
async def get_event(
    event_id: str,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> EventDetailResponse:
    return await delivery_dispatcher.get_event(event_id, identity)


@router.get("/events/{event_id}/deliveries", response_model=EventDeliveriesResponse)
async def get_event_deliveries(
    event_id: str,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> EventDeliveriesResponse:
    return await delivery_dispatcher.get_event_deliveries(event_id, identity)


@router.get("/events/{event_id}/artifacts", response_model=EventArtifactsResponse)
async def get_event_artifacts(
    event_id: str,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> EventArtifactsResponse:
    return await delivery_dispatcher.get_event_artifacts(event_id, identity)


@router.post(
    "/events/{event_id}/artifacts/download-url",
    response_model=ArtifactDownloadUrlResponse,
)
async def create_event_artifact_download_url(
    event_id: str,
    req: ArtifactAccessRequest,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
    artifact_storage: ArtifactStorageService = Depends(get_artifact_storage),
) -> ArtifactDownloadUrlResponse:
    event_artifacts = await delivery_dispatcher.get_event_artifacts(event_id, identity)
    artifact = find_owned_artifact(event_artifacts.artifacts, req.storage, req.uri)
    return artifact_storage.presign_download_url(artifact)


@router.post(
    "/events/{event_id}/artifacts/preview",
    response_model=ArtifactPreviewResponse,
)
async def preview_event_artifact(
    event_id: str,
    req: ArtifactAccessRequest,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
    artifact_storage: ArtifactStorageService = Depends(get_artifact_storage),
) -> ArtifactPreviewResponse:
    event_artifacts = await delivery_dispatcher.get_event_artifacts(event_id, identity)
    artifact = find_owned_artifact(event_artifacts.artifacts, req.storage, req.uri)
    return await artifact_storage.fetch_preview(artifact)


@router.post(
    "/events/{event_id}/deliveries/{recipient_service}/{step}/rerun",
    response_model=RerunStepResponse,
)
async def rerun_event_delivery_step(
    event_id: str,
    recipient_service: str,
    step: str,
    req: RerunStepRequest,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> RerunStepResponse:
    return await delivery_dispatcher.rerun_step(event_id, recipient_service, step, req, identity)


@router.post("/events/kafka-receipts/batch", response_model=KafkaReceiptBatchResponse)
async def report_kafka_receipts_batch(
    req: KafkaReceiptBatchRequest,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> KafkaReceiptBatchResponse:
    return await delivery_dispatcher.report_kafka_receipts_batch(req, identity)


@router.get("/traces/{trace_id}", response_model=TraceResponse)
async def get_trace(
    trace_id: str,
    identity: Identity = Depends(get_identity),
    delivery_dispatcher: DeliveryDispatcher = Depends(get_delivery_dispatcher),
) -> TraceResponse:
    return await delivery_dispatcher.get_trace(trace_id, identity)
