import logging
from collections.abc import Awaitable, Callable
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute
from starlette.types import Message

from app.api.deps import (
    AuthenticatedRoute,
    bearer,
    client_ip,
    get_artifact_storage,
    get_dispatcher,
    get_identity,
)
from app.core.access import Identity
from app.core.logging import log_event
from app.schemas.artifacts import (
    ArtifactAccessRequest,
    ArtifactDownloadUrlResponse,
    ArtifactPreviewResponse,
)
from app.schemas.tasks import (
    DlqBatchDeleteRequest,
    DlqBatchDeleteResponse,
    DlqBatchRetryRequest,
    DlqRetryAllResponse,
    QueueStatsResponse,
    QueueType,
    TaskAckRequest,
    TaskAckResponse,
    TaskBatchSubmitRequest,
    TaskDeleteResponse,
    TaskDetailResponse,
    TaskHeartbeatRequest,
    TaskHeartbeatResponse,
    TaskListResponse,
    TaskNackRequest,
    TaskNackResponse,
    TaskPullRequest,
    TaskPullResponse,
    TaskRetryRequest,
    TaskSubmitRequest,
    TaskSubmitResponse,
)
from app.services.artifact_storage import (
    ArtifactStorageService,
    extract_task_artifacts,
    find_owned_artifact,
)
from app.services.dispatcher import TaskDispatcher

router = APIRouter(prefix="/api/v1", tags=["tasks"], route_class=AuthenticatedRoute)


class ReceiptRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Awaitable[Response]]:
        handler = super().get_route_handler()

        async def limited_handler(request: Request) -> Response:
            request.state.identity = await get_identity(request, await bearer(request))
            limit = request.app.state.settings.max_receipt_bytes
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > limit:
                    log_event(
                        logging.getLogger(__name__),
                        logging.WARNING,
                        "receipt_too_large",
                        service_name=request.state.identity.service_name,
                        path=request.url.path,
                        max_receipt_bytes=limit,
                    )
                    raise HTTPException(
                        status_code=413,
                        detail=f"Receipt exceeds {limit} bytes. Store large data externally and pass artifact references.",
                    )
                body.extend(chunk)

            buffered: bytes | None = bytes(body)

            async def receive() -> Message:
                nonlocal buffered
                if buffered is None:
                    return await request.receive()
                chunk, buffered = buffered, None
                return {"type": "http.request", "body": chunk}

            return await handler(Request(request.scope, receive))

        return limited_handler


receipt_router = APIRouter(route_class=ReceiptRoute)


@router.post("/tasks", response_model=TaskSubmitResponse)
async def submit_task(
    req: TaskSubmitRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskSubmitResponse:
    return await dispatcher.submit_task(req, identity=identity)


@router.post("/tasks/batch", response_model=list[TaskSubmitResponse])
async def submit_tasks_batch(
    req: TaskBatchSubmitRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[TaskSubmitResponse]:
    return await dispatcher.submit_batch(req.tasks, identity=identity)


@router.post("/tasks/pull", response_model=TaskPullResponse)
async def pull_tasks(
    req: TaskPullRequest,
    request: Request,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskPullResponse:
    tasks = await dispatcher.pull_tasks(req, identity=identity, ip=client_ip(request))
    return TaskPullResponse(tasks=tasks)


@router.post("/tasks/{task_id}/heartbeat", response_model=TaskHeartbeatResponse)
async def heartbeat_task(
    task_id: str,
    req: TaskHeartbeatRequest,
    request: Request,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskHeartbeatResponse:
    return await dispatcher.heartbeat(task_id, req, identity=identity, ip=client_ip(request))


@receipt_router.post("/tasks/{task_id}/ack", response_model=TaskAckResponse)
async def ack_task(
    task_id: str,
    req: TaskAckRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskAckResponse:
    return await dispatcher.ack_task(task_id, req, identity=identity)


@receipt_router.post("/tasks/{task_id}/nack", response_model=TaskNackResponse)
async def nack_task(
    task_id: str,
    req: TaskNackRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskNackResponse:
    return await dispatcher.nack_task(task_id, req, identity=identity)


@router.get("/tasks/{task_id}", response_model=TaskDetailResponse)
async def get_task(
    task_id: str,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskDetailResponse:
    return await dispatcher.get_task(task_id, identity)


@router.post(
    "/tasks/{task_id}/artifacts/download-url",
    response_model=ArtifactDownloadUrlResponse,
)
async def create_task_artifact_download_url(
    task_id: str,
    req: ArtifactAccessRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    artifact_storage: ArtifactStorageService = Depends(get_artifact_storage),
) -> ArtifactDownloadUrlResponse:
    task = await dispatcher.get_task(task_id, identity)
    artifact = find_owned_artifact(extract_task_artifacts(task), req.storage, req.uri)
    return artifact_storage.presign_download_url(artifact)


@router.post(
    "/tasks/{task_id}/artifacts/preview",
    response_model=ArtifactPreviewResponse,
)
async def preview_task_artifact(
    task_id: str,
    req: ArtifactAccessRequest,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    artifact_storage: ArtifactStorageService = Depends(get_artifact_storage),
) -> ArtifactPreviewResponse:
    task = await dispatcher.get_task(task_id, identity)
    artifact = find_owned_artifact(extract_task_artifacts(task), req.storage, req.uri)
    return await artifact_storage.fetch_preview(artifact)


@router.get("/tasks", response_model=TaskListResponse)
async def list_tasks(
    queue: str | None = Query(default=None),
    status: str | None = Query(default=None),
    worker_id: str | None = Query(default=None),
    business_id: str | None = Query(default=None),
    trace_id: str | None = Query(default=None),
    trigger_event_id: str | None = Query(default=None),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=100),
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskListResponse:
    return await dispatcher.list_tasks(
        identity=identity,
        queue=queue,
        status_filter=status,
        worker_id=worker_id,
        business_id=business_id,
        trace_id=trace_id,
        trigger_event_id=trigger_event_id,
        start_time=start_time,
        end_time=end_time,
        cursor=cursor,
        limit=limit,
    )


@router.get("/queues", response_model=list[QueueStatsResponse])
async def list_queues(
    queue_type: QueueType | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[QueueStatsResponse]:
    return await dispatcher.list_queues_stats(identity, queue_type=queue_type)


@router.get("/queues/{queue}/stats", response_model=QueueStatsResponse)
async def get_queue_stats(
    queue: str,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> QueueStatsResponse:
    return await dispatcher.get_queue_stats(queue, identity)


@router.post("/tasks/{task_id}/retry", response_model=TaskSubmitResponse)
async def retry_task(
    task_id: str,
    req: TaskRetryRequest | None = None,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskSubmitResponse:
    return await dispatcher.retry_task(task_id, req or TaskRetryRequest(), identity)


@router.get("/dlq/{queue}", response_model=list[TaskDetailResponse])
async def list_dlq(
    queue: str,
    limit: int = Query(default=100, ge=1, le=500),
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[TaskDetailResponse]:
    return await dispatcher.list_dlq(queue, limit, identity)


@router.post("/dlq/{queue}/retry", response_model=list[TaskSubmitResponse])
async def retry_dlq_batch(
    queue: str,
    req: DlqBatchRetryRequest | None = None,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[TaskSubmitResponse]:
    return await dispatcher.retry_dlq_batch(queue, req or DlqBatchRetryRequest(), identity)


@router.post("/dlq/{queue}/retry-all", response_model=DlqRetryAllResponse)
async def retry_dlq_all(
    queue: str,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> DlqRetryAllResponse:
    return await dispatcher.retry_dlq_all(queue, identity)


@router.delete("/tasks/{task_id}", response_model=TaskDeleteResponse)
async def delete_task(
    task_id: str,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> TaskDeleteResponse:
    return await dispatcher.delete_task(task_id, identity)


@router.post("/dlq/{queue}/delete", response_model=DlqBatchDeleteResponse)
async def delete_dlq_batch(
    queue: str,
    req: DlqBatchDeleteRequest | None = None,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> DlqBatchDeleteResponse:
    return await dispatcher.delete_dlq_batch(queue, req or DlqBatchDeleteRequest(), identity)


router.include_router(receipt_router)
