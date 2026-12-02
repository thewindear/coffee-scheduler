from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_dispatcher, get_identity, get_session_factory
from app.core.access import Identity, forbidden
from app.models.tables import (
    CronJob,
    QueueRecord,
    ResultSubscription,
    SubscriptionQueue,
    TaskTypeConfigRecord,
)
from app.schemas.tasks import QueueStatsResponse
from app.services.dispatcher import TaskDispatcher

router = APIRouter(
    prefix="/api/v1/admin/queues",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


def _validate_queue_name(value: str) -> str:
    if (
        not value
        or value != value.strip()
        or len(value) > 64
        or "/" in value
        or value in {".", ".."}
    ):
        raise ValueError(
            "queue must be 1-64 chars without surrounding whitespace, '/', '.', or '..'"
        )
    return value


def _validate_optional_business_id(value: str | None) -> str | None:
    if value is None:
        return None
    if not value or value != value.strip() or len(value) > 64:
        raise ValueError(
            "business_id must be a nonempty string of up to 64 characters without surrounding whitespace"
        )
    return value


class QueueCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue: str = Field(..., min_length=1, max_length=64)
    business_id: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=256)
    default_max_retries: int | None = Field(default=None, ge=0, le=20)
    default_lease_seconds: int | None = Field(default=None, ge=1, le=86400)
    paused: bool = False

    @field_validator("queue")
    @classmethod
    def check_queue(cls, value: str) -> str:
        return _validate_queue_name(value)

    @field_validator("business_id")
    @classmethod
    def check_business_id(cls, value: str | None) -> str | None:
        return _validate_optional_business_id(value)


class QueueUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_id: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=256)
    default_max_retries: int | None = Field(default=None, ge=0, le=20)
    default_lease_seconds: int | None = Field(default=None, ge=1, le=86400)
    paused: bool | None = None

    @field_validator("business_id")
    @classmethod
    def check_business_id(cls, value: str | None) -> str | None:
        return _validate_optional_business_id(value)


class AdminQueueResponse(BaseModel):
    queue: str
    registered: bool
    business_id: str | None = None
    description: str | None = None
    default_max_retries: int | None = None
    default_lease_seconds: int | None = None
    paused: bool = False
    created_at: datetime | None = None
    updated_at: datetime | None = None
    ready_count: int = 0
    running_count: int = 0
    dlq_count: int = 0
    worker_count: int = 0


def _require_admin(identity: Identity) -> None:
    if not identity.administrator:
        raise forbidden()


def _merge_queue_view(
    queue_name: str,
    record: QueueRecord | None,
    stats: QueueStatsResponse | None,
) -> AdminQueueResponse:
    return AdminQueueResponse(
        queue=queue_name,
        registered=record is not None,
        business_id=record.business_id if record else None,
        description=record.description if record else None,
        default_max_retries=record.default_max_retries if record else None,
        default_lease_seconds=record.default_lease_seconds if record else None,
        paused=record.paused if record else False,
        created_at=record.created_at if record else None,
        updated_at=record.updated_at if record else None,
        ready_count=stats.ready_count if stats else 0,
        running_count=stats.running_count if stats else 0,
        dlq_count=stats.dlq_count if stats else 0,
        worker_count=stats.worker_count if stats else 0,
    )


@router.get("", response_model=list[AdminQueueResponse])
async def list_admin_queues(
    business_id: str | None = Query(default=None),
    registered: bool | None = Query(default=None),
    paused: bool | None = Query(default=None),
    search: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> list[AdminQueueResponse]:
    _require_admin(identity)
    async with session_factory() as session:
        records = (await session.scalars(select(QueueRecord))).all()
    record_map = {row.queue: row for row in records}
    stats_list = await dispatcher.list_queues_stats(identity)
    stats_map = {item.queue: item for item in stats_list}

    all_names = sorted(set(record_map) | set(stats_map))
    search_term = search.strip().lower() if search and search.strip() else None

    results: list[AdminQueueResponse] = []
    for name in all_names:
        item = _merge_queue_view(name, record_map.get(name), stats_map.get(name))
        if business_id is not None and item.business_id != business_id:
            continue
        if registered is not None and item.registered != registered:
            continue
        if paused is not None and item.paused != paused:
            continue
        if search_term is not None and search_term not in item.queue.lower():
            continue
        results.append(item)
    return results


@router.post("", response_model=AdminQueueResponse, status_code=status.HTTP_201_CREATED)
async def create_admin_queue(
    req: QueueCreateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        if await session.get(QueueRecord, req.queue) is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Queue already exists",
            )
        row = QueueRecord(
            queue=req.queue,
            business_id=req.business_id,
            description=req.description,
            default_max_retries=req.default_max_retries,
            default_lease_seconds=req.default_lease_seconds,
            paused=req.paused,
        )
        session.add(row)
        await session.flush()
        await session.refresh(row)
    await dispatcher.sync_queue_config(row)
    stats = await dispatcher.get_queue_stats(req.queue, identity)
    return _merge_queue_view(req.queue, row, stats)


@router.get("/{queue}", response_model=AdminQueueResponse)
async def get_admin_queue(
    queue: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory() as session:
        row = await session.get(QueueRecord, queue)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Queue is not registered")
    stats = await dispatcher.get_queue_stats(queue, identity)
    return _merge_queue_view(queue, row, stats)


@router.patch("/{queue}", response_model=AdminQueueResponse)
async def update_admin_queue(
    queue: str,
    req: QueueUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        row = await session.get(QueueRecord, queue, with_for_update=True)
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Queue is not registered"
            )
        if "business_id" in req.model_fields_set:
            row.business_id = req.business_id
        if "description" in req.model_fields_set:
            row.description = req.description
        if "default_max_retries" in req.model_fields_set:
            row.default_max_retries = req.default_max_retries
        if "default_lease_seconds" in req.model_fields_set:
            row.default_lease_seconds = req.default_lease_seconds
        if "paused" in req.model_fields_set and req.paused is not None:
            row.paused = req.paused
        await session.flush()
        await session.refresh(row)
    await dispatcher.sync_queue_config(row)
    stats = await dispatcher.get_queue_stats(queue, identity)
    return _merge_queue_view(queue, row, stats)


@router.delete("/{queue}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_admin_queue(
    queue: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> Response:
    _require_admin(identity)
    stats = await dispatcher.get_queue_stats(queue, identity)
    blockers: list[str] = []
    if stats.ready_count > 0:
        blockers.append("ready_tasks")
    if stats.running_count > 0:
        blockers.append("running_tasks")
    if stats.dlq_count > 0:
        blockers.append("dlq_tasks")

    async with session_factory.begin() as session:
        row = await session.get(QueueRecord, queue, with_for_update=True)
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Queue is not registered"
            )
        if (
            await session.scalar(
                select(TaskTypeConfigRecord.task_type)
                .where(TaskTypeConfigRecord.queue == queue)
                .limit(1)
            )
            is not None
        ):
            blockers.append("task_type_configs")
        if (
            await session.scalar(
                select(CronJob.id).where(CronJob.queue == queue).limit(1)
            )
            is not None
        ):
            blockers.append("cron_jobs")
        if (
            await session.scalar(
                select(ResultSubscription.step)
                .where(ResultSubscription.queue == queue)
                .limit(1)
            )
            is not None
        ):
            blockers.append("result_subscriptions")
        if (
            await session.scalar(
                select(SubscriptionQueue.queue)
                .where(SubscriptionQueue.queue == queue)
                .limit(1)
            )
            is not None
        ):
            blockers.append("subscription_queues")

        if blockers:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Queue cannot be deleted while referenced or non-empty: {', '.join(blockers)}",
            )

        await session.delete(row)

    await dispatcher.delete_queue_config(queue)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
