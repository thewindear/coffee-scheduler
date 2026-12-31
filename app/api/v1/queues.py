from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator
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
from app.core.access import Identity, forbidden
from app.core.config import Settings
from app.core.delivery_config import list_event_queues
from app.core.metadata_cache import MetadataCache
from app.models.tables import (
    CronJob,
    EventSubscription,
    EventTypeConfigRecord,
    QueueRecord,
    ServiceGrant,
    ServiceIdentity,
    SubscriptionQueue,
)
from app.schemas.tasks import QueuePurgeResponse, QueueStatsResponse, QueueType
from app.services.dispatcher import TaskDispatcher, _classify_queue_type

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


TaskRetentionAction = Literal["expire", "delete"]


class QueueCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue: str = Field(..., min_length=1, max_length=64)
    business_id: str | None = Field(default=None, max_length=64)
    default_event_type: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=256)
    default_max_retries: int | None = Field(default=None, ge=0, le=20)
    default_lease_seconds: int | None = Field(default=None, ge=1, le=86400)
    task_retention_seconds: int | None = Field(default=None, ge=0)
    task_retention_action: TaskRetentionAction | None = None
    paused: bool = False

    @field_validator("queue")
    @classmethod
    def check_queue(cls, value: str) -> str:
        return _validate_queue_name(value)

    @field_validator("business_id", "default_event_type")
    @classmethod
    def check_optional_scope(cls, value: str | None) -> str | None:
        return _validate_optional_business_id(value)


class QueueUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_id: str | None = Field(default=None, max_length=64)
    default_event_type: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=256)
    default_max_retries: int | None = Field(default=None, ge=0, le=20)
    default_lease_seconds: int | None = Field(default=None, ge=1, le=86400)
    task_retention_seconds: int | None = Field(default=None, ge=0)
    task_retention_action: TaskRetentionAction | None = None
    paused: bool | None = None

    @field_validator("business_id", "default_event_type")
    @classmethod
    def check_optional_scope(cls, value: str | None) -> str | None:
        return _validate_optional_business_id(value)


class AdminQueueResponse(BaseModel):
    queue: str
    queue_type: QueueType = "task"
    registered: bool
    business_id: str | None = None
    default_event_type: str | None = None
    default_event_delivery_modes: list[str] = Field(default_factory=list)
    missing_event_emit_services: list[str] = Field(default_factory=list)
    description: str | None = None
    default_max_retries: int | None = None
    default_lease_seconds: int | None = None
    task_retention_seconds: int | None = None
    task_retention_action: TaskRetentionAction | None = None
    effective_task_retention_seconds: int = 259200
    effective_task_retention_action: TaskRetentionAction = "expire"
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


async def _validate_queue_event_binding(
    session: AsyncSession,
    queue: str,
    business_id: str | None,
    default_event_type: str | None,
) -> None:
    if default_event_type is None:
        return
    if not business_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="business_id is required when default_event_type is set",
        )
    et_row = await session.get(EventTypeConfigRecord, (business_id, default_event_type))
    if et_row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Event type '{default_event_type}' does not exist for business '{business_id}'",
        )
    self_loop = await session.scalar(
        select(EventSubscription.step)
        .where(
            EventSubscription.business_id == business_id,
            EventSubscription.event_type == default_event_type,
            EventSubscription.delivery_mode == "queue",
            EventSubscription.queue == queue,
        )
        .limit(1)
    )
    if self_loop is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Direct self-loop: event type '{default_event_type}' already subscribes to queue '{queue}'"
            ),
        )


async def _compute_missing_event_emit_services(
    session: AsyncSession,
    queue: str,
    business_id: str | None,
    default_event_type: str | None,
) -> list[str]:
    if not business_id or not default_event_type:
        return []
    pull_grants = (
        await session.scalars(
            select(ServiceGrant).where(
                ServiceGrant.operation == "pull",
                ServiceGrant.queue.in_(["", queue]),
                ServiceGrant.business_id.in_(["", business_id]),
            )
        )
    ).all()
    candidate_services = {g.service_name for g in pull_grants}
    if not candidate_services:
        return []
    non_admin_services = set(
        (
            await session.scalars(
                select(ServiceIdentity.name).where(
                    ServiceIdentity.name.in_(candidate_services),
                    ServiceIdentity.administrator.is_(False),
                )
            )
        ).all()
    )
    if not non_admin_services:
        return []
    emit_grants = (
        await session.scalars(
            select(ServiceGrant).where(
                ServiceGrant.service_name.in_(non_admin_services),
                ServiceGrant.operation.in_(["event_emit", "submit"]),
                ServiceGrant.business_id.in_(["", business_id]),
                ServiceGrant.event_type.in_(["", default_event_type]),
            )
        )
    ).all()
    services_with_emit = {g.service_name for g in emit_grants}
    return sorted(non_admin_services - services_with_emit)


async def _compute_missing_event_emit_services_map(
    session: AsyncSession,
    records: list[QueueRecord],
) -> dict[str, list[str]]:
    bound = [r for r in records if r.business_id and r.default_event_type]
    if not bound:
        return {}
    queue_names = {r.queue for r in bound}
    biz_ids = {r.business_id for r in bound if r.business_id}
    evt_types = {r.default_event_type for r in bound if r.default_event_type}

    pull_grants = (
        await session.scalars(
            select(ServiceGrant).where(
                ServiceGrant.operation == "pull",
                ServiceGrant.queue.in_(["", *queue_names]),
                ServiceGrant.business_id.in_(["", *biz_ids]),
            )
        )
    ).all()
    candidate_services = {g.service_name for g in pull_grants}
    if not candidate_services:
        return {r.queue: [] for r in bound}

    non_admin_services = set(
        (
            await session.scalars(
                select(ServiceIdentity.name).where(
                    ServiceIdentity.name.in_(candidate_services),
                    ServiceIdentity.administrator.is_(False),
                )
            )
        ).all()
    )
    if not non_admin_services:
        return {r.queue: [] for r in bound}

    emit_grants = (
        await session.scalars(
            select(ServiceGrant).where(
                ServiceGrant.service_name.in_(non_admin_services),
                ServiceGrant.operation.in_(["event_emit", "submit"]),
                ServiceGrant.business_id.in_(["", *biz_ids]),
                ServiceGrant.event_type.in_(["", *evt_types]),
            )
        )
    ).all()

    result: dict[str, list[str]] = {}
    for rec in bound:
        pull_svcs = {
            g.service_name
            for g in pull_grants
            if g.service_name in non_admin_services
            and g.queue in ("", rec.queue)
            and g.business_id in ("", rec.business_id)
        }
        emit_svcs = {
            g.service_name
            for g in emit_grants
            if g.service_name in pull_svcs
            and g.business_id in ("", rec.business_id)
            and g.event_type in ("", rec.default_event_type)
        }
        result[rec.queue] = sorted(pull_svcs - emit_svcs)
    return result


async def _resolve_delivery_modes_map(
    session: AsyncSession,
    pairs: set[tuple[str, str]],
) -> dict[tuple[str, str], list[str]]:
    if not pairs:
        return {}
    biz_set = {p[0] for p in pairs}
    evt_set = {p[1] for p in pairs}
    modes_by_pair: dict[tuple[str, str], set[str]] = {p: set() for p in pairs}

    sub_rows = (
        await session.scalars(
            select(EventSubscription).where(
                EventSubscription.business_id.in_(biz_set),
                EventSubscription.event_type.in_(evt_set),
                EventSubscription.enabled.is_(True),
            )
        )
    ).all()
    for sub in sub_rows:
        key = (sub.business_id, sub.event_type)
        if key in modes_by_pair:
            modes_by_pair[key].add(sub.delivery_mode)

    return {k: sorted(v) for k, v in modes_by_pair.items()}


def _merge_queue_view(
    queue_name: str,
    record: QueueRecord | None,
    stats: QueueStatsResponse | None,
    *,
    settings: Settings,
    queue_type: QueueType | None = None,
    delivery_modes: list[str] | None = None,
    missing_event_emit_services: list[str] | None = None,
) -> AdminQueueResponse:
    retention_seconds = record.task_retention_seconds if record else None
    retention_action = record.task_retention_action if record else None
    effective_seconds = (
        retention_seconds
        if retention_seconds is not None
        else settings.default_task_retention_seconds
    )
    effective_action: TaskRetentionAction = (
        retention_action  # type: ignore[assignment]
        if retention_action in ("expire", "delete")
        else settings.default_task_retention_action
    )
    return AdminQueueResponse(
        queue=queue_name,
        queue_type=queue_type if queue_type is not None else (stats.queue_type if stats else "task"),
        registered=record is not None,
        business_id=record.business_id if record else None,
        default_event_type=record.default_event_type if record else None,
        default_event_delivery_modes=delivery_modes or [],
        missing_event_emit_services=missing_event_emit_services or [],
        description=record.description if record else None,
        default_max_retries=record.default_max_retries if record else None,
        default_lease_seconds=record.default_lease_seconds if record else None,
        task_retention_seconds=retention_seconds,
        task_retention_action=(
            retention_action  # type: ignore[arg-type]
            if retention_action in ("expire", "delete")
            else None
        ),
        effective_task_retention_seconds=effective_seconds,
        effective_task_retention_action=effective_action,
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
    queue_type: QueueType | None = Query(default=None),
    search: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    settings: Settings = Depends(get_app_settings),
) -> list[AdminQueueResponse]:
    _require_admin(identity)
    search_term = search.strip().lower() if search and search.strip() else None
    async with session_factory() as session:
        records = list((await session.scalars(select(QueueRecord))).all())
        event_queues = await list_event_queues(session)
        sub_queues = (await session.scalars(select(EventSubscription.queue).distinct())).all()
        cron_queues_raw = (await session.scalars(select(CronJob.queue).distinct())).all()
        cron_queues = {q for q in cron_queues_raw if q}
        known_queues = (
            {row.queue for row in records}
            | event_queues
            | {q for q in sub_queues if q}
            | cron_queues
        )
        if registered is False:
            relevant_records: list[QueueRecord] = []
        else:
            relevant_records = [
                row
                for row in records
                if (business_id is None or row.business_id == business_id)
                and (paused is None or row.paused == paused)
                and (
                    queue_type is None
                    or _classify_queue_type(row.queue, event_queues, cron_queues) == queue_type
                )
                and (search_term is None or search_term in row.queue.lower())
            ]
        pairs = {
            (row.business_id, row.default_event_type)
            for row in relevant_records
            if row.business_id and row.default_event_type
        }
        modes_map = await _resolve_delivery_modes_map(session, pairs)
        missing_map = await _compute_missing_event_emit_services_map(session, relevant_records)
    record_map = {row.queue: row for row in records}
    stats_list = await dispatcher.list_queues_stats(
        identity,
        queue_type=queue_type,
        _known_queues=known_queues,
        _event_queues=event_queues,
        _cron_queues=cron_queues,
    )
    stats_map = {item.queue: item for item in stats_list}

    all_names = sorted(set(record_map) | set(stats_map))

    results: list[AdminQueueResponse] = []
    for name in all_names:
        rec = record_map.get(name)
        modes = (
            modes_map.get((rec.business_id, rec.default_event_type), [])
            if rec and rec.business_id and rec.default_event_type
            else []
        )
        item = _merge_queue_view(
            name,
            rec,
            stats_map.get(name),
            settings=settings,
            queue_type=_classify_queue_type(name, event_queues, cron_queues),
            delivery_modes=modes,
            missing_event_emit_services=missing_map.get(name, []),
        )
        if business_id is not None and item.business_id != business_id:
            continue
        if registered is not None and item.registered != registered:
            continue
        if paused is not None and item.paused != paused:
            continue
        if queue_type is not None and item.queue_type != queue_type:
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
    cache: MetadataCache | None = Depends(get_metadata_cache),
    settings: Settings = Depends(get_app_settings),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        if await session.get(QueueRecord, req.queue) is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Queue already exists",
            )
        await _validate_queue_event_binding(
            session, req.queue, req.business_id, req.default_event_type
        )
        row = QueueRecord(
            queue=req.queue,
            business_id=req.business_id,
            default_event_type=req.default_event_type,
            description=req.description,
            default_max_retries=req.default_max_retries,
            default_lease_seconds=req.default_lease_seconds,
            task_retention_seconds=req.task_retention_seconds,
            task_retention_action=req.task_retention_action,
            paused=req.paused,
        )
        session.add(row)
        await session.flush()
        await session.refresh(row)
        modes_map = (
            await _resolve_delivery_modes_map(
                session, {(row.business_id, row.default_event_type)}
            )
            if row.business_id and row.default_event_type
            else {}
        )
        missing_services = await _compute_missing_event_emit_services(
            session, req.queue, row.business_id, row.default_event_type
        )
    if cache is not None:
        await cache.publish_invalidation(scope="queue_binding", queue=req.queue)
    await dispatcher.sync_queue_config(row)
    stats = await dispatcher.get_queue_stats(req.queue, identity)
    modes = (
        modes_map.get((row.business_id, row.default_event_type), [])
        if row.business_id and row.default_event_type
        else []
    )
    return _merge_queue_view(
        req.queue,
        row,
        stats,
        settings=settings,
        delivery_modes=modes,
        missing_event_emit_services=missing_services,
    )


@router.get("/{queue}", response_model=AdminQueueResponse)
async def get_admin_queue(
    queue: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    settings: Settings = Depends(get_app_settings),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory() as session:
        row = await session.get(QueueRecord, queue)
        if row is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Queue is not registered")
        modes_map = (
            await _resolve_delivery_modes_map(
                session, {(row.business_id, row.default_event_type)}
            )
            if row.business_id and row.default_event_type
            else {}
        )
        missing_services = (
            await _compute_missing_event_emit_services(
                session, queue, row.business_id, row.default_event_type
            )
            if row.business_id and row.default_event_type
            else []
        )
    stats = await dispatcher.get_queue_stats(queue, identity)
    modes = (
        modes_map.get((row.business_id, row.default_event_type), [])
        if row.business_id and row.default_event_type
        else []
    )
    return _merge_queue_view(
        queue,
        row,
        stats,
        settings=settings,
        delivery_modes=modes,
        missing_event_emit_services=missing_services,
    )


@router.patch("/{queue}", response_model=AdminQueueResponse)
async def update_admin_queue(
    queue: str,
    req: QueueUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    cache: MetadataCache | None = Depends(get_metadata_cache),
    settings: Settings = Depends(get_app_settings),
) -> AdminQueueResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        row = await session.get(QueueRecord, queue, with_for_update=True)
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Queue is not registered"
            )
        new_business_id = (
            req.business_id if "business_id" in req.model_fields_set else row.business_id
        )
        new_default_event_type = (
            req.default_event_type
            if "default_event_type" in req.model_fields_set
            else row.default_event_type
        )
        await _validate_queue_event_binding(
            session, queue, new_business_id, new_default_event_type
        )
        row.business_id = new_business_id
        row.default_event_type = new_default_event_type
        if "description" in req.model_fields_set:
            row.description = req.description
        if "default_max_retries" in req.model_fields_set:
            row.default_max_retries = req.default_max_retries
        if "default_lease_seconds" in req.model_fields_set:
            row.default_lease_seconds = req.default_lease_seconds
        if "task_retention_seconds" in req.model_fields_set:
            row.task_retention_seconds = req.task_retention_seconds
        if "task_retention_action" in req.model_fields_set:
            row.task_retention_action = req.task_retention_action
        if "paused" in req.model_fields_set and req.paused is not None:
            row.paused = req.paused
        await session.flush()
        await session.refresh(row)
        modes_map = (
            await _resolve_delivery_modes_map(
                session, {(row.business_id, row.default_event_type)}
            )
            if row.business_id and row.default_event_type
            else {}
        )
        missing_services = (
            await _compute_missing_event_emit_services(
                session, queue, row.business_id, row.default_event_type
            )
            if row.default_event_type
            else []
        )
    if cache is not None:
        await cache.publish_invalidation(scope="queue_binding", queue=queue)
    await dispatcher.sync_queue_config(row)
    stats = await dispatcher.get_queue_stats(queue, identity)
    modes = (
        modes_map.get((row.business_id, row.default_event_type), [])
        if row.business_id and row.default_event_type
        else []
    )
    return _merge_queue_view(
        queue,
        row,
        stats,
        settings=settings,
        delivery_modes=modes,
        missing_event_emit_services=missing_services,
    )


@router.post("/{queue}/purge", response_model=QueuePurgeResponse)
async def purge_admin_queue(
    queue: str,
    identity: Identity = Depends(get_identity),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
) -> QueuePurgeResponse:
    _require_admin(identity)
    return await dispatcher.purge_queue(queue, identity)


@router.delete("/{queue}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_admin_queue(
    queue: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    dispatcher: TaskDispatcher = Depends(get_dispatcher),
    cache: MetadataCache | None = Depends(get_metadata_cache),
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
                select(CronJob.id).where(CronJob.queue == queue).limit(1)
            )
            is not None
        ):
            blockers.append("cron_jobs")
        if (
            await session.scalar(
                select(EventSubscription.step)
                .where(EventSubscription.queue == queue)
                .limit(1)
            )
            is not None
        ):
            blockers.append("event_subscriptions")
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

    if cache is not None:
        await cache.publish_invalidation(scope="queue_binding", queue=queue)
    await dispatcher.delete_queue_config(queue)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
