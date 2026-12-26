from contextlib import suppress
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator
from redis.exceptions import LockNotOwnedError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import (
    AuthenticatedRoute,
    get_app_settings,
    get_identity,
    get_session_factory,
)
from app.core.access import Identity, forbidden
from app.core.config import Settings
from app.core.system_settings import (
    EVENT_HISTORY_CLEANUP_LOCK_SECONDS,
    TASK_HISTORY_CLEANUP_LOCK_SECONDS,
    event_cleanup_lock_key,
    get_event_cleanup_last_run,
    get_event_cleanup_policy,
    get_task_cleanup_last_run,
    get_task_cleanup_policy,
    run_event_history_cleanup,
    run_task_history_cleanup,
    save_event_cleanup_policy,
    save_task_cleanup_policy,
    task_cleanup_lock_key,
    validate_cleanup_statuses,
    validate_retention_days,
    validate_schedule_time,
)

router = APIRouter(
    prefix="/api/v1/admin/settings",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


def _require_admin(identity: Identity) -> None:
    if not identity.administrator:
        raise forbidden()


class TaskCleanupLastRunResponse(BaseModel):
    triggered_by: Literal["scheduled", "manual"]
    started_at: str
    finished_at: str
    duration_ms: int
    dropped_partitions: list[str]
    skipped_partitions: list[str]
    deleted_rows: int
    error: str | None = None


class TaskCleanupSettingsResponse(BaseModel):
    enabled: bool
    retention_days: int
    schedule_time: str
    statuses: list[str]
    last_scheduled_date: str | None = None
    last_run: TaskCleanupLastRunResponse | None = None


class TaskCleanupSettingsUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    retention_days: int | None = Field(default=None, ge=1)
    schedule_time: str | None = None
    statuses: list[str] | None = None

    @field_validator("retention_days")
    @classmethod
    def check_retention_days(cls, value: int | None) -> int | None:
        if value is None:
            return None
        return validate_retention_days(value)

    @field_validator("schedule_time")
    @classmethod
    def check_schedule_time(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_schedule_time(value)

    @field_validator("statuses")
    @classmethod
    def check_statuses(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return validate_cleanup_statuses(value)


def _to_settings_response(
    policy: dict, last_run: dict | None
) -> TaskCleanupSettingsResponse:
    return TaskCleanupSettingsResponse(
        enabled=policy["enabled"],
        retention_days=policy["retention_days"],
        schedule_time=policy["schedule_time"],
        statuses=policy["statuses"],
        last_scheduled_date=policy.get("last_scheduled_date"),
        last_run=TaskCleanupLastRunResponse(**last_run) if last_run is not None else None,
    )


@router.get("/task-cleanup", response_model=TaskCleanupSettingsResponse)
async def get_task_cleanup_settings(
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> TaskCleanupSettingsResponse:
    _require_admin(identity)
    policy = await get_task_cleanup_policy(session_factory)
    last_run = await get_task_cleanup_last_run(session_factory)
    return _to_settings_response(policy, last_run)


@router.patch("/task-cleanup", response_model=TaskCleanupSettingsResponse)
async def update_task_cleanup_settings(
    body: TaskCleanupSettingsUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> TaskCleanupSettingsResponse:
    _require_admin(identity)
    current = await get_task_cleanup_policy(session_factory)
    updated = dict(current)
    if body.enabled is not None:
        updated["enabled"] = body.enabled
    if body.retention_days is not None:
        updated["retention_days"] = body.retention_days
    if body.schedule_time is not None:
        updated["schedule_time"] = body.schedule_time
    if body.statuses is not None:
        updated["statuses"] = body.statuses
    saved = await save_task_cleanup_policy(session_factory, updated)
    last_run = await get_task_cleanup_last_run(session_factory)
    return _to_settings_response(saved, last_run)


@router.post("/task-cleanup/run", response_model=TaskCleanupLastRunResponse)
async def run_task_cleanup(
    request: Request,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cfg: Settings = Depends(get_app_settings),
) -> TaskCleanupLastRunResponse:
    _require_admin(identity)
    lock = request.app.state.redis.lock(
        task_cleanup_lock_key(cfg.redis_key_prefix),
        timeout=TASK_HISTORY_CLEANUP_LOCK_SECONDS,
    )
    if not await lock.acquire(blocking=False):
        raise HTTPException(status_code=409, detail="Task history cleanup is already running")
    try:
        summary = await run_task_history_cleanup(
            request.app.state.engine,
            session_factory,
            triggered_by="manual",
        )
        return TaskCleanupLastRunResponse(**summary)
    finally:
        with suppress(LockNotOwnedError):
            await lock.release()


class EventCleanupLastRunResponse(BaseModel):
    triggered_by: Literal["scheduled", "manual"]
    started_at: str
    finished_at: str
    duration_ms: int
    deleted_outbox_rows: int
    deleted_dispatch_rows: int
    deleted_event_rows: int
    skipped_event_rows: int
    error: str | None = None


class EventCleanupSettingsResponse(BaseModel):
    enabled: bool
    retention_days: int
    schedule_time: str
    last_scheduled_date: str | None = None
    last_run: EventCleanupLastRunResponse | None = None


class EventCleanupSettingsUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    retention_days: int | None = Field(default=None, ge=1)
    schedule_time: str | None = None

    @field_validator("retention_days")
    @classmethod
    def check_retention_days(cls, value: int | None) -> int | None:
        if value is None:
            return None
        return validate_retention_days(value)

    @field_validator("schedule_time")
    @classmethod
    def check_schedule_time(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_schedule_time(value)


def _to_event_settings_response(
    policy: dict, last_run: dict | None
) -> EventCleanupSettingsResponse:
    return EventCleanupSettingsResponse(
        enabled=policy["enabled"],
        retention_days=policy["retention_days"],
        schedule_time=policy["schedule_time"],
        last_scheduled_date=policy.get("last_scheduled_date"),
        last_run=EventCleanupLastRunResponse(**last_run) if last_run is not None else None,
    )


@router.get("/event-cleanup", response_model=EventCleanupSettingsResponse)
async def get_event_cleanup_settings(
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> EventCleanupSettingsResponse:
    _require_admin(identity)
    policy = await get_event_cleanup_policy(session_factory)
    last_run = await get_event_cleanup_last_run(session_factory)
    return _to_event_settings_response(policy, last_run)


@router.patch("/event-cleanup", response_model=EventCleanupSettingsResponse)
async def update_event_cleanup_settings(
    body: EventCleanupSettingsUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> EventCleanupSettingsResponse:
    _require_admin(identity)
    current = await get_event_cleanup_policy(session_factory)
    updated = dict(current)
    if body.enabled is not None:
        updated["enabled"] = body.enabled
    if body.retention_days is not None:
        updated["retention_days"] = body.retention_days
    if body.schedule_time is not None:
        updated["schedule_time"] = body.schedule_time
    saved = await save_event_cleanup_policy(session_factory, updated)
    last_run = await get_event_cleanup_last_run(session_factory)
    return _to_event_settings_response(saved, last_run)


@router.post("/event-cleanup/run", response_model=EventCleanupLastRunResponse)
async def run_event_cleanup(
    request: Request,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cfg: Settings = Depends(get_app_settings),
) -> EventCleanupLastRunResponse:
    _require_admin(identity)
    lock = request.app.state.redis.lock(
        event_cleanup_lock_key(cfg.redis_key_prefix),
        timeout=EVENT_HISTORY_CLEANUP_LOCK_SECONDS,
    )
    if not await lock.acquire(blocking=False):
        raise HTTPException(status_code=409, detail="Event history cleanup is already running")
    try:
        summary = await run_event_history_cleanup(
            session_factory,
            triggered_by="manual",
        )
        return EventCleanupLastRunResponse(**summary)
    finally:
        with suppress(LockNotOwnedError):
            await lock.release()
