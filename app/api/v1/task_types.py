from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_identity, get_metadata_cache, get_session_factory
from app.core.access import Identity, forbidden
from app.core.delivery_config import (
    RecipientRule,
    TaskTypeConfig,
    TaskTypeConflictError,
    delete_task_type,
    get_task_type,
    list_task_types,
    upsert_task_type,
)
from app.core.metadata_cache import MetadataCache
from app.models.tables import TaskTypeConfigRecord

router = APIRouter(
    prefix="/api/v1/admin/task-types",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


class TaskTypeUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue: str = Field(..., min_length=1, max_length=64)
    delivery_enabled: bool = True
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = Field(default=None, ge=1)
    e2e_timeout_seconds: int | None = Field(default=None, ge=1)


class TaskTypeConfigResponse(BaseModel):
    business_id: str
    task_type: str
    queue: str
    delivery_enabled: bool
    default_services: list[RecipientRule] = Field(default_factory=list)
    shared_grants: list[RecipientRule] = Field(default_factory=list)
    artifact_retention_seconds: int | None = None
    e2e_timeout_seconds: int | None = None
    created_at: datetime
    updated_at: datetime


class TaskTypeDeleteResponse(BaseModel):
    deleted: bool = True
    business_id: str
    task_type: str


def _row_to_response(row: TaskTypeConfigRecord) -> TaskTypeConfigResponse:
    return TaskTypeConfigResponse(
        business_id=row.business_id,
        task_type=row.task_type,
        queue=row.queue,
        delivery_enabled=row.delivery_enabled,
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


@router.get("", response_model=list[TaskTypeConfigResponse])
async def list_task_type_configs(
    business_id: str | None = None,
    task_type: str | None = None,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> list[TaskTypeConfigResponse]:
    _require_admin(identity)
    async with session_factory() as session:
        rows = await list_task_types(session, business_id=business_id, task_type=task_type)
    return [_row_to_response(row) for row in rows]


@router.get("/{business_id}/{task_type}", response_model=TaskTypeConfigResponse)
async def get_task_type_config(
    business_id: str,
    task_type: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> TaskTypeConfigResponse:
    _require_admin(identity)
    async with session_factory() as session:
        cfg = await get_task_type(session, business_id, task_type)
        if cfg is None:
            raise HTTPException(404, "Task type config not found")
        row = await session.get(TaskTypeConfigRecord, (business_id, task_type))
        assert row is not None
        return _row_to_response(row)


@router.put("/{business_id}/{task_type}", response_model=TaskTypeConfigResponse)
async def put_task_type_config(
    business_id: str,
    task_type: str,
    req: TaskTypeUpsertRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> TaskTypeConfigResponse:
    _require_admin(identity)
    cfg = TaskTypeConfig(
        business_id=business_id,
        task_type=task_type,
        queue=req.queue,
        delivery_enabled=req.delivery_enabled,
        default_services=req.default_services,
        shared_grants=req.shared_grants,
        artifact_retention_seconds=req.artifact_retention_seconds,
        e2e_timeout_seconds=req.e2e_timeout_seconds,
    )
    async with session_factory.begin() as session:
        try:
            row = await upsert_task_type(session, cfg)
        except TaskTypeConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        resp = _row_to_response(row)
    if cache is not None:
        await cache.publish_invalidation(
            scope="task_type", business_id=business_id, task_type=task_type
        )
    return resp


@router.delete("/{business_id}/{task_type}", response_model=TaskTypeDeleteResponse)
async def delete_task_type_config(
    business_id: str,
    task_type: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> TaskTypeDeleteResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        try:
            await delete_task_type(session, business_id, task_type)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except TaskTypeConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
    if cache is not None:
        await cache.publish_invalidation(
            scope="task_type", business_id=business_id, task_type=task_type
        )
    return TaskTypeDeleteResponse(business_id=business_id, task_type=task_type)
