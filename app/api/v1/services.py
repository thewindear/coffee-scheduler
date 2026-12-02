from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import AuthenticatedRoute, get_identity, get_metadata_cache, get_session_factory
from app.api.v1.auth import GrantResponse
from app.core.access import (
    Grant,
    Identity,
    forbidden,
    issue_credential,
    set_grant,
    validate_grant_scope,
)
from app.core.metadata_cache import MetadataCache
from app.models.tables import (
    CronJob,
    EventSubscription,
    ServiceCredential,
    ServiceGrant,
    ServiceIdentity,
    SubscriptionQueue,
)

router = APIRouter(
    prefix="/api/v1/admin/services",
    tags=["admin"],
    route_class=AuthenticatedRoute,
)


def _validate_nonempty_name(value: str, field_name: str = "name") -> str:
    if not value or value != value.strip() or len(value) > 64:
        raise ValueError(
            f"{field_name} must be a nonempty string of up to 64 characters without surrounding whitespace"
        )
    return value


def _validate_optional_name(value: str | None, field_name: str) -> str | None:
    if value is None:
        return None
    return _validate_nonempty_name(value, field_name)


def _validate_scope_value(value: str, field_name: str) -> str:
    if value == "":
        return value
    return _validate_nonempty_name(value, field_name)


class ServiceCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    service_name: str = Field(..., min_length=1, max_length=64)
    business_id: str | None = Field(default=None, max_length=64)
    administrator: bool = False

    @field_validator("service_name")
    @classmethod
    def check_service_name(cls, value: str) -> str:
        return _validate_nonempty_name(value, "service_name")

    @field_validator("business_id")
    @classmethod
    def check_business_id(cls, value: str | None) -> str | None:
        return _validate_optional_name(value, "business_id")


class ServiceUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_id: str | None = Field(default=None, max_length=64)
    administrator: bool | None = None

    @field_validator("business_id")
    @classmethod
    def check_business_id(cls, value: str | None) -> str | None:
        return _validate_optional_name(value, "business_id")


class ServiceSummaryResponse(BaseModel):
    service_name: str
    business_id: str | None = None
    administrator: bool
    active_credential_count: int
    total_credential_count: int
    grant_count: int


class CredentialResponse(BaseModel):
    credential_id: str
    revoked: bool


class CredentialIssueResponse(CredentialResponse):
    token: str


class ServiceDetailResponse(BaseModel):
    service_name: str
    business_id: str | None = None
    administrator: bool
    credentials: list[CredentialResponse] = Field(default_factory=list)
    grants: list[GrantResponse] = Field(default_factory=list)


class GrantMutationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    operation: str = Field(..., min_length=1, max_length=24)
    business_id: str = Field(default="", max_length=64)
    queue: str = Field(default="", max_length=64)
    event_type: str = Field(default="", max_length=64)

    @field_validator("business_id")
    @classmethod
    def check_business_id(cls, value: str) -> str:
        return _validate_scope_value(value, "business_id")

    @field_validator("queue")
    @classmethod
    def check_queue(cls, value: str) -> str:
        return _validate_scope_value(value, "queue")

    @field_validator("event_type")
    @classmethod
    def check_event_type(cls, value: str) -> str:
        return _validate_scope_value(value, "event_type")


def _require_admin(identity: Identity) -> None:
    if not identity.administrator:
        raise forbidden()


async def _get_service_or_404(
    session: AsyncSession, service_name: str, *, lock: bool = False
) -> ServiceIdentity:
    stmt = select(ServiceIdentity).where(ServiceIdentity.name == service_name)
    if lock:
        stmt = stmt.with_for_update()
    service = await session.scalar(stmt)
    if service is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Service does not exist")
    return service


async def _admin_count(session: AsyncSession) -> int:
    count = await session.scalar(
        select(func.count()).select_from(ServiceIdentity).where(ServiceIdentity.administrator.is_(True))
    )
    return int(count or 0)


async def _build_service_detail(
    session: AsyncSession, service: ServiceIdentity
) -> ServiceDetailResponse:
    cred_rows = (
        await session.scalars(
            select(ServiceCredential)
            .where(ServiceCredential.service_name == service.name)
            .order_by(ServiceCredential.credential_id)
        )
    ).all()
    grant_rows = (
        await session.scalars(
            select(ServiceGrant)
            .where(ServiceGrant.service_name == service.name)
            .order_by(
                ServiceGrant.operation,
                ServiceGrant.business_id,
                ServiceGrant.queue,
                ServiceGrant.event_type,
            )
        )
    ).all()
    return ServiceDetailResponse(
        service_name=service.name,
        business_id=service.business_id,
        administrator=service.administrator,
        credentials=[
            CredentialResponse(credential_id=row.credential_id, revoked=row.revoked)
            for row in cred_rows
        ],
        grants=[
            GrantResponse(
                operation=row.operation,
                business_id=row.business_id,
                queue=row.queue,
                event_type=row.event_type,
            )
            for row in grant_rows
        ],
    )


@router.get("", response_model=list[ServiceSummaryResponse])
async def list_services(
    business_id: str | None = Query(default=None),
    administrator: bool | None = Query(default=None),
    search: str | None = Query(default=None),
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> list[ServiceSummaryResponse]:
    _require_admin(identity)
    stmt = select(ServiceIdentity).order_by(ServiceIdentity.name)
    if business_id is not None:
        stmt = stmt.where(ServiceIdentity.business_id == business_id)
    if administrator is not None:
        stmt = stmt.where(ServiceIdentity.administrator.is_(administrator))
    if search is not None and search.strip():
        stmt = stmt.where(ServiceIdentity.name.contains(search.strip()))

    async with session_factory() as session:
        services = (await session.scalars(stmt)).all()
        if not services:
            return []
        names = [row.name for row in services]

        cred_rows = (
            await session.execute(
                select(ServiceCredential.service_name, ServiceCredential.revoked).where(
                    ServiceCredential.service_name.in_(names)
                )
            )
        ).all()
        grant_rows = (
            await session.execute(
                select(ServiceGrant.service_name, func.count())
                .where(ServiceGrant.service_name.in_(names))
                .group_by(ServiceGrant.service_name)
            )
        ).all()

    active_creds: dict[str, int] = {}
    total_creds: dict[str, int] = {}
    for svc_name, revoked in cred_rows:
        total_creds[svc_name] = total_creds.get(svc_name, 0) + 1
        if not revoked:
            active_creds[svc_name] = active_creds.get(svc_name, 0) + 1
    grant_counts = {svc_name: int(cnt) for svc_name, cnt in grant_rows}

    return [
        ServiceSummaryResponse(
            service_name=row.name,
            business_id=row.business_id,
            administrator=row.administrator,
            active_credential_count=active_creds.get(row.name, 0),
            total_credential_count=total_creds.get(row.name, 0),
            grant_count=grant_counts.get(row.name, 0),
        )
        for row in services
    ]


@router.post("", response_model=ServiceDetailResponse, status_code=status.HTTP_201_CREATED)
async def create_service(
    req: ServiceCreateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> ServiceDetailResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        if await session.get(ServiceIdentity, req.service_name) is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT, detail="Service already exists"
            )
        service = ServiceIdentity(
            name=req.service_name,
            business_id=req.business_id,
            administrator=req.administrator,
        )
        session.add(service)
        await session.flush()
        return await _build_service_detail(session, service)


@router.get("/{service_name}", response_model=ServiceDetailResponse)
async def get_service(
    service_name: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> ServiceDetailResponse:
    _require_admin(identity)
    async with session_factory() as session:
        service = await _get_service_or_404(session, service_name)
        return await _build_service_detail(session, service)


@router.patch("/{service_name}", response_model=ServiceDetailResponse)
async def update_service(
    service_name: str,
    req: ServiceUpdateRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> ServiceDetailResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        service = await _get_service_or_404(session, service_name, lock=True)
        if "business_id" in req.model_fields_set:
            service.business_id = req.business_id
        if "administrator" in req.model_fields_set and req.administrator is not None:
            if not req.administrator and service.administrator:
                if service_name == identity.service_name:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail="Cannot demote the currently authenticated administrator service",
                    )
                if await _admin_count(session) <= 1:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail="Cannot demote the last administrator service",
                    )
            service.administrator = req.administrator
        await session.flush()
        detail = await _build_service_detail(session, service)
    if cache is not None:
        await cache.publish_invalidation(scope="service", service_name=service_name)
    return detail


@router.delete("/{service_name}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_service(
    service_name: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> Response:
    _require_admin(identity)
    async with session_factory.begin() as session:
        service = await _get_service_or_404(session, service_name, lock=True)
        if service_name == identity.service_name:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot delete the currently authenticated service",
            )
        if service.administrator and await _admin_count(session) <= 1:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Cannot delete the last administrator service",
            )

        blockers: list[str] = []
        if (
            await session.scalar(
                select(EventSubscription.step)
                .where(EventSubscription.recipient_service == service_name)
                .limit(1)
            )
            is not None
        ):
            blockers.append("event_subscriptions")
        if (
            await session.scalar(
                select(SubscriptionQueue.queue)
                .where(SubscriptionQueue.recipient_service == service_name)
                .limit(1)
            )
            is not None
        ):
            blockers.append("subscription_queues")
        if (
            await session.scalar(
                select(CronJob.id).where(CronJob.owner_service == service_name).limit(1)
            )
            is not None
        ):
            blockers.append("cron_jobs")
        if blockers:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Service is referenced by: {', '.join(blockers)}",
            )

        await session.execute(delete(ServiceGrant).where(ServiceGrant.service_name == service_name))
        await session.execute(
            delete(ServiceCredential).where(ServiceCredential.service_name == service_name)
        )
        await session.delete(service)
    if cache is not None:
        await cache.publish_invalidation(scope="service", service_name=service_name)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/{service_name}/credentials", response_model=list[CredentialResponse])
async def list_service_credentials(
    service_name: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> list[CredentialResponse]:
    _require_admin(identity)
    async with session_factory() as session:
        await _get_service_or_404(session, service_name)
        rows = (
            await session.scalars(
                select(ServiceCredential)
                .where(ServiceCredential.service_name == service_name)
                .order_by(ServiceCredential.credential_id)
            )
        ).all()
        return [
            CredentialResponse(credential_id=row.credential_id, revoked=row.revoked)
            for row in rows
        ]


@router.post(
    "/{service_name}/credentials",
    response_model=CredentialIssueResponse,
    status_code=status.HTTP_201_CREATED,
)
async def issue_service_credential(
    service_name: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> CredentialIssueResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        await _get_service_or_404(session, service_name, lock=True)
        credential_id, token = issue_credential(session, service_name)
    if cache is not None:
        await cache.publish_invalidation(scope="credential", credential_id=credential_id)
    return CredentialIssueResponse(credential_id=credential_id, token=token, revoked=False)


@router.post(
    "/{service_name}/credentials/{credential_id}/revoke",
    response_model=CredentialResponse,
)
async def revoke_service_credential(
    service_name: str,
    credential_id: str,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> CredentialResponse:
    _require_admin(identity)
    async with session_factory.begin() as session:
        await _get_service_or_404(session, service_name)
        cred = await session.get(ServiceCredential, credential_id, with_for_update=True)
        if cred is None or cred.service_name != service_name:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Credential does not exist"
            )
        if credential_id == identity.credential_id:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot revoke the credential currently in use",
            )
        cred.revoked = True
    if cache is not None:
        await cache.publish_invalidation(scope="credential", credential_id=credential_id)
    return CredentialResponse(credential_id=credential_id, revoked=True)


@router.post(
    "/{service_name}/grants",
    response_model=GrantResponse,
    status_code=status.HTTP_201_CREATED,
)
async def add_service_grant(
    service_name: str,
    req: GrantMutationRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> GrantResponse:
    _require_admin(identity)
    try:
        validate_grant_scope(req.operation, req.business_id, req.queue, req.event_type)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    async with session_factory.begin() as session:
        await _get_service_or_404(session, service_name)
        await set_grant(
            session,
            service_name,
            Grant(req.operation, req.business_id, req.queue, req.event_type),
            revoke=False,
        )
    if cache is not None:
        await cache.publish_invalidation(scope="service", service_name=service_name)
    return GrantResponse(
        operation=req.operation,
        business_id=req.business_id,
        queue=req.queue,
        event_type=req.event_type,
    )


@router.post("/{service_name}/grants/revoke", status_code=status.HTTP_204_NO_CONTENT)
async def revoke_service_grant(
    service_name: str,
    req: GrantMutationRequest,
    identity: Identity = Depends(get_identity),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    cache: MetadataCache | None = Depends(get_metadata_cache),
) -> Response:
    _require_admin(identity)
    try:
        validate_grant_scope(req.operation, req.business_id, req.queue, req.event_type)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    async with session_factory.begin() as session:
        await _get_service_or_404(session, service_name)
        await set_grant(
            session,
            service_name,
            Grant(req.operation, req.business_id, req.queue, req.event_type),
            revoke=True,
        )
    if cache is not None:
        await cache.publish_invalidation(scope="service", service_name=service_name)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
