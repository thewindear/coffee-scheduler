import hashlib
import hmac
import logging
import secrets
from dataclasses import dataclass
from typing import TYPE_CHECKING

from fastapi import HTTPException
from sqlalchemy import and_, or_, select, true
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import log_event
from app.models.tables import ServiceCredential, ServiceGrant, ServiceIdentity

if TYPE_CHECKING:
    from app.core.metadata_cache import MetadataCache

logger = logging.getLogger(__name__)

OPERATIONS = (
    "submit",
    "event_emit",
    "pull",
    "task_read",
    "task_retry",
    "task_rerun",
    "task_delete",
    "dlq_read",
    "dlq_retry",
    "dlq_delete",
    "monitor",
    "metrics",
    "cron_read",
    "cron_manage",
)


def forbidden() -> HTTPException:
    return HTTPException(403, "Operation is outside the service's authorized scope")


@dataclass(frozen=True)
class Grant:
    operation: str
    business_id: str = ""
    queue: str = ""
    event_type: str = ""


@dataclass(frozen=True)
class Identity:
    service_name: str
    business_id: str | None
    administrator: bool
    grants: tuple[Grant, ...]
    credential_id: str | None = None

    def scopes(self, operation: str) -> tuple[Grant, ...]:
        scopes = (
            (Grant(operation),)
            if self.administrator
            else tuple(grant for grant in self.grants if grant.operation == operation)
        )
        if not scopes:
            log_event(
                logger,
                logging.WARNING,
                "auth_forbidden",
                service_name=self.service_name,
                operation=operation,
                reason="missing_grant",
            )
            raise forbidden()
        return scopes

    def require(self, operation: str, business_id=None, queue=None, event_type=None) -> None:
        if not any(
            (not grant.business_id or grant.business_id == business_id)
            and (not grant.queue or grant.queue == queue)
            and (not grant.event_type or grant.event_type == event_type)
            for grant in self.scopes(operation)
        ):
            log_event(
                logger,
                logging.WARNING,
                "auth_forbidden",
                service_name=self.service_name,
                operation=operation,
                business_id=business_id,
                queue=queue,
                event_type=event_type,
                reason="scope_mismatch",
            )
            raise forbidden()

    def require_any(
        self,
        operations: tuple[str, ...],
        business_id=None,
        queue=None,
        event_type=None,
    ) -> None:
        if self.administrator:
            return
        matching_grants = [grant for grant in self.grants if grant.operation in operations]
        if not matching_grants:
            log_event(
                logger,
                logging.WARNING,
                "auth_forbidden",
                service_name=self.service_name,
                operation=",".join(operations),
                reason="missing_grant",
            )
            raise forbidden()
        if not any(
            (not grant.business_id or grant.business_id == business_id)
            and (not grant.queue or grant.queue == queue)
            and (not grant.event_type or grant.event_type == event_type)
            for grant in matching_grants
        ):
            log_event(
                logger,
                logging.WARNING,
                "auth_forbidden",
                service_name=self.service_name,
                operation=",".join(operations),
                business_id=business_id,
                queue=queue,
                event_type=event_type,
                reason="scope_mismatch",
            )
            raise forbidden()

    def queue_scopes(self, operation: str, queue: str) -> tuple[Grant, ...]:
        scopes = tuple(g for g in self.scopes(operation) if not g.queue or g.queue == queue)
        if not scopes:
            log_event(
                logger,
                logging.WARNING,
                "auth_forbidden",
                service_name=self.service_name,
                operation=operation,
                queue=queue,
                reason="queue_scope_mismatch",
            )
            raise forbidden()
        return scopes

    def condition(self, operation: str, *, business, queue=None, event_type=None):
        return or_(
            *[
                and_(
                    true(),
                    *([business == g.business_id] if g.business_id else []),
                    *([queue == g.queue] if g.queue else []),
                    *([event_type == g.event_type] if g.event_type else []),
                )
                for g in self.scopes(operation)
            ]
        )


async def load_identity(
    session: AsyncSession,
    service: ServiceIdentity,
    *,
    lock: bool = False,
    credential_id: str | None = None,
) -> Identity:
    stmt = select(ServiceGrant).where(ServiceGrant.service_name == service.name)
    grants = (await session.scalars(stmt.with_for_update() if lock else stmt)).all()
    return Identity(
        service.name,
        service.business_id,
        service.administrator,
        tuple(Grant(g.operation, g.business_id, g.queue, g.event_type) for g in grants),
        credential_id=credential_id,
    )


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


async def authenticate(session: AsyncSession, token: str) -> Identity | None:
    credential_id, separator, secret = token.partition(".")
    if not separator or len(credential_id) != 32 or len(secret) != 43:
        return None
    row = (
        await session.execute(
            select(ServiceCredential, ServiceIdentity)
            .join(ServiceIdentity)
            .where(
                ServiceCredential.credential_id == credential_id,
                ServiceCredential.revoked.is_(False),
            )
        )
    ).one_or_none()
    if row is None or not hmac.compare_digest(row.ServiceCredential.digest, _digest(token)):
        return None
    return await load_identity(
        session,
        row.ServiceIdentity,
        credential_id=row.ServiceCredential.credential_id,
    )


async def authenticate_cached(
    session_factory: async_sessionmaker[AsyncSession],
    token: str,
    *,
    cache: "MetadataCache | None" = None,
) -> Identity | None:
    credential_id, separator, secret = token.partition(".")
    if not separator or len(credential_id) != 32 or len(secret) != 43:
        return None

    async def _load() -> tuple[str, bool, Identity | None] | None:
        async with session_factory() as session:
            row = (
                await session.execute(
                    select(ServiceCredential, ServiceIdentity)
                    .join(ServiceIdentity)
                    .where(ServiceCredential.credential_id == credential_id)
                )
            ).one_or_none()
            if row is None:
                return None
            if row.ServiceCredential.revoked:
                return (row.ServiceCredential.digest, True, None)
            identity = await load_identity(
                session,
                row.ServiceIdentity,
                credential_id=row.ServiceCredential.credential_id,
            )
            return (row.ServiceCredential.digest, False, identity)

    entry = await cache.get_credential(credential_id, _load) if cache is not None else await _load()
    if entry is None:
        return None
    digest, revoked, identity = entry
    if revoked or identity is None or not hmac.compare_digest(digest, _digest(token)):
        return None
    return identity


def issue_credential(session: AsyncSession, service_name: str) -> tuple[str, str]:
    credential_id = secrets.token_hex(16)
    token = f"{credential_id}.{secrets.token_urlsafe(32)}"
    session.add(
        ServiceCredential(
            credential_id=credential_id, service_name=service_name, digest=_digest(token)
        )
    )
    return credential_id, token


async def insert_once(session: AsyncSession, model, key: str, **values) -> None:
    if session.get_bind().dialect.name == "mysql":
        stmt = mysql_insert(model).values(**values)
        stmt = stmt.on_duplicate_key_update(**{key: getattr(model, key)})
    else:
        stmt = sqlite_insert(model).values(**values).on_conflict_do_nothing()
    await session.execute(stmt)


def validate_grant_scope(
    operation: str,
    business_id: str = "",
    queue: str = "",
    event_type: str = "",
) -> None:
    """Validate that a grant's operation and scope combination is permitted."""
    if operation not in OPERATIONS:
        raise ValueError(f"Unsupported operation: {operation}")
    if operation == "metrics" and (business_id or queue or event_type):
        raise ValueError("Metrics access is deployment-wide")
    if event_type and operation in {
        "monitor",
        "cron_read",
        "cron_manage",
        "dlq_read",
        "dlq_retry",
        "task_delete",
        "dlq_delete",
    }:
        raise ValueError("This operation is scoped by business and queue")


async def set_grant(
    session: AsyncSession, service_name: str, grant: Grant, *, revoke=False
) -> None:
    await session.get(ServiceIdentity, service_name, with_for_update=True)
    values = {"service_name": service_name, **vars(grant)}
    if revoke:
        row = await session.get(ServiceGrant, values)
        if row is not None:
            await session.delete(row)
    else:
        await insert_once(session, ServiceGrant, "service_name", **values)
