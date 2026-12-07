from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from app.api.deps import AuthenticatedRoute, get_app_settings, get_identity
from app.core.access import Identity
from app.core.config import Settings

router = APIRouter(prefix="/api/v1/auth", tags=["auth"], route_class=AuthenticatedRoute)


class GrantResponse(BaseModel):
    operation: str
    business_id: str
    queue: str
    event_type: str


class AuthMeResponse(BaseModel):
    service_name: str
    business_id: str | None = None
    administrator: bool
    credential_id: str | None = None
    grants: list[GrantResponse] = Field(default_factory=list)
    kafka_enabled: bool = False
    kafka_auto_create_topics: bool = True
    kafka_default_partitions: int = 3


@router.get("/me", response_model=AuthMeResponse)
async def get_auth_me(
    identity: Identity = Depends(get_identity),
    settings: Settings = Depends(get_app_settings),
) -> AuthMeResponse:
    return AuthMeResponse(
        service_name=identity.service_name,
        business_id=identity.business_id,
        administrator=identity.administrator,
        credential_id=identity.credential_id,
        kafka_enabled=settings.kafka_enabled,
        kafka_auto_create_topics=settings.kafka_auto_create_topics,
        kafka_default_partitions=settings.kafka_default_partitions,
        grants=[
            GrantResponse(
                operation=grant.operation,
                business_id=grant.business_id,
                queue=grant.queue,
                event_type=grant.event_type,
            )
            for grant in sorted(
                identity.grants,
                key=lambda g: (g.operation, g.business_id, g.queue, g.event_type),
            )
        ],
    )
