from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.delivery import DispatchTraceItem
from app.schemas.tasks import ArtifactRef, TaskDetailResponse


class EventEmitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: str = Field(..., min_length=1, max_length=64)
    business_id: str | None = Field(default=None, min_length=1, max_length=64)
    business_request_id: str | None = Field(default=None, max_length=128)
    producer_id: str | None = Field(default=None, min_length=1, max_length=128)
    idempotency_key: str | None = Field(default=None, max_length=128)
    summary: dict[str, Any] = Field(default_factory=dict)
    artifacts: list[ArtifactRef] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)
    recipient_services: list[str] | None = Field(default=None)
    trace_id: str | None = Field(default=None, max_length=36)
    parent_event_id: str | None = Field(default=None, max_length=36)
    depth: int | None = Field(default=None, ge=0)


class EventBatchEmitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: list[EventEmitRequest] = Field(..., min_length=1, max_length=500)


class EventEmitResponse(BaseModel):
    event_id: str
    event_type: str
    business_id: str
    trace_id: str
    depth: int = 0
    dispatch_count: int = 0
    deduplicated: bool = False


class EventDetailResponse(BaseModel):
    event_id: str
    business_id: str
    event_type: str
    business_request_id: str | None = None
    trace_id: str
    parent_event_id: str | None = None
    source_task_id: str | None = None
    depth: int = 0
    producer_service: str | None = None
    producer_id: str
    idempotency_key: str | None = None
    emitted_at_ms: int
    summary: dict[str, Any] = Field(default_factory=dict)
    artifacts: list[ArtifactRef] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)
    recipient_snapshot: list[dict[str, Any]] = Field(default_factory=list)
    artifact_expires_at_ms: int | None = None
    artifact_expired: bool = False
    artifact_deleted: bool = False
    created_at: datetime | None = None


class EventListResponse(BaseModel):
    items: list[EventDetailResponse]
    next_cursor: str | None = None


class EventDeliveriesResponse(BaseModel):
    event: EventDetailResponse
    deliveries: list[DispatchTraceItem] = Field(default_factory=list)


class EventArtifactsResponse(BaseModel):
    event_id: str
    trace_id: str
    business_id: str
    artifacts: list[ArtifactRef]
    artifact_expires_at_ms: int | None = None
    artifact_expired: bool = False
    artifact_deleted: bool = False


class TraceResponse(BaseModel):
    trace_id: str
    events: list[EventDetailResponse] = Field(default_factory=list)
    tasks: list[TaskDetailResponse] = Field(default_factory=list)
    dispatches: list[DispatchTraceItem] = Field(default_factory=list)
