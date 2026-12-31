from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class ArtifactRef(BaseModel):
    storage: str = Field(..., min_length=1, max_length=32)
    uri: str = Field(..., min_length=1, max_length=1024)
    meta: dict[str, Any] = Field(default_factory=dict)


class TaskSubmitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue: str = Field(..., min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9)
    delay_seconds: int = Field(default=0, ge=0)
    run_at_ms: int | None = Field(default=None, ge=0)
    max_retries: int = Field(default=3, ge=0, le=20)
    lease_seconds: int = Field(default=60, ge=1, le=86400)
    idempotency_key: str | None = Field(default=None, max_length=128)
    business_id: str | None = Field(default=None, min_length=1, max_length=64)
    trace_id: str | None = Field(default=None, min_length=1, max_length=36)


class TaskBatchSubmitRequest(BaseModel):
    tasks: list[TaskSubmitRequest] = Field(..., min_length=1, max_length=500)


class TaskSubmitResponse(BaseModel):
    task_id: str
    queue: str
    status: str
    deduplicated: bool = False
    business_id: str | None = None
    trace_id: str | None = None


class TaskPullRequest(BaseModel):
    queue: str = Field(..., min_length=1, max_length=64)
    worker_id: str = Field(..., min_length=1, max_length=128)
    batch_size: int = Field(default=10, ge=1, le=100)


class PulledTask(BaseModel):
    task_id: str
    queue: str
    priority: int
    payload: dict[str, Any]
    retry_count: int
    max_retries: int
    lease_expire_at_ms: int
    scheduled_at_ms: int
    lease_generation: int = 0
    trace_id: str | None = None
    trigger_event_id: str | None = None
    depth: int = 0
    step: str | None = None
    recipient_service: str | None = None
    artifacts: list[ArtifactRef] = Field(default_factory=list)


class TaskPullResponse(BaseModel):
    tasks: list[PulledTask]


class TaskHeartbeatRequest(BaseModel):
    queue: str = Field(..., min_length=1, max_length=64)
    worker_id: str = Field(..., min_length=1, max_length=128)
    extend_seconds: int | None = Field(default=None, ge=1, le=86400)
    lease_generation: int = Field(ge=1)


class TaskHeartbeatResponse(BaseModel):
    task_id: str
    lease_expire_at_ms: int
    lease_generation: int = 0


class EmitEventPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: str = Field(..., min_length=1, max_length=64)
    business_id: str | None = Field(default=None, min_length=1, max_length=64)
    business_request_id: str | None = Field(default=None, max_length=128)
    summary: dict[str, Any] = Field(default_factory=dict)
    artifacts: list[ArtifactRef] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)


class TaskAckRequest(BaseModel):
    queue: str = Field(..., min_length=1, max_length=64)
    worker_id: str = Field(..., min_length=1, max_length=128)
    duration_ms: int | None = Field(default=None, ge=0)
    summary: dict[str, Any] = Field(default_factory=dict)
    artifacts: list[ArtifactRef] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)
    lease_generation: int = Field(ge=1)
    receipt: dict[str, Any] | None = None
    emit_event: EmitEventPayload | None = None
    business_request_id: str | None = Field(default=None, max_length=128)
    suppress_default_event: bool = False


class TaskAckResponse(BaseModel):
    task_id: str
    status: str
    lease_generation: int | None = None
    replayed: bool = False
    event_id: str | None = None
    trace_id: str | None = None
    dispatch_count: int = 0


class TaskNackRequest(BaseModel):
    queue: str = Field(..., min_length=1, max_length=64)
    worker_id: str = Field(..., min_length=1, max_length=128)
    error_code: str = Field(default="EXECUTION_ERROR", max_length=64)
    error_message: str = Field(default="", max_length=4096)
    retryable: bool = True
    lease_generation: int = Field(ge=1)


class TaskNackResponse(BaseModel):
    task_id: str
    outcome: str
    retry_count: int
    next_run_at_ms: int | None = None


class TaskRetryRequest(BaseModel):
    payload: dict[str, Any] | None = None
    priority: int | None = Field(default=None, ge=0, le=9)
    delay_seconds: int = Field(default=0, ge=0)


class DlqBatchRetryRequest(BaseModel):
    task_ids: list[str] | None = Field(default=None, max_length=500)
    limit: int = Field(default=100, ge=1, le=500)


class DlqRetryAllResponse(BaseModel):
    queue: str
    retried_count: int
    skipped_count: int


class TaskDeleteResponse(BaseModel):
    task_id: str
    queue: str
    status: str


class DlqBatchDeleteRequest(BaseModel):
    task_ids: list[str] | None = Field(default=None, max_length=500)
    limit: int = Field(default=100, ge=1, le=500)


class DlqBatchDeleteResponse(BaseModel):
    deleted_count: int
    skipped_count: int
    deleted_task_ids: list[str]


class QueuePurgeResponse(BaseModel):
    queue: str
    deleted_count: int
    skipped_running_count: int


class TaskDetailResponse(BaseModel):
    task_id: str
    queue: str
    priority: int
    status: str
    payload: dict[str, Any]
    receipt: dict[str, Any] | None = None
    retry_count: int
    dlq_retry_count: int = 0
    worker_id: str | None = None
    scheduled_at_ms: int
    pulled_at_ms: int | None = None
    finished_at_ms: int | None = None
    created_at: datetime | None = None
    source: str
    business_id: str | None = None
    lease_generation: int = 0
    trace_id: str | None = None
    trigger_event_id: str | None = None
    depth: int = 0
    recipient_service: str | None = None
    step: str | None = None
    rerun_of_task_id: str | None = None


class TaskListResponse(BaseModel):
    items: list[TaskDetailResponse]
    next_cursor: str | None = None


QueueType = Literal["task", "event", "cron"]


class QueueStatsResponse(BaseModel):
    queue: str
    queue_type: QueueType = "task"
    ready_count: int
    running_count: int
    dlq_count: int
    worker_count: int
