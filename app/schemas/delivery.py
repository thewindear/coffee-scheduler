from typing import Any

from pydantic import BaseModel, Field


class TargetTaskTrace(BaseModel):
    task_id: str
    status: str
    retry_count: int
    worker_id: str | None = None
    rerun_of_task_id: str | None = None
    receipt: dict[str, Any] | None = None
    finished_at_ms: int | None = None


class DispatchTraceItem(BaseModel):
    dispatch_id: str
    event_id: str
    trace_id: str
    recipient_service: str
    step: str
    target_queue: str
    delivery_mode: str
    dispatch_kind: str
    status: str
    target_task_id: str | None = None
    parent_dispatch_id: str | None = None
    rerun_idempotency_key: str | None = None
    kafka_delivery_id: str | None = None
    kafka_topic: str | None = None
    kafka_published_at_ms: int | None = None
    last_error: str | None = None
    target_status: str = "UNKNOWN"
    target_task: TargetTaskTrace | None = None


class RerunStepRequest(BaseModel):
    idempotency_key: str = Field(..., min_length=1, max_length=128)
    priority: int | None = Field(default=None, ge=0, le=9)


class RerunStepResponse(BaseModel):
    dispatch_id: str
    target_task_id: str
    event_id: str
    trace_id: str
    recipient_service: str
    step: str
    status: str
    deduplicated: bool = False


class DeliveryStatsResponse(BaseModel):
    business_id: str | None = None
    recipient_service: str | None = None
    event_emitted_count: int
    target_succeeded_count: int
    target_failed_count: int
    auto_retry_count: int
    manual_rerun_count: int
    kafka_published_count: int
    kafka_failed_count: int
    kafka_unknown_target_count: int
    e2e_timeout_count: int


class BacklogSegment(BaseModel):
    count: int
    oldest_wait_ms: int


class DeliveryBacklogResponse(BaseModel):
    dispatch_pending: BacklogSegment
    target_ready: BacklogSegment
