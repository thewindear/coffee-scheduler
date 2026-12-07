from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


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
    delivery_mode: str = "queue"
    target_queue: str | None = None
    kafka_topic: str | None = None
    kafka_group_id: str | None = None
    kafka_published_at_ms: int | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    consumed_at_ms: int | None = None
    duration_ms: int | None = None
    receipt: dict[str, Any] | None = None
    dispatch_kind: str
    status: str
    target_task_id: str | None = None
    parent_dispatch_id: str | None = None
    rerun_idempotency_key: str | None = None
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
    e2e_timeout_count: int
    kafka_published_count: int = 0
    kafka_consumed_count: int = 0
    kafka_failed_count: int = 0


class KafkaReceiptItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(..., min_length=1, max_length=36)
    step: str = Field(..., min_length=1, max_length=64)
    dispatch_id: str | None = Field(default=None, min_length=1, max_length=36)
    status: Literal["CONSUMED", "FAILED"]
    consumed_at_ms: int | None = Field(default=None, ge=0)
    duration_ms: int | None = Field(default=None, ge=0)
    error_message: str | None = Field(default=None, max_length=512)
    receipt: dict[str, Any] | None = None


class KafkaReceiptBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    receipts: list[KafkaReceiptItem] = Field(..., min_length=1, max_length=500)


class KafkaReceiptBatchResponse(BaseModel):
    updated_count: int
    deduplicated_count: int


class BacklogSegment(BaseModel):
    count: int
    oldest_wait_ms: int


class DeliveryBacklogResponse(BaseModel):
    dispatch_pending: BacklogSegment
    target_ready: BacklogSegment
