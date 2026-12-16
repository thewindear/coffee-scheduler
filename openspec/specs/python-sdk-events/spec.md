# python-sdk-events Specification

## Purpose

定义 Python Worker SDK 围绕统一 Task + Event 模型的事件发射、任务确认附带事件及链路查询接口。

## Requirements

### Requirement: Python SDK 支持自驱单条与批量事件上报

`SchedulerClient` SHALL 提供 `emit_event` 与 `emit_events_batch` 方法分别调用 `POST /api/v1/events` 与 `POST /api/v1/events/batch`，并支持传入 `idempotency_key`、`summary`、`artifacts`、`extra` 与 `recipient_services`，返回包含 `event_id`、`trace_id`、`dispatch_count` 与 `deduplicated` 的结构化结果。

#### Scenario: 自驱采集服务通过 SDK 批量上报事件
- **WHEN** 采集服务调用 `await client.emit_events_batch([...])` 提交一批 `feed.raw` 事件
- **THEN** SDK 向 `/api/v1/events/batch` 发送单次批量请求并正确解析每条事件的 `event_id`、`trace_id` 与 `deduplicated` 状态。

### Requirement: Worker 统一消费并在 ACK 时按需发射事件

`Worker` 与 `Task` SHALL 移除 `source` 与 `processing` 分支差异，统一暴露 `trace_id`、`trigger_event_id`、`depth` 与 `artifacts`；handler 返回 `EmitEvent`（或等价 `emit_event` 字典）时，`Worker` MUST 在调用 `ack_task` 时将其作为 `emit_event` 载荷一并提交，未指定时则仅完成当前任务而不发射事件。

#### Scenario: 中间层 Worker 处理后通过返回值发射下游事件
- **WHEN** ETL Worker 的 handler 处理完 `Task` 后返回 `EmitEvent(event_type="feed.cleaned", summary=..., artifacts=...)`
- **THEN** `Worker` 调用 `ack_task` 时自动附带 `emit_event` 载荷，无需手动区分任务类型。

### Requirement: Python SDK 提供 TaskResult 结果类以无事件名方式提交任务产出
`coffee_scheduler_worker` SHALL 新增 `TaskResult` 数据类（包含 `summary`、`artifacts`、`extra`、`business_request_id` 与 `suppress_default_event` 字段），`Worker` 的 handler 返回 `TaskResult` 时自动将其映射到 `SchedulerClient.ack` 对应的请求字段，使业务代码无需硬编码 `event_type` 即可触发队列绑定的默认事件或显式跳过默认事件；`SchedulerClient.ack` SHALL 同步支持 `business_request_id` 与 `suppress_default_event` 参数。

#### Scenario: 采集 Worker 返回 TaskResult 触发队列默认事件
- **WHEN** 采集 Worker 的 handler 返回 `TaskResult(summary={"items": 10}, artifacts=[...])`
- **THEN** `Worker` 调用 `SchedulerClient.ack` 将 `summary` 与 `artifacts` 提交给服务端而不传 `emit_event`，由服务端自动触发队列绑定的默认事件。

#### Scenario: 采集 Worker 返回 suppress_default_event=True 跳过默认事件
- **WHEN** 采集 Worker 的 handler 返回 `TaskResult(summary={"empty": True}, suppress_default_event=True)`
- **THEN** `Worker` 调用 `SchedulerClient.ack` 时携带 `suppress_default_event=True`，仅完成任务而不触发默认事件。
