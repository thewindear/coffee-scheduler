## MODIFIED Requirements

### Requirement: Python SDK 支持自驱单条与批量事件上报

`SchedulerClient` SHALL 提供 `emit_event` 与 `emit_events_batch` 方法分别调用 `POST /api/v1/events` 与 `POST /api/v1/events/batch`，并支持传入 `idempotency_key`、`summary`、`artifacts` 与 `extra`，返回包含 `event_id`、`trace_id`、`dispatch_count` 与 `deduplicated` 的结构化结果。

#### Scenario: 自驱采集服务通过 SDK 批量上报事件
- **WHEN** 采集服务调用 `await client.emit_events_batch([...])` 提交一批 `feed.raw` 事件
- **THEN** SDK 向 `/api/v1/events/batch` 发送单次批量请求并正确解析每条事件的 `event_id`、`trace_id` 与 `deduplicated` 状态。
