## ADDED Requirements

### Requirement: Python SDK 提供 TaskResult 结果类以无事件名方式提交任务产出
`coffee_scheduler_worker` SHALL 新增 `TaskResult` 数据类（包含 `summary`、`artifacts`、`extra`、`business_request_id` 与 `suppress_default_event` 字段），`Worker` 的 handler 返回 `TaskResult` 时自动将其映射到 `SchedulerClient.ack` 对应的请求字段，使业务代码无需硬编码 `event_type` 即可触发队列绑定的默认事件或显式跳过默认事件；`SchedulerClient.ack` SHALL 同步支持 `business_request_id` 与 `suppress_default_event` 参数。

#### Scenario: 采集 Worker 返回 TaskResult 触发队列默认事件
- **WHEN** 采集 Worker 的 handler 返回 `TaskResult(summary={"items": 10}, artifacts=[...])`
- **THEN** `Worker` 调用 `SchedulerClient.ack` 将 `summary` 与 `artifacts` 提交给服务端而不传 `emit_event`，由服务端自动触发队列绑定的默认事件。

#### Scenario: 采集 Worker 返回 suppress_default_event=True 跳过默认事件
- **WHEN** 采集 Worker 的 handler 返回 `TaskResult(summary={"empty": True}, suppress_default_event=True)`
- **THEN** `Worker` 调用 `SchedulerClient.ack` 时携带 `suppress_default_event=True`，仅完成任务而不触发默认事件。
