# Design: Python Worker SDK 适配 Task 与 Event 统一模型

## 1. 依赖前提

本 change 依赖 `unify-task-event-model` 提供的 `/api/v1/events`、`/api/v1/events/batch`、`/api/v1/traces/{trace_id}` 以及更新后的 `/api/v1/tasks` 与 `/api/v1/tasks/{task_id}/ack` 契约。

## 2. `SchedulerClient` 接口设计（`client.py`）

1. **自驱事件上报**：
   - `emit_event(event_type, *, summary=None, artifacts=None, extra=None, business_id=None, business_request_id=None, idempotency_key=None, recipient_services=None) -> EventEmitResult`
   - `emit_events_batch(events: Sequence[EventEmitItem | dict]) -> list[EventEmitResult]`（映射至 `POST /api/v1/events/batch`）。
2. **统一任务提交与回执**：
   - `submit_task(queue, payload, ...)` 与 `submit_tasks_batch(...)` 统一按 `queue` 提交。
   - `ack_task(task_id, *, queue, worker_id, lease_generation, duration_ms=None, receipt=None, emit_event=None)`：将可选 `emit_event` 序列化至请求体。
3. **查询接口**：
   - `get_event(event_id)`、`get_event_deliveries(event_id)`、`get_trace(trace_id)`。

## 3. `Worker` 与 `Task` 简化设计（`worker.py`）

1. **`Task` 字段调整**：
   - 移除 `task_kind`、`source_task_id`、`completion_id` 特殊分支。
   - 保留通用字段及 `trace_id: str | None`、`trigger_event_id: str | None`、`depth: int`、`step: str | None`、`recipient_service: str | None`、`artifacts: list[dict[str, Any]]`。
2. **Handler 返回值约定**：
   - 定义可选数据类 `EmitEvent(event_type, summary=..., artifacts=..., extra=..., recipient_services=...)`（通过 `__init__.py` 导出）。
   - 若 handler 返回 `None` 或普通 `dict`（不含 `emit_event`），视为纯执行完成并写入 `receipt`，不发射事件；
   - 若 handler 返回 `EmitEvent` 实例或 `{"emit_event": {...}, "receipt": {...}}`，`Worker` 自动将 `emit_event` 透传给 `ack_task`，触发下游订阅派发。

## 4. 验证方案

- 更新 `tests/test_worker_sdk.py`（基于 `httpx.MockTransport` 或测试客户端）：
  1. 验证 `emit_event` 与 `emit_events_batch` 请求体、幂等字段与响应解析。
  2. 验证 `Worker` 消费无后续事件的普通任务与消费上游事件派发任务并回传 `EmitEvent` 的两种模式。
  3. 运行 `pytest tests/test_worker_sdk.py` 与 `ruff check`。
