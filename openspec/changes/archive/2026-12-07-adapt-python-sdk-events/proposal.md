# Change: Python Worker SDK 适配 Task 与 Event 统一模型

## Why

在服务端完成 `unify-task-event-model` 重构后，Python Worker SDK（`sdk/python/coffee_scheduler_worker`）仍保留着旧版的 `task_kind`（`source` / `processing`）分支逻辑与仅面向任务拉取的客户端接口，既无法支持自驱采集服务直接调用 `emit_event` / `emit_events_batch` 上报结果，也无法让普通 Worker 在完成处理后顺带发射下游事件实现多层串联。

## What Changes

- **客户端新增事件与链路接口（`SchedulerClient`）**：
  - 新增 `emit_event(...)` 对接 `POST /api/v1/events` 与 `emit_events_batch(...)` 对接 `POST /api/v1/events/batch`（供自驱采集服务单条或批量上报）。
  - 新增 `get_event(event_id)`、`get_event_deliveries(event_id)`、`get_trace(trace_id)` 查询方法。
  - 简化 `submit_task(...)` 与 `submit_tasks_batch(...)` 为纯队列提交语义（移除 `task_type` 与 `queue` 二选一分支）。
  - 更新 `ack_task(...)` 支持可选 `emit_event` 参数（包含 `event_type`、`summary`、`artifacts`、`extra`、`recipient_services`）并解析返回的 `event_id`、`trace_id` 与 `dispatch_count`。
- **简化 `Task` 模型与 `Worker` 运行循环**：
  - 更新 `Task` 数据结构，移除 `task_kind`、`source_task_id`、`completion_id`、`processing_result` 区分，暴露 `trace_id`、`trigger_event_id`、`depth`、`step`、`recipient_service`、`artifacts`。
  - 新增轻量的 `EmitEvent` 返回辅助结构（同时兼容字典返回 `{"emit_event": {...}}`），使任意 Worker 既可作为无后续事件的终态消费者，也可作为中间层处理器在 ACK 时发射新事件。
- **示例与文档更新**：
  - 在 `examples/` 与 `sdk/python/README.md` 补充“自驱采集批量上报 `feed.raw` → 并行 ETL（ACK 再发射 `feed.cleaned`）与质检”的完整示例。

## 不包含 / Non-goals

- 不修改服务端 API、数据库模型或调度器引擎（由 `unify-task-event-model` 负责）。
- 不修改 Web 管理台前端代码或 E2E 页面测试（由 `adapt-web-ui-events` 负责）。
- 不新增非 Python 语言（如 Go / TypeScript）的 Worker SDK。

## Impact

- 涉及 `sdk/python/coffee_scheduler_worker/client.py`、`sdk/python/coffee_scheduler_worker/worker.py`、`sdk/python/coffee_scheduler_worker/__init__.py`、`sdk/python/README.md`、`examples/` 与 `tests/test_worker_sdk.py`。
