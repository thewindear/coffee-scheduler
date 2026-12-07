## 1. 客户端与数据模型适配

- [x] 1.1 更新 `sdk/python/coffee_scheduler_worker/client.py`，新增 `emit_event`、`emit_events_batch`、`get_event`、`get_event_deliveries`、`get_trace` 方法，并简化 `submit_task`/`submit_tasks_batch` 为纯队列提交。
- [x] 1.2 更新 `ack_task` 方法签名与请求体构造，支持可选 `emit_event` 参数并解析 `event_id`、`trace_id` 与 `dispatch_count`。

## 2. Worker 执行封装简化

- [x] 2.1 更新 `sdk/python/coffee_scheduler_worker/worker.py` 与 `__init__.py`，重构 `Task` 数据类（暴露 `trace_id`/`trigger_event_id`/`depth`/`artifacts`）并导出 `EmitEvent` 辅助类型。
- [x] 2.2 移除 `Worker` 内 `source` / `processing` 分支处理，支持 handler 返回普通回执或 `EmitEvent` 自动触发事件发射。

## 3. 示例、文档与测试

- [x] 3.1 更新 `examples/` 与 `sdk/python/README.md`，补充自驱批量上报与多层 ETL/质检流水线示例。
- [x] 3.2 更新 `tests/test_worker_sdk.py`，覆盖 `emit_event`、`emit_events_batch`、`EmitEvent` 透传 ACK 及多跳上下文解析。
- [x] 3.3 运行 `pytest tests/test_worker_sdk.py` 与 `ruff check`，确认全部通过。
