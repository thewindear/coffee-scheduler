## 1. 数据模型与迁移

- [x] 1.1 更新 `app/models/tables.py`：重构 `TaskRecord`（移除 `task_kind`/`source_task_id`/`processing_result` 限制，增加 `trace_id`/`trigger_event_id`/`depth`/`step`/`recipient_service`），将 `TaskCompletion`、`TaskTypeConfigRecord`、`ResultSubscription`、`DeliveryDispatch` 演进为 `EventRecord`、`EventTypeConfigRecord`、`EventSubscription`、`DeliveryDispatch`（关联 `event_id` 与 `trace_id`）。
- [x] 1.2 新增 Alembic 迁移脚本，更新表结构、外键/唯一索引（含 `uk_event_source_task`、`uk_event_idempotency`、`idx_task_trace_created`、`idx_event_trace`）。
- [x] 1.3 更新 `app/core/config.py`，新增 `max_event_depth`（默认 `8`）等配置项。

## 2. 权限、缓存与订阅配置

- [x] 2.1 更新 `app/core/access.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py` 与 `app/core/metadata_cache.py`，支持无队列绑定的 `EventTypeConfig` 与按 `event_type` 匹配的 `EventSubscription` 无锁缓存读取及 Pub/Sub 失效。
- [x] 2.2 更新管理端 Schema 与路由（`/api/v1/admin/event-types`、`/api/v1/admin/subscriptions`），移除 `task_type` 对 `queue` 的强绑定校验。

## 3. 事件发射与统一调度热路径

- [x] 3.1 重构 `app/services/dispatcher.py`：`submit_task` / `submit_batch` 统一按 `queue` 提交 `Task`（初始化 `trace_id` 与 `depth=0`），移除 `task_kind` 三分法分支。
- [x] 3.2 抽取无锁公共事件发射逻辑 `_emit_event_in_tx`，实现 `emit_event` 与单事务批量 `emit_events_batch`（支持 `idempotency_key` 幂等去重与 `409` 内容冲突检测）。
- [x] 3.3 更新 `ack_task` 支持可选 `emit_event` 载荷，自动继承 `trace_id`、关联 `parent_event_id` 与 `source_task_id`，并强制执行 `max_event_depth` 防环拦截。
- [x] 3.4 新增 `app/schemas/events.py` 与 `app/api/v1/events.py`（提供 `POST /events`、`POST /events/batch`、`GET /events/{event_id}`、`GET /traces/{trace_id}` 等端点）。

## 4. 后台派发、追踪与单步补跑

- [x] 4.1 更新 `app/services/delivery_dispatcher.py` 与 `app/services/flusher.py`：`DeliveryDispatcher` 基于 `EventRecord` 批量派发统一 `Task` 并写入 `trace_id`/`trigger_event_id`/`depth`；适配统一 `Task` 的运行态异步刷盘与对账逻辑。
- [x] 4.2 更新产物查询、派发追踪与单步补跑接口（`/events/{event_id}/deliveries`、`/events/{event_id}/artifacts`、`/events/{event_id}/deliveries/{svc}/{step}/rerun`），兼容自驱事件与任务发射事件。

## 5. 测试与验收

- [x] 5.1 补充并更新 `tests/` 下单元测试与并发集成测试，覆盖自驱单条/批量上报、幂等去重与冲突、多层 DAG 串联与并行扇出、`max_event_depth` 防环、单步补跑与 `trace_id` 查询。
- [x] 5.2 运行 `pytest` 与 `ruff check`，确认全部测试与静态检查通过。
