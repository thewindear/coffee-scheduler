# Tasks

## 1. 数据模型、迁移与元数据缓存

- [x] 1.1 在 `app/models/tables.py` 的 `QueueRecord` 新增可空字段 `default_event_type: Mapped[str | None]`（带中文注释），并创建 Alembic 迁移 `alembic/versions/0011_add_queue_default_event_type.py`；验证 `alembic upgrade head --sql` 与 SQLite 升降级测试通过。
- [x] 1.2 在 `app/core/metadata_cache.py` 新增 `"queue_bindings"` 分区及主动失效支持，在 `app/core/delivery_config.py` 提供基于 `MetadataCache` 与 MySQL 回源的 `get_queue_binding(...)` 查询辅助函数；验证缓存命中、MySQL 回源与失效测试通过。

## 2. 管理端队列/事件绑定与安全校验

- [x] 2.1 在 `app/api/v1/queues.py`（`QueueCreateRequest`、`QueueUpdateRequest`、`AdminQueueResponse`）与 `app/api/v1/event_types.py`（`EventTypeConfigResponse`）中支持 `default_event_type`、`missing_event_emit_services`、`default_event_delivery_modes`（`"kafka"` / `"queue"`）及 `bound_queues` / `delivery_modes`；校验绑定时 `business_id` 非空且 `(business_id, default_event_type)` 存在，修改/清空 `business_id` 时保护已有绑定，并在绑定后发布 `queue_bindings` 缓存失效与检查 `pull` 服务是否缺少 `event_emit` 权限。
- [x] 2.2 在 `app/api/v1/event_types.py` 的 `delete_event_type_config` 中增加引用检查，若存在队列绑定该 `(business_id, event_type)` 则返回 `409 Conflict`；在 `app/api/v1/queues.py` 与 `app/api/v1/subscriptions.py` 中拦截队列默认事件与 `queue` 模式订阅之间的直接自环。
- [x] 2.3 在 `tests/` 中新增或扩展队列与事件绑定管理测试，覆盖正常绑定、缺 `business_id`/不存在事件拦截、修改 `business_id` 保护、删除事件 `409` 拦截、直接自环拦截与 `missing_event_emit_services` 告警返回。

## 3. ACK 自动发射事件核心逻辑与测试

- [x] 3.1 在 `app/schemas/tasks.py` 的 `TaskAckRequest` 中新增 `suppress_default_event: bool = False` 与 `business_request_id: str | None = None`。
- [x] 3.2 更新 `app/services/dispatcher.py` 的 `ack_task` 与 `_require_same_ack`：按 `emit_event` 覆盖 > `suppress_default_event` 跳过 > `default_event_type` 自动触发优先级解析；映射 `summary`（空时回退 `receipt`）、`artifacts`、`extra`、`business_request_id`；保持严格 `pull` + `event_emit` 双校验与 `max_event_depth` 校验；对 `enabled=False` 的默认事件实现 ACK 成功并跳过发射；保证 `receipt_hash` 仅基于原始请求及重放按 `source_task_id` 安全查询。
- [x] 3.3 编写并运行后端测试，验证自动触发（含 Kafka + Redis 混合扇出）、`emit_event` 覆盖、`suppress_default_event` 跳过、403 缺权限拒绝、`enabled=False` 优雅跳过、配置变更后 ACK 幂等重放与 `max_event_depth` 422 拦截。

## 4. Python SDK `TaskResult` 适配与测试

- [x] 4.1 在 `sdk/python/coffee_scheduler_worker/client.py`、`worker.py` 与 `__init__.py` 中新增 `TaskResult` 数据类，扩展 `SchedulerClient.ack` 与 `Worker` `resolve_result` 以支持 `business_request_id` 与 `suppress_default_event`。
- [x] 4.2 补充 Python SDK 单元测试（`tests/test_worker_app.py` 等），验证 handler 返回 `TaskResult`（含 `suppress_default_event=True`）时 `Worker` 与 `SchedulerClient.ack` 的请求载荷组装正确。

## 5. Web 管理后台 UI 与双语适配

- [x] 5.1 更新 `web/src/api/queues.ts`、`web/src/api/event-types.ts` 类型定义与 `web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json` 文案，增加默认事件类型、来源队列、`Kafka` / `Redis 队列` 投递通道及权限缺失告警双语 key。
- [x] 5.2 更新 `web/src/features/queues/QueueFormDialog.tsx`、`web/src/features/queues/QueuesPage.tsx` 与 `web/src/features/event-types/EventTypesPage.tsx`：队列页支持按 `business_id` 选择/清空 `default_event_type`、展示绑定事件与 `Kafka` / `Redis 队列` 标签及订阅跳转入口、展示 `missing_event_emit_services` 告警；事件页反向展示 `bound_queues` 与投递通道标签；验证 `tsc --noEmit` 与 `vite build` 成功。

## 6. 端到端回归验证

- [x] 6.1 运行全量后端 pytest 测试套件（`.venv/bin/pytest`）确认无回归失败。
- [x] 6.2 运行前端类型检查与构建（`web/node_modules/.bin/tsc -p web/tsconfig.app.json --noEmit && web/node_modules/.bin/vite build web`）确认零报错。
