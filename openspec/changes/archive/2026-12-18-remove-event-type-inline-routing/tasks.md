# Tasks: remove-event-type-inline-routing

- [x] 1.1 更新 `app/models/tables.py` 移除 `EventTypeConfigRecord` 的 `default_services` / `shared_grants` 列及 `EventKafkaOutbox.dispatch_kind` 的 `shared` 注释，并创建 Alembic 迁移 `alembic/versions/0013_remove_event_type_inline_routing.py`。
- [x] 1.2 精简 `app/core/delivery_config.py`，移除 `RecipientRule`、`default_services`、`shared_grants`、`configured_recipients`、`validate_recipients` 及 `shared_grants` 队列扫描逻辑。
- [x] 1.3 简化 `app/core/subscriptions.py` 中的 `snapshot_recipients` 与 `snapshot_recipient_deliveries`，仅读取已启用的 `EventSubscription`。
- [x] 1.4 更新 `app/schemas/events.py` 与 `app/schemas/tasks.py`，移除 `EventEmitRequest` 与 `EmitEventPayload` 的 `recipient_services` 字段。
- [x] 1.5 更新 `app/services/dispatcher.py`（及 `app/services/delivery_dispatcher.py` 如涉及），移除 `recipient_services` 校验/透传以及 `dispatch_kind="shared"` 的 `EventKafkaOutbox` 写入分支。
- [x] 1.6 更新 `app/api/v1/event_types.py`、`app/api/v1/queues.py` 与 `app/admin.py`，移除 `default_services`、`shared_grants` 的 API 字段、`_involves_kafka` 规则检查、队列交付模式统计分支与 CLI 参数。
- [x] 1.7 更新 Python SDK（`sdk/python/coffee_scheduler_worker/client.py`、`kafka_consumer.py`、`README.md`），移除 `recipient_services` 与 `dispatch_kind == "shared"` 处理逻辑。
- [x] 1.8 清理 Web 前端（`web/src/api/event-types.ts`、`EventTypeDrawer.tsx`、`EventTypesPage.tsx`、`zh-CN.json`、`en-US.json`），并删除 `web/src/features/event-types/RecipientRulesEditor.tsx`。
- [x] 1.9 更新并清理受影响的后端单元测试（`tests/`）与 SDK 测试，补充校验移除字段后的行为断言。
- [x] 1.10 同步更新 `docs/zh/` 与 `docs/en/` 中涉及 `default_services` / `shared_grants` / `recipient_services` 的文档说明。
- [x] 1.11 运行验证：`pytest -q`、`ruff check app/ tests/`，以及在 `web/` 下运行 `npm run typecheck && npm run build`，确认全部通过。
