# Tasks: 移除 Kafka 兼容派发机制

- [x] 1. 移除 `app/services/kafka_publisher.py`，并清理 `app/main.py`、`app/services/scheduler_loop.py`、`app/worker_scheduler.py` 与 `app/services/dispatcher.py` 中的 `KafkaCompatPublisher` 引用与轮询
- [x] 2. 更新 `app/models/tables.py` 与 `alembic/versions/0008_remove_kafka_delivery.py`，移除 `event_subscriptions` 与 `delivery_dispatches` 中的 `delivery_mode` 及 `kafka_*` 列并调整索引
- [x] 3. 精简 `app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/services/delivery_dispatcher.py` 与 `app/schemas/delivery.py`，移除 `delivery_mode`、`kafka_handoff_confirmed` 与 `kafka_*_count` 统计逻辑
- [x] 4. 更新 `app/api/v1/subscriptions.py` 与 `app/admin.py`，移除 `delivery_mode` 与 `kafka_topic` 请求/CLI 参数
- [x] 5. 更新 `web/src/api/`（`event-types.ts`、`subscriptions.ts`、`deliveries.ts`）、`web/src/features/event-types/`（`RecipientRulesEditor.tsx`、`EventTypeDrawer.tsx`）、`web/src/features/dashboard/DashboardPage.tsx`、`web/src/components/common/StatusBadge.tsx` 与 `web/src/i18n/`
- [x] 6. 更新 `tests/` 中受影响的单元测试与集成测试，移除过时的 `InMemoryKafkaProducer` / `delivery_mode="kafka"` 测试用例并验证全量通过
- [x] 7. 更新 `README.md`、`README.en.md` 与 `docs/` 中提及 Kafka 订阅模式的说明，运行 `pytest -q`、`ruff check app/ tests/` 与 `npm run typecheck && npm run build` 验收
