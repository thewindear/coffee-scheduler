# Tasks

## 1. 数据模型与迁移

- [x] 1.1 在 `app/models/tables.py` 的 `EventTypeConfigRecord` 新增可空字段 `kafka_partitions: Mapped[int | None]`，并创建 Alembic 迁移 `alembic/versions/0010_add_event_type_kafka_partitions.py`；验证 `alembic upgrade head` 与 SQLite 测试库建表成功。
- [x] 1.2 在 `EventTypeConfig`（`app/core/delivery_config.py`）、`EventTypeUpsertRequest` / `EventTypeConfigResponse`（`app/api/v1/event_types.py`）及 `app/admin.py` 中支持 `kafka_partitions: int | None = Field(default=None, ge=1, le=128)`；验证传 `0` 或 `129` 时返回 422。

## 2. Kafka Topic 分区创建与在线扩容

- [x] 2.1 在 `app/services/kafka_publisher.py` 中扩展 `KafkaClientProtocol`、`AioKafkaClient` 与 `InMemoryKafkaClient`，支持查询已有 Topic 分区数及通过 `NewPartitions`（`create_partitions`）扩容分区；验证 `InMemoryKafkaClient` 单元测试通过。
- [x] 2.2 更新 `app/core/subscriptions.py`，在创建首条 Kafka 订阅时将 `cfg.kafka_partitions or settings.kafka_default_partitions` 传入 `kafka_client.ensure_topic(...)`；验证新建 Topic 使用了配置分区数。
- [x] 2.3 更新 `app/api/v1/event_types.py` 的 `put_event_type_config`，在 Topic 已存在且分区数调大时在线扩容、调小时返回 HTTP 400 拒绝、置 `null` 时保留已有分区；在 `tests/test_kafka_event_delivery.py` 中补充测试并验证通过。

## 3. 管理后台 UI 与国际化

- [x] 3.1 在 `web/src/api/event-types.ts` 的 `EventTypeConfigResponse` 与 `EventTypeUpsertRequest` 中新增 `kafka_partitions?: number | null`，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补充对应文案；验证 TypeScript 类型检查通过。
- [x] 3.2 在 `web/src/features/event-types/EventTypeDrawer.tsx` 新增可选数字输入框 `kafka_partitions`（`min=1`、`max=128`、默认占位提示 `3`），留空提交 `null`；验证表单回显、重置与提交载荷正确。
- [x] 3.3 在 `web/src/features/event-types/EventTypesPage.tsx` 表格中展示 `kafka_partitions`；验证 `tsc --noEmit` 与 `vite build` 成功。

## 4. 端到端验证

- [x] 4.1 运行 `.venv/bin/pytest tests/test_kafka_event_delivery.py`，确认全部测试通过。
- [x] 4.2 运行 `web/node_modules/.bin/tsc -p web/tsconfig.app.json --noEmit && web/node_modules/.bin/vite build web`，确认前端零报错。
