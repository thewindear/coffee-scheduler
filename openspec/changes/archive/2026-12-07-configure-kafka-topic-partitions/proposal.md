# Proposal: 按事件类型配置 Kafka Topic 分区数与在线扩容

## Why

目前所有自动创建的 Kafka 事件 Topic 都共用全局唯一配置 `KAFKA_DEFAULT_PARTITIONS`（默认 `3`），无法在控制面或后台管理面板中按事件类型指定分区数，也无法对已有 Topic 进行分区扩容。高吞吐事件类型需要更多分区（或随业务增长在线扩容），而低频事件类型可能只需要更少分区。

## What Changes

- **事件类型新增 `kafka_partitions` 配置**：在 `EventTypeConfigRecord`（`event_type_configs` 表）、`EventTypeConfig`、`EventTypeUpsertRequest`、`EventTypeConfigResponse` 及 CLI（`app/admin.py`）中新增可选字段 `kafka_partitions: int | None`（范围 `1..128`，`None` 时回退全局 `KAFKA_DEFAULT_PARTITIONS`，默认 `3`），并新增 Alembic 迁移 `0010_add_event_type_kafka_partitions.py`。
- **首次创建 Kafka 订阅时按配置建 Topic**：在 `app/core/subscriptions.py` 首次为某事件类型开通 `delivery_mode="kafka"` 订阅时，使用该事件类型的 `kafka_partitions`（未配置则回退全局默认值）调用 `ensure_topic` 创建 Topic。
- **支持已有 Topic 在线扩容与缩容拒绝**：通过 `PUT /api/v1/admin/event-types/{business_id}/{event_type}` 更新事件类型时，若解析出的 Topic 已在 Kafka Broker 存在：
  - 请求的 `kafka_partitions` 大于 Broker 当前分区数：调用 Kafka Admin `create_partitions`（`NewPartitions`）在线扩容。
  - 请求的 `kafka_partitions` 小于 Broker 当前分区数：返回 HTTP 400 拒绝并提示 Kafka 不支持缩减 Topic 分区。
- **管理后台 UI 适配**：在事件类型编辑抽屉（`EventTypeDrawer`）新增可选数字输入框 `kafka_partitions`（占位提示默认 `3`），并在事件类型列表（`EventTypesPage`）展示配置的分区数。

## Capabilities

### New Capabilities
- `kafka-event-delivery`: 按事件类型配置 Kafka Topic 分区数、首次订阅建 Topic 时应用分区数，以及已有 Topic 在线扩容与缩容拒绝能力。
- `web-ui-kafka-subscriptions`: 管理后台事件类型列表与编辑抽屉支持配置并展示 `kafka_partitions`。

### Modified Capabilities
<!-- 本变更涉及的能力目前均位于进行中的 change 内，openspec/specs/ 下暂无对应主规格。 -->

## 不包含 / Non-goals

- 不包含 Python SDK 消费端的多分区并发消费实现（拆分至独立 change `add-sdk-kafka-consumer-concurrency`）。
- 不支持按事件类型单独配置 Kafka `replication_factor`（继续使用全局 `settings.kafka_default_replication_factor`）。
- 不支持缩小或自动删除重建已有 Kafka Topic 以减少分区数。
- 不支持修改 `kafka_topic` 名称时的历史消息迁移或复制。

## Impact

- **数据模型与迁移**：`app/models/tables.py`、新增 `alembic/versions/0010_add_event_type_kafka_partitions.py`。
- **后端服务与接口**：`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/api/v1/event_types.py`、`app/services/kafka_publisher.py`、`app/admin.py`。
- **前端管理台**：`web/src/api/event-types.ts`、`web/src/features/event-types/EventTypeDrawer.tsx`、`web/src/features/event-types/EventTypesPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：`tests/test_kafka_event_delivery.py`（及相关事件类型分区测试）。
