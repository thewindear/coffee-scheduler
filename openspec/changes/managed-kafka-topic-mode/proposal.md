# Proposal

## Why

云托管 Kafka（如 AWS MSK、Confluent Cloud、阿里云/腾讯云 CKafka 等）通常限制或禁止客户端通过 Kafka Admin API 执行写操作（`create_topics`、`create_partitions`）。当前调度系统虽然提供了 `KAFKA_AUTO_CREATE_TOPICS` 开关，但 `PUT /api/v1/event-types/{business_id}/{event_type}` 更新分区数时未受该开关约束仍会调用 `increase_partitions`，Topic 缺失报错未告知目标分区数，且 Web 管理台无法感知该模式以提前提醒管理员在云平台预创建 Topic，容易导致配置与云端不一致或运行时报错。

## What Changes

- 复用 `KAFKA_AUTO_CREATE_TOPICS=false` 作为外部托管/预创建 Topic 模式：禁止所有 Kafka Admin API 写操作（`create_topics`、`create_partitions`），保留只读校验（`list_topics`、`describe_topics`）。
- 保持调度系统统一的 Topic 命名规则（显式填写的 `kafka_topic`，或留空按 `cs.events.{business_id}.{event_type}` 自动生成）与目标分区数（显式填写的 `kafka_partitions`，或留空回退 `KAFKA_DEFAULT_PARTITIONS`），避免手动命名混乱。
- 在 `KAFKA_AUTO_CREATE_TOPICS=false` 模式下：
  - 创建首条 `kafka` 模式订阅或保存包含 Kafka 配置/规则（`kafka_topic`、`kafka_partitions`，或 `default_services`/`shared_grants` 中存在 `delivery_mode="kafka"`）的 EventType 时，若目标 Topic 不存在，立即拒绝并返回明确报错，指出需在云 Kafka 平台创建的 Topic 名称与分区数。
  - 若目标 Topic 已存在且 EventType 填写的 `kafka_partitions` 与云端实际分区数不一致，返回 HTTP 400 提醒核对，不自动扩分区。
  - 纯 `queue` 模式的 EventType 保持不受影响。
- 通过 `GET /api/v1/auth/me` 向前端暴露 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions`。
- 当 `kafka_auto_create_topics=false` 时，在 Web 管理台的 EventType 编辑抽屉与新建订阅弹窗展示最终生效的 Topic 名称、目标分区数预览及醒目红色提示，并补齐中英文 i18n 与 `.env.example` / `README*.md` 文档说明。

## Capabilities

### New Capabilities

### Modified Capabilities

- `kafka-event-delivery`: 补齐 `KAFKA_AUTO_CREATE_TOPICS=false` 模式下的 Topic 存在性校验、分区数一致性校验、可操作报错信息（含目标 Topic 与分区数），以及通过 `GET /api/v1/auth/me` 向前端暴露 Kafka Topic 管理配置。
- `web-ui-kafka-subscriptions`: 在 `kafka_auto_create_topics=false` 模式下，于 EventType 编辑抽屉与新建订阅弹窗展示生效 Topic 与分区数预览及醒目红色提示，并覆盖中英文 i18n 文案。

## 不包含 / Non-goals

- 不接入任何云厂商 OpenAPI 或 SDK（如 AWS MSK、阿里云、腾讯云 CKafka、Confluent REST API）自动创建 Topic 或扩分区。
- 不引入外部 Webhook 或第三方编排器来代建 Topic。
- 不禁用只读 Kafka Admin API 元数据检查（`list_topics` / `describe_topics`）。
- 不修改默认 Topic 命名规则 `cs.events.{business_id}.{event_type}`，也不改动仅操作数据库的 `app/admin.py` CLI。

## Impact

- **后端**：`app/services/kafka_publisher.py`、`app/api/v1/event_types.py`、`app/core/subscriptions.py`、`app/api/v1/subscriptions.py`、`app/api/v1/auth.py`
- **前端**：`web/src/api/auth.ts`、`web/src/features/event-types/EventTypeDrawer.tsx`、`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`、`web/src/i18n/locales/zh-CN.json`、`web/src/i18n/locales/en-US.json`
- **文档与测试**：`.env.example`、`README.md`、`README.en.md` 及对应前后端单测/API 测试
