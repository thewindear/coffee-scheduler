# Change: 移除 Kafka 兼容派发机制

## Why

当前系统在模型、后台调度循环、管理接口、CLI 与 Web 管理台中保留了 `KafkaCompatPublisher`、`delivery_mode="kafka"`、`kafka_topic`、`kafka_handoff_confirmed` 与 `kafka_unknown_target_count` 等兼容过渡机制。实际上本项目并未接入真实 Kafka Broker（仅包含内存模拟 `InMemoryKafkaProducer`），且在统一 `Task + Event` Pull 模型下，即便下游需要写入 Kafka 也应由业务 Worker 拉取任务后自行写入（保留租约、重试与 DLQ 能力），而不应由调度器内核耦合推送。作为全新项目，移除这套无实际作用的 Kafka 兼容层可以简化数据库表结构、消除后台无效轮询并净化前端配置体验。

## What Changes

- **移除调度器内置 Kafka 发布器与后台轮询**：
  - 删除 `app/services/kafka_publisher.py`，并从 `app/main.py`、`app/services/scheduler_loop.py`、`app/worker_scheduler.py`、`app/services/dispatcher.py` 中移除 `KafkaCompatPublisher` 挂载与轮询逻辑。
- **精简数据模型、Schema、核心配置与 CLI**：
  - 移除 `event_subscriptions` 中的 `delivery_mode`、`kafka_topic` 列，以及 `delivery_dispatches` 中的 `delivery_mode`、`kafka_delivery_id`、`kafka_topic`、`kafka_published_at_ms` 列，并新增 Alembic 迁移脚本 `0008_remove_kafka_delivery.py`。
  - 移除 `app/core/delivery_config.py`（`RecipientRule`）与 `app/core/subscriptions.py` 中的 `delivery_mode`、`kafka_topic`、`kafka_handoff_confirmed` 校验与分支；简化 `app/api/v1/subscriptions.py`、`app/admin.py` 与 `app/schemas/delivery.py`（移除 `kafka_published_count`、`kafka_failed_count`、`kafka_unknown_target_count` 与 `KAFKA_PUBLISHED` 状态统计）。
- **清理 Web 管理台 Kafka 选项与指标**：
  - 更新 `web/src/api/`（`event-types.ts`、`subscriptions.ts`、`deliveries.ts`）、`web/src/features/event-types/`（`RecipientRulesEditor.tsx`、`EventTypeDrawer.tsx`）、`web/src/features/dashboard/DashboardPage.tsx`、`web/src/components/common/StatusBadge.tsx` 及 `web/src/i18n/`（`zh-CN.json`、`en-US.json`），移除所有 Kafka 交付模式表单项、交接确认开关与统计卡片。
- **更新测试与文档**：
  - 清理 `tests/` 中针对 `InMemoryKafkaProducer` / `delivery_mode="kafka"` 的测试并补充纯 Pull 派发断言；更新 `README.md`、`README.en.md` 与 `docs/` 中提及 Kafka 订阅模式的描述。

## 不包含 / Non-goals

- 不禁止业务方在自己的 Worker 处理逻辑中自行写入外部 Kafka，也不影响 `artifacts` 中携带 `storage="kafka"` 等外部引用。
- 不修改 `Task + Event` 核心调度生命周期（`enqueue -> pull -> heartbeat -> ack/nack`）、`emit_event`、`trace_id` 链路追踪或单步补跑能力。
- 不为旧 `delivery_mode="kafka"` 请求字段保留向后兼容垫片（全新项目直接移除，显式传未知字段按 Pydantic `extra="forbid"` 返回 `422`）。

## Impact

- 涉及后端：`app/models/tables.py`、`alembic/versions/0008_remove_kafka_delivery.py`、`app/services/kafka_publisher.py`（删除）、`app/services/delivery_dispatcher.py`、`app/services/scheduler_loop.py`、`app/worker_scheduler.py`、`app/services/dispatcher.py`、`app/main.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/api/v1/subscriptions.py`、`app/schemas/delivery.py`、`app/admin.py`。
- 涉及前端：`web/src/api/`、`web/src/features/event-types/`、`web/src/features/dashboard/`、`web/src/components/common/StatusBadge.tsx`、`web/src/i18n/`。
- 涉及测试与文档：`tests/`、`README.md`、`README.en.md`、`docs/`。
