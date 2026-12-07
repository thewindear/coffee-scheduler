# Proposal: 新增事件结果 Kafka 订阅交付与配置下发

## Why

在多业务方消费同一采集或处理事件结果的场景下（如服务 A、B 同时订阅同一事件），业务方希望通过 Kafka 各自独立消费结果，避免所有下游都依赖平台队列 Pull；同时存在调度服务与业务方跨局域网部署的情况，希望业务方无需在本地维护任何 Kafka 或 Redis 配置，由平台统一绑定连接参数并按服务身份安全下发给 SDK，同时保留消费状态可观测性与单步定向补跑能力。

## What Changes

- **双模式事件订阅（`queue` 与 `kafka` 并存）**：
  - `event_subscriptions` 支持 `delivery_mode`（`queue` | `kafka`，默认 `queue`）。`kafka` 模式下同一 `(business_id, event_type)` 共享 Kafka Topic，平台为每个 `(recipient_service, step)` 分配独立 `kafka_group_id`（默认 `cs.{business_id}.{recipient_service}.{step}`），且不占用 `subscription_queues`。
  - 保留普通任务调度（Redis Pull）与现有 `queue` 模式订阅行为，同一事件可同时存在 Pull 与 Kafka 订阅方。
- **事件类型 Kafka Topic 映射与兜底创建**：
  - `event_type_configs` 新增可选 `kafka_topic`（未配置时按规范 `cs.events.{business_id}.{event_type}` 生成）。
  - 开通某事件首条 Kafka 订阅时，平台尝试通过 Kafka Admin 检测并兜底创建 Topic（若无权限或关闭自动创建则明确提示运维预建）。
- **服务级 Kafka 消费配置绑定与安全存储**：
  - 新增 `service_kafka_configs` 表及管理端 API/CLI，允许管理员按服务分别绑定内网或跨局域网公网 `bootstrap_servers`、`security_protocol`、`sasl_mechanism`、`sasl_username`、`sasl_password`（对称加密存库，管理接口脱敏返回）与可选 `ssl_ca_pem`。
- **SDK 运行时配置下发接口**：
  - 新增 `GET /api/v1/sdk/kafka-config`，凭服务 Bearer Token 鉴权，解密返回该服务绑定的 Kafka 连接参数、配置版本号（供轮询热更新）及该服务当前已启用的 Kafka 订阅清单（`business_id`、`event_type`、`topic`、`group_id`、`step`）。
- **事件级 Kafka Outbox 可靠发布与定向补跑**：
  - 同一事件存在多个 Kafka 订阅时仅向共享 Topic 写入一次，通过事件级 Outbox 与后台 `DeliveryDispatcher` 轮询可靠发布，并将对应 `delivery_dispatches` 推进至 `KAFKA_PUBLISHED`。
  - 定向 Rerun 与按需共享（`shared_grants`）向共享 Topic 投递时在 Kafka Header 携带目标服务、目标步骤与 `dispatch_id`（`x-cs-dispatch-kind`、`x-cs-target-service`、`x-cs-target-step`、`x-cs-dispatch-id`），供消费端精准过滤。
- **SDK 异步微批消费回执与可观测性**：
  - 新增 `POST /api/v1/events/kafka-receipts/batch`，接收 SDK 批量上报的消费结果（`CONSUMED` / `FAILED`、耗时、错误摘要与可选回执），更新 `delivery_dispatches` 状态并纳入 Trace 查询、交付统计（`DeliveryStats`）与 Prometheus 指标。

## Capabilities

### New Capabilities
- `kafka-event-delivery`: 事件结果 Kafka 共享 Topic 发布、双交付模式订阅、服务级跨网消费配置绑定与 SDK 下发、Header 定向补跑路由及异步微批消费回执追踪。

### Modified Capabilities
<!-- 本变更与现有 `result-delivery`（HTTP Pull 交付）保持正交并存，不修改其现有需求。 -->

## 不包含 / Non-goals

- 不包含 Python SDK Kafka 消费端实现（拆分至后续 `add-sdk-kafka-consumer`）。
- 不包含 Web 管理台 UI 适配（拆分至后续 `adapt-web-ui-kafka-subscriptions`）。
- 不自动调用 Kafka Admin API 创建/删除 SCRAM 用户或 ACL（由管理员手动绑定服务级 Kafka 地址与账密）。
- 不支持生产端多 Kafka 集群路由（平台生产端对接单一 Kafka 集群配置）。
- 不改变普通任务调度（Redis Pull）及现有 `queue` 模式订阅行为。

## Impact

- **数据模型与迁移**：`app/models/tables.py`、`alembic/versions/0009_add_kafka_event_delivery.py`。
- **核心配置、加密与订阅逻辑**：`app/core/config.py`、`app/core/crypto.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/core/metadata_cache.py`、`app/core/metrics.py`。
- **调度与派发引擎**：`app/services/kafka_publisher.py`、`app/services/delivery_dispatcher.py`、`app/services/dispatcher.py`、`app/services/scheduler_loop.py`。
- **API 与 CLI**：`app/api/v1/services.py`、`app/api/v1/event_types.py`、`app/api/v1/subscriptions.py`、`app/api/v1/events.py`、`app/api/v1/sdk.py`、`app/schemas/delivery.py`、`app/main.py`、`app/admin.py`。
- **测试**：`tests/` 新增与更新相关单元及集成测试；`pyproject.toml` 按需增加加密/Kafka 客户端可选或运行时依赖。
