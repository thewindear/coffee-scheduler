# Proposal: Web 管理台适配 Kafka 订阅与配置管理

## Why

在后端 `add-kafka-event-delivery` 落地后，运维与业务管理员需要通过 Web 管理台可视化完成服务级跨局域网 Kafka 消费配置绑定、事件类型 `kafka_topic` 配置、双模式（`queue` / `kafka`）订阅管理，并在事件 Trace 详情与 Dashboard 监控页直观查看 Kafka 发布与消费回执状态（`KAFKA_PUBLISHED` / `CONSUMED` / `FAILED`）、消费耗时及触发单步定向补跑。

## What Changes

- **API 客户端与 TypeScript 类型扩展**：
  - 更新 `web/src/api/services.ts`、`event-types.ts`、`subscriptions.ts`、`deliveries.ts`、`events.ts`，对接服务 Kafka 配置绑定/清除、`kafka_topic`、双模式订阅及 Kafka 交付追踪与统计字段。
- **服务详情抽屉 Kafka 消费配置管理**：
  - 在 `web/src/features/services/ServiceDetailDrawer.tsx` 新增「Kafka 消费配置」面板，支持编辑与清除 `bootstrap_servers`、`security_protocol`、`sasl_mechanism`、`sasl_username`、`sasl_password`（脱敏显示与留空保持原值语义）及 `ssl_ca_pem`，并展示当前 `config_version`。
- **事件类型与订阅管理双模式适配**：
  - 在 `web/src/features/event-types/EventTypeDrawer.tsx` 与 `EventTypesPage.tsx` 支持配置与展示可选 `kafka_topic`。
  - 在 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 与 `SubscriptionsPage.tsx` 支持选择 `delivery_mode`（`queue` | `kafka`），按模式动态切换必填字段（`queue` 或 `kafka_group_id`），并在列表展示交付模式徽标与目标队列 / Topic + Group ID。
- **事件 Trace、单步补跑与 Dashboard 监控适配**：
  - 在 `web/src/components/common/StatusBadge.tsx`、`web/src/features/events/` 与 `web/src/features/dashboard/DashboardPage.tsx` 增加 `KAFKA_PUBLISHED`、`CONSUMED`、`FAILED` 状态徽标，展示消费耗时、错误信息与 Kafka 交付统计，并支持对 `kafka` 模式交付触发单步定向 Rerun。
- **中英双语国际化**：
  - 同步补全 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中的全部新增文案。

## Capabilities

### New Capabilities
- `web-ui-kafka-subscriptions`: Web 管理台服务 Kafka 接入绑定、事件类型 Topic 配置、双模式订阅管理及 Kafka 交付状态与统计展示。

### Modified Capabilities
<!-- 仅新增与扩展 UI 对接后端 Kafka 能力，不改动现有非 Kafka 页面的核心交互。 -->

## 不包含 / Non-goals

- 不修改后端 FastAPI 接口或数据库表结构（归属 `add-kafka-event-delivery`）。
- 不修改 Python SDK 代码（归属 `add-sdk-kafka-consumer`）。
- 不在前端集成 Kafka Broker 直连检测或 Consumer Group Lag 实时消费监控（仅展示平台 API 返回的交付与回执状态）。

## Impact

- **API 层**：`web/src/api/services.ts`、`event-types.ts`、`subscriptions.ts`、`deliveries.ts`、`events.ts`。
- **功能页面与组件**：`web/src/features/services/ServiceDetailDrawer.tsx`、`web/src/features/event-types/`、`web/src/features/subscriptions/`、`web/src/features/events/`、`web/src/features/dashboard/DashboardPage.tsx`、`web/src/components/common/StatusBadge.tsx`。
- **国际化与测试**：`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`、`e2e_tests/`。
