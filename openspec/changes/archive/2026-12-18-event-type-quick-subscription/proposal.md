# Proposal: 事件类型配置页支持查看与快捷添加订阅

## Why

当前在「事件类型配置（`/admin/event-types`）」页面与编辑抽屉（`EventTypeDrawer`）中，管理员只能看到抽象的 `delivery_modes` 徽章以及一个跳转到 `/admin/subscriptions` 的链接，存在两个体验断点：

1. **无法在当前上下文直观查看订阅明细**：打开某个事件类型的编辑抽屉时，看不到当前有哪些下游服务、步骤与队列/Kafka/Webhook 订阅了它，必须跳页查询。
2. **添加订阅需要跨页重新填写上下文**：想为刚创建或正在编辑的事件类型开通订阅时，必须跳转到 `/admin/subscriptions` 页面再打开弹窗；而现有的 `CreateSubscriptionDialog` 已经具备 `initialBusinessId` 与 `initialEventType` 预填能力，完全可以直接在事件类型页和抽屉内复用。

## What Changes

- **`EventTypeDrawer` 订阅概览与行内操作**（`web/src/features/event-types/EventTypeDrawer.tsx`）：
  - 在编辑态（`editingConfig !== null`）下通过 `listSubscriptions({ business_id, event_type })` 展示「已绑定订阅」区块，列出每条订阅的 `recipient_service`、`step`、`delivery_mode` 徽章（`Queue` / `Kafka` / `Webhook`）、投递目标摘要（`queue` / `kafka_group_id` / `webhook_url`）以及启停开关（复用 `updateSubscription`）。
  - 提供「+ 添加订阅」按钮，点击后弹出 `CreateSubscriptionDialog` 并预填且锁定当前 `business_id` 与 `event_type`。
  - 订阅创建或启停后自动失效并刷新 `['subscriptions']`、`['event-types']` 与 `['admin-queues']` 缓存，使列表上的交付模式徽章实时同步。
- **`EventTypesPage` 列表快捷添加订阅入口**（`web/src/features/event-types/EventTypesPage.tsx`）：
  - 在事件类型列表每行的操作区新增「添加订阅」快捷按钮，直接以该行的 `business_id` 和 `event_type` 打开 `CreateSubscriptionDialog`。
- **`CreateSubscriptionDialog` 上下文锁定支持**（`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`）：
  - 新增可选属性 `lockEventContext?: boolean`（默认 `false`）。当从事件类型页或抽屉快捷打开时，将 `business_id` 与 `event_type` 设为预填只读/禁用态，避免误修改到其他事件。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充抽屉内已绑定订阅区块标题、空态提示、快捷添加订阅按钮与启停成功提示的中英文文案。

## Capabilities

### Modified Capabilities
- `web-ui-events`: 为 `EventTypesPage` 与 `EventTypeDrawer` 增加事件订阅概览、行内启停与快捷开通订阅能力。

## 不包含 / Non-goals

- 不新增或修改任何后端 API 或数据库表结构（完全复用现有 `GET /api/v1/admin/subscriptions`、`POST /api/v1/admin/subscriptions` 与 `PATCH /api/v1/admin/subscriptions/{business_id}/{event_type}/{recipient_service}/{step}`）。
- 不在「新建事件类型」尚未保存时开放快捷添加订阅（必须先保存创建事件类型，在编辑态或已存在行上才可添加订阅）。
- 不移除或弱化 `/admin/subscriptions` 独立订阅管理页面（全局跨事件检索与集中运维仍保留在该页面）。

## Impact

- **Web 前端组件与文案**：
  - `web/src/features/event-types/EventTypeDrawer.tsx`
  - `web/src/features/event-types/EventTypesPage.tsx`
  - `web/src/features/subscriptions/CreateSubscriptionDialog.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
