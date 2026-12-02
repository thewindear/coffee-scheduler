# Change: Web 管理台适配 Task 与 Event 统一模型

## Why

在后端演进为正交的 `Task + Event` 模型后，Web 管理台（`web/src`）目前仍围绕 `task_kind`（`normal` / `source` / `processing`）、强绑队列的 `task-types` 以及固定两层派发视图组织界面与交互。为让运维与开发能够配置无队列绑定的事件类型、查看自驱上报与多跳 DAG 链路（`trace_id`），并支持按事件粒度执行单步补跑，需要同步升级 Web 管理台。

## What Changes

- **API 客户端层更新（`web/src/api/`）**：
  - 将 `task-types.ts` 替换为 `event-types.ts`（对接 `/api/v1/admin/event-types`，移除必填 `queue` 字段）。
  - 新增 `events.ts`（对接 `/api/v1/events`、`GET /api/v1/events/{event_id}`、`/deliveries`、`/artifacts` 与 `GET /api/v1/traces/{trace_id}`）。
  - 更新 `subscriptions.ts`、`tasks.ts`、`deliveries.ts` 对齐新字段（`event_type`、`trace_id`、`trigger_event_id`、`depth`、`event_id`）。
- **事件类型与订阅管理页面改造**：
  - 将 `features/task-types/` 重构为 `features/event-types/`（`EventTypesPage`、`EventTypeDrawer`、`RecipientRulesEditor`），配置事件类型时不再要求填写采集队列。
  - 更新 `features/subscriptions/`（`SubscriptionsPage`、`CreateSubscriptionDialog`）围绕 `event_type` 创建与管理下游订阅。
- **事件视图与统一任务/多跳链路详情**：
  - 新增 `features/events/`（事件列表与手动测试发射弹窗 `EmitEventDialog`、事件详情抽屉 `EventDetailDrawer`，支持查看摘要/产物与一键单步补跑）。
  - 更新 `features/tasks/`（`TasksPage`、`SubmitTaskDialog`、`TaskDetailDrawer`）：移除 `normal` / `source` / `processing` 分类标签与切换；提交任务统一按 `queue` 提交；详情抽屉展示 `trace_id`、`trigger_event_id`、`depth`，并通过 `GET /api/v1/traces/{trace_id}` 渲染多跳链路树/时间线。
- **仪表盘、导航、国际化与 E2E 测试**：
  - 更新 `DashboardPage.tsx` 指标卡片、侧边栏导航（`AppSidebar.tsx`）、路由（`router.tsx`）以及中英文文案（`i18n/zh-CN.json`、`i18n/en-US.json`）。
  - 同步更新 `e2e_tests/` 下管理与监控页面用例。

## 不包含 / Non-goals

- 不修改后端调度器、数据库表或 REST API 实现（由 `unify-task-event-model` 负责）。
- 不修改 Python Worker SDK（由 `adapt-python-sdk-events` 负责）。
- 不重构与 `Task + Event` 模型无关的现有页面（`queues`、`dlq`、`workers`、`cron-jobs`、`services`、`auth`）。

## Impact

- 涉及 `web/src/api/`、`web/src/features/`（`event-types/`、`subscriptions/`、`events/`、`tasks/`、`dashboard/`）、`web/src/routes/router.tsx`、`web/src/components/layout/AppSidebar.tsx`、`web/src/i18n/` 与 `e2e_tests/`。
