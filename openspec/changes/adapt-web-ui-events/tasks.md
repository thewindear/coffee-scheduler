## 1. API 客户端与类型定义

- [x] 1.1 在 `web/src/api/` 中用 `event-types.ts` 替换 `task-types.ts`，新增 `events.ts`（含事件上报、事件详情、产物与 `trace_id` 链路查询），并更新 `subscriptions.ts`、`tasks.ts`、`deliveries.ts`。

## 2. 事件类型、订阅与事件页面

- [x] 2.1 将 `web/src/features/task-types/` 重构为 `web/src/features/event-types/`（`EventTypesPage`、`EventTypeDrawer`、`RecipientRulesEditor`），移除强制 `queue` 配置。
- [x] 2.2 更新 `web/src/features/subscriptions/`（`SubscriptionsPage`、`CreateSubscriptionDialog`）绑定至 `event_type`。
- [x] 2.3 新增 `web/src/features/events/`（事件列表页、手动发射测试事件弹窗 `EmitEventDialog` 与详情抽屉 `EventDetailDrawer`，支持产物查看与单步补跑）。

## 3. 统一任务页、多跳链路与全局适配

- [x] 3.1 更新 `web/src/features/tasks/`（`TasksPage`、`SubmitTaskDialog`、`TaskDetailDrawer`、`taskUtils.ts`），移除 `normal`/`source`/`processing` 分类，增加 `trace_id`/`trigger_event_id`/`depth` 展示与多跳链路可视化组件。
- [x] 3.2 更新 `web/src/features/dashboard/DashboardPage.tsx`、`web/src/routes/router.tsx`、`web/src/components/layout/AppSidebar.tsx`。
- [x] 3.3 更新 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中英文文案。

## 4. 构建与 E2E 验收

- [x] 4.1 同步更新 `e2e_tests/` 中受影响的页面交互与多跳链路测试。
- [x] 4.2 在 `web/` 目录执行类型检查与 `npm run build`，并运行相关 `e2e_tests/` 确认全部通过。
