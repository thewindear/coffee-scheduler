# Design: Web 管理台适配 Task 与 Event 统一模型

## 1. 依赖前提

本 change 依赖 `unify-task-event-model` 提供的 `/api/v1/admin/event-types`、`/api/v1/admin/subscriptions`、`/api/v1/events`、`/api/v1/traces/{trace_id}` 以及统一后的 `/api/v1/tasks` 接口。

## 2. 信息架构与页面调整

1. **侧边栏与路由（`AppSidebar.tsx`、`router.tsx`）**：
   - 将原 `/admin/task-types` 替换为 `/admin/event-types`（事件类型管理）。
   - 新增 `/events` 页面（查看所有已发射事件、支持手动触发测试事件与点击打开详情抽屉）。
   - 保留 `/tasks`、`/admin/subscriptions` 等路由路径语义不变。
2. **事件类型与订阅页面**：
   - `EventTypeDrawer` 移除“绑定队列（`queue`）”输入框，仅保留 `business_id`、`event_type`、`enabled`、`artifact_retention_seconds`、`e2e_timeout_seconds` 及 `RecipientRulesEditor`。
   - `CreateSubscriptionDialog` 的类型选择器改为从 `event-types` 拉取列表。
3. **统一任务页面与多跳链路可视化**：
   - `SubmitTaskDialog` 去掉 `queue` vs `task_type` 切换，固定按 `queue` 提交任务。
   - `TasksPage` 移除 `task_kind` 筛选与徽章列，新增 `depth` / `trace_id` 展示与跳转入口。
   - `TaskDetailDrawer` 与 `EventDetailDrawer` 共享一个轻量多跳链路组件（基于 `GET /api/v1/traces/{trace_id}`），按 `depth` 缩进或节点卡片形式展示“根事件/任务 → 中间任务 → 衍生事件 → 终态任务”的完整拓扑，并在每个已派发步骤旁提供单步补跑按钮（`POST /api/v1/events/{event_id}/deliveries/{svc}/{step}/rerun`）。

## 3. 验证方案

1. 前端构建与类型检查：`npm run build`（`web/` 目录下）零 TypeScript/Vite 编译错误。
2. E2E 验证：更新并运行 `e2e_tests/` 验证事件类型创建（无队列）、订阅创建、手动发射事件、多跳链路抽屉展示及单步补跑交互。
