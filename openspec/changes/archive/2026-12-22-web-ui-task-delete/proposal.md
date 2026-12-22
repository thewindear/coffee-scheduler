# Proposal: Web 管理台支持手动删除未执行任务与死信任务

## Why

后端 `task-manual-delete-api` 提供了单条物理删除、死信批量删除/清空与管理员队列清空接口。为降低运维人员调用 API 的成本并防范误删，需要在 Web 管理台提供权限门控清晰、带二次确认防误删交互的可视化入口，并在服务授权管理中支持配置 `task_delete` 与 `dlq_delete` 权限。

> 前置依赖：本 change 依赖后端 change `task-manual-delete-api` 提供的 HTTP 接口与 `ServiceGrant` 权限类型。

## What Changes

- **API 客户端扩展**：
  - `web/src/api/tasks.ts`：新增 `deleteTask(taskId)`（调用 `DELETE /api/v1/tasks/{task_id}`）。
  - `web/src/api/dlq.ts`：新增 `deleteDlqTasks(queue, req)`（调用 `POST /api/v1/dlq/{queue}/delete`，支持 `task_ids` / `limit`）。
  - `web/src/api/queues.ts`：新增 `purgeQueue(queue)`（调用 `POST /api/v1/admin/queues/{queue}/purge`）。
- **任务监控页与详情抽屉（`web/src/features/tasks/TasksPage.tsx`、`TaskDetailDrawer.tsx`）**：
  - 仅对 `DELAYED` / `READY` / `DEAD` 状态任务且具备对应权限（`task_delete`，或 `DEAD` 时 `dlq_delete`）展示「删除」按钮。
  - 点击后弹出确认弹窗，明确提示物理删除不可恢复（并提示幂等键将同步释放）；确认后执行删除并刷新列表/关闭抽屉。若返回 `409`（例如任务已并发进入 `RUNNING`），展示明确的冲突错误提示。
- **死信队列页（`web/src/features/dlq/DlqPage.tsx`）**：
  - 当具备 `dlq_delete` 权限时，提供「删除所选」批量删除按钮与「清空当前队列死信」按钮。
  - 两种操作均弹出二次确认弹窗，完成后提示删除数量与跳过数量，并刷新死信列表及队列统计。
- **队列管理页（`web/src/features/queues/QueuesPage.tsx`）**：
  - 仅对部署级管理员（`isAdmin`）展示「清空待执行任务」操作入口。
  - 弹出高危二次确认弹窗，要求手动输入目标队列名确认后才可点击提交；执行后展示 `deleted_count` 与 `skipped_running_count`，并刷新队列列表。
- **服务授权配置与双语文案（`web/src/features/services/ServiceDetailDrawer.tsx`、`web/src/i18n/zh-CN.json`、`en-US.json`）**：
  - 服务授权操作下拉选项新增 `task_delete`、`dlq_delete`。
  - 补充所有删除/清空确认弹窗、按钮、冲突提示与结果反馈的中英文 i18n 文案。

## Capabilities

### Modified Capabilities
- `add-web-monitoring-pages`: 任务监控页/详情抽屉支持按状态与权限执行单条物理删除；死信队列页支持按 `dlq_delete` 权限勾选批量删除与清空死信。
- `add-web-management-pages`: 队列管理页支持管理员高危二次确认清空待执行任务；服务授权管理支持配置 `task_delete` 与 `dlq_delete`。

## 不包含 / Non-goals

- 不改动后端 API 实现、Lua 脚本或数据库结构（由 `task-manual-delete-api` 独立交付）。
- 不在前端为 `RUNNING`、`SUCCEEDED` 或 `EXPIRED` 任务提供删除按钮。
- 不包含软删除视图、回收站或撤回删除功能。
- 不包含 Python SDK 封装。

## Impact

- **Web 前端**：
  - `web/src/api/tasks.ts`
  - `web/src/api/dlq.ts`
  - `web/src/api/queues.ts`
  - `web/src/features/tasks/TasksPage.tsx`
  - `web/src/features/tasks/TaskDetailDrawer.tsx`
  - `web/src/features/dlq/DlqPage.tsx`
  - `web/src/features/queues/QueuesPage.tsx`
  - `web/src/features/services/ServiceDetailDrawer.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
