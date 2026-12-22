# Design: Web 管理台支持手动删除未执行任务与死信任务

## Context

前端基于 React 19 + TypeScript + TanStack Query + shadcn/ui + i18next，已有 `hasPermission` / `isAdmin` 门控工具（`web/src/lib/permissions.ts`）。`task-manual-delete-api` 新增的三个删除接口与两项权限（`task_delete`、`dlq_delete`）需要通过清晰的防误删交互暴露给运维与管理员。

## Decisions

### 1. 权限门控规则

- **单条任务删除**：
  - 任务状态必须属于 `['DELAYED', 'READY', 'DEAD']`。
  - 未执行任务（`DELAYED` / `READY`）：要求 `hasPermission(identity, 'task_delete')`。
  - 死信任务（`DEAD`）：要求 `hasPermission(identity, 'task_delete') || hasPermission(identity, 'dlq_delete')`。
- **死信批量删除 / 清空**：要求 `hasPermission(identity, 'dlq_delete')`。
- **队列待执行清空**：要求 `isAdmin(identity)`。
- 前端按钮显隐仅作为交互引导，最终权限仍由后端接口严格校验。

### 2. 分级二次确认防误删设计

| 操作 | 风险级别 | 确认方式 |
| --- | --- | --- |
| 单条任务删除 | 中 | 常规 `Dialog` 二次确认，展示 `task_id`、状态、队列名，提示物理删除不可恢复。 |
| 死信批量删除 / 清空 | 中-高 | `Dialog` 二次确认，明确展示目标队列及将删除的任务数量（勾选数或「当前批次最多 N 条」）。 |
| 队列待执行清空（`purge`） | 高 | 高危 `Dialog` 二次确认，必须手动输入与目标队列名完全一致的字符串后，「确认清空」按钮才可点击。 |

### 3. 错误处理与缓存刷新策略

- **409 Conflict 并发提示**：若任务在打开页面后至点击确认期间已被 Worker 拉取进入 `RUNNING` 或已终态，后端返回 `409`，前端解析错误详情并通过 toast/alert 提示「任务当前状态不允许删除（可能已开始执行），请刷新查看最新状态」，同时触发对应查询刷新。
- **React Query 缓存失效**：
  - 单条任务删除成功后：`invalidateQueries({ queryKey: ['tasks'] })`、`invalidateQueries({ queryKey: ['dlq'] })`、`invalidateQueries({ queryKey: ['queues'] })`、`invalidateQueries({ queryKey: ['admin-queues'] })`；若从 `TaskDetailDrawer` 发起则关闭抽屉。
  - 死信批量删除/清空成功后：清空表格勾选状态，失效 `['dlq']`、`['queues']`、`['admin-queues']`、`['tasks']`。
  - 队列 `purge` 成功后：失效 `['admin-queues']`、`['queues']`、`['tasks']`。
- **反馈文案**：批量/清空操作完成后展示 `deleted_count` 与 `skipped_count` / `skipped_running_count`，让操作者清晰知晓是否存在被跳过的在途任务。

## Risks / Trade-offs

- **死信清空为分页上限语义**：`POST /api/v1/dlq/{queue}/delete` 单次上限为 500 条；前端在「清空当前队列死信」确认文案中明确提示单次最多删除 500 条，若仍有剩余可再次点击或提示用户。
