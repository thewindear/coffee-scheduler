# Design: 后台核心监控与任务排查页面设计

## 1. API 模块与类型映射（`web/src/api/`）

| 模块 | 对接后端接口 |
|------|-------------|
| `queues.ts` | `GET /api/v1/queues`、`GET /api/v1/queues/{queue}/stats` |
| `tasks.ts` | `GET /api/v1/tasks`（含 `business_id`、`task_type`）、`GET /api/v1/tasks/{task_id}`、`POST /api/v1/tasks`、`POST /api/v1/tasks/{task_id}/retry` |
| `deliveries.ts` | `GET /api/v1/tasks/{task_id}/artifacts`、`GET /api/v1/tasks/{task_id}/deliveries`、`POST /api/v1/tasks/{task_id}/deliveries/{recipient_service}/{step}/rerun`、`POST /api/v1/tasks/{task_id}/rerun`、`GET /api/v1/deliveries/stats`、`GET /api/v1/deliveries/backlog` |
| `dlq.ts` | `GET /api/v1/dlq/{queue}`、`POST /api/v1/dlq/{queue}/retry` |
| `workers.ts` | `GET /api/v1/admin/workers` |

---

## 2. 路由与 URL 状态同步（TanStack Router）

- `/`（Dashboard）：需要 `monitor` 权限；从 `uiStore.pollInterval` 读取轮询周期驱动 TanStack Query `refetchInterval`。
- `/tasks`（Tasks Center）：需要 `task_read` 权限；Search Params 定义：
  - `queue?: string`, `status?: string`, `worker_id?: string`, `business_id?: string`, `task_type?: string`
  - `range?: '1h' | '6h' | '24h' | '3d' | '7d' | 'custom'`, `start_time?: string`, `end_time?: string`
  - `task_id?: string`（非空时自动打开右侧详情抽屉；筛选条件变化时重置游标栈）
- `/dlq`（Dead Letter Queue）：需要 `dlq_read` 权限；Search Params：`queue?: string`。
- `/queues`（Queues Monitor）：需要 `monitor` 权限。
- `/workers`（Workers Monitor）：仅 `administrator === true` 可访问。

---

## 3. 核心页面交互设计

### 3.1 任务中心与游标分页
- **游标栈**：后端 `GET /api/v1/tasks` 返回 `{ items, next_cursor }`。前端在组件状态中维护 `cursorStack: string[]`（初始 `[]`）与当前 `cursorIndex`：
  - 点击「下一页」将 `next_cursor` 压栈并递增索引；
  - 点击「上一页」递减索引（索引 0 时传 `cursor = undefined`）；
  - 任意筛选条件变更时重置 `cursorStack = []`、`cursorIndex = 0`。
- **7 天跨度保护**：自定义时间范围超过 7 天（`end - start > 7 days`）时，在表单层直接阻断并提示，避免触发后端 400。
- **详情抽屉 4 Tab**：
  - 概览 & Payload：展示 `task_id`、状态、队列、业务/类型、优先级、重试计数、租约到期时间、`JsonViewer` 展示 `payload`；按 `task_retry` / `task_rerun` 权限渲染操作按钮（均需二次确认）。
  - 执行回执：展示 `receipt`（`summary`、`error_code`、`error_message`、`duration_ms`）。
  - 产物引用：懒加载 `GET /api/v1/tasks/{task_id}/artifacts`，展示 `storage`、`uri`（一键复制）与 `meta`。
  - 投递链路：懒加载 `GET /api/v1/tasks/{task_id}/deliveries`，表格展示 `recipient_service`、`step`、`delivery_mode`、`status`、`target_task_id`（可点击切换抽屉查看下游子任务）；失败或已完成步骤提供「补跑步骤」按钮（`task_rerun`）。

### 3.2 Dashboard 与图表（Recharts）
- 顶部 4 张 KPI 卡片汇总各队列 `ready_count`、`running_count`、`dlq_count` 与活跃 `worker_count`。
- 使用 `Recharts`（`ResponsiveContainer` + `BarChart`）展示投递状态分布与源任务/待派发/处理中积压对比，适配亮/暗主题色板。

### 3.3 DLQ 批量重跑
- 通过 `DataTable` 行勾选选择 `task_ids`，或点击「重跑当前队列前 N 条」（`limit` 默认 100），弹出确认框后调用 `POST /api/v1/dlq/{queue}/retry` 并自动刷新队列与 DLQ 列表。

---

## 4. 验证方案

- 在 `web/` 执行 `npm run typecheck` 与 `npm run build` 确认全部页面与组件编译无误。
- 本地启动后端（`uvicorn app.main:app`）与 `npm run dev` 联调验证 Dashboard 轮询、Tasks 多维筛选/详情抽屉/提交/重跑、DLQ 批量重跑及权限显隐。
