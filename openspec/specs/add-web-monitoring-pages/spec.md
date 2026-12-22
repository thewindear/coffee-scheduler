# add-web-monitoring-pages Specification

## Purpose
TBD - created by archiving change add-web-monitoring-pages. Update Purpose after archive.

## Requirements

### Requirement: 监控总览 Dashboard 与自动轮询

后台 UI SHALL 提供 `/` 总览页面，面向具备 `monitor` 权限的用户展示全局 KPI（Ready、Running、DLQ、在线 Worker）、队列水位排行表及投递统计/积压图表，并支持可配置的自动刷新间隔。

#### Scenario: 自动轮询刷新队列与投递指标
- **WHEN** 用户在 Dashboard 开启 5 秒自动轮询
- **THEN** 页面按 5 秒周期自动重新拉取 `/api/v1/queues`、`/api/v1/deliveries/stats` 与 `/api/v1/deliveries/backlog` 并更新图表与 KPI。

### Requirement: 任务中心多维查询、提交与 4 标签详情抽屉

后台 UI SHALL 提供 `/tasks` 任务中心页面，支持 URL 同步的多维筛选（`queue`、`status`、`worker_id`、`business_id`、`task_type`、≤ 7 天时间范围）、`task_id` 精确直达、游标分页、手动提交单条任务，以及包含概览/Payload、回执、产物与投递链路的详情抽屉。

#### Scenario: 多维筛选并查看任务投递链路与下钻子任务
- **WHEN** 用户按 `business_id` 与 `task_type` 筛选任务后点击某条源任务进入详情抽屉的「投递链路」Tab，并点击下游 `target_task_id`
- **THEN** 抽屉展示各接收服务的投递状态与步骤信息，点击 `target_task_id` 后可平滑切换查看对应下游处理任务详情。

#### Scenario: 权限受限时的操作按钮控制
- **WHEN** 当前 Token 仅具备 `task_read` 而不具备 `submit`、`task_retry` 或 `task_rerun` 权限
- **THEN** 「提交测试任务」、「重试」与「补跑」按钮自动隐藏或禁用。

### Requirement: 死信队列排查与批量重跑

后台 UI SHALL 提供 `/dlq` 死信队列页面，按队列展示 `dlq_count` 徽标与死信任务错误摘要，支持单条排查以及勾选或按批量上限重跑死信任务。

#### Scenario: 勾选多条死信任务执行批量重跑
- **WHEN** 具备 `dlq_retry` 权限的用户在 `/dlq` 勾选多条死信记录并确认「批量重跑」
- **THEN** 前端调用 `POST /api/v1/dlq/{queue}/retry` 传入选中的 `task_ids`，展示成功重跑数量并刷新列表。

### Requirement: 队列与活跃 Worker 监控页面

后台 UI SHALL 提供 `/queues` 队列监控页（`monitor` 权限）与 `/workers` 活跃 Worker 监控页（仅管理员可见），支持快速跳转对应队列的任务或死信列表，以及按 `service_name` / `queue` 筛选在线 Worker；其中 `/queues` 面向管理员与普通 `monitor` 用户均 SHALL 在表格中展示队列类型标识（`任务队列` / `事件队列`），并提供「队列类型」下拉筛选器以按任务队列或事件队列过滤列表。

#### Scenario: 管理员按服务与队列筛选活跃 Worker
- **WHEN** 管理员在 `/workers` 输入 `service_name` 或选择 `queue`
- **THEN** 前端调用 `GET /api/v1/admin/workers` 展示在线窗口内的 Worker 列表、监听队列标签、最后心跳 IP 与相对时间。

#### Scenario: 队列监控页按队列类型组合筛选与重置
- **WHEN** 具备 `monitor` 权限的用户（管理员或普通监控用户）在 `/queues` 选择队列类型为「事件队列」并输入搜索关键词
- **THEN** 列表仅展示匹配关键词且 `queue_type === "event"` 的队列并显示「事件队列」Badge；点击清空筛选后，搜索关键词与队列类型筛选同步恢复为全部。

### Requirement: 任务监控页与详情抽屉支持单条物理删除

`TasksPage` 与 `TaskDetailDrawer` SHALL 仅在任务状态属于 `DELAYED`、`READY` 或 `DEAD` 且当前登录身份具备对应删除权限（`task_delete`，或 `DEAD` 状态下具备 `dlq_delete`）时展示单条删除按钮；点击后 MUST 弹出确认弹窗（说明物理删除不可恢复），确认后调用 `DELETE /api/v1/tasks/{task_id}` 并刷新任务与队列统计。

#### Scenario: 可删除状态与有权限时展示删除按钮并完成删除
- **WHEN** 具备 `task_delete` 权限的用户在 `TasksPage` 或 `TaskDetailDrawer` 查看 `DELAYED` / `READY` 任务并点击删除且在确认弹窗中确认
- **THEN** 前端调用 `DELETE /api/v1/tasks/{task_id}`，成功后关闭抽屉（若打开）并刷新任务列表与队列统计。

#### Scenario: RUNNING、SUCCEEDED、EXPIRED 任务不展示删除按钮
- **WHEN** 用户查看状态为 `RUNNING`、`SUCCEEDED` 或 `EXPIRED` 的任务
- **THEN** 列表行操作与详情抽屉均不显示删除按钮。

#### Scenario: 删除遇到 409 冲突时提示并刷新
- **WHEN** 用户确认删除后后端返回 `409 Conflict`（如任务已并发进入 `RUNNING`）
- **THEN** 前端展示明确的冲突错误提示（不可删除原因），并刷新列表数据以展示最新状态。

### Requirement: 死信队列页支持勾选批量删除与清空死信

`DlqPage` SHALL 在当前身份具备 `dlq_delete` 权限时提供「删除所选」批量删除按钮与「清空当前队列死信」按钮；操作前 MUST 弹出二次确认弹窗，调用 `POST /api/v1/dlq/{queue}/delete` 后展示 `deleted_count` 与 `skipped_count` 反馈并刷新死信列表及队列统计。

#### Scenario: 勾选多条死信执行批量删除
- **WHEN** 具备 `dlq_delete` 权限的用户在死信页勾选多条任务，点击「删除所选」并确认
- **THEN** 前端携带 `task_ids` 调用 `POST /api/v1/dlq/{queue}/delete`，展示已删除与跳过数量，清空勾选状态并刷新死信列表。

#### Scenario: 无 dlq_delete 权限时不展示死信删除操作
- **WHEN** 当前身份仅具备 `dlq_read` 而无 `dlq_delete` 权限（且非管理员）
- **THEN** 死信页不展示「删除所选」与「清空死信」按钮。
