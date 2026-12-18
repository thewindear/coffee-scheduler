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
