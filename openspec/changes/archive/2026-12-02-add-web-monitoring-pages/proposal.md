# Change: 实现后台核心监控与任务排查页面

## Why

在 `init-web-admin-shell` 搭好前端底座后，运维人员与接入业务方仍需要一套高效、好查询、可操作的监控与排障页面，以替代手工拼接 `curl` 命令来查看队列水位、多维检索任务、追踪下游投递链路、查看产物、处理死信队列以及观察在线 Worker 状态。

## What Changes

- **总览 Dashboard（`/`）**：
  - 对接 `GET /api/v1/queues`、`GET /api/v1/deliveries/stats`、`GET /api/v1/deliveries/backlog`（管理员额外展示 `GET /api/v1/admin/workers` 在线总数）。
  - 展示核心 KPI 卡片（Ready / Running / DLQ / Online Workers）、队列水位排行表（点击直达任务/DLQ）与 Recharts 投递统计图表，支持全局自动轮询间隔（关闭 / 5s / 10s / 30s）。
- **任务中心（`/tasks`）**：
  - URL 同步的多维筛选器：`queue`、`status`、`worker_id`、`business_id`、`task_type`、时间范围预设（1h / 6h / 24h / 3d / 7d 及自定义区间，前端校验严格 ≤ 7 天）与 `task_id` 精确直达查询。
  - 基于游标堆栈的前进/后退分页列表，支持右上角「提交测试任务」弹窗（`POST /api/v1/tasks`，含 JSON Payload 编辑器与延迟/定时/幂等键配置）。
  - 4 标签页任务详情抽屉（Sheet）：① 概览与 Payload（含 `retry` / `rerun` 操作）；② 执行回执 Receipt 与错误详情；③ 产物引用 Artifacts（`/tasks/{id}/artifacts`）；④ 投递链路 Deliveries（`/tasks/{id}/deliveries`，支持点击 `target_task_id` 下钻及单步 `rerun`）。
- **死信队列 DLQ（`/dlq`）**：
  - 顶部队列切换栏（带 `dlq_count` 徽标），展示失败任务表格（突出 `error_code`、`error_message`、`retry_count`）。
  - 支持点击查看任务详情抽屉，以及行勾选「批量重跑选中项」或「重跑前 N 条」（带二次确认弹窗，调用 `POST /api/v1/dlq/{queue}/retry`）。
- **队列监控（`/queues`）与 Worker 监控（`/workers`）**：
  - 队列监控页展示全量授权队列的实时水位并支持搜索与一键跳转。
  - Worker 监控页（`--admin`）对接 `GET /api/v1/admin/workers`，展示在线窗口内活跃 Worker、服务名、监听队列标签、最后心跳 IP 与时间，支持按 `service_name` / `queue` 筛选。

## 不包含 / Non-goals

- 不在本变更中实现 Cron 定时任务、任务类型配置与结果订阅管理页面（由 `add-web-management-pages` 承接）。
- 不在本变更中修改 FastAPI 静态资源托管或 `Dockerfile`（由 `add-web-management-pages` 承接）。
- 不修改任何后端 Python 接口或数据结构。

## Impact

- 涉及 `web/src/api/`、`web/src/features/`（`dashboard/`、`tasks/`、`dlq/`、`queues/`、`workers/`）、`web/src/routes/` 与 `web/src/i18n/`。
- 完成后，运维与业务方即可在前端完成日常监控、任务排障与死信恢复闭环。
