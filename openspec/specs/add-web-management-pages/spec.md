# add-web-management-pages Specification

## Purpose
TBD - created by archiving change add-web-management-pages. Update Purpose after archive.

## Requirements

### Requirement: Cron 定时任务可视化管理与触发预览

后台 UI SHALL 提供 `/cron-jobs` 页面（`cron_read` 可查看，`cron_manage` 可增删改启停），支持按 `queue` 与 `enabled` 筛选、行内启停切换，并在新建/编辑表单中实时展示 Cron 表达式语义描述与未来 5 次触发时间预览。

#### Scenario: 编辑 Cron 表达式时实时预览语义与触发时间
- **WHEN** 用户在 Cron 新建或编辑抽屉中输入合法 Cron 表达式 `0 2 * * *`
- **THEN** 界面实时显示对应语言的可读描述与未来 5 次触发时间（按当前选定本地或 UTC 时区格式化）。

### Requirement: 动态任务类型配置管理

后台 UI SHALL 为管理员提供 `/admin/task-types` 页面，支持列表筛选、动态创建或更新 `(business_id, task_type)` 路由与派发规则配置，并在删除存在关联订阅的配置时清晰展示 409 冲突提示。

#### Scenario: 管理员创建任务类型并处理删除冲突
- **WHEN** 管理员提交任务类型配置后尝试删除仍有关联 `result_subscriptions` 的记录
- **THEN** 创建/更新调用 `PUT /api/v1/admin/task-types/{business_id}/{task_type}` 立即生效，删除返回 409 时页面明确提示先清理关联订阅。

### Requirement: 结果订阅可视化管理

后台 UI SHALL 为管理员提供 `/admin/subscriptions` 页面，支持按 `business_id` 与 `task_type` 筛选、开通新订阅及行内一键启用/停用订阅。

#### Scenario: 管理员开通与启停结果订阅
- **WHEN** 管理员在 `/admin/subscriptions` 开通订阅并切换某条订阅的启用开关
- **THEN** 前端分别调用 `POST /api/v1/admin/subscriptions` 与 `PATCH` 接口持久化状态并刷新列表。

### Requirement: FastAPI 根路径静态托管与单容器多阶段构建

FastAPI 应用 SHALL 支持在 `web/dist` 存在时于根路径 `/` 托管前端构建产物并提供 SPA fallback，同时保留所有 `/api/*`、`/docs`、`/health`、`/metrics` 路由优先权；`Dockerfile` SHALL 通过 `node:22-alpine` 多阶段构建将前端产物打包进单容器镜像。

#### Scenario: 访问前端路由与未知 API 路径的隔离行为
- **WHEN** `web/dist` 存在时，客户端访问 `/` 或前端子路径 `/tasks`，以及访问未知后端路径 `/api/v1/not-exist`
- **THEN** `/` 与 `/tasks` 返回 `index.html`（HTTP 200），而 `/api/v1/not-exist` 返回 HTTP 404 JSON，不被 SPA fallback 吞没。
