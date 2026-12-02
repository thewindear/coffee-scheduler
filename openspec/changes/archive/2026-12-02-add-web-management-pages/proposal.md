# Change: 实现配置管理页面与单容器一体部署集成

## Why

在监控排障页面落地后，调度系统的另一半核心能力——Cron 定时规则、动态 `task_type_configs` 路由配置与 `result_subscriptions` 下游订阅管理——仍需可视化管理界面；同时需要将构建后的 `web/dist` 集成到 FastAPI 根路径 `/` 静态托管与 `Dockerfile` 多阶段构建中，实现开箱即用的单容器一体部署。

## What Changes

- **Cron 定时任务页面（`/cron-jobs`）**：
  - 对接 `/api/v1/cron-jobs`（`cron_read` 可查看，`cron_manage` 可增删改启停）。
  - 列表支持按 `queue`、`enabled` 筛选，展示名称、归属服务、队列、Cron 表达式（附 `cronstrue` 语义描述）、`next_run_at`、启停 Switch 与删除确认。
  - 新建/编辑抽屉内置 Cron 表达式实时语义解释 + `cron-parser` 未来 5 次触发时间预览 + CodeMirror JSON `payload` 编辑器。
- **动态任务类型配置页面（`/admin/task-types`，仅管理员）**：
  - 对接 `/api/v1/admin/task-types`。
  - 列表支持按 `business_id` / `task_type` 筛选；新建/编辑抽屉支持配置 `queue`、`delivery_enabled`、`artifact_retention_seconds`、`e2e_timeout_seconds` 以及 `default_services` / `shared_grants` 规则列表（支持表单项增删与 JSON 模式切换）。
  - 删除操作遇到 `409 Conflict`（存在关联订阅）时给出清晰引导提示。
- **结果订阅管理页面（`/admin/subscriptions`，仅管理员）**：
  - 对接 `/api/v1/admin/subscriptions`。
  - 列表支持按 `business_id` / `task_type` 筛选，支持新建订阅弹窗与行内 `enabled` 启停开关（明确提示：停用后不影响已确认任务的领取）。
- **FastAPI 根路径 `/` 静态托管与单容器多阶段构建**：
  - 在 `app/core/config.py` 新增可选配置 `web_dist_dir`（默认 `web/dist`）；在 `app/main.py` 当构建目录存在时挂载 `/assets` 静态资源并提供根路径 `/` SPA fallback（返回 `index.html`），同时保证 `/api/*`、`/docs`、`/redoc`、`/openapi.json`、`/health`、`/metrics` 优先匹配且未知 `/api/*` 路径明确返回 404 JSON 而非 HTML。
  - 更新 `Dockerfile` 增加 `node:22-alpine AS web-builder` 构建阶段，产出 `/web/dist` 并打包至运行镜像 `/app/web/dist`。
  - 新增后端测试（`tests/test_web_static_serving.py`）验证静态托管、SPA fallback 与 `/api/*` 路由隔离。

## 不包含 / Non-goals

- 不新增服务身份创建、凭证签发/吊销或操作授权管理的 Web 页面（继续保留在部署侧 CLI `app.admin`）。
- 不引入独立 Nginx 容器或额外反向代理配置文件。
- 不修改 Cron 调度扫描、任务类型校验或结果订阅派发的后端业务规则。

## Impact

- 前端涉及 `web/src/api/`（`cron-jobs.ts`、`task-types.ts`、`subscriptions.ts`）、`web/src/features/`（`cron-jobs/`、`task-types/`、`subscriptions/`）、`web/src/routes/`、`web/src/i18n/` 与 `web/package.json`（新增 `cronstrue`、`cron-parser`）。
- 后端与部署涉及 `app/core/config.py`、`app/main.py`、`Dockerfile` 与 `tests/test_web_static_serving.py`。
