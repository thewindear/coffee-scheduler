# Change: 为后台管理 UI 补齐核心查询与配置 HTTP API

## Why

当前 `coffee-scheduler` 正在规划构建基于 React + TypeScript 的后台管理 UI（`web/`），以提供任务查询、投递链路排查、死信队列重跑、队列与 Worker 监控、Cron 管理、任务类型配置与结果订阅管理等能力。梳理现有后端接口后，发现后台 UI 强依赖的 4 类核心能力尚未通过 HTTP API 暴露：

1. **当前身份与权限自省缺失**：系统使用 `Authorization: Bearer <token>` 鉴权，但没有 `GET /api/v1/auth/me` 接口，前端无法在登录时校验 Token 有效性，也无法识别当前是 `--admin` 还是受限业务服务 Token 以动态控制菜单与操作按钮显隐。
2. **队列汇总发现缺失**：目前仅有单队列统计 `GET /api/v1/queues/{queue}/stats`，缺少 `GET /api/v1/queues` 汇总接口，前端无法列出当前授权范围内的全部队列及其实时水位。
3. **任务列表筛选维度不足**：`GET /api/v1/tasks` 仅支持 `queue`、`status`、`worker_id` 与时间范围，缺少按 `business_id` 和 `task_type` 的筛选参数，运维按业务线或任务类型排查时效率受限。
4. **结果订阅管理仅限 CLI**：`result_subscriptions` 的开通、查询与启停目前仅在 `python -m app.admin` CLI 中提供，缺少对应的管理员 HTTP API，无法在后台 UI 中完成任务类型配置与下游订阅的联动管理。

## What Changes

- **新增身份自省接口（`app/api/v1/auth.py`）**：提供 `GET /api/v1/auth/me`，返回当前 Bearer Token 对应的 `service_name`、`business_id`、`administrator` 标志及 `grants` 授权列表，不返回任何凭证明文或摘要。
- **新增队列汇总接口（`app/api/v1/tasks.py`、`app/services/dispatcher.py`）**：提供 `GET /api/v1/queues`，要求具备 `monitor` 授权，聚合 Redis 活跃队列与 MySQL 已配置队列并按调用方授权范围过滤后返回 `list[QueueStatsResponse]`。
- **增强任务列表查询（`app/api/v1/tasks.py`、`app/services/dispatcher.py`）**：为 `GET /api/v1/tasks` 新增可选查询参数 `business_id` 与 `task_type`，与现有 `identity.condition("task_read", ...)`、7 天最大查询跨度校验及游标分页逻辑协同工作。
- **新增结果订阅管理员 HTTP API（`app/api/v1/subscriptions.py`）**：提供 `GET /api/v1/admin/subscriptions`、`POST /api/v1/admin/subscriptions`、`PATCH /api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}`，严格校验管理员身份，复用 `app/core/subscriptions.py` 既有逻辑。
- **补充自动化测试（`tests/test_admin_ui_apis.py`）**：覆盖普通业务 Token 与管理员 Token 在 `/auth/me`、`/queues`、`/tasks` 增强筛选及 `/admin/subscriptions` 下的正常响应、范围隔离与 403/400/409/404 校验。

## 不包含 / Non-goals

- 不通过 HTTP API 暴露服务身份创建（`create-service`）、凭证签发/轮换/吊销（`issue`/`rotate`/`revoke-credential`）或操作授权管理（`grant`/`revoke-grant`），此类敏感操作继续保留在部署侧 CLI `app.admin` 中。
- 不引入用户名密码登录、JWT 签发或 Cookie Session 体系，后台继续复用现有 `Authorization: Bearer <token>` 机制。
- 不在本变更中创建 `web/` 前端工程、配置 FastAPI 静态资源托管或修改 `Dockerfile`（由后续独立的 OpenSpec change 承接）。
- 不新增数据库表或 Alembic 迁移。
- 不放宽或修改 `GET /api/v1/tasks` 现有的 `MAX_QUERY_SPAN_DAYS`（默认 7 天）跨度限制与游标分页契约。

## Impact

- 涉及文件：`app/api/v1/auth.py`（新增）、`app/api/v1/subscriptions.py`（新增）、`app/api/v1/tasks.py`、`app/services/dispatcher.py`、`app/main.py`、`tests/test_admin_ui_apis.py`（新增）。
- 向后兼容：所有新增接口与可选查询参数均不破坏现有 API 契约与调度核心逻辑。
