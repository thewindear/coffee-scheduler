## 1. 身份自省接口

- [x] 1.1 新建 `app/api/v1/auth.py`，实现 `GET /api/v1/auth/me` 及 `GrantResponse` / `AuthMeResponse` Schema，返回当前服务身份与授权列表。

## 2. 队列汇总与任务筛选增强

- [x] 2.1 在 `app/services/dispatcher.py` 新增 `list_queues_stats`，聚合 Redis 活跃队列与 MySQL 已配置队列并按 `monitor` 授权过滤；在 `app/api/v1/tasks.py` 暴露 `GET /api/v1/queues`。
- [x] 2.2 扩展 `app/api/v1/tasks.py` 的 `list_tasks` 与 `TaskDispatcher.list_tasks`，新增可选参数 `business_id` 与 `task_type` 过滤条件。

## 3. 结果订阅管理员接口

- [x] 3.1 新建 `app/api/v1/subscriptions.py`，实现 `GET /api/v1/admin/subscriptions`、`POST /api/v1/admin/subscriptions` 与 `PATCH /api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}`，严格校验管理员身份并复用 `app/core/subscriptions.py`。
- [x] 3.2 在 `app/main.py` 注册 `auth_router` 与 `subscriptions_router`。

## 4. 自动化测试与验收

- [x] 4.1 新增 `tests/test_admin_ui_apis.py`，覆盖 `/auth/me`、`/queues`、`/tasks` 增强筛选及 `/admin/subscriptions` 的正常流、作用域隔离与错误码。
- [x] 4.2 运行 `pytest -q` 与 `ruff check app/ tests/`，确认全量测试与代码检查通过。
