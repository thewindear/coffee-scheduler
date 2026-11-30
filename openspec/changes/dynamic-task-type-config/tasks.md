## 1. 数据库表与迁移

- [x] 1.1 在 `app/models/tables.py` 新增 `TaskTypeConfigRecord` ORM 模型（含完整表注释与字段注释），并新增 Alembic 迁移 `alembic/versions/0004_task_type_configs.py`。

## 2. 数据库驱动配置存储与静态配置移除

- [x] 2.1 改造 `app/core/delivery_config.py`，实现基于 `AsyncSession` 的 `get_task_type`、`resolve_submission`、`is_processing_queue`、`subscription_queue_allowed`、`upsert_task_type`、`list_task_types`、`delete_task_type` 及完整规则/队列冲突/关联订阅校验，移除内存静态 `DeliveryRegistry`。
- [x] 2.2 从 `app/core/config.py` 和 `.env.example` 中移除 `delivery_config_json` / `DELIVERY_CONFIG_JSON`。
- [x] 2.3 更新 `app/core/subscriptions.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/kafka_publisher.py`、`app/main.py`、`app/worker_scheduler.py`，全面切换为基于 `AsyncSession` 的动态配置查询。

## 3. 动态管理接口与 CLI

- [x] 3.1 新增管理员 HTTP 路由 `/api/v1/admin/task-types`（`GET` 列表、`GET` 单条、`PUT` 创建/更新、`DELETE` 删除），并在 `app/main.py` 注册，严格校验管理员身份。
- [x] 3.2 在 `app/admin.py` 新增 `upsert-task-type`、`list-task-types`、`delete-task-type` 子命令，并更新 `open-subscription` / `enable-subscription` / `disable-subscription` 使用数据库动态配置。

## 4. 测试迁移与验收

- [x] 4.1 迁移 `tests/test_result_delivery.py`、`tests/test_worker_access.py` 等现有测试夹具，改为写入 `task_type_configs` 表。
- [x] 4.2 新增 `tests/test_dynamic_task_types.py`，覆盖动态新增/更新/删除实时生效、非管理员 403 拦截、队列冲突与关联订阅保护以及 `app.admin` CLI 测试。
- [x] 4.3 运行全量 `pytest`（含 `test_schema_comments.py`）与 `ruff check`，确认全部通过。
