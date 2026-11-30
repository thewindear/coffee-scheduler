# Change: 将任务类型路由配置从静态环境变量迁移至 MySQL 动态管理

## Why

当前源任务路由与结果派发配置（`TaskTypeConfig`）完全通过静态环境变量 `DELIVERY_CONFIG_JSON` 在进程启动时一次性加载到内存 `DeliveryRegistry` 中。每次业务方新增或调整一个 `task_type`（例如变更队列、开关 `delivery_enabled`、调整 `artifact_retention_seconds` / `e2e_timeout_seconds` 或新增 `shared_grants` / Kafka 规则），都必须修改环境变量并重启所有 API 网关和独立 `worker_scheduler` 实例，无法满足动态接入与在线运维需求。

与此同时，系统中的下游 HTTP 订阅（`result_subscriptions`）与服务凭证/权限（`service_identities`、`service_grants`）均已持久化在 MySQL 中支持动态生效。本项目为全新项目，无历史静态配置兼容包袱，应彻底移除 `DELIVERY_CONFIG_JSON`，将 `task_type` 配置统一收敛至 MySQL 表，并提供管理员 HTTP API 与 CLI 动态维护。

## What Changes

- **新增 MySQL 表 `task_type_configs` 及 Alembic 迁移**：以 `(business_id, task_type)` 为复合主键存储 `queue`、`delivery_enabled`、`default_services`（JSON）、`shared_grants`（JSON）、`artifact_retention_seconds`、`e2e_timeout_seconds`、`created_at`、`updated_at`，并补齐完整表注释与字段注释。
- **彻底移除静态 `DELIVERY_CONFIG_JSON`**：从 `app/core/config.py`、`app/main.py`、`app/worker_scheduler.py`、`.env.example` 及相关启动路径移除 `delivery_config_json` 配置项与进程启动期静态内存注册表。
- **全链路改为直接查询 MySQL**：改造 `app/core/delivery_config.py` 及所有读取点（`dispatcher.submission_route`、`dispatcher._complete_source`、`subscriptions.open_subscription`、`subscriptions.resolve_recipients`、`delivery_dispatcher`、`kafka_publisher`），在现有数据库 `AsyncSession` 内按 `(business_id, task_type)` 直接读取配置，确保多实例 API 网关与独立 Scheduler 零延迟强一致生效。
- **新增动态管理入口（HTTP Admin API + CLI 共用逻辑）**：
  - HTTP Admin API（管理员 Token 鉴权）：`GET /api/v1/admin/task-types`、`GET /api/v1/admin/task-types/{business_id}/{task_type}`、`PUT /api/v1/admin/task-types/{business_id}/{task_type}`、`DELETE /api/v1/admin/task-types/{business_id}/{task_type}`。
  - 管理 CLI（`python -m app.admin`）：新增 `upsert-task-type`、`list-task-types`、`delete-task-type` 子命令。
  - 写入时校验规则合法性（HTTP 默认接收方仍必须走订阅管理、Kafka 规则校验、队列冲突校验）；删除时若仍存在关联 `result_subscriptions` 则拒绝删除。
- **迁移与补充自动化测试**：将现有测试中构造内存 `DeliveryRegistry` 的夹具迁移为写入 `task_type_configs` 表，并新增动态增删改实时生效、非管理员 403 拦截、队列冲突与订阅关联保护测试。

## 不包含 / Non-goals

- 不引入进程内 TTL 缓存或 Redis Pub/Sub 缓存失效机制（直接按主键点查 MySQL 保证强一致）。
- 不保留 `DELIVERY_CONFIG_JSON` 作为启动种子或双源兜底。
- 不改变下游 HTTP 订阅表 `result_subscriptions` 及其 `open-subscription` / `enable-subscription` / `disable-subscription` 机制。
- 不新增前端管理界面（仅提供后端 Admin HTTP API 与 CLI）。
- 不修改普通任务（`task_kind="normal"`）的提交与调度行为。

## Impact

- 涉及 `alembic/versions/`（新增 `0004_task_type_configs.py`）、`app/models/tables.py`、`app/core/config.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/api/v1/`（新增管理员路由）、`app/admin.py`、`app/main.py`、`app/worker_scheduler.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/kafka_publisher.py`、`.env.example` 及 `tests/`。
- 业务接入新 `task_type` 或调整派发参数时不再需要重启任何服务实例。
