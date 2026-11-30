# Design: 基于 MySQL 的动态 TaskTypeConfig 架构设计

## 1. 数据模型与迁移（`task_type_configs`）

在 `app/models/tables.py` 新增 ORM 模型 `TaskTypeConfigRecord`，并在 `alembic/versions/0004_task_type_configs.py` 中创建表（遵循仓库 `test_schema_comments.py` 规范，补齐表注释与所有字段注释）：

| 列名 | 类型 | 约束 / 说明 |
| :--- | :--- | :--- |
| `business_id` | `VARCHAR(64)` | 复合主键之一，所属业务标识 |
| `task_type` | `VARCHAR(64)` | 复合主键之一，任务类型名称 |
| `queue` | `VARCHAR(64)` | `NOT NULL`，该任务类型对应的采集/源任务队列名 |
| `delivery_enabled` | `BOOLEAN` | `NOT NULL DEFAULT TRUE`，是否启用完成后自动派发 |
| `default_services` | `JSON` | `NOT NULL`，默认派发规则列表（仅允许 Kafka 规则；HTTP 订阅由 `result_subscriptions` 管理） |
| `shared_grants` | `JSON` | `NOT NULL`，允许提交方按需附加的共享接收方规则列表 |
| `artifact_retention_seconds` | `INTEGER` | 可空，产物保留秒数覆盖值 |
| `e2e_timeout_seconds` | `INTEGER` | 可空，端到端超时秒数覆盖值 |
| `created_at` | `DATETIME` | `NOT NULL`，创建时间（UTC） |
| `updated_at` | `DATETIME` | `NOT NULL`，最后更新时间（UTC） |

索引：
- 主键 `(business_id, task_type)`
- 普通索引 `idx_task_type_configs_task_type (task_type)`（支持跨业务仅按 `task_type` 查重/解析）
- 普通索引 `idx_task_type_configs_queue (queue)`（支持快速判断队列冲突）

---

## 2. 数据库驱动的 `DeliveryConfigStore` / 领域校验逻辑

改造 `app/core/delivery_config.py`，保留 Pydantic 模型 `RecipientRule`、`TaskTypeConfig` 与规则校验逻辑，将内存字典 `DeliveryRegistry` 替换为基于 `AsyncSession` 的异步查询与写入函数（或无状态服务类）：

1. **规则校验（`validate_task_type_config`）**：
   - `default_services` 中禁止 `delivery_mode == "http"`（与原约束一致：默认 HTTP 接收方必须通过订阅管理）。
   - `default_services` 与 `shared_grants` 中 `(recipient_service, step)` 不允许重复。
   - 启用的 Kafka 规则必须填写 `kafka_topic` 且 `kafka_handoff_confirmed == True`。
   - **队列冲突校验**：`cfg.queue` 不能是已存在的 `SubscriptionQueue`（下游处理队列），也不能与 `default_services` / `shared_grants` 中的 `rule.queue` 冲突；反过来，任意 `rule.queue` 也不能与其他 `TaskTypeConfigRecord.queue` 冲突。
2. **核心查询方法（全部接收 `session: AsyncSession`）**：
   - `get_task_type(session, business_id, task_type) -> TaskTypeConfig | None`
   - `resolve_submission(session, identity, business_id, task_type) -> TaskTypeConfig`：
     - 当提交未显式传 `business_id` 时，按 `identity.business_id` 或查表解析唯一匹配的 `task_type`（若跨业务重名则返回 400/409 提示显式指定 `business_id`）。
   - `is_processing_queue(session, queue) -> bool`：检查是否属于任意 `task_type_configs` 的 `default_services` / `shared_grants` 中的 `rule.queue`（与 `SubscriptionQueue` 检查配合）。
   - `subscription_queue_allowed(session, queue, business_id, recipient_service) -> bool`：防止下游订阅队列复用采集源队列或被其他业务/服务占用。
3. **写操作（HTTP Admin API 与 CLI 共用）**：
   - `upsert_task_type(session, cfg: TaskTypeConfig) -> TaskTypeConfigRecord`：校验后存在则更新、不存在则新增。
   - `list_task_types(session, business_id=None, task_type=None) -> list[TaskTypeConfigRecord]`。
   - `delete_task_type(session, business_id, task_type) -> None`：若 `result_subscriptions` 中仍存在关联该 `(business_id, task_type)` 的订阅记录，抛出 409 / `ValueError` 阻止删除，避免孤儿订阅。

---

## 3. 彻底移除 `DELIVERY_CONFIG_JSON` 与静态注入

- `app/core/config.py`：删除 `delivery_config_json: str | None = None`。
- `.env.example`：移除 `DELIVERY_CONFIG_JSON` 示例项，补充通过 Admin API / `app.admin` 配置的说明。
- `app/main.py`、`app/worker_scheduler.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/kafka_publisher.py`、`app/core/subscriptions.py`、`app/admin.py`：移除 `delivery_registry` / `registry` 构造参数，统一通过各自已有的 `session` 直接调用数据库查询方法。

---

## 4. 动态管理接口（HTTP Admin API + CLI）

### 4.1 HTTP Admin API

全部挂载在 `/api/v1/admin/task-types`，使用 `AuthenticatedRoute` 并校验 `identity.administrator`（非管理员返回 403）：
- `GET /api/v1/admin/task-types`：可选查询参数 `business_id`、`task_type`，返回列表。
- `GET /api/v1/admin/task-types/{business_id}/{task_type}`：查询单条配置，不存在返回 404。
- `PUT /api/v1/admin/task-types/{business_id}/{task_type}`：幂等创建或更新配置，路径中的 `business_id`/`task_type` 与校验后的配置保持一致。
- `DELETE /api/v1/admin/task-types/{business_id}/{task_type}`：删除配置；不存在返回 404，存在关联订阅返回 409。

### 4.2 管理 CLI（`python -m app.admin`）

新增 3 个子命令，复用同一套 `upsert_task_type` / `list_task_types` / `delete_task_type`：
- `upsert-task-type <business> <task_type> <queue> [--delivery-disabled] [--artifact-retention-seconds N] [--e2e-timeout-seconds N] [--default-services-json JSON] [--shared-grants-json JSON]`
- `list-task-types [--business B] [--task-type T]`
- `delete-task-type <business> <task_type>`

---

## 5. 验证方案

1. **迁移与注释校验**：运行 `tests/test_schema_comments.py`，确认 `0004_task_type_configs.py` 与 `TaskTypeConfigRecord` 满足 MySQL 离线迁移注释及 SQLite 升降级兼容要求。
2. **动态生效端到端测试**：新增 `tests/test_dynamic_task_types.py`，验证：
   - 服务启动后（无任何环境变量配置），调用 `PUT /api/v1/admin/task-types/...` 动态新增 `task_type`，无需重启即可立即提交任务、拉取、ACK 并派发下游；
   - 动态修改 `delivery_enabled=false` 或 `artifact_retention_seconds` 后，新完成的任务立即按新配置生效；
   - 非管理员调用 Admin API 返回 403；
   - 存在关联订阅时 `DELETE` 返回 409，解除/无订阅后可正常删除；
   - 队列冲突与非法规则被 400/409 拦截；
   - `app.admin` CLI 的 `upsert-task-type` / `list-task-types` / `delete-task-type` 正常工作。
3. **回归测试**：更新 `tests/test_result_delivery.py`、`tests/test_worker_access.py` 等使用 `task_type_configs` 表写入，运行全量 `pytest` 与 `ruff check`。
