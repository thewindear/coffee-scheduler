# Design: 队列元数据管理与运行控制 (`add-queue-management`)

## 1. 数据模型与迁移 (`queues` 表)

- 表名：`queues`，ORM 模型：`QueueRecord`（`app/models/tables.py`），迁移脚本：`alembic/versions/0005_queues.py`（`down_revision = "0004"`）。
- 排序规则：`mysql_charset="utf8mb4"`、`mysql_collate="utf8mb4_0900_bin"`，`queue` 与 `business_id` 使用 `ScopeName` / `SCOPE_TYPE`。
- 字段定义：
  - `queue`（PK, `ScopeName`）
  - `business_id`（Nullable `ScopeName`，索引 `idx_queues_business`）
  - `description`（Nullable `String(256)`）
  - `default_max_retries`（Nullable `SmallInteger`）
  - `default_lease_seconds`（Nullable `Integer`）
  - `paused`（`Boolean`, `nullable=False`, `default=False`, `server_default=sa.text("0")`）
  - `created_at` / `updated_at`（`DateTime(timezone=False)`）
- 表及所有列均提供非空中文注释，并在 `tests/test_schema_comments.py` 纳入校验。

## 2. Redis 热路径缓存与运行时集成

为遵循「热路径不查 MySQL」架构原则：
- **Redis Key**：`{prefix}:queue_cfg:{queue}`（Hash），存储 `paused`（`"1"` / `"0"`）、`default_max_retries`（数字字符串或 `""`）、`default_lease_seconds`（数字字符串或 `""`）。
- **同步时机**：
  - 应用启动 `lifespan` 中调用 `await dispatcher.sync_all_queue_configs()` 将 `queues` 表全部记录同步至 Redis。
  - `POST / PATCH` 写操作成功后调用 `await dispatcher.sync_queue_config(row)`。
  - `DELETE` 成功后调用 `await dispatcher.delete_queue_config(queue)` 删除配置 Hash 并从 `active_queues` 集合移除。
- **提交默认参数三级回退（`submit_task`）**：
  - 读取 `_read_queue_config(queue)`（仅一次 Redis `HGETALL`）。
  - 若 `"max_retries" in req.model_fields_set` 使用请求值；否则若队列配置非空使用队列默认值；否则回退 `self.settings.default_max_retries`。
  - `lease_seconds` 同理。
- **暂停消费控制（`pull_tasks`）**：
  - 在完成 `pull` 权限与订阅队列归属校验后读取 `_read_queue_config(req.queue)`。
  - 若 `paused == "1"`，仍更新该 Worker 的在线心跳键（保持 Worker 在线状态可见），然后直接返回 `[]`，不触发 Redis `pull.lua` 抢占。

## 3. Admin HTTP API (`/api/v1/admin/queues`)

所有接口挂载 `AuthenticatedRoute` 并校验 `identity.administrator`：
- `GET /api/v1/admin/queues`：支持 `business_id`、`registered`、`paused`、`search` 筛选；合并 `QueueRecord` 与 `dispatcher.list_queues_stats(identity)`，返回已注册队列与未注册活跃队列的完整目录及实时水位。
- `POST /api/v1/admin/queues` (`201`)：创建或纳管队列；名称校验（1–64 字符、无首尾空白、不含 `/`、不为 `.` 或 `..`）；已存在返回 `409`。
- `GET /api/v1/admin/queues/{queue}`：获取已注册队列详情与实时水位，未注册返回 `404`。
- `PATCH /api/v1/admin/queues/{queue}`：基于 `req.model_fields_set` 更新字段，支持通过显式 `null` 清空可空字段，未注册返回 `404`。
- `DELETE /api/v1/admin/queues/{queue}` (`204`)：未注册返回 `404`；若存在 `ready_count`/`running_count`/`dlq_count > 0` 或被 `TaskTypeConfigRecord`/`CronJob`/`ResultSubscription`/`SubscriptionQueue` 引用，返回 `409 Conflict` 并列出阻塞项；校验通过后删除数据库记录并清理 Redis 配置与活跃集合。

## 4. 前端 UI 交互 (`QueuesPage` & `QueueFormDialog`)

- 管理员（`isAdmin(identity)`）：调用 `/api/v1/admin/queues`，支持状态筛选（全部/已注册/未纳管/已暂停）、新建队列、一键纳管未注册队列、编辑配置、快捷暂停/恢复按钮、安全删除确认弹窗，以及跳转任务/DLQ 视图。
- 非管理员（仅 `monitor` 权限）：保持调用 `GET /api/v1/queues` 的只读监控视图。
