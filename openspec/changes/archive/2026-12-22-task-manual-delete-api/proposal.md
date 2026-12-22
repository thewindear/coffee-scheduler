# Proposal: 手动物理删除未执行任务与死信队列任务 API

## Why

当前 `coffee-scheduler` 仅提供后台定期自动清理超期任务的机制（`queue-task-retention`），**尚无手动删除未执行任务（`DELAYED` / `READY`）或死信任务（`DEAD`）的接口**。

在运维排障、误投递脏任务清理、业务取消或死信堆积治理场景下，管理员与具备相应权限的服务需要能够安全、原子地立即删除指定任务、批量清理死信队列或一键清空指定队列的待执行任务，并在删除带 `idempotency_key` 的任务后允许立即使用同一幂等键重新提交。

## What Changes

- **原子删除 Lua 脚本（`app/lua/delete_task.lua`）与幂等键释放**：
  - 提交任务时（`app/services/dispatcher.py` 的 `build_task_hash_fields` / `_prepare_submission`）在 Redis Task Hash 中额外记录 `idemp_scope_key`（仅在存在 `scope_key` 时写入）。
  - 新增 `app/lua/delete_task.lua`：原子校验任务在 Redis 中的状态是否属于 `DELAYED` / `READY` / `DEAD`（拒绝 `RUNNING` / `SUCCEEDED` / `EXPIRED`），原子从 `ready` ZSET、`delay` ZSET、`dlq` LIST 移除并 `DEL` Task Hash；若存在 `idemp_scope_key` 且 `GET cs:idemp:{scope_key}` 等于当前 `task_id`，同步 `DEL` 该幂等键。
- **RBAC 权限扩展（`app/core/access.py`、`app/models/tables.py`）**：
  - 在 `OPERATIONS` 中新增 `task_delete` 与 `dlq_delete` 两种细粒度操作类型，并同步更新 `ServiceGrant.operation` 列注释。
  - 两者仅支持 `business_id` / `queue` 作用域（在 `validate_grant_scope` 中禁止附加 `event_type` 维度），与 `task_retry` / `dlq_retry` 对称；部署级管理员自动拥有全部权限。
- **单条任务删除接口（`DELETE /api/v1/tasks/{task_id}`，`app/api/v1/tasks.py`、`app/services/dispatcher.py`、`app/schemas/tasks.py`）**：
  - 允许物理删除 `DELAYED`、`READY`、`DEAD` 状态的单个任务：未执行任务（`DELAYED` / `READY`）校验 `task_delete`；死信任务（`DEAD`）校验 `task_delete` 或 `dlq_delete`。
  - 先执行 Redis 原子删除，再按 UUIDv7 分区裁剪条件物理删除 MySQL `task_records` 行；返回 `{task_id, queue, status}`。
  - 对 `RUNNING` / `SUCCEEDED` / `EXPIRED` 返回 `409 Conflict`；任务不存在返回 `404 Not Found`；越权返回 `403 Forbidden`。
- **死信批量删除/清空接口（`POST /api/v1/dlq/{queue}/delete`，`app/api/v1/tasks.py`、`app/services/dispatcher.py`、`app/schemas/tasks.py`）**：
  - 校验 `dlq_delete` 权限，支持传入 `task_ids`（最多 500 条）或按 `limit`（1..500，默认 100）批量物理删除可见的 `DEAD` 任务。
  - 返回 `{deleted_count, skipped_count, deleted_task_ids}`，对并发状态变更或非 `DEAD` 项安全跳过并计入 `skipped_count`。
- **队列待执行任务一键清空接口（`POST /api/v1/admin/queues/{queue}/purge`，`app/api/v1/queues.py`、`app/services/dispatcher.py`、`app/schemas/tasks.py`）**：
  - 仅限部署级管理员（`administrator=True`）调用。
  - 分批清空指定队列中的所有 `DELAYED` 与 `READY` 任务（并发已被拉取进入 `RUNNING` 的任务跳过不删，保留 `DEAD` 与 `SUCCEEDED`），同步释放幂等键并物理删除对应 `TaskRecord` 行。
  - 返回 `{queue, deleted_count, skipped_running_count}`。
- **Flusher 幽灵记录防护（`app/services/flusher.py`）**：
  - 为 `AsyncFlusher` 增加删除协调机制（如 `suppress_deleted(task_ids)` / 同步刷盘剔除），确保刚提交尚未刷入 MySQL 的任务在删除后不会被后台批量 upsert 重新写入为幽灵记录。

## Capabilities

### Modified Capabilities
- `task-scheduling`: 新增 `delete_task.lua` 原子删除脚本、Task Hash `idemp_scope_key` 记录与释放、单条删除 `DELETE /api/v1/tasks/{task_id}`、死信批量删除 `POST /api/v1/dlq/{queue}/delete` 及 `AsyncFlusher` 竞态防护。
- `queue-management`: 新增管理员专属 `POST /api/v1/admin/queues/{queue}/purge` 接口，用于批量物理清空指定队列的 `DELAYED` / `READY` 任务。
- `service-access-admin`: 在 `OPERATIONS` 与授权校验中新增 `task_delete` 和 `dlq_delete` 两个操作权限（限定 `business_id` / `queue` 维度）。

## 不包含 / Non-goals

- 不支持删除 `RUNNING`、`SUCCEEDED`、`EXPIRED` 状态的任务。
- 不提供软删除、回收站或已删除任务恢复能力。
- 不删除 `event_records`、`delivery_dispatches` 审计记录或外部 OSS/S3 产物文件。
- 不包含 Web 管理台 UI 与 Python SDK 封装（Web 管理台拆分至独立 change `web-ui-task-delete`）。
- 不新增数据库表结构或字段变更（仅更新 `ServiceGrant.operation` 模型注释并附带纯注释同步迁移 `0015_update_service_grant_operation_comment.py` 以通过 DDL 注释校验）。

## Impact

- **后端代码**：
  - `app/lua/delete_task.lua`（新增）
  - `app/core/access.py`
  - `app/models/tables.py`
  - `app/schemas/tasks.py`
  - `app/services/flusher.py`
  - `app/services/dispatcher.py`
  - `app/api/v1/tasks.py`
  - `app/api/v1/queues.py`
- **测试**：
  - `tests/`（新增 Lua 删除脚本、幂等键释放、单条删除权限与 409/404、死信批量删除、队列 purge、Flusher 幽灵记录防护单元测试）
