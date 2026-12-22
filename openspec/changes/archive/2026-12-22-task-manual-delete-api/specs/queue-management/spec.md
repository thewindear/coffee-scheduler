## ADDED Requirements

### Requirement: 管理员一键清空队列待执行任务

系统 SHALL 提供 `POST /api/v1/admin/queues/{queue}/purge` 接口，仅允许部署级管理员（`administrator=True`）调用，用于分批物理清空指定队列中所有 `DELAYED` 与 `READY` 状态的任务，同步释放对应 Redis 幂等键并物理删除 MySQL `task_records` 记录，返回 `{queue, deleted_count, skipped_running_count}`。

#### Scenario: 管理员清空队列中的所有 DELAYED 和 READY 任务
- **WHEN** 管理员调用 `POST /api/v1/admin/queues/{queue}/purge`
- **THEN** 系统移除该队列下所有 `DELAYED` 与 `READY` 任务（包括尚未刷入 MySQL 的 Redis 就绪任务），释放其幂等键并物理删除 MySQL 对应行，返回准确的 `deleted_count`。

#### Scenario: 跳过正在执行中任务并保留 DEAD 与 SUCCEEDED 任务
- **WHEN** 目标队列同时存在 `READY`、`DELAYED`、`RUNNING`、`DEAD` 和 `SUCCEEDED` 任务
- **THEN** `purge` 仅删除 `DELAYED` 与 `READY` 任务，将并发被拉取为 `RUNNING` 的任务计入 `skipped_running_count`，且不删除 `DEAD` 与 `SUCCEEDED` 任务。

#### Scenario: 非管理员调用返回 403
- **WHEN** 非管理员服务身份调用 `POST /api/v1/admin/queues/{queue}/purge`（即使拥有 `task_delete` 权限）
- **THEN** 接口返回 `403 Forbidden`，不修改任何任务数据。
