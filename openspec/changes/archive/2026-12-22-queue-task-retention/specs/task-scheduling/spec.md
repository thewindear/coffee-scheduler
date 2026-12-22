## ADDED Requirements

### Requirement: 后台定期自动清理超过保留期限的队列任务

`Settings` SHALL 提供 `default_task_retention_seconds`（默认 `259200` 秒 / 3 天）、`default_task_retention_action`（默认 `"expire"`）、`task_retention_interval_ms`（默认 `60000`）与 `task_retention_batch_size`（默认 `200`）；`SchedulerLoop` SHALL 运行周期清理循环 `sched-retention`（`expire_retention_once()`），通过原子 Lua 脚本 `app/lua/expire_task.lua` 移除超龄的 `READY`/`DELAYED`/`DEAD` 任务并跳过 `RUNNING` 任务，然后按队列有效动作将 MySQL `TaskRecord` 标记为 `EXPIRED` 或物理删除。

#### Scenario: 默认 expire 策略清理 Redis 积压并标记 MySQL 为 EXPIRED
- **WHEN** 某队列存在 `created_at` 超过其有效保留时长（默认 3 天）且状态为 `READY`、`DELAYED` 或 `DEAD` 的任务，且有效策略为 `"expire"`
- **THEN** `expire_retention_once()` 原子移除该任务在 Redis 队列与 Task Hash 中的数据，并将 MySQL 中对应 `TaskRecord.status` 更新为 `"EXPIRED"`（`error_code="RETENTION_EXPIRED"`）。

#### Scenario: delete 策略清理 Redis 并物理删除超龄 TaskRecord
- **WHEN** 某队列配置 `task_retention_action="delete"` 且存在超龄的未消费/死信任务
- **THEN** `expire_retention_once()` 在清理 Redis 的同时物理删除对应的 MySQL `TaskRecord` 行，但不删除 `event_records` 或 `delivery_dispatches`。

#### Scenario: 跳过正在执行中（RUNNING）的任务
- **WHEN** 超龄任务在执行 `expire_task.lua` 时其 Redis 状态已变为 `RUNNING`
- **THEN** Lua 脚本返回 `"SKIPPED_RUNNING"`，不从 Redis 移除该任务且不修改其 MySQL 状态。

#### Scenario: 保留时长设为 0 时不执行超期清理
- **WHEN** 某队列设置 `task_retention_seconds=0`（永不过期）
- **THEN** `expire_retention_once()` 跳过该队列，不清理其 Redis 或 MySQL 任务。
