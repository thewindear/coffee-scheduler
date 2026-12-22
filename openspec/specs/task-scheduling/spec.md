# task-scheduling Specification

## Purpose
TBD - created by archiving change init-coffee-scheduler. Update Purpose after archive.

## Requirements

### Requirement: 任务提交与延迟调度
系统 SHALL 支持通过 HTTP API 提交单条或批量即时任务与延迟任务（支持指定 `priority` 优先级 0~9，默认 5），并将其写入 Redis 热路径。

#### Scenario: 提交即时任务
- **WHEN** 生产端调用 `POST /api/v1/tasks` 且未指定未来执行时间（`delay_seconds=0` 且无 `run_at`）
- **THEN** 系统生成唯一 `task_id`，将任务元数据（含 `priority`）写入 `cs:task:{task_id}`，以 `(9 - priority) * 1e13 + now_ms` 为基础分值写入 `cs:ready:{queue}`，并确保新任务排在已就绪的同优先级任务之后
- **AND** 将创建事件投递至异步刷盘队列等待写入 MySQL

#### Scenario: 提交延迟任务并到期搬运
- **WHEN** 生产端提交带有 `delay_seconds > 0` 或未来 `run_at` 的任务
- **THEN** 系统将任务写入分片延迟队列 `cs:delay:{shard}`，其 `score` 为目标执行毫秒时间戳
- **AND** 当系统时间到达 `score` 时，Scheduler 的 `pump.lua` 自动将其原子搬运至 `cs:ready:{queue}`

### Requirement: 幂等防重提交
系统 SHALL 支持基于 `idempotency_key` 的提交防重机制，避免上游重试导致重复调度。

#### Scenario: 重复提交相同幂等键
- **WHEN** 生产端在有效时间窗口内两次提交带有相同 `idempotency_key` 的任务
- **THEN** 系统通过 Redis `SET NX EX` 拦截重复写入，返回首次创建时对应的 `task_id`
- **AND** 不会在 `cs:ready:{queue}` 或 `cs:delay:{shard}` 中产生重复任务实例

### Requirement: Cron 周期任务调度
系统 SHALL 支持创建、更新、启停 Cron 周期规则，并在到期时自动生成任务实例。

#### Scenario: Cron 规则到期触发
- **WHEN** `cron_jobs` 表中某条启用状态的规则 `next_run_at <= now`
- **THEN** 持有选主锁的 Scheduler 使用 `croniter` 计算下一次执行时间并通过乐观锁更新 `next_run_at`
- **AND** 自动生成一条任务实例投入对应 `cs:ready:{queue}` 供外部消费端拉取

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

### Requirement: 手动物理删除单个未执行或死信任务

系统 SHALL 提供 `DELETE /api/v1/tasks/{task_id}` 接口，允许具备对应权限的调用方物理删除状态为 `DELAYED`、`READY` 或 `DEAD` 的单个任务。删除时 MUST 先通过原子 Lua 脚本 `app/lua/delete_task.lua` 移除 Redis 中的调度索引与 Task Hash，再物理删除 MySQL `task_records` 中对应记录；同时 MUST 与 `AsyncFlusher` 协调，避免尚未落盘的新任务在删除后被回写为幽灵记录。对于 `RUNNING`、`SUCCEEDED` 或 `EXPIRED` 状态的任务 MUST 返回 `409 Conflict` 且不删除任何数据；任务不存在时返回 `404 Not Found`。

#### Scenario: 删除 DELAYED 或 READY 未执行任务
- **WHEN** 具备目标业务与队列 `task_delete` 权限的调用方请求 `DELETE /api/v1/tasks/{task_id}`，且任务状态为 `DELAYED` 或 `READY`
- **THEN** 系统原子移除该任务在 Redis `delay`/`ready` 集合及 Task Hash 中的数据，物理删除 MySQL `task_records` 记录，并返回 `200 OK` 及 `{task_id, queue, status}`。

#### Scenario: 删除 DEAD 死信任务
- **WHEN** 具备 `task_delete` 或 `dlq_delete` 权限（匹配目标业务与队列）的调用方请求 `DELETE /api/v1/tasks/{task_id}`，且任务状态为 `DEAD`
- **THEN** 系统从 Redis `dlq` 列表与 Task Hash 移除该任务，物理删除 MySQL `task_records` 记录，并返回 `200 OK`。

#### Scenario: 拒绝删除 RUNNING、SUCCEEDED 或 EXPIRED 状态任务
- **WHEN** 目标任务在 Redis 或 MySQL 中的状态为 `RUNNING`、`SUCCEEDED` 或 `EXPIRED`
- **THEN** `delete_task.lua` 不修改 Redis 数据，接口返回 `409 Conflict`，MySQL `task_records` 保持不变。

#### Scenario: 刚提交尚未刷盘的任务删除后不产生幽灵记录
- **WHEN** 任务提交后仍处于 `AsyncFlusher` 待刷盘内存队列中就被调用方通过 `DELETE /api/v1/tasks/{task_id}` 删除
- **THEN** 后台 `AsyncFlusher` 随后执行刷盘时跳过该已删除的 `task_id`，MySQL 中不会重新插入该记录。

### Requirement: 手动删除任务时同步释放 Redis 幂等键

系统在提交带 `idempotency_key` 的任务时 SHALL 在 Redis Task Hash 中记录 `idemp_scope_key`；在 `delete_task.lua` 执行删除时，若该字段存在且 Redis 中对应 `cs:idemp:{idemp_scope_key}` 的当前值等于被删除的 `task_id`，MUST 同步原子 `DEL` 该幂等键，允许调用方立即使用同一 `idempotency_key` 重新提交。

#### Scenario: 删除后立即使用相同 idempotency_key 重新提交
- **WHEN** 调用方提交带 `idempotency_key` 的任务，手动物理删除该任务后立即用相同 `idempotency_key` 再次提交
- **THEN** 原幂等键已在删除时被释放，第二次提交创建新任务并返回 `deduplicated=false`。

#### Scenario: 幂等键已指向其他任务时不误删
- **WHEN** Redis 中 `cs:idemp:{idemp_scope_key}` 存储的 `task_id` 与当前被删除任务不一致
- **THEN** `delete_task.lua` 仅删除目标任务，不删除该幂等键。

#### Scenario: 兼容无 idemp_scope_key 字段的历史任务
- **WHEN** 删除的任务 Hash 中不存在 `idemp_scope_key` 字段
- **THEN** `delete_task.lua` 正常完成任务删除并跳过幂等键清理，不报错。

### Requirement: 批量删除或清空队列死信任务

系统 SHALL 提供 `POST /api/v1/dlq/{queue}/delete` 接口，校验调用方的 `dlq_delete` 权限，支持通过 `task_ids`（最多 500 条）或 `limit`（1..500，默认 100）批量物理删除可见的 `DEAD` 状态任务，并返回 `{deleted_count, skipped_count, deleted_task_ids}`。

#### Scenario: 按 task_ids 批量删除死信任务
- **WHEN** 具备 `dlq_delete` 权限的调用方传入目标队列的多个 `DEAD` 任务 ID
- **THEN** 系统原子移除这些任务在 Redis 与 MySQL 中的数据并释放对应幂等键，返回准确的 `deleted_count` 与 `deleted_task_ids`。

#### Scenario: 按 limit 清空可见死信任务并跳过非 DEAD 项
- **WHEN** 调用方不传 `task_ids` 而传 `limit`，或传入列表中有任务已并发恢复/非 `DEAD` 状态
- **THEN** 系统删除可见的 `DEAD` 任务，跳过非 `DEAD` 任务并将其计入 `skipped_count`。

#### Scenario: 跨队列或无权限访问被拒绝
- **WHEN** 调用方缺少目标队列的 `dlq_delete` 权限，或 `task_ids` 中包含不属于路径 `queue` 的任务
- **THEN** 接口返回 `403 Forbidden`。
