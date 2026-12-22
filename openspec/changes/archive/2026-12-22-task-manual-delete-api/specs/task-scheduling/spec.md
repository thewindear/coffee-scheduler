## ADDED Requirements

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
