# redis-task-storage Specification

## Purpose
TBD - created by archiving change optimize-redis-task-hash. Update Purpose after archive.

## Requirements

### Requirement: 运行中任务 Redis Hash 最小必要字段集

服务端在将任务写入 Redis `cs:task:<task_id>` Hash 时 SHALL 仅存储调度与执行期必需字段：严禁写入冗余字段 `task_id` 与 `created_at_ms`，SHALL 跳过所有空值/空字符串字段，并省略等于默认值的字段（`task_kind == "normal"`、`retry_count == 0`、`lease_generation == 0`）。

#### Scenario: 提交普通任务时省略冗余、空值与默认值字段
- **WHEN** 调用方提交一个不带 `idempotency_key`、`business_id`、`task_type`、`business_request_id` 的普通任务
- **THEN** Redis `cs:task:<task_id>` Hash 中不包含 `task_id`、`created_at_ms`、`idempotency_key`、`business_id`、`task_type`、`business_request_id`、`task_kind`、`retry_count`、`lease_generation`，且任务可正常完成 `pull`、`heartbeat`、`ack` 与 `nack` 全流程。

### Requirement: 终态任务 Redis 极简存根与默认短 TTL

任务进入 `SUCCEEDED` 或 `DEAD` 终态时，服务端 SHALL 不再向 `cs:task:<task_id>` 写入 `receipt` 正文，并 SHALL 立即清理 `payload`、`receipt`、`lease_ttl`、`max_retries`、`priority`、`scheduled_at`、`retry_count`、`pulled_at`、`idempotency_key`、`business_request_id`、`artifacts`、`source_task_id`、`completion_id`、`step`、`parent_task_id`、`rerun_of_task_id` 等非必要字段，仅保留 `ack` 幂等与鉴权必需的极简存根，同时设置默认 `300` 秒的过期时间（可通过 `TASK_HASH_TTL_SECONDS` 配置）。

#### Scenario: 任务 ACK 完成后转为极简存根且保持幂等
- **WHEN** Worker 对拉取到的任务执行 `ack` 成功，随后以相同的 `worker_id`、`lease_generation` 和回执内容再次发起重复 `ack`
- **THEN** 首次 `ack` 后 Redis `cs:task:<task_id>` 中已不包含 `payload`、`receipt` 等被清理字段，仅保留终态存根并带有 `TASK_HASH_TTL_SECONDS`（默认 300s）过期时间；重复 `ack` 仍直接命中 Redis 存根并返回幂等成功。

#### Scenario: 任务 NACK 或租约超时进入 DEAD 后清理 Redis 且不丢失 MySQL 落库数据
- **WHEN** 任务因不可重试 `nack` 或租约超时回收进入 `DEAD` 状态
- **THEN** MySQL 中完整保存了该任务的 `payload` 与失败 `receipt`，同时 Redis `cs:task:<task_id>` 已清理 `payload`、`receipt` 等非必要字段并设置了过期时间。

### Requirement: 终态任务详情查询优先回源 MySQL 与异步窗口兜底

当查询任务详情（`GET /api/v1/tasks/{task_id}`）命中 Redis 中的终态存根（`status` 为 `SUCCEEDED` 或 `DEAD`）时，服务端 SHALL 优先读取 MySQL 中已落盘的完整记录以返回完整的 `payload` 与 `receipt`；若 MySQL 尚未反映最新终态（例如普通任务处于异步刷盘窗口内），服务端 SHALL 使用 Redis 存根中的最新终态字段兜底返回，保证状态实时可见。

#### Scenario: 终态查询返回完整载荷且支持死信重试恢复
- **WHEN** 任务进入 `SUCCEEDED` 或 `DEAD` 并落库 MySQL 后，客户端查询任务详情或对 `DEAD` 任务发起重试
- **THEN** 查询接口返回完整的 `payload` 与 `receipt`，且对 `DEAD` 任务发起重试时能完整恢复原 `payload` 并重新入队。
