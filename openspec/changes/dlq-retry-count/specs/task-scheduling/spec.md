## ADDED Requirements

### Requirement: 死信任务重跑次数持久化与查询透传

系统 SHALL 在 `task_records` 表中持久化 `dlq_retry_count`（`SmallInteger`，非空，默认 `0`），记录任务累计从 `DEAD` 状态触发重跑的次数；`TaskDetailResponse`（含单条详情 `GET /api/v1/tasks/{task_id}`、任务列表 `GET /api/v1/tasks` 与死信列表 `GET /api/v1/dlq/{queue}`）SHALL 返回 `dlq_retry_count` 字段。

#### Scenario: 新任务与未从死信重跑的任务默认为 0
- **WHEN** 任务首次创建或直接执行成功，从未从 `DEAD` 状态触发重跑
- **THEN** 数据库与任务查询 API 返回的 `dlq_retry_count` 均为 `0`。

#### Scenario: 从 DEAD 状态重跑一次后计数递增并持久化
- **WHEN** 状态为 `DEAD` 的任务通过单条重试、批量重试或后续自动重试触发重跑
- **THEN** 系统将 `dlq_retry_count` 递增 `1` 并持久化到 MySQL `task_records`；即使任务随后再次失败进入 `DEAD` 且 Redis Hash 字段被 `nack.lua`/`reap_lease.lua` 裁剪，再次查询该任务仍能返回递增后的 `dlq_retry_count`。

#### Scenario: SUCCEEDED 任务手动补跑不递增 dlq_retry_count
- **WHEN** 状态为 `SUCCEEDED` 的源任务触发手动补跑/重跑
- **THEN** 系统保持原有 `dlq_retry_count` 不变，不会将其加 `1`。

#### Scenario: 任务状态保持 DEAD 且不拦截人工重试
- **WHEN** 某条 `DEAD` 任务的 `dlq_retry_count` 达到任意正整数（如 `3` 或更高）
- **THEN** 任务状态仍保持 `DEAD` 不变，人工调用重试接口仍可成功重跑且 `dlq_retry_count` 继续累加。
