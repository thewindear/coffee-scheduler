## ADDED Requirements

### Requirement: 死信自动重试策略持久化与管理员配置 API

系统 SHALL 复用 `system_settings` 表持久化键为 `dlq_auto_retry` 的策略与键为 `dlq_auto_retry_last_run` 的最近执行摘要，并在 `app/api/v1/settings.py` 提供仅限管理员访问的以下接口：
- `GET /api/v1/admin/settings/dlq-auto-retry`
- `PATCH /api/v1/admin/settings/dlq-auto-retry`（更新时保留既有 `last_scheduled_date`）
- `POST /api/v1/admin/settings/dlq-auto-retry/run`（手动立即触发一次，并发锁冲突时返回 `409 Conflict`）

策略字段 SHALL 包含：`enabled`（默认 `false`）、`schedule_time`（服务端本地时区 24 小时制 `HH:MM`，默认 `"04:00"`）、`max_dlq_retries`（整数 `>= 1`，默认 `3`）、`excluded_queues`（队列名字符串列表，去重并过滤空白项，默认 `[]`）、`last_scheduled_date`（默认 `null`）。

#### Scenario: 读取默认死信自动重试策略
- **WHEN** `system_settings` 中尚未保存 `dlq_auto_retry` 时管理员调用 `GET /api/v1/admin/settings/dlq-auto-retry`
- **THEN** 返回默认值 `enabled=false`、`schedule_time="04:00"`、`max_dlq_retries=3`、`excluded_queues=[]`、`last_run=null`。

#### Scenario: 更新策略校验非法参数并保留 last_scheduled_date
- **WHEN** 管理员调用 `PATCH /api/v1/admin/settings/dlq-auto-retry` 传入非法 `schedule_time` 或 `max_dlq_retries < 1`
- **THEN** 返回 `422 Unprocessable Entity`；传入合法参数时持久化新配置并保留原有的 `last_scheduled_date`。

#### Scenario: 非管理员访问被拒绝
- **WHEN** 非管理员调用上述任意 `dlq-auto-retry` 管理接口
- **THEN** 返回 `403 Forbidden`。

### Requirement: 每日定时自动重试执行与队列/超限跳过规则

`SchedulerEngine` SHALL 接入 `auto_retry_dlq_once`，每分钟轻量检查一次：当 `enabled=true`、当前服务端本地日期与 `last_scheduled_date` 不同且当前 `HH:MM >= schedule_time` 时，尝试获取 Redis 分布式锁 `{prefix}:lock:dlq_auto_retry` 执行 `run_dlq_auto_retry`。

`run_dlq_auto_retry` MUST 遵守以下规则：
- 自动跳过 `QueueRecord.paused == True` 的队列，并记录至 `skipped_paused_queues`。
- 自动跳过位于 `excluded_queues` 中的队列，并记录至 `skipped_excluded_queues`。
- 对其余存在死信的队列执行当前 Redis DLQ `task_id` 快照与 `seen_ids` 去重，确保每条任务在单次执行中最多重试一次（防重跑失败回流死循环）。
- 跳过 `dlq_retry_count >= max_dlq_retries` 的任务并计入 `skipped_max_retries_count`；对剩余全部 `DEAD` 任务直接重跑（不设单次条数上限、不做错误码过滤），且每次重跑递增 `dlq_retry_count`。
- 执行结束后将摘要写入 `dlq_auto_retry_last_run`，包含 `triggered_by`、`started_at`、`finished_at`、`duration_ms`、`processed_queues`、`skipped_paused_queues`、`skipped_excluded_queues`、`retried_count`、`skipped_max_retries_count`、`error`。

#### Scenario: 跳过暂停队列、排除队列与超限任务
- **WHEN** 存在一个暂停队列、一个在 `excluded_queues` 中的队列，以及一个正常队列（含 1 条 `dlq_retry_count=2` 的任务和 1 条 `dlq_retry_count=3` 的任务，全局 `max_dlq_retries=3`）
- **THEN** 执行器跳过暂停队列与排除队列，在正常队列中跳过 `dlq_retry_count=3` 的任务（`skipped_max_retries_count=1`），仅重跑 `dlq_retry_count=2` 的任务（`retried_count=1`，其计数变为 `3`）。

#### Scenario: 同一天不重复触发与分布式锁防并发
- **WHEN** 当日 `last_scheduled_date` 已记录，或另一实例正持有 `{prefix}:lock:dlq_auto_retry` 锁
- **THEN** 定时任务跳过本次执行；若是手动调用 `POST /api/v1/admin/settings/dlq-auto-retry/run` 遇到锁冲突，则返回 `409 Conflict`。
