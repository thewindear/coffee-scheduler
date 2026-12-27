# Proposal: dlq-auto-retry

## Why

当上游服务存在间歇性不稳定（例如 SSL/HTTPS 连接超时）时，大量任务会在短暂抖动后进入死信队列，需要人工每日巡检和手动重跑。借助 `dlq-retry-count` 提供的死信重试计数能力，需要一个复用现有系统配置与每日定时调度模式的「死信自动重试」机制，在每日固定时间自动重跑未超限的死信任务，同时自动排除暂停队列、指定排除队列和已达上限的毒丸任务。

## What Changes

- **复用 `system_settings` 表存储策略与执行快照**（无需新增数据库表或 Alembic 迁移）：
  - 在 `app/core/system_settings.py` 新增配置键 `dlq_auto_retry` 与 `dlq_auto_retry_last_run`，以及 Redis 分布式锁 `{prefix}:lock:dlq_auto_retry`（`DLQ_AUTO_RETRY_LOCK_SECONDS = 300`）。
  - 策略字段：`enabled`（默认 `false`）、`schedule_time`（服务端本地时区 24 小时制 `HH:MM`，默认 `"04:00"`）、`max_dlq_retries`（全局死信自动重试上限，整数 `>= 1`，默认 `3`）、`excluded_queues`（不自动重试的队列列表，默认 `[]`）、`last_scheduled_date`（默认 `null`）。
- **自动重试执行器（`run_dlq_auto_retry`）**：
  - 发现存在死信任务的活跃/已注册队列，自动跳过 `QueueRecord.paused == True` 的队列和 `excluded_queues` 中的队列。
  - 对每个符合条件的队列做当前死信列表 `task_id` 快照并去重（`seen_ids`），防重跑失败立即回流导致死循环。
  - 跳过 `dlq_retry_count >= max_dlq_retries` 的任务并计入 `skipped_max_retries_count`；对剩余全部 `DEAD` 任务直接重跑（不设单次条数上限、不做错误过滤），每次重跑递增 `dlq_retry_count`。
  - 持久化最近一次执行摘要 `last_run`（`triggered_by`、`started_at`、`finished_at`、`duration_ms`、`processed_queues`、`skipped_paused_queues`、`skipped_excluded_queues`、`retried_count`、`skipped_max_retries_count`、`error`）。
- **每日固定时间调度**：
  - 在 `app/services/scheduler_loop.py` 的 `SchedulerEngine` 中接入 `auto_retry_dlq_once`，复用与 `cleanup_event_history_once` 相同的每分钟轻量检查、`last_scheduled_date` 防重与 Redis 分布式锁机制。
- **管理员系统配置 API（`app/api/v1/settings.py`）**：仅限 `administrator` 访问：
  - `GET /api/v1/admin/settings/dlq-auto-retry`
  - `PATCH /api/v1/admin/settings/dlq-auto-retry`（保留已有 `last_scheduled_date`）
  - `POST /api/v1/admin/settings/dlq-auto-retry/run`（手动立即触发，并发锁冲突返回 `409 Conflict`）
- **Web 管理端**：
  - `web/src/api/settings.ts` 与 `web/src/features/settings/SettingsPage.tsx`：新增「死信自动重试」卡片，支持启用开关、每日执行时间（`HH:MM`）、全局 `max_dlq_retries`、排除队列（`excluded_queues`）选择/输入、最近一次执行摘要展示，以及带二次确认的「立即执行一次」按钮；页面刷新按钮同步刷新该卡片。
  - `web/src/features/dlq/DlqPage.tsx`：当管理员获取到全局 `max_dlq_retries` 配置时，对 `dlq_retry_count >= max_dlq_retries` 的任务展示视觉标识（如 `3/3` /「已达自动重试上限」），同时保持手动重试操作可用。
  - 补齐 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 对应文案。

## Capabilities

### New Capabilities

- `dlq-auto-retry`: 基于 `system_settings` 的死信自动重试策略持久化、每日固定时间点调度、队列暂停/排除与 `max_dlq_retries` 超限跳过逻辑、快照防死循环执行器及管理员配置/手动触发 API。

### Modified Capabilities

- `add-web-management-pages`: 在仅限管理员访问的 `/admin/settings` 系统配置页新增「死信自动重试」卡片，支持策略配置、最近执行摘要查看与二次确认手动执行。
- `add-web-monitoring-pages`: 在 `/dlq` 死信队列页中，当可获取全局 `max_dlq_retries` 时高亮标记已达自动重试上限的任务，并保持人工手动重试可用。

## 不包含 / Non-goals

- 不支持标准 Cron 表达式或天内多时段/按间隔调度（仅支持每天固定 `HH:MM`）。
- 不支持按队列或按任务覆盖 `max_dlq_retries`（仅全局统一配置）。
- 不支持按错误码或错误信息关键词过滤待重试死信。
- 不设置单次执行或单队列最大重试条数限流。
- 不修改 Python SDK（`sdk/python`）。

## Impact

- **前置依赖**：依赖 `dlq-retry-count` 提供的 `task_records.dlq_retry_count` 字段与累加语义。
- **数据库**：复用已有 `system_settings` 表，无新表或迁移脚本。
- **后端**：修改 `app/core/system_settings.py`、`app/services/scheduler_loop.py`、`app/api/v1/settings.py`（并复用 `TaskDispatcher` 的快照与重试能力）。
- **前端**：修改 `web/src/api/settings.ts`、`web/src/features/settings/SettingsPage.tsx`、`web/src/features/dlq/DlqPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：新增 `tests/test_dlq_auto_retry.py`，覆盖策略校验、跳过暂停/排除队列、跳过超限任务、快照防死循环、调度器单次触发、锁冲突 409 与管理员权限校验。
