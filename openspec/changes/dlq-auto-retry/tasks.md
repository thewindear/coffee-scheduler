# Tasks

## 1. 死信自动重试策略与执行引擎

- [x] 1.1 在 `app/core/system_settings.py` 中新增 `dlq_auto_retry` 与 `dlq_auto_retry_last_run` 默认值、参数校验（`schedule_time`、`max_dlq_retries >= 1`、`excluded_queues` 去重去空白）、读写函数与锁键 `dlq_auto_retry_lock_key`，并实现 `run_dlq_auto_retry`（跳过 `paused` 与排除队列、快照防死循环、跳过 `dlq_retry_count >= max_dlq_retries` 任务并持久化 `last_run` 摘要）。
- [x] 1.2 在 `app/services/scheduler_loop.py` 的 `SchedulerEngine` 中新增 `auto_retry_dlq_once` 并接入后台调度循环（复用每日固定 `HH:MM`、`last_scheduled_date` 防重与 Redis 分布式锁）。

## 2. 管理员配置 API

- [x] 2.1 在 `app/api/v1/settings.py` 中新增仅限管理员的 `GET /dlq-auto-retry`、`PATCH /dlq-auto-retry`（保留 `last_scheduled_date`）与 `POST /dlq-auto-retry/run`（锁冲突返回 `409 Conflict`）。
- [x] 2.2 新增 `tests/test_dlq_auto_retry.py`，覆盖默认配置读取、非法参数 `422`、非管理员 `403`、跳过暂停/排除队列与超限任务、快照防死循环、调度器单次触发、以及手动触发并发锁冲突 `409`。

## 3. Web 控制台

- [x] 3.1 在 `web/src/api/settings.ts` 中新增 `dlq-auto-retry` 类型与请求函数，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补齐系统配置页与死信页超限标识双语文案。
- [x] 3.2 在 `web/src/features/settings/SettingsPage.tsx` 新增「死信自动重试」卡片（启用开关、`HH:MM`、`max_dlq_retries`、`excluded_queues`、最近一次执行摘要及带二次确认的「立即执行一次」按钮），并让页面刷新按钮同步刷新该卡片。
- [x] 3.3 在 `web/src/features/dlq/DlqPage.tsx` 中仅对管理员读取 `dlq-auto-retry` 配置的 `max_dlq_retries`，在死信重试次数列展示 `dlq_retry_count / max_dlq_retries` 并对超限任务展示视觉徽章标识，同时保持手动重试操作可用。

## 4. 集成验证

- [x] 4.1 运行 `pytest tests/test_dlq_auto_retry.py`、`ruff check` 与前端 `npm run build`，验证全部测试、代码检查与构建通过。
- [x] 4.2 运行 `openspec status --change dlq-auto-retry` 与 `git status --short`，确认变更完整且范围符合预期。
