# Design: dlq-auto-retry

## Context

`coffee-scheduler` 已经在 `app/core/system_settings.py`、`app/services/scheduler_loop.py`、`app/api/v1/settings.py` 与 `web/src/features/settings/SettingsPage.tsx` 中建立了成熟的「每日固定时间点（`HH:MM`）+ Redis 分布式锁 + `last_scheduled_date` + `last_run` 快照 + 管理员配置页与立即执行」模式（用于 `task_history_cleanup` 与 `event_history_cleanup`）。本设计直接复用该模式，零新增数据库表或迁移。

## Goals / Non-Goals

**Goals:**
- 复用 `system_settings` 表持久化死信自动重试策略与最近一次执行摘要。
- 在 `SchedulerEngine` 中每天按服务端本地时区固定 `HH:MM` 自动触发一次。
- 自动跳过已暂停队列（`QueueRecord.paused == True`）、`excluded_queues` 队列及 `dlq_retry_count >= max_dlq_retries` 的任务。
- 对其余符合条件的死信任务采用快照 + `seen_ids` 去重，防止失败回流死循环。
- 在 `/admin/settings` 提供完整配置与手动触发 UI，并在 `/dlq` 中（管理员视角）标出已达自动重试上限的任务。

**Non-Goals:**
- 不支持 Cron 表达式、多时段或按间隔调度。
- 不支持按队列/按任务覆盖 `max_dlq_retries`。
- 不支持按错误码/关键词过滤。
- 不设置单次执行条数上限。
- 不修改 Python SDK。

## Decisions

### Decision 1: 复用 `system_settings` 配置键与校验函数
在 `app/core/system_settings.py` 中新增：
- `DLQ_AUTO_RETRY_KEY = "dlq_auto_retry"`
- `DLQ_AUTO_RETRY_LAST_RUN_KEY = "dlq_auto_retry_last_run"`
- `DLQ_AUTO_RETRY_LOCK_SECONDS = 300`
- `dlq_auto_retry_lock_key(prefix)` -> `f"{prefix}:lock:dlq_auto_retry"`
- 复用既有 `validate_schedule_time`，新增 `validate_max_dlq_retries`（正整数 `>= 1`）与 `validate_excluded_queues`（去空白、去重、保序）。

### Decision 2: 候选队列发现与跳过逻辑
执行 `run_dlq_auto_retry` 时：
1. 从 `QueueRecord`（及 Redis `active_queues_key()`）收集全部候选队列名并排序去重。
2. 查询 `QueueRecord` 获取各队列的 `paused` 状态。
3. 依次检查：
   - 若在 `excluded_queues` 中 -> 记入 `skipped_excluded_queues`，跳过；
   - 若 `paused == True` -> 记入 `skipped_paused_queues`，跳过；
   - 若 Redis `dlq_key(queue)` 长度为 `0` -> 直接跳过（不计入 `processed_queues`）。
4. 对有死信的队列执行快照（`lrange(key, 0, -1)` + `seen_ids` 去重），分批读取任务详情：
   - 若 `detail.status != "DEAD"` -> 跳过；
   - 若 `detail.dlq_retry_count >= policy["max_dlq_retries"]` -> `skipped_max_retries_count += 1`，跳过；
   - 否则调用 `dispatcher._retry_task(detail, TaskRetryRequest())`，成功则 `retried_count += 1`，遇到 `409 Conflict` 安全跳过。
5. 使用 `try / finally` 持久化 `last_run` 摘要（即使中途异常也记录 `error`）。

### Decision 3: 调度器与 API 边界
- `SchedulerEngine.auto_retry_dlq_once` 与 `cleanup_event_history_once` 完全对称：判断 `enabled`、`now_hhmm >= schedule_time`、`last_scheduled_date != today_str`，通过 Redis 锁互斥执行，执行成功后更新 `last_scheduled_date`。
- `app/api/v1/settings.py` 新增 `/dlq-auto-retry` 三个管理员端点，复用 `_require_admin`、锁冲突 `409 Conflict` 语义与 `PATCH` 保留 `last_scheduled_date` 逻辑。

### Decision 4: 前端联动
- `SettingsPage.tsx` 新增第三张卡片「死信自动重试」，结构与前两张清理卡片保持一致；`excluded_queues` 支持展示已注册队列勾选或手动输入添加（方便排除尚未在管理表注册的队列）。
- `DlqPage.tsx` 仅在 `isAdmin(identity)` 时查询 `['admin-settings', 'dlq-auto-retry']` 以获取全局 `max_dlq_retries`；若获取到则在 `dlq_retry_count` 列展示 `count / max`，并对 `count >= max` 显示警告 Badge；非管理员不发起该请求，正常展示纯数字 `dlq_retry_count`。

## Risks / Trade-offs

- **依赖顺序**：必须先合入并执行 `dlq-retry-count`（提供 `task_records.dlq_retry_count` 迁移与 `_retry_task` 累加逻辑），否则超限判断无法生效。
- **锁过期时间**：大批量队列重跑如果超过 300 秒可能导致锁提前释放；首版沿用 `event_history_cleanup` 的 300 秒锁配置，并在执行逻辑中做好 `409 Conflict` 并发容错与单条任务原子锁保护。
