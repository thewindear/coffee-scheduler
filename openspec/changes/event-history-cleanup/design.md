# Design: event-history-cleanup

## Context

See `proposal.md` for motivation. Key codebase facts:
- `system_settings` table (added by `0016_add_system_settings.py`) already persists key-value JSON configs for `task_history_cleanup` and `task_history_cleanup_last_run`.
- `event_records`, `delivery_dispatches`, and `event_kafka_outbox` are non-partitioned InnoDB tables with `created_at` (UTC naive `DateTime`).
- `event_kafka_outbox.status` values: `PENDING`, `PUBLISHED`.
- `delivery_dispatches.status` values: `PENDING`, `DISPATCHED`, `KAFKA_PUBLISHED`, `CONSUMED`, `FAILED`, `WEBHOOK_SUCCEEDED`, `WEBHOOK_FAILED`.
- `SchedulerEngine` runs periodic tasks in `app/services/scheduler_loop.py`, including `cleanup_task_history_once` every 60 seconds using a Redis distributed lock and local wall-clock `HH:MM` check.
- `/admin/settings` already exists and is gated by `isAdmin` on the frontend and `_require_admin` on the backend.

## Goals / Non-Goals

**Goals:**
- Reuse `system_settings` without any database migration.
- Delete expired event history safely in small transactional batches to avoid long locks or replication lag.
- Guarantee `PENDING` outbox/dispatch records are never deleted.
- Guarantee referential integrity so `event_records` with any remaining child dispatch or outbox row (e.g. `PENDING` or a recent rerun) are never deleted.
- Provide at-most-once daily execution across restarts and multi-replica deployments.

**Non-Goals:**
- Partitioning or altering DDL of event tables.
- Running `OPTIMIZE TABLE` automatically.
- Deleting external OSS/S3 artifacts.
- Per-business or per-event-type retention overrides.
- Changing `task-history-cleanup`.

## Decisions

### 1. Settings Keys & Defaults (Reusing `system_settings`)
Keys stored in `system_settings`:
- `event_history_cleanup`:
  ```json
  {
    "enabled": false,
    "retention_days": 30,
    "schedule_time": "03:30",
    "last_scheduled_date": null
  }
  ```
- `event_history_cleanup_last_run`:
  ```json
  {
    "triggered_by": "scheduled",
    "started_at": "2026-12-27T03:30:01+08:00",
    "finished_at": "2026-12-27T03:30:02+08:00",
    "duration_ms": 120,
    "deleted_outbox_rows": 0,
    "deleted_dispatch_rows": 0,
    "deleted_event_rows": 0,
    "skipped_event_rows": 0,
    "error": null
  }
  ```
Default `schedule_time` is `"03:30"` to stagger 30 minutes after `task_history_cleanup`'s default `"03:00"`.

### 2. Dependency-Ordered Batched Primary-Key DELETE
Compute `cutoff_utc = datetime(utc_today.year, utc_today.month, utc_today.day) - timedelta(days=retention_days)`.
Each table is cleaned in batches of `batch_size` (default `1000`), each batch in its own short transaction (`async with session_factory.begin() as session:`):
1. `event_kafka_outbox`: select `outbox_id` where `created_at < cutoff_utc` and `status == "PUBLISHED"`, ordered by `created_at ASC`, limit `batch_size`; delete by `outbox_id IN (...)`.
2. `delivery_dispatches`: select `dispatch_id` where `created_at < cutoff_utc` and `status NOT IN ("PENDING")`, ordered by `created_at ASC`, limit `batch_size`; delete by `dispatch_id IN (...)`.
3. `event_records`: select `event_id` where `created_at < cutoff_utc` AND `NOT EXISTS (SELECT 1 FROM delivery_dispatches WHERE event_id = event_records.event_id)` AND `NOT EXISTS (SELECT 1 FROM event_kafka_outbox WHERE event_id = event_records.event_id)`, ordered by `created_at ASC`, limit `batch_size`; delete by `event_id IN (...)`.
4. After deletion loops finish, compute `skipped_event_rows` as `SELECT COUNT(*) FROM event_records WHERE created_at < cutoff_utc`.

Using `NOT EXISTS` ensures both MySQL and SQLite avoid deleting parent events with remaining `PENDING` or recent rerun child rows, and avoids infinite loops on protected rows.

### 3. Daily Scheduling & Locking
- Add `cleanup_event_history_once` to `SchedulerEngine`, scheduled every 60 seconds (`sched-event-history-cleanup`).
- Evaluate server local `now.strftime("%H:%M") >= schedule_time` and `last_scheduled_date != now.date().isoformat()`.
- Acquire Redis distributed lock `{prefix}:lock:event_history_cleanup` (TTL 300s, non-blocking).
- Re-read policy under the lock to prevent duplicate runs across replicas.
- Scheduled and manual triggers share the same Redis lock; manual trigger returns `409 Conflict` if locked.

### 4. Admin API (`app/api/v1/settings.py`)
Under existing `/api/v1/admin/settings` router (`AuthenticatedRoute`, `_require_admin`):
- `GET /event-cleanup` → returns policy + `last_run`.
- `PATCH /event-cleanup` → validates `retention_days >= 1`, `schedule_time` matches `^([01]\d|2[0-3]):[0-5]\d$`, rejects extra fields (`extra="forbid"`), preserves `last_scheduled_date`.
- `POST /event-cleanup/run` → acquires Redis lock, executes cleanup immediately (even when `enabled=false`), persists `last_run`, returns run summary.

### 5. Frontend `/admin/settings`
- Add `EventCleanup*` types and request helpers in `web/src/api/settings.ts`.
- Add `settings.eventCleanup.*` i18n keys in `zh-CN.json` and `en-US.json`.
- Add a second card in `web/src/features/settings/SettingsPage.tsx` with enable switch, retention days, schedule time, protection notice, last run summary (outbox/dispatch/event deleted counts, skipped event count, duration, error), and manual run confirmation dialog.

## Risks / Trade-offs

- **[Risk] Large backlog causes many batched DELETEs on first run** → Mitigation: Default `enabled=false` and `retention_days=30`; admins verify manually off-peak before enabling; each batch runs in its own short transaction.
- **[Risk] MySQL InnoDB does not immediately shrink `.ibd` files after DELETE** → Mitigation: Freed pages are reused for subsequent inserts; reclaiming physical disk space via `OPTIMIZE TABLE` is intentionally left to manual DBA operations (Non-goal).
- **[Risk] Manual trigger collides with scheduled run** → Mitigation: Shared Redis lock returns `409 Conflict`.

## Migration / Rollout & Rollback Plan

1. **数据库变更**：无需迁移（复用 `system_settings` 表）。
2. **发布应用**：更新后端 API / Scheduler 与前端静态资源。因默认 `enabled=false`，上线后不会自动删除任何数据。
3. **验证与开启**：
   - 使用管理员账号访问 `/admin/settings`，确认「历史事件清理」默认策略（`retention_days=30`、`schedule_time="03:30"`、`enabled=false`）。
   - 在业务低峰期先点击「立即执行一次」，检查删除的 Outbox/派发/事件行数、跳过事件数与耗时。
   - 确认无误后开启「启用自动清理」开关。
4. **应急回滚**：直接在 `/admin/settings` 关闭开关（或 `PATCH /api/v1/admin/settings/event-cleanup` 置 `enabled=false`）即可立即停止定时清理。
