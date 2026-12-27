# Design: task-history-cleanup

## Context

See `proposal.md` for motivation. Key codebase facts:
- `task_records` is partitioned by `RANGE COLUMNS(created_at)` with daily UTC partitions named `pYYYYMMDD` maintained by `ensure_mysql_task_records_partitions` in `app/core/db.py` under advisory lock `SHA2(CONCAT(DATABASE(), '/coffee_task_partitions'), 256)`.
- Existing queue `task_retention_seconds` / `task_retention_action` in `app/services/scheduler_loop.py` only targets `("DELAYED", "READY", "DEAD")` and skips `RUNNING`.
- Container timezone defaults to `Asia/Shanghai`, so scheduled wall-clock triggers should evaluate server local time (`datetime.now()`), while `task_records.created_at` and partition names remain UTC.
- There is currently no global settings table or `/admin/settings` page.

## Goals / Non-Goals

**Goals:**
- Provide a reusable `system_settings` table for global runtime configs (also ready for follow-up `event-history-cleanup`).
- Reclaim MySQL `.ibd` disk space instantaneously via `ALTER TABLE task_records DROP PARTITION pYYYYMMDD` when safe.
- Guarantee active statuses (`DELAYED`, `READY`, `RUNNING`) can never be deleted by historical cleanup.
- Ensure at-most-once daily execution across restarts and multi-replica deployments.
- Provide clear operational rollout and rollback steps.

**Non-Goals:**
- Cleaning `event_records`, `delivery_dispatches`, or `event_kafka_outbox` (separate change `event-history-cleanup`).
- Per-queue retention days for terminal tasks.
- Automatic `OPTIMIZE TABLE` on partitions that only underwent partial `DELETE`.

## Decisions

### 1. Data Model: Generic `system_settings` Key-Value Table
Add `SystemSetting` (`__tablename__ = "system_settings"`) via Alembic migration `0016_add_system_settings.py`:
- `key`: `String(64)` primary key (Chinese comment).
- `value`: `JSON`, nullable=False (Chinese comment).
- `updated_at`: `DateTime(timezone=False)`, server_default/onupdate `func.now()` (UTC, Chinese comment).

Keys used by this change:
- `task_history_cleanup`:
  ```json
  {
    "enabled": false,
    "retention_days": 7,
    "schedule_time": "03:00",
    "statuses": ["SUCCEEDED", "EXPIRED"],
    "last_scheduled_date": null
  }
  ```
- `task_history_cleanup_last_run`:
  ```json
  {
    "triggered_by": "scheduled",
    "started_at": "2026-12-27T03:00:01+08:00",
    "finished_at": "2026-12-27T03:00:02+08:00",
    "duration_ms": 120,
    "dropped_partitions": ["p20261219"],
    "skipped_partitions": [],
    "deleted_rows": 0,
    "error": null
  }
  ```

### 2. Partition Drop + Residual Protection Strategy
Reuse advisory lock `SHA2(CONCAT(DATABASE(), '/coffee_task_partitions'), 256)` in `app/core/db.py` so partition creation and deletion never race.
- Enumerate `PARTITION_NAME` from `information_schema.PARTITIONS` for `task_records`.
- Always keep at least 1 partition (`len(existing) > 1`).
- Parse `pYYYYMMDD` as UTC date. Eligible if `part_date < today_utc - timedelta(days=retention_days)`.
- For each eligible partition (oldest first):
  - Check existence of any protected row inside `[day_start, day_end)` where `status NOT IN cleanup_statuses` (fast `SELECT 1 ... LIMIT 1`).
  - If **none** exist: execute `ALTER TABLE task_records DROP PARTITION pYYYYMMDD` and append to `dropped_partitions`.
  - If **at least one** protected row exists: append to `skipped_partitions`, and run batched `DELETE FROM task_records WHERE created_at >= :start AND created_at < :end AND status IN :statuses LIMIT :batch_size` until fewer than `batch_size` rows are deleted, summing into `deleted_rows`.
- On SQLite / non-partitioned databases: run batched `DELETE` where `created_at < cutoff_utc` and `status IN cleanup_statuses`.

### 3. Daily Fixed-Time Scheduling & Locking
- Add a lightweight periodic task in `SchedulerEngine` (e.g., every 60 seconds).
- Check `enabled`, compare server local `now_local.strftime("%H:%M") >= schedule_time`, and verify `last_scheduled_date != now_local.date().isoformat()`.
- Acquire Redis distributed lock `{prefix}:lock:task_history_cleanup` (TTL e.g. 300s, non-blocking).
- Re-read `last_scheduled_date` under the lock before executing to avoid double-runs across replicas.
- Both scheduled and manual runs share the same Redis lock; manual trigger returns `409 Conflict` if a cleanup run is already in progress.

### 4. Admin API (`app/api/v1/settings.py`)
Register router with prefix `/api/v1/admin/settings` and `AuthenticatedRoute`:
- `GET /task-cleanup` → returns policy + `last_run`.
- `PATCH /task-cleanup` → validates `retention_days >= 1`, `schedule_time` matches `^([01]\d|2[0-3]):[0-5]\d$`, `statuses` non-empty subset of `{"SUCCEEDED", "EXPIRED", "DEAD"}`; preserves `last_scheduled_date`.
- `POST /task-cleanup/run` → acquires lock, executes cleanup immediately (even when `enabled=false`), persists `last_run`, returns run result.

### 5. Frontend `/admin/settings`
- Add `web/src/api/settings.ts` and `web/src/features/settings/SettingsPage.tsx`.
- Register `/admin/settings` route in `web/src/routes/router.tsx` and admin-only sidebar link in `web/src/components/layout/AppSidebar.tsx`.
- Use bilingual i18n keys in `web/src/i18n/zh-CN.json` and `web/src/i18n/en-US.json`.

## Risks / Trade-offs

- **[Risk] Metadata lock during `DROP PARTITION`** → Mitigation: Default `schedule_time` is `03:00` (off-peak); `DROP PARTITION` itself is O(1) metadata operation.
- **[Risk] Long-lived `DELAYED` or `DEAD` rows prevent dropping old partitions** → Mitigation: Fallback batched `DELETE` still removes completed rows inside that partition; once residuals clear, a later run drops the empty partition.
- **[Risk] Manual trigger collides with scheduled run** → Mitigation: Shared Redis lock returns `409 Conflict` cleanly.

## Migration / Rollout & Rollback Plan

1. **数据库迁移**：执行 `alembic upgrade head`（新增 `system_settings` 表，不触碰 `task_records` 等现有大表，无锁表风险，支持先升库再滚动发布）。
2. **发布应用**：更新后端 API / Scheduler 与前端静态资源。因默认 `enabled=false`，上线后不会自动删除任何数据。
3. **验证与开启**：
   - 使用管理员账号访问 `/admin/settings`，确认默认策略（`retention_days=7`、`schedule_time="03:00"`、`statuses=["SUCCEEDED", "EXPIRED"]`）。
   - 建议在业务低峰期先点击「立即执行一次」，检查页面展示的删除分区数、删除行数、跳过分区数与耗时。
   - 确认无误后开启「启用自动清理」开关。
4. **应急回滚**：直接在 `/admin/settings` 关闭开关即可立即停止定时清理，无需回滚数据库结构。
