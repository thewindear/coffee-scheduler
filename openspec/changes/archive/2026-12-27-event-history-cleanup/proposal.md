# Proposal: event-history-cleanup

## Why

在 `task-history-cleanup` 完成对 `task_records` 的历史终态数据清理后，`event_records`、`delivery_dispatches` 与 `event_kafka_outbox` 三张事件链路表仍会随业务运行持续增长。长期运行后，这些历史记录会占用大量数据库磁盘空间并影响查询性能。

## What Changes

- **复用通用系统配置存储（`system_settings`）**：无需新增数据库表或 Alembic 迁移，直接新增配置键 `event_history_cleanup` 与 `event_history_cleanup_last_run` 持久化历史事件清理策略与最近一次执行快照。
- **历史事件分批清理引擎**：在 `app/core/system_settings.py` 中新增 `event_history_cleanup` 策略与清理执行器：
  - 默认 `enabled = false`、`retention_days = 30`、`schedule_time = "03:30"`（服务端本地时区 `HH:MM`）。
  - 按引用依赖顺序逐批按主键执行 `DELETE`（每批独立短事务）：
    1. `event_kafka_outbox`：`created_at < cutoff_utc` 且 `status = 'PUBLISHED'`（强制保护 `PENDING`）。
    2. `delivery_dispatches`：`created_at < cutoff_utc` 且 `status != 'PENDING'`（强制保护 `PENDING`，可清理 `DISPATCHED`、`KAFKA_PUBLISHED`、`CONSUMED`、`FAILED`、`WEBHOOK_SUCCEEDED`、`WEBHOOK_FAILED`）。
    3. `event_records`：`created_at < cutoff_utc` 且不存在任何关联的 `delivery_dispatches` 或 `event_kafka_outbox` 记录（引用保护：只要事件仍有 `PENDING` 子记录或未过期的补跑子记录，就跳过删除并计入 `skipped_event_rows`）。
- **每日固定时间调度**：在 `SchedulerEngine` 中接入每分钟轻量检查的每日触发任务（复用 Redis 分布式锁 `{prefix}:lock:event_history_cleanup` 与 `last_scheduled_date` 标记防重）。
- **管理员系统配置 API（`app/api/v1/settings.py`）**：仅限 `administrator` 访问：
  - `GET /api/v1/admin/settings/event-cleanup`：读取当前策略与最近一次执行结果。
  - `PATCH /api/v1/admin/settings/event-cleanup`：更新并校验清理策略（保留 `last_scheduled_date`）。
  - `POST /api/v1/admin/settings/event-cleanup/run`：手动立即触发一次清理并返回本次执行统计（并发冲突返回 `409 Conflict`）。
- **Web 管理端 `/admin/settings`**：在系统配置页新增「历史事件清理」卡片，支持开关、保留天数、每日执行时间（`HH:MM`）、保护规则提示、最近一次执行结果展示及带二次确认的「立即执行一次」按钮。
- **文档与运维指引**：同步更新中英文 `06-web-admin-ui.md` 与 `07-deployment-and-operations.md`。

## Capabilities

### New Capabilities

- `event-history-cleanup`: 基于 `system_settings` 的历史事件清理策略持久化、每日固定时间点调度、按依赖顺序分批 `DELETE` 与 `PENDING`/引用完整性保护、以及管理员配置/手动触发 API。

### Modified Capabilities

- `add-web-management-pages`: 在仅限管理员访问的 `/admin/settings` 系统配置页新增「历史事件清理」卡片，支持策略配置、上次执行结果查看与二次确认手动执行。

## 不包含 / Non-goals

- 不对 `event_records`、`delivery_dispatches` 或 `event_kafka_outbox` 执行任何 DDL 或分区表改造。
- 不自动执行 `OPTIMIZE TABLE` 回收碎片空间。
- 不删除外部对象存储（OSS/S3）中的事件产物文件。
- 不支持按业务（`business_id`）或事件类型（`event_type`）覆盖历史事件保留天数。
- 不修改现有 `task-history-cleanup` 的行为、配置键或调度逻辑。

## Impact

- **数据库**：复用已有 `system_settings` 表，无 schema 变更或迁移脚本。
- **后端**：修改 `app/core/system_settings.py`、`app/services/scheduler_loop.py`、`app/api/v1/settings.py`。
- **前端**：修改 `web/src/api/settings.ts`、`web/src/features/settings/SettingsPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试与文档**：新增 `tests/test_event_history_cleanup.py`；更新中英文 `06-web-admin-ui.md`、`07-deployment-and-operations.md`。
