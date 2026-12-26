# Proposal: task-history-cleanup

## Why

现有的队列级 `task_retention_seconds` / `task_retention_action` 策略仅针对 `DELAYED`、`READY`、`DEAD` 等未完成或滞留任务，并不会清理已进入终态的历史任务。虽然 Redis 在任务进入终态后会裁剪大字段并设置短 TTL（默认 300s），但 MySQL `task_records` 表中的 `SUCCEEDED` 与 `EXPIRED` 记录会持续累积，长期运行后会占用大量磁盘空间并增加存储成本。

## What Changes

- **通用系统配置存储（`system_settings`）**：新增 `system_settings` 表及 Alembic 迁移 `0016_add_system_settings.py`（含中文表/列注释），持久化全局运维策略与最近一次执行状态快照。
- **历史任务定时清理引擎**：在 `SchedulerEngine` 与 `app/core/db.py` 中新增 `task_records` 历史数据清理能力：
  - 默认 `enabled = false`、`retention_days = 7`、`schedule_time = "03:00"`（服务端本地时区 `HH:MM`）、`statuses = ["SUCCEEDED", "EXPIRED"]`。
  - 强制保护 `DELAYED`、`READY`、`RUNNING` 状态（不可被配置或删除）；终态可配置子集限定为 `{"SUCCEEDED", "EXPIRED", "DEAD"}`（非空）。
  - **MySQL 策略**：按 UTC 日界识别超过保留天数的历史分区 `pYYYYMMDD`（至少保留 1 个分区）。分区内无受保护任务时执行 `ALTER TABLE task_records DROP PARTITION pYYYYMMDD`（瞬时释放 `.ibd` 物理磁盘空间）；存在受保护残留任务时跳过删分区并回退为该分区日界内的分批 `DELETE`（仅删允许清理的终态）。
  - **SQLite / 非分区兼容**：按 `created_at < cutoff` 且 `status IN cleanup_statuses` 分批 `DELETE`。
  - 每天在配置的 `schedule_time` 后触发一次（通过 `last_scheduled_date` + Redis 分布式锁 `{prefix}:lock:task_history_cleanup` 防止重启或多副本重复执行）。
- **管理员系统配置 API（`app/api/v1/settings.py`）**：仅限 `administrator` 访问：
  - `GET /api/v1/admin/settings/task-cleanup`：读取当前策略与最近一次执行结果。
  - `PATCH /api/v1/admin/settings/task-cleanup`：更新并校验清理策略。
  - `POST /api/v1/admin/settings/task-cleanup/run`：手动立即触发一次清理并返回本次执行统计。
- **Web 管理端 `/admin/settings`（系统配置）**：新增管理员专属导航与 `/admin/settings` 页面，提供「历史任务清理」卡片，支持开关、保留天数、每日执行时间（`HH:MM`）、终态复选框（提示 `DELAYED`/`READY`/`RUNNING` 始终受保护）、最近一次执行结果展示以及带二次确认的「立即执行一次」按钮。
- **文档与上线指引**：同步更新中英文 `06-web-admin-ui.md` 与 `07-deployment-and-operations.md`，说明系统配置页、清理策略及上线/回滚步骤。

## Capabilities

### New Capabilities

- `task-history-cleanup`: 基于 `system_settings` 的历史任务清理策略持久化、每日固定时间点调度、MySQL 按天 `DROP PARTITION` 与残留保护回退分批 `DELETE`、以及管理员配置/手动触发 API。

### Modified Capabilities

- `add-web-management-pages`: 新增仅限管理员访问的 `/admin/settings` 系统配置页与侧边栏入口，支持配置历史任务清理策略、查看上次执行结果与二次确认手动执行。

## 不包含 / Non-goals

- 不清理 `event_records`、`delivery_dispatches` 与 `event_kafka_outbox`（将作为独立 change `event-history-cleanup` 在 `/admin/settings` 中后续扩展）。
- 不支持按单个队列配置已完成任务的差异化保留天数（与 `DROP PARTITION` 按整表按天分区清理模型保持一致）。
- 不改变现有队列级 `task_retention_seconds` / `task_retention_action` 对 `DELAYED` / `READY` / `DEAD` 任务的滞留过期语义。

## Impact

- **数据库**：新增 `system_settings` 表与 Alembic 迁移 `0016_add_system_settings.py`；不修改现有大表结构。
- **后端**：新增 `app/api/v1/settings.py`；修改 `app/models/tables.py`、`app/core/db.py`、`app/services/scheduler_loop.py`、`app/main.py`。
- **前端**：新增 `web/src/api/settings.ts`、`web/src/features/settings/SettingsPage.tsx`；修改 `web/src/routes/router.tsx`、`web/src/components/layout/AppSidebar.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试与文档**：新增后端/清理测试；更新中英文 `06-web-admin-ui.md`、`07-deployment-and-operations.md`。
