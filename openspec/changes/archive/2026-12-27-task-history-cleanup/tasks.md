# Tasks

## 1. 数据模型与迁移

- [x] 1.1 在 `app/models/tables.py` 新增通用 `SystemSetting`（`system_settings`）模型并编写 Alembic 迁移 `alembic/versions/0016_add_system_settings.py`（含中文表/列注释），验证迁移脚本可正常导入且 `upgrade`/`downgrade` 语法无误。

## 2. 分区清理与调度引擎

- [x] 2.1 在 `app/core/db.py` 新增历史分区发现与安全删除辅助函数（复用 `SHA2(CONCAT(DATABASE(), '/coffee_task_partitions'), 256)` 锁，检查受保护状态后执行 `ALTER TABLE task_records DROP PARTITION` 或返回跳过列表），并编写单元测试验证分区筛选与保护分支。
- [x] 2.2 新增 `app/core/system_settings.py`（或等价模块）封装 `task_history_cleanup` 策略与 `task_history_cleanup_last_run` 的默认值、校验、读写逻辑，以及基于 MySQL 分区删除/残留回退分批 `DELETE` 与 SQLite 分批 `DELETE` 的清理执行器；验证单元/集成测试覆盖干净分区删除、残留分区回退、SQLite 状态保护。
- [x] 2.3 在 `app/services/scheduler_loop.py` 的 `SchedulerEngine` 中接入每分钟轻量检查的每日固定时间点触发任务（使用 Redis 分布式锁 `{prefix}:lock:task_history_cleanup` 与 `last_scheduled_date` 防重），并验证调度测试覆盖到点执行一次、重复检查跳过、禁用时不执行。

## 3. 管理员 API

- [x] 3.1 新增 `app/api/v1/settings.py` 并在 `app/main.py` 注册 `/api/v1/admin/settings` 路由，实现仅限管理员的 `GET /task-cleanup`、`PATCH /task-cleanup`、`POST /task-cleanup/run` 接口（含参数校验与并发锁冲突 409），并补充 API 测试验证默认返回、权限 403、非法状态/时间 422、手动触发返回结果与持久化 `last_run`。

## 4. 前端系统配置页

- [x] 4.1 新增 `web/src/api/settings.ts` 类型与请求函数，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补齐 `/admin/settings` 与历史任务清理的双语文案。
- [x] 4.2 新增 `web/src/features/settings/SettingsPage.tsx`，在 `web/src/routes/router.tsx` 注册 `/admin/settings` 路由并在 `web/src/components/layout/AppSidebar.tsx` 为管理员添加「系统配置」入口（含启用开关、保留天数、每日执行时间、终态复选框及保护提示、上次运行结果、带二次确认的「立即执行一次」按钮）。
- [x] 4.3 运行 `npm run build`（含 `tsc --noEmit` 与 `vite build`）验证前端类型检查与构建通过。

## 5. 文档与上线指引

- [x] 5.1 更新中英文 `docs/zh/06-web-admin-ui.md`、`docs/en/06-web-admin-ui.md` 补充 `/admin/settings` 页面说明，并更新 `docs/zh/07-deployment-and-operations.md`、`docs/en/07-deployment-and-operations.md` 补充历史任务清理策略、上线步骤（迁移→发布→低峰手动验证→开启）与应急回滚方案。

## 6. 集成验证

- [x] 6.1 运行 `pytest tests/` 相关测试套件与 `ruff check`，确认所有新增与回归测试通过且无 lint 错误。
- [x] 6.2 运行 `openspec status --change task-history-cleanup` 与 `git diff --stat` 确认变更范围清晰、无遗漏文件。

## Workflow follow-up

- 待 `task-history-cleanup` 实现并验收归档后，按拆分开单独提案 `event-history-cleanup`（覆盖 `event_records`、`delivery_dispatches`、`event_kafka_outbox` 的分批 `DELETE` 清理）。
