# Proposal

## Why

当前在后台 `/cron-jobs` 页面新增或维护定时任务规则后，操作人员无法手动触发「执行一次」来立即验证任务投递与执行效果，只能等待 `next_run_at` 到期，或在任务管理页手动重新拼装目标队列与 `payload`。补齐手动触发一次能力可以显著提升定时任务联调与验收效率。

## What Changes

- **后端新增手动触发接口**：新增 `POST /api/v1/cron-jobs/{job_id}/trigger`，返回 `201 Created` 与 `TaskSubmitResponse`。
  - 允许对启用或停用（`enabled=false`）状态的定时任务手动执行一次。
  - 不修改定时任务规则的 `enabled`、`next_run_at` 和 `version`。
  - 按当前操作者同时校验 `cron_manage` 权限以及目标队列 `submit` 权限（复用 `dispatcher.submission_route(..., use_home_business=False)`，保留禁止向订阅目标队列投递的校验）。
  - 按规则已保存的 `queue`、`business_id`、`payload`、`priority`、`max_retries`、`lease_seconds` 立即投递新任务（不传 `cron_occurrence`，每次手动触发生成独立任务）。
  - 记录结构化日志 `cron_manual_triggered`（含 `cron_job_id`、`cron_name`、`task_id`、`queue`、`business_id`、`triggered_by`）。
- **前端定时任务页增加「执行一次」交互**：
  - 在 `CronJobsPage.tsx` 列表操作列新增「执行一次」按钮（仅对同时拥有 `cron_manage` 与 `submit` 权限的用户展示）。
  - 点击后弹出轻量确认框，展示任务名、目标队列和当前 `payload` JSON 预览，确认后再发起触发请求（提交期间禁用按钮防重复点击）。
  - 触发成功后关闭确认框并弹出 Toast 展示 `task_id`；若当前用户具备 `task_read` 权限，Toast 附带「查看任务」按钮，点击跳转 `/tasks?task_id=<task_id>` 打开任务详情抽屉。
  - 补齐 `zh-CN` / `en-US` 中英文文案。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `task-scheduling`: 新增 `POST /api/v1/cron-jobs/{job_id}/trigger` 手动立即执行一次定时任务的能力及权限、去重与日志语义要求。
- `add-web-management-pages`: `/cron-jobs` 页面新增「执行一次」按钮、确认预览弹窗及带「查看任务」跳转动作的结果 Toast。

## Impact

- 后端接口：`app/api/v1/cron_jobs.py`
- 前端代码：`web/src/api/cron-jobs.ts`、`web/src/features/cron-jobs/CronJobsPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`
- 测试：`tests/test_scheduler_completion.py`（或新增 `tests/test_cron_trigger_once.py`）
- 数据库与迁移：**无变更**（不修改表结构，不新增 Alembic 迁移）。

## 不包含 / Non-goals

- 不修改数据库表结构（不在 `task_records` 表新增定时任务来源或触发方式字段，不新增 Alembic 迁移）。
- 不支持在「执行一次」确认弹窗内临时覆盖修改 `payload`、`priority` 等任务参数。
- 不扩展 Python SDK（当前 SDK 未暴露 cron 相关接口）。
- 不在定时任务页内嵌实时轮询任务详情抽屉（通过 Toast 跳转 `/tasks?task_id=<task_id>` 查看效果）。
