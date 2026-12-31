# Tasks

## 1. 后端接口与测试

- [x] 1.1 在 `app/api/v1/cron_jobs.py` 新增 `POST /api/v1/cron-jobs/{job_id}/trigger`（返回 `201 Created` 与 `TaskSubmitResponse`）：校验任务存在（否则 `404`）、调用方 `cron_manage` 权限以及通过 `dispatcher.submission_route(..., use_home_business=False)` 校验目标队列 `submit` 权限与非订阅目标队列约束；允许启用与停用状态任务触发，不修改 `enabled`/`next_run_at`/`version`，不传 `cron_occurrence` 调用 `dispatcher.submit_task(...)`，并在成功后记录 `cron_manual_triggered` 结构化日志；确认路由在 `/docs` OpenAPI 中正常注册。
- [x] 1.2 在 `tests/test_scheduler_completion.py` 新增测试用例，覆盖启用状态触发、停用状态触发不改状态与 `next_run_at`/`version`、连续触发两次返回不同 `task_id`、`cron_manual_triggered` 日志字段、无 `cron_manage` 或无 `submit` 权限返回 `403`、订阅目标队列返回 `403` 以及任务不存在返回 `404`；运行 `uv run pytest tests/test_scheduler_completion.py` 全部通过。

## 2. 前端接口、页面交互与国际化

- [x] 2.1 在 `web/src/api/cron-jobs.ts` 新增 `triggerCronJob(jobId: number): Promise<TaskSubmitResponse>` 封装 `POST /api/v1/cron-jobs/${jobId}/trigger`，确认 TypeScript 类型导出无误。
- [x] 2.2 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补齐 `cronJobs` 下「执行一次」按钮、确认框标题/说明/字段标签、成功 Toast（含 `task_id`）及「查看任务」操作按钮的双语文案；确认 JSON 解析合法且键名对称。
- [x] 2.3 在 `web/src/features/cron-jobs/CronJobsPage.tsx` 操作列增加「执行一次」按钮（仅在 `canManage && hasPermission(identity, 'submit')` 时显示，停用状态同样可点击），点击弹出确认对话框展示任务名、目标队列及格式化 `payload` JSON 预览；提交中禁用弹窗按钮防重复点击。
- [x] 2.4 在触发成功回调中关闭确认框并弹出含 `task_id` 的成功 Toast：具备 `task_read` 权限时附带「查看任务」按钮跳转至 `/tasks?task_id=<task_id>`，不具备 `task_read` 权限时仅显示 `task_id`；失败时沿用 `extractApiDetail` 提示错误。

## 3. 集成验证

- [x] 3.1 运行前端类型检查与构建（在 `web/` 下执行 `npm run build` 或 `npx tsc --noEmit` 与 `npm run build`），确认零报错。
- [x] 3.2 运行相关后端回归测试（`uv run pytest tests/test_scheduler_completion.py tests/test_admin_ui_apis.py tests/test_worker_access.py`），确认全部通过。
