# Tasks: add-cron-queue-type

## 1. 后端队列类型扩展与接口筛选

- [x] 1.1 在 `app/schemas/tasks.py` 中将 `QueueType` 扩展为 `Literal["task", "event", "cron"]`，确认 FastAPI/Pydantic schema 允许 `"cron"` 并拒绝非法值。
- [x] 1.2 在 `app/services/dispatcher.py` 中抽离 `_classify_queue_type(queue, event_queues, cron_queues)` 统一按 `event > cron > task` 分类；更新 `_resolve_queue_type`（非事件队列时查 `CronJob.id` `LIMIT 1`）与 `list_queues_stats`（新增可选 `_cron_queues: set[str] | None = None`，未传入时复用已查询的 `CronJob.queue` 集合）。
- [x] 1.3 在 `app/api/v1/queues.py` 的 `list_admin_queues` 中复用 `cron_queues` 并透传 `_cron_queues=cron_queues` 给 `dispatcher.list_queues_stats(...)`，统一按 `event > cron > task` 过滤 `relevant_records` 与构造 `AdminQueueResponse.queue_type`。
- [x] 1.4 在 `tests/test_queue_management.py` 中补充 `cron` 队列类型测试用例，覆盖 `cron_jobs` 启用与停用（`enabled=false`）均判定为 `"cron"`、`event > cron > task` 优先级、单队列/列表接口返回准确 `queue_type` 以及 `queue_type=cron` 筛选与非法值 `422` 校验，并运行 `uv run pytest tests/test_queue_management.py` 通过。

## 2. 前端队列监控页与双语文案

- [x] 2.1 在 `web/src/api/queues.ts` 中将 `QueueType` 扩展为 `'task' | 'event' | 'cron'`。
- [x] 2.2 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补充 `queues.filters.cronQueue` 与 `queues.badges.cronQueue` 双语文案（中文「定时任务」/ 英文 `Cron`）。
- [x] 2.3 在 `web/src/features/queues/QueuesPage.tsx` 工具栏「队列类型」下拉新增 `cron` 选项（全部类型 / 任务队列 / 定时任务 / 事件队列），确认维持无 URL `search` 默认选中 `'task'`、携带 `?search=` 切 `'all'`、清空重置为 `'task'` 的行为，并在管理员视图与普通 `monitor` 视图表格「类型」列为 `cron` 渲染独立样式的「定时任务」Badge。

## 3. 回归验证

- [x] 3.1 运行 `uv run pytest tests/test_queue_management.py tests/test_admin_ui_apis.py tests/test_scheduler_completion.py` 与 `cd web && npm run typecheck && npm run build`，确认全部通过。
