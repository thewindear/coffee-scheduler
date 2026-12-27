# Tasks

## 1. 历史事件清理核心逻辑与调度

- [x] 1.1 在 `app/core/system_settings.py` 新增 `event_history_cleanup` 策略与 `event_history_cleanup_last_run` 的默认值、校验与读写函数，以及按依赖顺序（`event_kafka_outbox` → `delivery_dispatches` → `event_records`）分批 `DELETE` 并保护 `PENDING`/引用关联事件的清理执行器 `run_event_history_cleanup`。
- [x] 1.2 在 `app/services/scheduler_loop.py` 的 `SchedulerEngine` 中接入每分钟轻量检查的每日固定时间触发任务 `cleanup_event_history_once`（使用 Redis 分布式锁 `{prefix}:lock:event_history_cleanup` 与 `last_scheduled_date` 防重）。

## 2. 管理员 API

- [x] 2.1 在 `app/api/v1/settings.py` 新增仅限管理员的 `GET /event-cleanup`、`PATCH /event-cleanup`、`POST /event-cleanup/run` 接口（含参数校验、保留 `last_scheduled_date` 与并发锁冲突 409）。

## 3. 后端测试

- [x] 3.1 新增 `tests/test_event_history_cleanup.py`，覆盖分批删除与 `PENDING`/近期补跑引用保护、`skipped_event_rows` 统计、调度器单次触发与锁跳过、管理员 API 默认值/403/422/手动触发/409。

## 4. 前端系统配置页

- [x] 4.1 在 `web/src/api/settings.ts` 新增 `event-cleanup` 类型与请求函数，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补齐 `settings.eventCleanup.*` 双语文案。
- [x] 4.2 在 `web/src/features/settings/SettingsPage.tsx` 新增「历史事件清理」卡片（含启用开关、保留天数、执行时间、保护说明、上次执行结果、带二次确认的「立即执行一次」按钮），并让页面刷新按钮同时刷新两张卡片。

## 5. 文档更新

- [x] 5.1 更新中英文 `docs/zh/06-web-admin-ui.md`、`docs/en/06-web-admin-ui.md` 与 `docs/zh/07-deployment-and-operations.md`、`docs/en/07-deployment-and-operations.md`，补充历史事件清理策略、保护机制、上线步骤与应急回滚方案。

## 6. 集成验证

- [x] 6.1 运行 `pytest`、`ruff check` 与前端 `npm run build`，验证全部测试、代码检查与构建通过。
- [x] 6.2 运行 `openspec status --change event-history-cleanup` 与 `git status --short`，确认变更完整且范围清晰。
