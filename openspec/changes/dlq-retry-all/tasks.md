# Tasks

## 1. 后端单队列全部重试接口

- [x] 1.1 在 `app/schemas/tasks.py` 中新增 `DlqRetryAllResponse`（`queue`、`retried_count`、`skipped_count`），并在 `app/services/dispatcher.py` 中实现 `TaskDispatcher.retry_dlq_all(queue, identity)`（权限校验、Redis 列表快照、`seen_ids` 去重防死循环、分批调用 `_retry_task` 并统计跳过数）。
- [x] 1.2 在 `app/api/v1/tasks.py` 中新增 `POST /api/v1/dlq/{queue}/retry-all` 路由并接入 `retry_dlq_all`。
- [x] 1.3 在 `tests/test_retry_dlq_and_queries.py` 中补充测试用例，覆盖超过 500 条死信分批全部重试、重跑失败回流不死循环、并发非 `DEAD`/无权范围跳过计数及无 `dlq_retry` 权限返回 `403`。

## 2. Web 控制台交互

- [x] 2.1 在 `web/src/api/dlq.ts` 中新增 `DlqRetryAllResponse` 类型与 `retryAllDlqTasks(queue)` 请求函数，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补齐「全部重试」按钮、确认弹窗与 Toast 文案。
- [x] 2.2 在 `web/src/features/dlq/DlqPage.tsx` 操作栏保留「重跑选中」与「Top N 数量 + 重跑前 N 条」，在其旁新增「全部重试」按钮（受 `canRetry` 控制，无死信或请求中禁用），点击弹出展示队列名与死信总数（`dlqCount ?? dlqItems.length`）的二次确认弹窗，成功后展示反馈并刷新相关查询缓存。

## 3. 集成验证

- [x] 3.1 运行 `pytest tests/test_retry_dlq_and_queries.py`、`ruff check` 与前端 `npm run build`，验证全部测试、代码检查与构建通过。
- [x] 3.2 运行 `openspec status --change dlq-retry-all` 与 `git status --short`，确认变更完整且范围符合预期。
