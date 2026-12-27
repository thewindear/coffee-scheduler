# Tasks

## 1. 数据库模型与迁移

- [x] 1.1 在 `app/models/tables.py` 的 `TaskRecord` 中新增 `dlq_retry_count`（`SmallInteger`，非空，默认 `0`，附带中文注释），并新增 Alembic 迁移 `alembic/versions/0017_add_task_dlq_retry_count.py`；运行迁移脚本校验升级与回滚可执行。

## 2. 后端 Schema、热路径与累加逻辑

- [x] 2.1 在 `app/schemas/tasks.py` 的 `TaskDetailResponse` 中新增 `dlq_retry_count: int = 0`，并在 `app/services/dispatcher.py`（`build_task_hash_fields`、`_get_task`、`_scoped_details`）与 `app/services/flusher.py` 中透传/读取该字段（`DEAD` 任务以 MySQL 为真相源）。
- [x] 2.2 在 `TaskDispatcher._retry_task` 中实现累加规则：源任务 `detail.status == "DEAD"` 时将 `dlq_retry_count` 加 `1` 并写入 MySQL 与 Redis Hash；`SUCCEEDED` 手动补跑保持原值不变；保持 `DEAD` 状态且不拦截人工重试。
- [x] 2.3 在 `tests/test_retry_dlq_and_queries.py` 中补充单测，验证首次默认 `0`、`DEAD` 重跑后递增并跨再次失败持久化、`SUCCEEDED` 补跑不递增、以及查询 API 正确返回 `dlq_retry_count`。

## 3. Web 控制台展示

- [x] 3.1 在 `web/src/api/tasks.ts` 的 `TaskDetailResponse` 类型中新增 `dlq_retry_count: number`，并在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补齐中英文文案。
- [x] 3.2 在 `web/src/features/dlq/DlqPage.tsx` 表格中新增「死信重试次数」列，在 `web/src/features/tasks/TaskDetailDrawer.tsx` 详情概览中新增 `dlq_retry_count` 字段展示。

## 4. 集成验证

- [x] 4.1 运行 `pytest tests/test_retry_dlq_and_queries.py`、`ruff check` 与前端 `npm run build`，验证全部测试、代码检查与构建通过。
- [x] 4.2 运行 `openspec status --change dlq-retry-count` 与 `git status --short`，确认变更完整且范围符合预期。
