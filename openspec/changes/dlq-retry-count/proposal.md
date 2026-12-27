# Proposal: dlq-retry-count

## Why

当前任务从死信队列（`DEAD`）重跑时，`TaskDispatcher._retry_task` 会将 `retry_count` 清零以开始新一轮 Worker 自动重试，系统没有任何字段记录「该任务累计从死信被重跑了多少次」。后续引入定时自动重试死信队列时，如果没有独立的死信重试计数，真正异常的毒丸任务将被无限次重新入队并持续消耗 Worker 资源；人工排查时也无法区分某条死信是首次进入还是已经多次重跑失败。

## What Changes

- **数据库与迁移**：在 `task_records` 表新增 `dlq_retry_count` 字段（`SmallInteger`，非空，默认 `0`），并通过 Alembic 迁移 `0017_add_task_dlq_retry_count.py` 生效。
- **后端模型、Redis 热路径与 Schema**：
  - `TaskDetailResponse` 新增 `dlq_retry_count: int = 0`。
  - 在 `TaskRecord`、Redis Task Hash（`build_task_hash_fields`）、`_get_task`、`_scoped_details` 及 `AsyncFlusher` 读写链路中透传并持久化 `dlq_retry_count`。
  - 由于 `nack.lua` 与 `reap_lease.lua` 在任务进入 `DEAD` 时会裁剪 Redis Hash 字段并设置 TTL，以 MySQL `task_records.dlq_retry_count` 作为持久真相源。
- **计数累加规则**：
  - 在 `TaskDispatcher._retry_task` 中，只要源任务状态为 `DEAD`（无论触发入口是单条重试、批量重试、未来的全部重试还是定时自动重试），均将 `dlq_retry_count` 加 `1`。
  - 对 `SUCCEEDED` 状态的手动补跑必须保留原有 `dlq_retry_count`，不得累加。
  - 任务状态仍保持 `DEAD` 不变，不引入新终态，人工重试不受计数值限制。
- **Web 管理端展示**：
  - `web/src/api/tasks.ts` 的 `TaskDetailResponse` 类型补齐 `dlq_retry_count`。
  - `web/src/features/dlq/DlqPage.tsx` 表格新增「死信重试次数」列。
  - `web/src/features/tasks/TaskDetailDrawer.tsx` 详情概览新增「死信重试次数」字段展示。
  - 补齐 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 对应文案。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `task-scheduling`: 新增 `dlq_retry_count` 持久化、仅在 `DEAD` 状态触发重跑时累加 `1`、以及在任务查询 API 中返回该字段的行为要求。
- `add-web-monitoring-pages`: 在 `/dlq` 死信队列页与 `TaskDetailDrawer` 详情抽屉中展示 `dlq_retry_count`。

## 不包含 / Non-goals

- 不在本 change 中强制执行自动重试次数上限或拦截任何人工重试（上限校验与超限跳过归属 `dlq-auto-retry`）。
- 不新增任务终态（达到任意次数的任务仍保持 `DEAD` 状态）。
- 不修改 Python SDK（`sdk/python`）。
- 不变更现有 `retry_count` 的语义与清零逻辑。

## Impact

- **数据库**：新增迁移 `alembic/versions/0017_add_task_dlq_retry_count.py`，更新 `app/models/tables.py`。
- **后端**：修改 `app/schemas/tasks.py`、`app/services/dispatcher.py`、`app/services/flusher.py`（以及必要的 `_retry_task` 读取/写入路径）。
- **前端**：修改 `web/src/api/tasks.ts`、`web/src/features/dlq/DlqPage.tsx`、`web/src/features/tasks/TaskDetailDrawer.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：新增或补充 `tests/test_retry_dlq_and_queries.py` 覆盖 `dlq_retry_count` 累加、补跑不变及 API 返回断言。
