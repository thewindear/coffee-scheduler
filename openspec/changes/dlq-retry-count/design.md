# Design: dlq-retry-count

## Context

`task_records` 目前只有 `retry_count`，用于记录单轮执行中的 Worker 自动重试次数；在 `TaskDispatcher._retry_task` 中，任务每次被重跑时 `retry_count` 都会被重置为 `0`。此外，`app/lua/nack.lua` 与 `app/lua/reap_lease.lua` 在任务进入 `DEAD` 状态时会裁剪 Redis Task Hash 中的大部分字段并设置过期 TTL（`hash_ttl_sec`）。因此，死信重试计数必须以 MySQL `task_records.dlq_retry_count` 作为持久真相源，并在 Redis 热路径与 API 响应中正确透传。

## Goals / Non-Goals

**Goals:**
- 新增持久化的 `task_records.dlq_retry_count`（`SmallInteger`，非空，默认 `0`）。
- 只要是从 `DEAD` 状态触发的重跑，无论触发入口为何，统一在 `_retry_task` 中将 `dlq_retry_count` 加 `1`。
- `SUCCEEDED` 任务的手动补跑不递增 `dlq_retry_count`。
- 在 `TaskDetailResponse`、`/dlq` 表格与 `TaskDetailDrawer` 中完整展示 `dlq_retry_count`。

**Non-Goals:**
- 不在本 change 中配置或校验 `max_dlq_retries` 自动重试上限（归属 `dlq-auto-retry`）。
- 不新增新终态（例如 `PERMANENT_DEAD`），任务始终维持 `DEAD` 状态。
- 不修改 Python SDK（`sdk/python`）。

## Decisions

### Decision 1: 使用 Alembic 迁移 `0017_add_task_dlq_retry_count.py`
在 `task_records` 增加 `dlq_retry_count SMALLINT NOT NULL DEFAULT 0`（带中文列注释，与仓库 `schema-comments` 规范一致）。MySQL 8 与 SQLite 均支持带默认值的 `ADD COLUMN`，历史数据自动补为 `0`。

### Decision 2: 以 MySQL 作为持久真相源，Redis Hash 透传
- `build_task_hash_fields` 可选接收 `dlq_retry_count: int = 0` 并在写入 Redis Task Hash 时存储该字段，以便任务在 `DELAYED`/`READY`/`RUNNING` 热路径中读取时也能拿到最新计数。
- `_get_task` 与 `_scoped_details` 读取 `TaskDetailResponse` 时，从 MySQL `TaskRecord.dlq_retry_count` 或 Redis Hash（存在时）读取，缺省回退为 `0`；特别是 `DEAD` 任务在 Redis Hash 字段被裁剪后，以 MySQL `row.dlq_retry_count` 为准。
- 不修改 `nack.lua` 与 `reap_lease.lua` 的裁剪逻辑，避免扩大 Lua 变更面。

### Decision 3: 仅在 `TaskDispatcher._retry_task` 中集中递增
- 在 `_retry_task` 事务内锁住 `TaskRecord` 后，计算：
  ```python
  current_dlq_retries = row.dlq_retry_count if row is not None else detail.dlq_retry_count
  next_dlq_retry_count = current_dlq_retries + 1 if detail.status == "DEAD" else current_dlq_retries
  ```
- 将 `next_dlq_retry_count` 同步写入 `row.dlq_retry_count`（若 `row` 不存在则新建 `TaskRecord` 时填入）及 `build_task_hash_fields`。
- 这样单条重试、批量重试、后续的 `retry-all` 以及 `dlq-auto-retry` 全部复用同一处递增逻辑，避免重复计算或漏记。

### Decision 4: 前端展示与 i18n
- `web/src/api/tasks.ts` 的 `TaskDetailResponse` 新增 `dlq_retry_count: number`。
- `DlqPage.tsx` 表格在 `retry_count` 列旁新增 `dlq_retry_count` 列。
- `TaskDetailDrawer.tsx` 概览网格新增 `dlq_retry_count` 字段展示。
- 同步在 `zh-CN.json` 与 `en-US.json` 增加对应词条（如 `dlq.columns.dlqRetryCount` 与任务详情标签）。

## Risks / Trade-offs

- **分区表 ALTER TABLE 耗时**：`task_records` 在 MySQL 为按天分区表；使用 `DEFAULT 0` 在 MySQL 8.0+ 支持 `ALGORITHM=INSTANT`，但上线前应在文档/发布说明中提醒大表环境确认 MySQL 版本。
- **并发重跑同一条 `DEAD` 任务**：`_retry_task` 已对 `TaskRecord` 加行锁（`lock=True`）且 Redis Lua `enqueue.lua`（`mode="retry"`）保证原子状态迁移，因此并发请求仅会有一个成功并将 `dlq_retry_count` 加 `1`，另一个返回 `409 Conflict`。
