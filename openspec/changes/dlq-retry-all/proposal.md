# Proposal: dlq-retry-all

## Why

当前 `/dlq` 死信队列页只支持「重跑选中」和「重跑前 N 条（上限 500）」。当上游服务（如 SSL/HTTPS 连接）抖动恢复后，如果某个队列积压了超过 500 条死信任务，运维人员不得不反复点击多次「重跑前 N 条」或逐页勾选，操作繁琐且容易漏掉任务。

## What Changes

- **后端单队列全部重试接口**：
  - 在 `app/schemas/tasks.py` 新增 `DlqRetryAllResponse`（包含 `queue`、`retried_count`、`skipped_count`）。
  - 在 `app/api/v1/tasks.py` 新增 `POST /api/v1/dlq/{queue}/retry-all`。
  - 在 `app/services/dispatcher.py` 新增 `TaskDispatcher.retry_dlq_all(queue, identity)`，复用 `dlq_retry` 权限与业务/队列作用域校验。
  - **快照防死循环语义**：接口开始时对当前 Redis 死信列表的 `task_id` 做快照并通过 `seen_ids` 去重，分批执行重试；本次调用中每条快照任务最多重试一次，即使重跑后立即失败再次入队也不会陷入死循环。对已非 `DEAD` 或不在可见权限范围内的任务安全跳过并计入 `skipped_count`。
- **Web 管理端交互**：
  - `web/src/api/dlq.ts` 新增 `retryAllDlqTasks(queue)` 请求函数与 `DlqRetryAllResponse` 类型。
  - `web/src/features/dlq/DlqPage.tsx` 操作栏保留现有的「重跑选中」与「Top N 数量 + 重跑前 N 条」，在其旁边新增「全部重试」按钮（受 `canRetry` 控制，当队列无死信或存在进行中的变更操作时禁用）。
  - 点击「全部重试」弹出二次确认弹窗，明确展示目标队列名与当前死信总数（`dlqCount ?? dlqItems.length`）。
  - 执行成功后通过 Toast 展示 `retried_count`（若 `skipped_count > 0` 一并展示），并失效刷新 `dlq`、`queues`、`admin-queues`、`tasks` 查询缓存。
  - 补齐 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 对应文案。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `task-scheduling`: 新增 `POST /api/v1/dlq/{queue}/retry-all` 单队列全部重试能力，明确快照防死循环、权限与作用域校验以及跳过计数语义。
- `add-web-monitoring-pages`: 在 `/dlq` 死信队列页操作栏保留「重跑前 N 条」并在其旁新增「全部重试」按钮及二次确认弹窗。

## 不包含 / Non-goals

- 不支持在 `/dlq` 页面通过单个按钮跨队列一键重试所有队列的死信。
- 不按 `dlq_retry_count` 跳过任务（人工手动「全部重试」对所有可见 `DEAD` 任务生效）。
- 不支持按错误码或错误信息关键词过滤重跑。
- 不支持延迟或分批错峰重新入队。
- 不修改 Python SDK（`sdk/python`）。

## Impact

- **数据库**：无 schema 变更或迁移脚本。
- **后端**：修改 `app/schemas/tasks.py`、`app/api/v1/tasks.py`、`app/services/dispatcher.py`。
- **前端**：修改 `web/src/api/dlq.ts`、`web/src/features/dlq/DlqPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：在 `tests/test_retry_dlq_and_queries.py` 中补充超过 500 条快照分批、防失败回流死循环、并发跳过计数及权限校验用例。
