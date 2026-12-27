# Design: dlq-retry-all

## Context

`TaskDispatcher.retry_dlq_batch` 与 `POST /api/v1/dlq/{queue}/retry` 目前受 `limit <= 500` 约束，前端 `DlqPage` 也只有「重跑选中」和「Top N 数量 + 重跑前 N 条」。在上游故障恢复后，大积压队列需要一次点击即可安全重跑当前全部死信的能力，同时必须防止重跑后立即失败回流导致的死循环。

## Goals / Non-Goals

**Goals:**
- 提供 `POST /api/v1/dlq/{queue}/retry-all` 后端接口，一次性分批重试完当前队列快照中的所有可见 `DEAD` 任务。
- 通过快照与 `seen_ids` 去重保证每条任务单次请求最多重跑一次。
- 在 `DlqPage` 操作栏保留「重跑前 N 条」，在其旁增加「全部重试」按钮及二次确认弹窗。

**Non-Goals:**
- 不支持跨队列一键全部重试。
- 不根据 `dlq_retry_count` 跳过任务（人工手动全部重试始终重试所有可见 `DEAD` 任务）。
- 不支持错误码过滤或延迟错峰重入队。
- 不修改 Python SDK（`sdk/python`）。

## Decisions

### Decision 1: 独立端点 `POST /api/v1/dlq/{queue}/retry-all`
不改动既有 `POST /api/v1/dlq/{queue}/retry` 的 `limit` 契约与返回值结构（`list[TaskSubmitResponse]`），而是新增 `POST /api/v1/dlq/{queue}/retry-all`，返回汇总对象 `DlqRetryAllResponse`：
```python
class DlqRetryAllResponse(BaseModel):
    queue: str
    retried_count: int
    skipped_count: int
```
原因：大队列（例如数千条）返回完整 `list[TaskSubmitResponse]` 载荷过大且无必要，汇总计数更清晰轻量。

### Decision 2: Redis 列表快照 + `seen_ids` 防死循环
在 `TaskDispatcher.retry_dlq_all(queue, identity)` 开始时：
1. 调用 `scopes = identity.queue_scopes("dlq_retry", queue)` 校验权限。
2. 对 `self.redis_mgr.dlq_key(queue)` 使用 `lrange(key, 0, -1)` 抓取当前死信队列 `task_id` 快照，并用 `dict.fromkeys(...)` + `seen_ids: set[str]` 去重（考虑到 Redis List 长度在死信场景通常在几千到数万级，内存占用很小，且能严格锁定发起瞬间的队列成员）。
3. 按批次（如 `batch_size = 100`）调用 `self._scoped_details(batch_ids, scopes, queue)`：
   - 仅保留 `detail.status == "DEAD"` 的任务执行 `await self._retry_task(detail, TaskRetryRequest())`。
   - 对非 `DEAD` 或 `_retry_task` 抛出 `409 Conflict` 的项安全跳过并计入 `skipped_count`。
   - 即使重跑的任务在执行期间立刻失败并 `RPUSH` 回 Redis DLQ，由于不在快照集合（或已在 `seen_ids` 中）也不会被再次捞起。
4. 记录结构化日志 `dlq_retried_all`（`queue`、`retried_count`、`skipped_count`、`service_name`）。

### Decision 3: 前端按钮与二次确认弹窗
- 在 `DlqPage.tsx` 的 `ConfirmMode` 中新增 `'retryAll'`。
- 在操作栏右侧、`retryTopN` 按钮旁放置「全部重试」按钮（`canRetry` 时可见，`dlqItems.length === 0 || isMutating` 时禁用）。
- 二次确认弹窗显示目标队列名与死信总数：`dlqCount ?? dlqItems.length`（优先使用 `/api/v1/queues` 返回的真实 `dlq_count`，若当前身份无 `monitor` 权限则回退到已加载列表长度 `dlqItems.length`）。
- 成功后弹出 Toast（展示 `retried_count`，`skipped_count > 0` 时一并提示）并失效 `['dlq', selectedQueue]`、`['queues']`、`['admin-queues']`、`['tasks']`。

## Risks / Trade-offs

- **同步请求耗时**：如果队列中有数千条死信，逐条调用 `_retry_task`（含 MySQL 行锁 + Redis Lua）可能需要数秒。在首版保持与 `purge_queue` 一致的同步请求模式，简单可靠、无额外任务状态机复杂度；前端按钮在 `isMutating` 期间保持禁用防重复点击。
- **非 `DEAD` 残留项**：Redis DLQ 列表中可能存在尚未清理的过期/已恢复 ID，本设计安全跳过它们并计入 `skipped_count`，不中断整体重试。
