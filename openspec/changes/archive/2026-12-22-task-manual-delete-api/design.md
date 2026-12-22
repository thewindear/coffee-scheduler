# Design: 手动物理删除未执行任务与死信队列任务 API

## Context

当前系统中：
- 任务调度热路径保存在 Redis（`cs:task:{task_id}` Hash、`cs:ready:{queue}` ZSET、`cs:delay:{shard}` ZSET、`cs:dlq:{queue}` LIST、`cs:idemp:{scope_key}` String）。
- 任务执行流水通过 `AsyncFlusher` 异步批量 upsert 到 MySQL `task_records`（按 `created_at` 天分区）。
- 已有 `app/lua/expire_task.lua` 用于后台自动超期清理，但其仅跳过 `RUNNING` 且不校验 `SUCCEEDED` / `EXPIRED`，也不释放 Redis 幂等键。

为支持安全、无竞态的手动物理删除，需要独立设计原子 Lua 脚本、幂等键回收、Flusher 防回写及分页/分批清理策略。

## Decisions

### 1. Redis Lua 原子删除脚本（`app/lua/delete_task.lua`）

- **KEYS**：
  1. `KEYS[1]`：任务 Hash（`cs:task:{task_id}`）
  2. `KEYS[2]`：就绪队列 ZSET（`cs:ready:{queue}`）
  3. `KEYS[3]`：延迟队列 ZSET 分片（`cs:delay:{shard}`）
  4. `KEYS[4]`：死信队列 LIST（`cs:dlq:{queue}`）
- **ARGV**：
  1. `ARGV[1]`：Redis key 前缀（如 `cs`）
  2. `ARGV[2]`：`task_id`
- **逻辑**：
  1. `HGET KEYS[1] "status"`。
  2. 若不存在：清理可能残留的索引项（`ZREM` / `LREM`），返回 `"MISSING"`。
  3. 若状态不属于 `{"DELAYED", "READY", "DEAD"}`：不做任何修改，返回 `"STATUS_CONFLICT:" .. status`。
  4. 读取 `local idemp_scope = redis.call("HGET", KEYS[1], "idemp_scope_key")`。
  5. 原子执行 `ZREM KEYS[2] task_id`、`ZREM KEYS[3] task_id`、`LREM KEYS[4] 0 task_id`、`DEL KEYS[1]`。
  6. 若 `idemp_scope` 非空：计算 `idemp_key = prefix .. ":idemp:" .. idemp_scope`，仅当 `redis.call("GET", idemp_key) == task_id` 时执行 `DEL idemp_key`（防止误删已被其他任务覆写的新幂等键）。
  7. 返回 `"DELETED"`。
- **幂等键来源**：在 `TaskDispatcher._prepare_submission` 调用 `build_task_hash_fields` 时，当 `scope_key` 非空时将其写入 Hash 字段 `idemp_scope_key`。对于历史无该字段的旧任务，删除时跳过幂等键清理，等待自然 TTL 过期。

### 2. Redis-first + MySQL 物理删除顺序

1. 鉴权后先执行 `delete_task.lua`：
   - 返回 `STATUS_CONFLICT:{status}`：单条删除立即抛出 `409 Conflict`；批量/清空场景跳过并计数。
   - 返回 `DELETED`：继续执行 Flusher 抑制与 MySQL 物理删除。
   - 返回 `MISSING`：回查 MySQL `task_records`（UUIDv7 分区裁剪）；若不存在则单条删除返回 `404`；若存在且状态不属于 `{"DELAYED", "READY", "DEAD"}` 则单条删除返回 `409`；否则继续执行物理删除。
2. 执行 MySQL 物理删除时使用 `TaskRecord.task_id` 与 UUIDv7 天分区边界 `created_at` 范围条件，并附加 `TaskRecord.status.in_(("DELAYED", "READY", "DEAD"))`，防止与外部并发状态更新冲突。

### 3. `AsyncFlusher` 幽灵记录防护

刚提交的任务可能仍停留在 `AsyncFlusher` 的内存队列（`self.queue` / `self._pending`）尚未刷入 MySQL。若此时删除任务，仅删 Redis 和 MySQL 会导致后续 `drain_once()` 将该任务重新 upsert 为幽灵记录。

设计方案：
- 在 `AsyncFlusher` 维护受 `self._flush_lock` 保护的抑制集合/剔除方法 `suppress_deleted(task_ids: Iterable[str])`（或在短 TTL 内记录已删除 `task_id` 并清理内存队列中对应条目）：
  - 调用方在 Redis 删除成功后、MySQL `DELETE` 之前调用 `flusher.suppress_deleted(task_ids)`。
  - `flush_batch` 在构造 `rows` 时跳过仍在抑制集合中的 `task_id`（并在 `drain_once` 完成后配合带窗口的清理或直接剔除当前批次 + 短期黑名单 TTL，例如 60s，覆盖并发在途入队窗口）。
  - 这样即使 `submit_task` 已在 Redis 入队、正准备执行 `flusher.enqueue(...)` 的微秒级并发窗口内发生删除，也能保证不产生幽灵行，且无需阻塞热路径。

### 4. 死信批量删除（`POST /api/v1/dlq/{queue}/delete`）

- 权限：校验 `dlq_delete`（按 `business_id` / `queue` 作用域）。
- 请求体 `DlqBatchDeleteRequest`：
  - `task_ids: list[str] | None = Field(default=None, max_length=500)`
  - `limit: int = Field(default=100, ge=1, le=500)`
- 逻辑：
  - 与 `retry_dlq_batch` 对称：传 `task_ids` 时去重逐个校验归属队列与权限，仅允许 `DEAD` 状态（非 `DEAD` 记入 `skipped_count`）；未传 `task_ids` 时通过 `_visible_dlq(queue, req.limit, scopes)` 拉取可见死信。
  - 对候选任务执行 `delete_task.lua`、Flusher 抑制与 MySQL 分批物理删除，统计并返回 `DlqBatchDeleteResponse(deleted_count, skipped_count, deleted_task_ids)`。
  - 若任务在执行 `delete_task.lua` 时并发变为非 `DEAD` 状态，跳过并计入 `skipped_count`。

### 5. 队列待执行任务一键清空（`POST /api/v1/admin/queues/{queue}/purge`）

- 权限：仅限 `identity.administrator`（否则返回 `403`）。
- 扫描与分批清理策略：
  - 从 MySQL `TaskRecord` 按 `queue == target` 且 `status IN ('DELAYED', 'READY')` 分批查询（如每批 200 条）获取 `(task_id, created_at)`。
  - 补充扫描 Redis `cs:ready:{queue}` 中的 `task_id`（兜底尚未被 `AsyncFlusher` 刷入 MySQL 的刚提交就绪任务）。
  - 补充处理延迟任务：同样通过 `flusher` 已入队或 Redis `delay` 分片中属于目标队列的候选任务；对每批候选逐个执行 `delete_task.lua`：
    - `DELETED`：计入 `deleted_count`，加入待 suppression 与 MySQL 删除列表。
    - `STATUS_CONFLICT:RUNNING`：计入 `skipped_running_count`。
    - 其他冲突状态（如 `SUCCEEDED` / `EXPIRED` / `DEAD`）：跳过，不删 `DEAD` 与终态任务。
  - 若存在 `deleted_ids`，调用 `flusher.suppress_deleted(deleted_ids)` 后执行 MySQL 批量 `DELETE ... WHERE status IN ('DELAYED', 'READY')`。
  - 返回 `QueuePurgeResponse(queue=queue, deleted_count=..., skipped_running_count=...)`。

### 6. 事件派发任务删除影响

对于通过事件订阅派发创建的下游任务（`trigger_event_id` 非空）：
- 删除 `TaskRecord` 与 Redis 调度数据后，**保留不可变的 `EventRecord` 与 `DeliveryDispatch` 审计记录**。
- `DeliveryDispatcher.reconcile_once()` 仅对 MySQL 中仍存在的非终态 `TaskRecord` 进行 Redis 重新投影，因此已删除任务不会被重新拉起或重新派发。

### 7. REST 接口契约与错误码

| 接口 | 方法 | 权限 | 成功响应 | 错误码 |
| --- | --- | --- | --- | --- |
| `/api/v1/tasks/{task_id}` | `DELETE` | `DELAYED`/`READY`: `task_delete`；`DEAD`: `task_delete` 或 `dlq_delete` | `200 OK` `{task_id, queue, status}` | `403` / `404` / `409` |
| `/api/v1/dlq/{queue}/delete` | `POST` | `dlq_delete` | `200 OK` `{deleted_count, skipped_count, deleted_task_ids}` | `403` |
| `/api/v1/admin/queues/{queue}/purge` | `POST` | 仅 `administrator` | `200 OK` `{queue, deleted_count, skipped_running_count}` | `403` |

## Risks / Trade-offs

- **无 `idemp_scope_key` 的历史任务**：在上线前提交的带 `idempotency_key` 任务 Hash 中无该字段，删除后其幂等键仍会按原 TTL 自然过期（最久 24h），不破坏兼容性。
- **并发 `submit_task` + `purge`**：清空期间新提交的任务可能落入下一轮或未被本轮快照捕获，符合队列清空的最终一致语义。
- **`AsyncFlusher` 短期抑制集内存开销**：仅记录人工手动删除的 `task_id` 与过期时间戳（默认 60s），按需惰性清理，内存占用极小。
