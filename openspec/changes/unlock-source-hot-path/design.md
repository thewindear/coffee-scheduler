# Design: 解除 source 与 processing 任务热路径锁竞争与同步写库瓶颈

## 1. 无锁化 `source` 任务 ACK 快照

### 1.1 现状问题
`ack_task` 在事务内调用 `lock_subscription_scope(session, row.business_id, row.task_type)` 对 `subscription_scopes` 做 `ON DUPLICATE KEY UPDATE` 排他锁，随后在持锁状态下调用 `check_lease`（Redis 网络 IO）和 `snapshot_recipients`（`FOR UPDATE`）。并发 ACK 同一 `(business_id, task_type)` 时全部阻塞排队。

### 1.2 改造设计
1. `ack_task` 不再调用 `lock_subscription_scope`。
2. `snapshot_recipients` 增加/默认为无锁模式（普通 `SELECT`，或直接读取 `MetadataCache` 中由 Pub/Sub 维护的 `subscriptions` 缓存），不再对 `result_subscriptions` 加 `FOR UPDATE`。
3. 优化事务内顺序：先锁定单行 `TaskRecord`（`with_for_update()`，按 `task_id` 粒度互斥，不同任务零冲突），再执行状态校验与 `check_lease`（或先在事务外预检 Redis 租约、事务内仅做单行更新与写入 `TaskCompletion`/`DeliveryDispatch`）。
4. 管理端 `open_subscription` / `set_subscription_enabled` 仍保留 `SubscriptionScope` 互斥锁以串行化管理端并发修改，但不阻塞任何业务Worker ACK。

---

## 2. `pull_tasks` 异步批量持久化 `RUNNING` 状态

### 2.1 状态流转与代次保护（Fencing）
1. Worker 调用 `pull_tasks` 从 Redis `pull.lua` 原子获取任务、`lease_generation` 自增为 $G$，Redis 中状态已变为 `RUNNING`。
2. 对返回的 `source`/`processing` 任务，不再在循环内逐条开启 MySQL 事务，而是将轻量运行态记录写入 `AsyncFlusher` 的运行态队列（或统一队列中的 `"kind": "running_state"` 事件）：
   - 字段：`task_id`、`created_at`（用于 MySQL 分区裁剪）、`worker_id`、`worker_service`、`pulled_at`、`retry_count`、`lease_generation`。
3. `AsyncFlusher` 定时（默认 100ms）或定量（默认 500 条）将运行态事件按 `(task_id, created_at)` 去重（保留最大 `lease_generation`）后，在单个事务内批量执行条件更新（MySQL 可使用 `CASE` 批量 `UPDATE` 或 `INSERT ... ON DUPLICATE KEY UPDATE` 仅更新状态/租约字段；或单事务批量 `executemany` 带条件 `UPDATE`）：
   ```sql
   UPDATE task_records
   SET status = 'RUNNING',
       worker_id = :worker_id,
       worker_service = :worker_service,
       pulled_at = :pulled_at,
       retry_count = :retry_count,
       lease_generation = :lease_generation
   WHERE task_id = :task_id
     AND created_at >= :day_start AND created_at < :day_end
     AND status NOT IN ('SUCCEEDED', 'DEAD')
     AND lease_generation < :lease_generation
   ```
   > 若使用 `INSERT ... ON DUPLICATE KEY UPDATE` 无法在未先查 `payload` 的情况下避开 `NOT NULL` 字段，则采用单事务内批量参数化 `UPDATE`（`session.execute(stmt, batch_params)`，一次网络往返或单事务合并提交），既无需携带 `payload` 又严格受 `status NOT IN ('SUCCEEDED', 'DEAD') AND lease_generation < :gen` 保护。

### 2.2 `ack_task` 与 `nack_task` 竞态兼容
若 Worker 执行极快，在 `AsyncFlusher` 尚未把 `RUNNING` 刷入 MySQL（~100ms 窗口内）就发起了 `ack` 或 `nack`：
- MySQL 中该行的 `status` 可能仍为 `READY`/`DELAYED`，且 `row.lease_generation` 可能仍小于 `req.lease_generation`（例如 `0 < 1`）。
- 因此 `ack_task` 与 `nack_task` 对 `source`/`processing` 任务的 DB 前置条件调整为：
  - `row is not None`
  - `row.status not in ("SUCCEEDED", "DEAD")`
  - `row.lease_generation <= req.lease_generation`（若 `row.lease_generation == req.lease_generation`，则 `row.worker_id` 必须等于 `req.worker_id` 且 `row.status == "RUNNING"`；若 `row.lease_generation < req.lease_generation`，说明异步 `RUNNING` 尚未刷盘，此时由 Redis `check_lease` / `nack.lua` 最终裁决当前 `req.lease_generation` 与 `req.worker_id` 是否合法）。
- 校验通过后，在本次提交事务内直接将 `row.lease_generation = req.lease_generation`、`row.worker_id = req.worker_id`、`row.worker_service = identity.service_name` 以及终态/重试状态一并写入 MySQL。后续晚到的 `AsyncFlusher` 运行态批量更新因 `status NOT IN ('SUCCEEDED', 'DEAD') AND lease_generation < :gen` 条件不满足而自动跳过，保证状态机严格单调不回退。

---

## 3. `_authorize_receipt` 精简与 `pull.lua` 扫描兜底

1. **`_authorize_receipt` 改用 `HMGET`**：
   - 仅拉取 `("queue", "business_id", "task_type", "collection_type", "worker_service", "recipient_service", "task_kind")`。
   - 对 `heartbeat`、所有 `source`/`processing` 的 `ack`/`nack`，彻底不再从 Redis 传输大体积 `payload`。
   - 仅当 `kind == "normal"` 且 `ack_task` 返回 `result == 1` 或 `nack_task` 返回 `DEAD` 需要调用 `_enqueue_terminal_flush` 时，再执行一次 `HGETALL`（或 `HMGET` 所需落库字段）读取完整数据。
2. **`pull.lua` 增加扫描上限**：
   - 新增参数 `ARGV[11]`（`max_scan`，默认 `math.max(batch_size * 10, 512)`）。
   - 循环中累计已检查候选数 `scanned`，达到 `max_scan` 即 `break` 返回当前已匹配结果，防止异常过滤条件下单次 Lua 脚本长时间阻塞 Redis。

---

## 4. 验证方案

1. 并发测试：多协程同时对同一 `(business_id, task_type)` 的多个 `source` 任务发起 `ack_task`，验证无锁等待超时且全部生成正确的 `TaskCompletion` 与 `DeliveryDispatch`。
2. 竞态测试：拉取 `source` 任务后在 `AsyncFlusher` 尚未刷盘前立即 `ack` / `nack`，随后触发 `AsyncFlusher.drain_once()`，验证终态不被异步 `RUNNING` 更新覆盖。
3. 过期租约测试：旧代次 Worker 在新代次已拉取（或已终态）后尝试 `ack`/`nack`，验证被拒绝返回 `409`。
4. 验证 `_authorize_receipt` 不再调用 `HGETALL`，且 `pull.lua` 在大量不匹配任务存在时在达到 `max_scan` 后正常返回而不无限循环。
