# Change: 解除 source 与 processing 任务热路径锁竞争与同步写库瓶颈

## Why

在以 `source` 与 `processing` 结果派发为主的高并发场景下，当前执行热路径存在 4 处严重的同步阻塞与锁竞争问题：

1. **`source` 任务 ACK 存在全局串行排他锁**：`TaskDispatcher.ack_task`（`app/services/dispatcher.py`）在完成 `source` 任务时，会先对 `subscription_scopes(business_id, task_type)` 执行 `INSERT ... ON DUPLICATE KEY UPDATE`（加排他写锁 X-Lock），再对 `result_subscriptions` 执行 `SELECT ... FOR UPDATE`，且在持锁事务内发起 Redis `check_lease` 网络调用。同一 `(business_id, task_type)` 下的所有 Worker 并发 ACK 被彻底串行化，极易触发 MySQL `Lock wait timeout`。
2. **`pull_tasks` 逐条同步写 MySQL**：拉取一批 `source`/`processing` 任务时，代码在循环内为每条任务单独开启一次 MySQL 事务执行 `UPDATE task_records SET status='RUNNING', ...` 并 `COMMIT`；一次 `batch_size=20` 的拉取会产生 20 次串行 DB 事务提交，成为单主 MySQL 的巨大写瓶颈。
3. **`_authorize_receipt` 全量拉取 Redis Hash**：每次 `heartbeat`、`ack`、`nack` 都会执行 `HGETALL cs:task:<task_id>`，将完整的 `payload` 等大字段反复通过网络传输到 API 进程，浪费大量 Redis 带宽与序列化开销。
4. **`pull.lua` 缺少扫描上限兜底**：当存在多租户作用域过滤且队列头部积压大量不匹配任务时，`pull.lua` 会循环 `ZRANGE` 扫描整个队列，可能长时间阻塞 Redis 单线程。

## What Changes

- **移除 `source` ACK 订阅快照锁**：
  - 在 `ack_task` 与 `snapshot_recipients` 中移除 `lock_subscription_scope` 及 `result_subscriptions` 的 `SELECT ... FOR UPDATE`。
  - 改为无锁快照读取（基于 MySQL MVCC 普通 `SELECT` 或接入 `cache-auth-routing-metadata` 的 Pub/Sub 失效缓存），彻底消除同 `(business_id, task_type)` 下的并发 ACK 串行锁与死锁风险。
- **`pull_tasks` 改为异步批量更新 `RUNNING` 状态**：
  - 移除 `pull_tasks` 循环内对 `source`/`processing` 任务的逐条同步 MySQL `UPDATE`。
  - 在 `AsyncFlusher` 中新增专用的 `source`/`processing` 运行态批量更新路径，将拉取得到的 `(task_id, created_at, worker_id, worker_service, pulled_at, retry_count, lease_generation)` 异步批量刷写到 MySQL，并强制带上乐观代次保护条件 `status NOT IN ('SUCCEEDED', 'DEAD') AND lease_generation < :incoming_gen`，确保晚到的异步刷盘绝不覆盖终态或更新一代租约。
  - 同步放宽 `ack_task` 与 `nack_task` 的 MySQL 前置校验：不再要求 DB 行当前必须已刷盘为 `RUNNING` 且 `row.lease_generation == req.lease_generation`，改为校验 `row.status not in ("SUCCEEDED", "DEAD")` 且 `row.lease_generation < req.lease_generation`（结合 Redis `check_lease` 校验当前租约归属与代次），在终态/重试提交时一并持久化 `worker_id`、`worker_service`、`pulled_at`、`lease_generation`。
- **精简 `_authorize_receipt` Redis 读取**：将 `HGETALL` 替换为 `HMGET`，仅读取鉴权必需的少量元数据字段；仅在 `normal` 任务确实需要构造 `_enqueue_terminal_flush` 记录时才按需读取 `payload` 等完整字段。
- **`pull.lua` 增加最大扫描上限兜底**：在 `pull.lua` 中增加单次拉取最大扫描条数上限（可通过参数传入或默认 `max(batch_size * 10, 512)`），防止异常过滤场景长时间阻塞 Redis 主线程。

## 不包含 / Non-goals

- 不移除管理端变更订阅规则（`open_subscription`、`set_subscription_enabled`）中的 `SubscriptionScope` 行锁（管理操作低频，保留写写互斥）。
- 不取消 `source` 任务提交（`submit_task`）或终态 `ack`/`nack` 的同步 MySQL 事务持久化语义。
- 不修改后台 `dispatch_once`、`reconcile_once`、`reap_once` 循环（由 `optimize-delivery-background-loops` 处理）。
- 不修改 `submit_batch` 批量提交接口（由 `batch-task-submission` 处理）。

## Impact

- 涉及 `app/services/dispatcher.py`、`app/services/flusher.py`、`app/core/subscriptions.py`、`app/lua/pull.lua`、`app/core/config.py` 及相关并发与生命周期测试。
- 同业务/同任务类型下的并发 `source` ACK 吞吐不再受限于串行锁，拉取阶段 MySQL 同步事务数降为 0（转为 `AsyncFlusher` 100ms 级批量合并写），Web 列表页仍可通过异步刷盘筛选 `RUNNING` 任务。
