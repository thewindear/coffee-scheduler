## 1. 无锁化 `source` 任务 ACK

- [x] 1.1 修改 `app/core/subscriptions.py` 的 `snapshot_recipients`，移除 `SELECT ... FOR UPDATE` 锁，支持无锁 MVCC 读取（并可复用元数据缓存）。
- [x] 1.2 修改 `app/services/dispatcher.py` 的 `ack_task`，移除 `lock_subscription_scope` 调用，避免同 `(business_id, task_type)` 并发 ACK 串行阻塞。

## 2. `pull_tasks` 异步批量持久化 `RUNNING` 状态

- [x] 2.1 在 `app/services/flusher.py` 的 `AsyncFlusher` 中新增 `source`/`processing` 运行态批量更新队列与 `status NOT IN ('SUCCEEDED', 'DEAD') AND lease_generation < :gen` 乐观代次保护更新逻辑。
- [x] 2.2 修改 `app/services/dispatcher.py` 的 `pull_tasks`，移除循环内逐条同步 MySQL `UPDATE` 事务，改为向 `AsyncFlusher` 投递运行态更新事件。
- [x] 2.3 调整 `ack_task` 与 `nack_task` 对 `source`/`processing` 任务的 DB 前置租约校验，兼容异步 `RUNNING` 尚未刷盘的窗口，并在提交时补齐 `worker_id`、`worker_service`、`lease_generation` 字段。

## 3. Redis 热路径带宽与扫描兜底优化

- [x] 3.1 修改 `app/services/dispatcher.py` 的 `_authorize_receipt`，将 `HGETALL` 替换为 `HMGET` 仅获取鉴权必需字段，仅在 `normal` 任务终态异步刷盘时按需读取全量字段。
- [x] 3.2 修改 `app/lua/pull.lua` 及 `pull_tasks` 调用参数，增加单次拉取最大扫描条数上限 `max_scan` 兜底，防止过滤跳过时长时间阻塞 Redis。

## 4. 测试与验收

- [x] 4.1 补充并发与竞态自动化测试：验证高并发 `source` ACK 无锁阻塞、拉取后未等 `AsyncFlusher` 刷盘立即 `ack`/`nack` 的状态机一致性、过期代次拒绝以及 `pull.lua` 扫描上限兜底。
- [x] 4.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码检查通过。
