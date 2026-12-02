# Change: 优化结果派发、对账补偿与租约回收后台循环性能

## Why

在高并发的 `source` + `processing` 结果广播派发场景下，当前独立调度进程（`worker_scheduler`）中的 3 个核心后台循环存在严重吞吐天花板与数据库全表扫描风险：

1. **`reconcile_once` 每 2 秒全分区扫描 MySQL**：`DeliveryDispatcher.reconcile_once` 每 `2000ms` 执行一次 `SELECT * FROM task_records WHERE task_kind IN ('source', 'processing') AND status IN ('READY', 'DELAYED', 'RUNNING')`，既缺少 `created_at` 时间条件（无法触发 MySQL 按天分区裁剪），又缺少 `(task_kind, status, created_at)` 复合索引，且每扫描 1 行就要发 1 次 Redis Pipeline 检查。随着历史数据增长，每 2 秒一次全表扫描会直接打垮 MySQL。
2. **`dispatch_once` 存在 1,000 条/秒的硬天花板与 N+1 查询**：每 `100ms` 仅捞取 `100` 条 `PENDING` 派发记录，随后在事务内对每条记录逐一执行 `session.get(TaskCompletion)`（N+1 查询），事务提交后又逐条串行调用 Redis Lua 投影入队，1 对多广播高峰期派发队列会迅速积压。
3. **`reap_once` 超时回收逐条读写**：当某台 Worker 节点宕机导致大量租约同时到期时，`SchedulerEngine.reap_once` 对每个被回收任务逐条执行 `HGETALL`，再逐条开启独立 MySQL 事务更新 `TaskRecord`，严重拖慢回收速度并引发数据库连接抖动。

## What Changes

- **`dispatch_once` 连续排空 + 批量查询 + Pipeline 投影**：
  - 当单批处理数量达到 `delivery_batch_size` 时，循环立即继续下一批（不休眠 `delivery_dispatch_interval_ms`），直到无更多待派发记录或达到单轮安全上限（保障对停机信号的响应）。
  - 事务内使用 `WHERE completion_id IN (...)` 批量预加载关联的 `TaskCompletion` 与已存在的 `TaskRecord`，消除 N+1 查询。
  - 事务提交后使用 Redis Pipeline 批量投影新建的 `processing` 任务到 Redis。
- **`reconcile_once` 时间窗口裁剪 + 复合索引 + 批量 Redis 校验**：
  - 在 `TaskRecord`（`app/models/tables.py`）与 Alembic 迁移脚本中新增复合索引 `idx_kind_status_created(task_kind, status, created_at)`。
  - 新增 `delivery_reconcile_window_hours` 配置（默认 `24` 小时），`reconcile_once` 查询强制加上 `TaskRecord.created_at >= cutoff`，触发 MySQL 分区裁剪与索引范围扫描；同时将 `delivery_reconcile_interval_ms` 默认值从 `2000` 调整为 `30000`（30 秒）。
  - 将逐行发起 Redis `hget`/`zscore` 改为按批次chunk 通过单次 Redis Pipeline 批量检查。
- **`reap_once` 批量化超时回收**：
  - 每个队列执行 `reap_lease.lua` 后，使用单次 Redis Pipeline 批量 `HMGET` 获取被回收任务所需的轻量元数据（仅对需要入队 `AsyncFlusher` 的 `normal` `DEAD` 任务按需获取完整字段）。
  - 将同一队列内 `source`/`processing` 任务的 DB 状态更新合并为单次 MySQL 事务批量更新，并在完成后通过单次 Redis Pipeline 执行 `HDEL` 终态字段清理。

## 不包含 / Non-goals

- 不改造 `KafkaCompatPublisher` 的多调度实例分布式锁或 `FOR UPDATE SKIP LOCKED`（保留为独立待办项）。
- 不在 `ack_task` API 请求路径内同步直推创建 `processing` 任务。
- 不修改 `CronJob` 扫描频率或 `delay` 分片数量。

## Impact

- 涉及 `app/core/config.py`、`app/models/tables.py`、`alembic/versions/`、`app/services/delivery_dispatcher.py`、`app/services/scheduler_loop.py` 及相关测试。
- 彻底消除 `reconcile_once` 引发的 MySQL 全表/全分区扫描风暴，同时将 `dispatch_once` 与 `reap_once` 的单机吞吐提升一个数量级以上。
