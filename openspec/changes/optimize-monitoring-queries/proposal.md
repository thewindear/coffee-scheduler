# Change: 优化监控统计与队列深度查询消除 N+1 与全量扫描

## Why

在高并发任务积压或日常监控轮询场景下，当前监控与统计接口存在严重的性能退化隐患，打开监控页面就可能拖慢线上核心链路：

1. **`DeliveryDispatcher.get_stats` 存在严重 N+1 查询与全量加载**：`get_stats`（`app/services/delivery_dispatcher.py`）先无分页全量拉取所有符合条件的 `DeliveryDispatch` 到 Python 内存，随后在 `for` 循环中逐条执行 `session.get(TaskCompletion)`、`get_task_type` 及 `_find_task_record`；若时间范围内有 10,000 条派发记录，将产生 20,000~30,000 次 SQL 查询。
2. **业务隔离下的 `TaskDispatcher.get_queue_stats` 全量 `ZRANGE` + 逐条 `_get_task`**：当调用方受限于特定 `business_id` 作用域时，`get_queue_stats`（`app/services/dispatcher.py`）会对 `ready`、`lease` ZSET 执行 `ZRANGE 0 -1` 与对 `dlq` List 执行 `LRANGE 0 -1`，再对队列中**每一条**任务逐一调用 `_get_task`（Redis `HGETALL` + 潜在回源 MySQL）。队列一旦积压上万条任务，单次队列统计就会触发上万次网络请求。
3. **`list_queues_stats` 串行循环与重复 `SCAN`**：`list_queues_stats` 对每个队列串行调用 `get_queue_stats`，导致每次都重复执行 `worker_activity` 的 `redis.scan_iter`。

## What Changes

- **`get_stats` 改为 SQL 聚合查询与默认时间窗口保护**：
  - 将逐行 Python 循环统计替换为数据库侧单次（或少量）SQL 聚合查询：通过 `DeliveryDispatch` 关联 `TaskCompletion`、`TaskTypeConfigRecord`（获取 `e2e_timeout_seconds` 覆盖值）与 `TaskRecord`（通过 `processing_task_id` 关联，并结合时间范围推导 `TaskRecord.created_at` 下界以触发分区裁剪），使用 `SUM(CASE WHEN ...)` 直接在 SQL 层计算出 `processing_succeeded_count`、`processing_failed_count`、`auto_retry_count`、`manual_rerun_count`、`kafka_published_count`、`kafka_failed_count`、`kafka_unknown_processing_count` 与 `e2e_timeout_count`。
  - 未显式传入 `start_time`/`end_time` 时，默认限定查询窗口（遵循 `max_query_span_days`，例如默认近 24 小时或最多 `max_query_span_days` 天），防止无界全表聚合。
- **`get_queue_stats` 消除全量 `_get_task` 与增加 O(1) 快速路径**：
  - **单业务归属队列 O(1) 快速路径**：检查 `QueueRecord` 与 `SubscriptionQueue` 元数据（可复用元数据缓存），若目标队列明确归属于某个 `business_id` 且在调用方授权作用域内，直接使用 `ZCARD`/`LLEN` O(1) 返回深度；若明确归属其他业务且不在授权作用域内，直接返回 `0`。
  - **共享队列分块 Pipeline 轻量字段检查**：仅当队列为未限定业务的共享队列时，通过分块 `ZSCAN` / 有限范围扫描与 Redis Pipeline 批量 `HMGET cs:task:<id> business_id` 统计归属数量，彻底禁止调用重型 `_get_task`（不传输 `payload`，不逐条回源 MySQL）。
- **`list_queues_stats` 批量化聚合**：
  - 每次 `list_queues_stats` 仅调用 **1 次** `worker_activity(queue=None)` 并在内存中按队列分组，不再对每个队列重复 `SCAN`。
  - 对允许使用 O(1) 统计的队列，使用单次 Redis Pipeline 批量执行所有队列的 `ZCARD`/`LLEN`。

## 不包含 / Non-goals

- 不变更 `/api/v1/deliveries/stats`、`/api/v1/queues/stats`、`/api/v1/queues/{queue}/stats` 的响应 JSON Schema。
- 不引入外部 OLAP 引擎（如 ClickHouse）或物化视图后台同步表。
- 不修改 Prometheus `/metrics` 指标采集逻辑。

## Impact

- 涉及 `app/services/delivery_dispatcher.py`、`app/services/dispatcher.py` 及相关监控统计单元测试。
- 将 `get_stats` 的 SQL 查询次数从 $O(N)$ 降至 $O(1)$（固定常数次聚合 SQL），将业务隔离队列监控的 Redis/DB 交互从 $O(N)$ 降至 $O(1)$ 或轻量 Pipeline，彻底消除监控页拖垮线上核心链路的隐患。
