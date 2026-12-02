## 1. 改造 `DeliveryDispatcher.get_stats` 为 SQL 聚合

- [x] 1.1 在 `app/services/delivery_dispatcher.py` 的 `get_stats` 中增加默认时间窗口与 `max_query_span_days` 校验，并基于 `start_time` 为 `TaskRecord` JOIN 补充 `created_at` 分区裁剪下界。
- [x] 1.2 使用 SQL `SUM(CASE WHEN ...)` 条件聚合替换原有的逐行循环及 N+1 查询，一次性计算所有结果派发统计与 `e2e_timeout_count`。

## 2. 优化 `get_queue_stats` 与 `list_queues_stats`

- [x] 2.1 修改 `app/services/dispatcher.py` 的 `get_queue_stats`：为绑定了单一 `business_id` 的 `QueueRecord`/`SubscriptionQueue` 增加 `ZCARD`/`LLEN` O(1) 快速路径；对共享队列改用分批 Redis Pipeline `HMGET business_id` 替换重型 `_get_task`。
- [x] 2.2 修改 `app/services/dispatcher.py` 的 `list_queues_stats`：单次调用 `worker_activity` 并在内存中按队列分组，使用单次 Redis Pipeline 批量获取各队列 O(1) 深度计数。

## 3. 测试与验收

- [x] 3.1 补充自动化测试，验证 `get_stats` 在各种 `http`/`kafka`/`rerun`/超时组合下的聚合结果准确性与常数级 SQL 次数，以及 `get_queue_stats`/`list_queues_stats` 的 O(1) 快速路径与轻量扫描行为。
- [x] 3.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码检查通过。
