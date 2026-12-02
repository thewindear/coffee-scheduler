# Design: 优化监控统计与队列深度查询消除 N+1 与全量扫描

## 1. `DeliveryDispatcher.get_stats` SQL 聚合改造

### 1.1 时间窗口约束
- 若调用方未指定 `start_time` / `end_time`，默认使用最近 24 小时（与 `list_tasks` 一致）；若显式指定跨度超过 `settings.max_query_span_days`，返回 `400`（或按配置校验），确保聚合查询始终命中有限分区。
- 当 `start_ms` 存在时，为 `TaskRecord` 的 JOIN 补充下界过滤 `TaskRecord.created_at >= _ms_to_naive_utc(start_ms)`（处理任务总是在源任务完成之后创建，因此其 `created_at` 不会早于 `completed_at_ms`），触发 MySQL 分区裁剪。

### 1.2 SQL 条件聚合表达式
在单个 SQL 查询中 `DeliveryDispatch` 左连接 `TaskCompletion`（按 `completion_id`）、左连接 `TaskTypeConfigRecord`（按 `(business_id, task_type)`）以及左连接 `TaskRecord`（按 `processing_task_id == TaskRecord.task_id` 且带分区下界）：
- `timeout_ms_expr = func.coalesce(TaskTypeConfigRecord.e2e_timeout_seconds, settings.default_e2e_timeout_seconds) * 1000`
- 使用 `func.sum(case((条件, 1), else_=0))` 一次性算出：
  - `manual_rerun_count`：`DeliveryDispatch.dispatch_kind == "rerun"`
  - `kafka_published_count`：`delivery_mode == "kafka"` 且 `status == "KAFKA_PUBLISHED"`
  - `kafka_failed_count`：`delivery_mode == "kafka"` 且 `status != "KAFKA_PUBLISHED"` 且 `last_error.isnot(None)`
  - `kafka_unknown_processing_count`：与 `kafka_published_count` 一致
  - `processing_succeeded_count`：`delivery_mode == "http"` 且 `TaskRecord.status == "SUCCEEDED"`
  - `processing_failed_count`：`delivery_mode == "http"` 且 `TaskRecord.status == "DEAD"`
  - `auto_retry_count`：`func.sum(case((delivery_mode == "http", func.coalesce(TaskRecord.retry_count, 0)), else_=0))`
  - `e2e_timeout_count`：按现有语义分别对 `kafka`（未发布且 `now_ms - completed_at_ms > timeout_ms`）与 `http`（`SUCCEEDED` 时 `finished_at - completed_at_ms > timeout_ms`，其余状态 `now_ms - completed_at_ms > timeout_ms`）使用 SQL `CASE` 汇总。
- 同时保留对 `source_succeeded_count` 的现有 `COUNT` 查询，整个 `get_stats` 固定仅执行 **2 条聚合 SQL**，彻底消除 $O(N)$ 查询与内存膨胀。

---

## 2. `TaskDispatcher.get_queue_stats` 与 `list_queues_stats` 优化

### 2.1 `get_queue_stats` 单业务归属 O(1) 快速路径
1. 当调用方有全局业务权限（`"" in businesses`），保持 O(1) `ZCARD`/`LLEN`。
2. 当调用方受限于特定 `businesses` 集合时：
   - 查询该 `queue` 的归属业务（先查 `SubscriptionQueue.business_id`，再查 `QueueRecord.business_id`，均优先走缓存或单行 `get`）。
   - 若 `owner_business` 非空：
     - 如果 `owner_business in businesses`：该队列所有任务均属于已授权业务，直接使用 `ZCARD`/`LLEN` O(1) 返回深度！
     - 如果 `owner_business not in businesses`：直接返回 `ready=0, running=0, dlq=0`。
   - 若 `owner_business` 为空（共享队列）：
     - 不再调用 `_get_task(tid)`。改为从 Redis 获取 ID 列表（ZSET/List）后，按批（如每批 200 个 ID）使用 Redis Pipeline 仅执行 `HMGET cs:task:<id> business_id`（对于已过期的 Redis 键，回退用少量批量 `SELECT task_id, business_id FROM task_records WHERE task_id IN (...)`），完全不拉取 `payload` 与详情，也不逐条查库。

### 2.2 `list_queues_stats` 批量化
1. 在 `list_queues_stats` 入口处仅调用 **1 次** `await self.worker_activity(queue=None)`，按 `worker["queue"]` 在内存中分组索引，消除 $Q$ 次重复 `redis.scan_iter`。
2. 批量获取所有候选队列的归属配置后，将所有走 O(1) 快速路径的队列的 `ZCARD`/`LLEN` 合并进 **1 次 Redis Pipeline** 一次性取回，共享队列再走轻量回退统计。

---

## 3. 验证方案

1. `get_stats` 对比测试：构造混合 `http`/`kafka`、`rerun`、自动重试、`e2e_timeout` 达标与超时的多组测试数据，验证新 SQL 聚合输出与原逐行逻辑结果 100% 一致，且 SQL 语句执行次数为常数级（不随记录数增长）。
2. `get_queue_stats` 与 `list_queues_stats` 测试：
   - 验证绑定了 `business_id` 的队列在租户隔离查询下走 O(1) `ZCARD`/`LLEN`（不调用 `_get_task` / `ZRANGE 0 -1`）。
   - 验证共享队列仅通过轻量 `HMGET business_id` 过滤计数且结果准确。
   - 验证 `list_queues_stats` 仅执行 1 次 `worker_activity` 全量扫描。
3. 全量 `pytest` 与 `ruff check` 通过。
