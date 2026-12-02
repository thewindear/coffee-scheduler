# monitoring-performance Specification

## Purpose
TBD - created by archiving change optimize-monitoring-queries. Update Purpose after archive.

## Requirements

### Requirement: 结果派发统计接口使用常数级 SQL 聚合

`DeliveryDispatcher.get_stats` SHALL 使用数据库侧条件聚合查询统计结果派发与端到端超时指标，严禁在 Python 层逐行循环加载 `DeliveryDispatch` 后再对每条记录发起 `TaskCompletion`、`TaskTypeConfigRecord` 或 `TaskRecord` 的 N+1 查询；且在未指定时间范围时 SHALL 施加默认有限时间窗口。

#### Scenario: 大量派发记录下 get_stats 仅执行常数次聚合 SQL
- **WHEN** 数据库中存在大量混合 HTTP、Kafka、补跑、自动重试与端到端超时的派发记录，调用方请求 `/api/v1/deliveries/stats`
- **THEN** 服务端通过 SQL 条件聚合返回准确的各项统计计数，执行的 SQL 语句数不随派发记录数线性增长。

### Requirement: 队列深度与监控列表查询消除全量详情拉取与重复扫描

`TaskDispatcher.get_queue_stats` 在业务作用域受限查询时，若目标队列已绑定单一 `business_id`（通过 `SubscriptionQueue` 或 `QueueRecord`），SHALL 直接走 `ZCARD`/`LLEN` O(1) 快速路径；即使对于未绑定单一业务的共享队列，也 SHALL 仅通过分批 Redis Pipeline `HMGET business_id` 统计归属数量，严禁逐条调用 `_get_task`。`TaskDispatcher.list_queues_stats` SHALL 在单次请求内仅扫描一次 `worker_activity` 并通过 Redis Pipeline 批量获取队列深度。

#### Scenario: 业务隔离队列查询命中 O(1) 快速路径
- **WHEN** 受限于某 `business_id` 的监控方查询已归属该业务的队列统计或全量队列统计列表
- **THEN** `get_queue_stats` 直接使用 `ZCARD`/`LLEN` 返回深度而不触发 `ZRANGE 0 -1` 或 `_get_task`，且 `list_queues_stats` 仅执行一次 `worker_activity` 扫描。
