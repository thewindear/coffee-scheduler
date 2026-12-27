# Spec Delta

## MODIFIED Requirements

### Requirement: 结果派发统计接口使用常数级 SQL 聚合

`DeliveryDispatcher.get_stats` SHALL 使用数据库侧条件聚合查询统计结果派发与端到端超时指标，严禁在 Python 层逐行循环加载 `DeliveryDispatch` 后再对每条记录发起 N+1 查询；且在未指定时间范围时 SHALL 施加默认有限时间窗口。`event_records` SHALL 具备以 `emitted_at_ms` 为前导列的覆盖索引（`idx_event_emitted_business`），`delivery_dispatches` SHALL 具备以 `emitted_at_ms` 为前导列的索引（`idx_dispatch_emitted`）。当 `event_type_configs` 中不存在任何非空 `e2e_timeout_seconds` 覆盖配置时，聚合查询 SHALL 直接使用默认超时常量并跳过与 `event_records` 和 `event_type_configs` 的 `LEFT JOIN`。同时，与 `task_records` 的 `LEFT JOIN` SHALL 施加次日 `00:00:00` UTC 安全上界以裁剪预创建的未来分区。该接口 SHALL 保持实时直查数据库，不引入结果缓存。

#### Scenario: 大量派发记录下 get_stats 仅执行常数次聚合 SQL
- **WHEN** 数据库中存在大量混合队列、Kafka、补跑、自动重试与端到端超时的派发记录，调用方请求 `/api/v1/deliveries/stats`
- **THEN** 服务端通过 SQL 条件聚合返回准确的各项统计计数，执行的 SQL 语句数不随派发记录数线性增长，且每次请求实时查询数据库。

#### Scenario: 无自定义端到端超时配置时跳过事件与配置表关联
- **WHEN** `event_type_configs` 中没有任何记录配置非空 `e2e_timeout_seconds`，调用方请求 `/api/v1/deliveries/stats`
- **THEN** 聚合 SQL 使用默认 `default_e2e_timeout_seconds * 1000` 计算超时，不关联 `event_records` 与 `event_type_configs`，且 `task_records` 关联条件包含 `created_at < now_day_end` 上界；统计结果与存在关联时完全一致。

#### Scenario: 存在自定义端到端超时配置时按配置计算超时
- **WHEN** `event_type_configs` 中至少存在一条非空 `e2e_timeout_seconds` 记录，调用方请求 `/api/v1/deliveries/stats`
- **THEN** 聚合 SQL 保留与 `event_records`、`event_type_configs` 的 `LEFT JOIN`，优先按对应事件类型的覆盖超时阈值计算 `e2e_timeout_count`，未覆盖的事件类型回退至全局默认值。

## ADDED Requirements

### Requirement: 任务列表时间范围与游标查询使用时间前导索引与分区裁剪

`task_records` SHALL 具备 `(created_at, task_id)` 复合索引（`idx_created_task`）。`TaskDispatcher.list_tasks` 在接收分页 `cursor` 时，SHALL 使用 `(created_at, task_id) < (c_time, c_tid)` 元组比较推进游标，并将 `created_at` 过滤上界收紧为 `min(eff_end, c_time)` 以裁剪较新的按天分区。响应体 SHALL 保持现有字段结构兼容（保留 `payload` 与 `receipt`）。

#### Scenario: 无额外筛选条件按时间窗口查询任务列表
- **WHEN** 调用方请求 `GET /api/v1/tasks?start_time=...&end_time=...&limit=50`
- **THEN** 查询可利用 `(created_at, task_id)` 索引按倒序直接取 `limit + 1` 条记录，返回结果包含完整的 `payload`、`receipt` 与 `next_cursor`（若有更多数据）。

#### Scenario: 使用游标向历史翻页时收紧分区上界
- **WHEN** 调用方携带上一页返回的 `next_cursor` 请求下一页 `GET /api/v1/tasks`
- **THEN** 查询条件使用 `(created_at, task_id) < (c_time, c_tid)` 且 `created_at <= min(eff_end, c_time)`，返回结果不重复、不遗漏且严格按 `(created_at DESC, task_id DESC)` 排序。

### Requirement: 结果派发积压接口使用覆盖索引保持全量精确实时统计

`task_records` SHALL 具备 `(status, scheduled_at, trigger_event_id, business_id, queue)` 覆盖索引（`idx_status_scheduled_trigger`），`delivery_dispatches` SHALL 具备 `(status, emitted_at_ms, business_id, target_queue)` 覆盖索引（`idx_dispatch_status_emitted`）。`DeliveryDispatcher.get_backlog` SHALL 保持每次请求实时直查数据库（不做结果缓存），且不得对 `target_ready` 增加 `created_at` 时间窗口截断，确保全量历史未处理就绪任务的精确统计语义。

#### Scenario: 跨历史分区统计 target_ready 与 dispatch_pending
- **WHEN** 数据库中存在跨越多个历史天分区的 `READY` 且 `trigger_event_id IS NOT NULL` 的任务，以及多条 `PENDING` 的派发记录，调用方请求 `GET /api/v1/deliveries/backlog`
- **THEN** 接口返回全量准确的 `target_ready` 与 `dispatch_pending` 计数及 `oldest_wait_ms`（不截断历史分区），且查询可由覆盖索引满足而无需回表读取大字段。
