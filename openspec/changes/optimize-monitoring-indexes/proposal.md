# Proposal: optimize-monitoring-indexes

## Why

在日增十万~百万级数据的线上环境下，以下三个高频监控与列表接口当前响应时间约 5 秒：
- `GET /api/v1/tasks?start_time=...&end_time=...&limit=50`：`task_records` 虽按 `created_at` 按天分区，但缺少以 `created_at` 为前导列的二级索引，无额外筛选条件时会在命中分区内全分区扫描并触发 `filesort`。
- `GET /api/v1/deliveries/stats`：`event_records` 与 `delivery_dispatches` 均缺少以 `emitted_at_ms` 为前导列的索引，不传 `business_id` 时触发全表扫描；聚合 SQL 即使在无自定义超时配置时仍无条件 `LEFT JOIN event_records` 与 `event_type_configs`，且 `LEFT JOIN task_records` 缺少 `created_at` 上界以裁剪预创建的未来分区。
- `GET /api/v1/deliveries/backlog`：`target_ready` 与 `dispatch_pending` 统计缺少覆盖索引，导致扫描过程中大量回表。

当前需要通过补齐 MySQL 索引与 SQL 调优将三个接口恢复到毫秒/亚秒级实时响应，同时保持现有语义、接口契约与实时性不变。

## What Changes

- **数据库模型与 Alembic 迁移**：
  - 在 `app/models/tables.py` 为 `task_records`、`event_records`、`delivery_dispatches` 新增 5 个二级/覆盖索引定义。
  - 新增 Alembic 迁移 `alembic/versions/0018_add_monitoring_indexes.py`：在 MySQL 方言下按表合并 `ADD INDEX` 为单条 `ALTER TABLE ... ALGORITHM=INPLACE, LOCK=NONE`（Online DDL），避免多次扫表并禁止退化为锁表的 `COPY` 算法；在 SQLite 方言下回退为标准 `op.create_index` / `op.drop_index`。
- **任务列表查询优化（`TaskDispatcher.list_tasks`）**：
  - 将游标过滤条件由 `OR` 改为元组比较 `tuple_(TaskRecord.created_at, TaskRecord.task_id) < tuple_(c_time, c_tid)`，稳定命中 `(created_at, task_id)` 索引范围扫描。
  - 当传入 `cursor` 时，将 `created_at` 过滤上界收紧为 `min(eff_end, c_time)`，向历史翻页时自动裁剪较新的天分区。
  - 响应体结构保持 100% 兼容，仍返回 `payload` 与 `receipt`。
- **结果派发统计查询优化（`DeliveryDispatcher.get_stats`）**：
  - 聚合前探测 `event_type_configs` 是否存在非空 `e2e_timeout_seconds`；若不存在自定义覆盖值，直接使用常量 `default_e2e_timeout_seconds * 1000`，跳过 `LEFT JOIN event_records` 与 `LEFT JOIN event_type_configs`。
  - 为 `LEFT JOIN task_records` 补充安全上界 `TaskRecord.created_at < now_day_end`（次日 `00:00:00` UTC），裁剪预创建的未来分区。
- **测试覆盖**：
  - 扩展 `tests/test_monitoring_performance.py`，覆盖索引定义存在性、迁移脚本语法与方言分支、`get_stats` 在无/有自定义超时配置时的 SQL 路径与统计准确性、`list_tasks` 游标翻页与分区上界收紧行为，以及 `get_backlog` 全量精确统计语义。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `monitoring-performance`: 扩展监控查询性能要求，新增 `task_records`、`event_records`、`delivery_dispatches` 索引与覆盖索引支撑、`get_stats` 按需跳过超时配置 `JOIN` 及 `task_records` 上界分区裁剪、`list_tasks` 元组游标与分区裁剪、`get_backlog` 全量精确实时统计要求。

## 不包含 / Non-goals

- 不引入任何接口结果缓存（`/api/v1/deliveries/stats` 与 `/api/v1/deliveries/backlog` 保持每次请求严格实时直查 MySQL）。
- 不对 `/api/v1/deliveries/backlog` 的 `target_ready` 增加 `created_at` 时间窗口截断，也不改为 Redis 侧统计。
- 不修改 `GET /api/v1/tasks` 的响应结构（保留 `payload` / `receipt` 字段，不新增轻量字段裁剪参数）。
- 不引入异步预聚合或定时汇总表。
- 不修改前端代码或 Python SDK。

## Impact

- **数据库**：新增迁移 `alembic/versions/0018_add_monitoring_indexes.py`，更新 `app/models/tables.py`。上线执行 DDL 时需在业务低峰期操作并注意短暂 MDL 锁等待与磁盘 IO/空间开销。
- **后端**：修改 `app/services/dispatcher.py`（`list_tasks`）与 `app/services/delivery_dispatcher.py`（`get_stats`）。
- **测试**：扩展 `tests/test_monitoring_performance.py`。
- **API 兼容性**：三个接口路径、参数、返回结构与权限语义保持 100% 兼容，无破坏性变更。
