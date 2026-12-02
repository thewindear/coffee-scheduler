# Design: 优化结果派发、对账补偿与租约回收后台循环性能

## 1. `dispatch_once` 连续排空与批量化

### 1.1 连续排空机制
- 在 `SchedulerEngine._run_periodic` 或 `DeliveryDispatcher.dispatch_once` 外层（或 `dispatch_once` 内部循环）中：只要单批处理的 `PENDING` 记录数等于 `delivery_batch_size` 且未触发 `_stop_event`，立即继续拉取下一批，直到队列排空或达到单轮最大批次数上限（如 `max_batches_per_tick = 20`，防止长时间独占事件循环并确保及时响应 `SIGTERM`）。

### 1.2 批量加载与 Redis Pipeline 投影
1. 锁定一批 `DeliveryDispatch` 后，提取所有去重后的 `completion_id` 和非空 `processing_task_id`：
   - 1 次 `SELECT ... FROM task_completions WHERE completion_id IN (...)` 构建 `completions_map`。
   - 1 次 `SELECT ... FROM task_records WHERE task_id IN (...)`（附带基于 `uuid7` 时间戳的最小/最大 `created_at` 范围提示以支持分区裁剪）构建 `existing_tasks_map`。
2. 循环内不再逐条查库，直接组装新建 `TaskRecord` 并 `session.add_all(...)`。
3. 事务提交后，使用 Redis Pipeline 批量执行 `enqueue` 脚本投影（先读需要校验的 `zscore` 再统一 Pipeline 发送 `enqueue`，或直接通过 Pipeline 发送 `project` 模式的 `enqueue.lua`，该脚本内部已幂等检查状态与 `ready` ZSET）。

---

## 2. `reconcile_once` 分区裁剪、索引与批量检查

### 2.1 索引与配置
- 在 `app/models/tables.py` 的 `TaskRecord.__table_args__` 中新增索引：
  `Index("idx_kind_status_created", "task_kind", "status", "created_at")`
- 新增对应 Alembic 迁移脚本（如 `0006_task_kind_status_idx.py`）。
- 在 `app/core/config.py` 中：
  - 新增 `delivery_reconcile_window_hours: int = 24`
  - 将 `delivery_reconcile_interval_ms` 默认值由 `2000` 调整为 `30000`。

### 2.2 分块 Pipeline 检查
1. 查询条件增加 `TaskRecord.created_at >= datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=self.settings.delivery_reconcile_window_hours)`，直接命中 `idx_kind_status_created` 与 MySQL 按天分区裁剪。
2. 流式/分页拉取待校验记录后，按 `delivery_batch_size` 分块（chunk）：
   - 对块内所有任务在 **1 次 Redis Pipeline** 中批量发送 `HGET cs:task:<id> status` 与 `ZSCORE cs:ready:<queue> <id>`。
   - 仅对确实缺失或未入队的记录调用 `_project_task_to_redis` 补齐。

---

## 3. `reap_once` 批量回收

1. `reap_lease.lua` 返回单个队列的过期列表 `rows`（最多 `pump_batch_size` 条）。
2. 先通过 **1 次 Redis Pipeline** 对所有过期 `task_id` 批量执行 `HMGET`（取 `task_kind` 等必要字段；对 `normal` 且 `outcome == "DEAD"` 的任务顺带或二次 Pipeline 取 `payload` 等落库字段，避免非 `DEAD` 任务也拉取 `payload`）。
3. 将所有 `task_kind in ("source", "processing")` 的 DB 更新收集起来，在 **1 个 MySQL 事务** 内批量查询并加锁（`WHERE task_id IN (...) AND created_at >= min_day AND created_at < max_day`）完成状态、`retry_count`、`lease_generation`、`receipt` 更新，取代逐条开启事务。
4. 对所有 `outcome == "DEAD"` 的任务，在完成 `AsyncFlusher` 入队与 DB 更新后，通过 **1 次 Redis Pipeline** 批量执行 `HDEL` 清理终态非必要字段。

---

## 4. 验证方案

1. `dispatch_once` 测试：一次性写入超过 `delivery_batch_size`（如 250 条，batch=100）的 `PENDING` 记录，验证单轮 `dispatch_once`（或连续排空）可全部派发完成，且仅执行批量 `TaskCompletion` 查询。
2. `reconcile_once` 测试：构造超过 `delivery_reconcile_window_hours` 的历史未终态测试数据与窗口内缺失 Redis 键的记录，验证窗口外记录不被扫描，窗口内记录被准确补齐。
3. `reap_once` 测试：构造多条同时租约超时的 `source`/`processing`/`normal` 任务，验证全部正确重试或进入 `DEAD` 清理，且 DB 更新合并为单事务。
4. 全量 `pytest` 与 `ruff check` 通过。
