# Design: optimize-monitoring-indexes

## Context

动机与问题背景见 [proposal.md](file:///Users/laiwenbang/codes/reels-shorts-project/coffee-scheduler/openspec/changes/optimize-monitoring-indexes/proposal.md)。

当前三张核心表的关键现状：
- `task_records`：MySQL 按 `created_at` 按天分区，主键为 `(task_id, created_at)`。现有索引为 `idx_queue_status(queue, status, created_at)`、`idx_worker(worker_id, pulled_at)`、`idx_business_created(business_id, created_at)`、`idx_status_created(status, created_at)`、`idx_task_trace_created(trace_id, created_at)`、`idx_task_trigger_event(trigger_event_id)`。无 `created_at` 前导索引，也无覆盖 `scheduled_at` + `trigger_event_id` 的索引。
- `event_records`：现有索引 `idx_event_business_time(business_id, emitted_at_ms)`、`idx_event_trace(trace_id, emitted_at_ms)`。不传 `business_id` 按 `emitted_at_ms` 统计时无法走索引。
- `delivery_dispatches`：现有索引 `idx_dispatch_pending(status, delivery_mode, created_at)`、`idx_dispatch_webhook_retry(delivery_mode, status, webhook_next_retry_at_ms)`、`idx_dispatch_event(event_id, created_at)`、`idx_dispatch_trace(trace_id, created_at)`、`idx_dispatch_business(business_id, recipient_service, status, emitted_at_ms)`。缺少 `emitted_at_ms` 前导索引，且 `idx_dispatch_pending` 不包含 `emitted_at_ms` / `business_id` / `target_queue`。
- 线上部署流程（[deploy.sh](file:///Users/laiwenbang/codes/reels-shorts-project/coffee-scheduler/scripts/deploy.sh)）先执行 `alembic upgrade head`，再重启容器；测试环境使用 SQLite。

## Goals / Non-Goals

**Goals:**
- 通过补齐 5 个二级/覆盖索引与定向 SQL 调优，消除三个接口的全表/全分区扫描、`filesort`、多余 `JOIN` 与回表。
- 在 MySQL 迁移脚本中合并同表 DDL 并显式声明 `ALGORITHM=INPLACE, LOCK=NONE`，最小化线上迁移影响。
- 保持 SQLite 单元测试与迁移可正常运行。

**Non-Goals:**
- 业务与接口范围的非目标见 [proposal.md](file:///Users/laiwenbang/codes/reels-shorts-project/coffee-scheduler/openspec/changes/optimize-monitoring-indexes/proposal.md) 的「不包含 / Non-goals」。
- 不修改现有索引（避免影响既有查询计划或引入删除索引的回归风险）。

## Decisions

### Decision 1: 新增索引清单与 InnoDB 键长校验

在 MySQL 8 InnoDB（`utf8mb4`，单字符最多 4 字节，单索引最大键长 3072 字节）下校验 5 个新增索引：

| 表名 | 索引名 | 列定义 | 估算最大键长 | 服务查询 |
| --- | --- | --- | --- | --- |
| `task_records` | `idx_created_task` | `(created_at, task_id)` | 5 + 144 = 149 B | `GET /api/v1/tasks` 无额外筛选按时间倒序分页 |
| `task_records` | `idx_status_scheduled_trigger` | `(status, scheduled_at, trigger_event_id, business_id, queue)` | 64 + 8 + 145 + 257 + 256 = 730 B | `GET /api/v1/deliveries/backlog` 的 `target_ready` 覆盖索引 |
| `event_records` | `idx_event_emitted_business` | `(emitted_at_ms, business_id)` | 8 + 256 = 264 B | `GET /api/v1/deliveries/stats` 的 `COUNT(event_id)` 覆盖索引 |
| `delivery_dispatches` | `idx_dispatch_emitted` | `(emitted_at_ms, business_id, recipient_service, target_queue)` | 8 + 256 + 256 + 257 = 777 B | `GET /api/v1/deliveries/stats` 主表范围扫描与下推过滤 |
| `delivery_dispatches` | `idx_dispatch_status_emitted` | `(status, emitted_at_ms, business_id, target_queue)` | 96 + 8 + 256 + 257 = 617 B | `GET /api/v1/deliveries/backlog` 的 `dispatch_pending` 覆盖索引 |

所有索引键长均远小于 InnoDB 3072 字节上限。

**备选方案**：
- 调整 `task_records` 主键为 `(created_at, task_id)`：虽然聚簇索引本身可消除回表，但对存量分区表执行主键重建需要 `COPY` 锁表且影响既有按 `task_id` 关联的写入与更新逻辑，风险过高，故放弃。

### Decision 2: Alembic 迁移 `0018` 按表合并 Online DDL

新增 `alembic/versions/0018_add_monitoring_indexes.py`（`revision = "0018"`, `down_revision = "0017"`）：
- 在 `mysql` 方言下：
  - `task_records` 合并为一条语句：`ALTER TABLE task_records ADD INDEX idx_created_task (created_at, task_id), ADD INDEX idx_status_scheduled_trigger (status, scheduled_at, trigger_event_id, business_id, queue), ALGORITHM=INPLACE, LOCK=NONE`
  - `delivery_dispatches` 合并为一条语句：`ALTER TABLE delivery_dispatches ADD INDEX idx_dispatch_emitted (emitted_at_ms, business_id, recipient_service, target_queue), ADD INDEX idx_dispatch_status_emitted (status, emitted_at_ms, business_id, target_queue), ALGORITHM=INPLACE, LOCK=NONE`
  - `event_records` 执行：`ALTER TABLE event_records ADD INDEX idx_event_emitted_business (emitted_at_ms, business_id), ALGORITHM=INPLACE, LOCK=NONE`
  - `downgrade()` 同样按表合并 `DROP INDEX ..., ALGORITHM=INPLACE, LOCK=NONE`。
- 在非 MySQL 方言（如 SQLite）下：逐个调用 `op.create_index` / `op.drop_index`。

**理由**：
- 同表多个 `ADD INDEX` 合并在一条 `ALTER TABLE` 中，MySQL 只需扫描一次表数据即可完成构建，减少约一半 IO 与构建时间。
- 显式指定 `ALGORITHM=INPLACE, LOCK=NONE` 确保不会静默退化为阻塞写入的 `COPY` 算法。

### Decision 3: `TaskDispatcher.list_tasks` 元组游标与上界裁剪

在 [dispatcher.py](file:///Users/laiwenbang/codes/reels-shorts-project/coffee-scheduler/app/services/dispatcher.py) 的 `list_tasks` 中：
- 解码 `cursor` 得到 `(c_time, c_tid)` 后：
  - 若 `c_time < eff_end`，将 `created_at <= eff_end` 条件替换为 `created_at <= c_time`（或直接在构造 `conditions` 前先计算 `eff_upper = min(eff_end, c_time)`），裁剪掉 `c_time` 之后的按天分区。
  - 将原 `or_(TaskRecord.created_at < c_time, and_(TaskRecord.created_at == c_time, TaskRecord.task_id < c_tid))` 替换为 `tuple_(TaskRecord.created_at, TaskRecord.task_id) < tuple_(c_time, c_tid)`。
- SQLAlchemy 对 MySQL 与 SQLite（3.15+）均原生支持行值元组比较 `ROW(a, b) < ROW(x, y)` / `(a, b) < (x, y)`。

### Decision 4: `DeliveryDispatcher.get_stats` 按需跳过 JOIN 与分区上界裁剪

在 [delivery_dispatcher.py](file:///Users/laiwenbang/codes/reels-shorts-project/coffee-scheduler/app/services/delivery_dispatcher.py) 的 `get_stats` 中：
1. 计算 `now_day_end = now_utc.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)`，并在 `outerjoin(TaskRecord, ...)` 条件中增加 `TaskRecord.created_at < now_day_end`，裁剪预创建的未来 7 天分区。
2. 构造聚合 SQL 前先执行轻量探测查询：
   ```python
   has_custom_timeout = (
       await session.scalar(
           select(1)
           .select_from(EventTypeConfigRecord)
           .where(EventTypeConfigRecord.e2e_timeout_seconds.isnot(None))
           .limit(1)
       )
   ) is not None
   ```
   - 当传入了 `business_id` 时，也可同时附加 `EventTypeConfigRecord.business_id == business_id` 进一步提高命中跳过率。
   - 若 `not has_custom_timeout`：`timeout_ms_expr` 直接取 `self.settings.default_e2e_timeout_seconds * 1000`，不执行 `outerjoin(EventRecord, ...)` 和 `outerjoin(EventTypeConfigRecord, ...)`。
   - 若 `has_custom_timeout`：保留现有 `outerjoin(EventRecord, ...)`、`outerjoin(EventTypeConfigRecord, ...)` 与 `func.coalesce(...)` 表达式。

**理由**：
- `event_type_configs` 通常只有几十~几百行，单次 `LIMIT 1` 探测开销在亚毫秒级；而跳过两张大表/配置表的 `LEFT JOIN` 能显著降低聚合查询在十万~百万级派发记录下的 CPU 与临时空间开销。
- 当业务真的配置了覆盖超时阈值时，仍自动走精确 `JOIN` 逻辑，无需人工开关或缓存失效。

## Risks / Trade-offs

- **[Risk] 线上建索引 DDL 开始/结束瞬间的 MDL 锁等待** → 选择业务低峰期执行；迁移前建议暂时关闭高频轮询 Dashboard 的页面；若存在长事务/慢查询导致等待，可通过 `SHOW PROCESSLIST` 排查。
- **[Risk] 建索引期间磁盘 IO、CPU 与临时空间峰值** → 同表合并 `ADD INDEX` 仅扫表一次；执行前确认云 MySQL 剩余磁盘空间充足（建议预留最大单表体积的 30%~50% 以上）。
- **[Risk] 长期写入开销与存储增加** → 5 个二级/覆盖索引预计增加约 10%~25% 的表空间占用；写入端依赖 `flusher` 批量入库，影响可控，换取查询端消除 5 秒全表扫描。
- **[Risk] 迁移耗时超出预期** → 先单独运行 `./scripts/deploy.sh migrate` 观察耗时与监控指标，再执行发版部署。

## Migration Plan

1. 业务低峰期确认 MySQL 剩余磁盘空间与当前无长事务。
2. 暂时关闭正在高频轮询监控面板的浏览器标签页。
3. 执行 `./scripts/deploy.sh migrate` 运行 `0018`（Online DDL，`ALGORITHM=INPLACE, LOCK=NONE`），期间旧版本服务正常读写不受影响。
4. 迁移完成后执行 `./scripts/deploy.sh deploy` 发布包含查询优化的后端代码。
5. **回滚策略**：应用层代码可直接回滚到上一版本（新增索引对旧查询透明无害）；如需回收索引空间，可执行 `alembic downgrade 0017`（同样走 `ALGORITHM=INPLACE, LOCK=NONE`）。
