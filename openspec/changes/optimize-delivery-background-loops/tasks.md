## 1. 配置与索引迁移

- [x] 1.1 在 `app/core/config.py` 新增 `delivery_reconcile_window_hours`（默认 `24`），并将 `delivery_reconcile_interval_ms` 默认值调整为 `30000`。
- [x] 1.2 在 `app/models/tables.py` 为 `TaskRecord` 新增 `idx_kind_status_created(task_kind, status, created_at)` 索引，并新增对应的 Alembic 迁移脚本。

## 2. 优化 `dispatch_once` 派发吞吐

- [x] 2.1 修改 `app/services/delivery_dispatcher.py` 的 `dispatch_once`：事务内批量加载 `TaskCompletion` 与已存在的 `TaskRecord`，消除 N+1 查询。
- [x] 2.2 为 `dispatch_once` 增加连续排空能力（有积压时持续处理直到队列清空或达到单轮上限），并将 Redis 投影改为批量 Pipeline 发送。

## 3. 优化 `reconcile_once` 与 `reap_once`

- [x] 3.1 修改 `app/services/delivery_dispatcher.py` 的 `reconcile_once`：增加 `created_at >= now - window_hours` 分区裁剪条件，并将逐行 Redis 校验改为分块 Redis Pipeline 批量检查。
- [x] 3.2 修改 `app/services/scheduler_loop.py` 的 `reap_once`：将逐条 `HGETALL`、逐条 MySQL 事务更新与逐条 `HDEL` 改为 Redis Pipeline 批量读取/清理 + 单队列单事务批量更新 MySQL。

## 4. 测试与验收

- [x] 4.1 补充自动化测试，验证 `dispatch_once` 超过单批上限时的连续排空、`reconcile_once` 时间窗口裁剪与补齐、`reap_once` 批量回收与 `DEAD` 清理。
- [x] 4.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码检查通过。
