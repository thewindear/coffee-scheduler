# Tasks

## 1. 模型定义与数据库迁移

- [ ] 1.1 在 `app/models/tables.py` 为 `TaskRecord`、`EventRecord`、`DeliveryDispatch` 新增 5 个索引定义（`idx_created_task`、`idx_status_scheduled_trigger`、`idx_event_emitted_business`、`idx_dispatch_emitted`、`idx_dispatch_status_emitted`），并通过检查 SQLAlchemy metadata 确认索引名与列顺序与 `design.md` 一致。
- [ ] 1.2 新增 Alembic 迁移 `alembic/versions/0018_add_monitoring_indexes.py`（`down_revision = "0017"`），MySQL 方言下按表合并 `ADD INDEX`/`DROP INDEX` 并指定 `ALGORITHM=INPLACE, LOCK=NONE`，SQLite 方言下使用 `op.create_index`/`op.drop_index`，并通过在临时 SQLite 数据库执行 `alembic upgrade head && alembic downgrade 0017 && alembic upgrade head` 验证可逆性。
- [ ] 1.3 在 `tests/test_monitoring_performance.py` 新增索引元数据与迁移方言分支校验测试（验证 MySQL SQL 包含 `ALGORITHM=INPLACE, LOCK=NONE` 且按表合并），运行对应 pytest 用例通过。

## 2. 查询优化实现

- [ ] 2.1 修改 `app/services/dispatcher.py` 的 `TaskDispatcher.list_tasks`，将游标条件改为 `tuple_(TaskRecord.created_at, TaskRecord.task_id) < tuple_(c_time, c_tid)` 并在传入 `cursor` 时将 `created_at` 上界收紧为 `min(eff_end, c_time)`（保持 `payload`/`receipt` 返回不变）。
- [ ] 2.2 修改 `app/services/delivery_dispatcher.py` 的 `DeliveryDispatcher.get_stats`，增加 `event_type_configs.e2e_timeout_seconds` 非空探测（无自定义覆盖时跳过 `EventRecord` 与 `EventTypeConfigRecord` 的 `LEFT JOIN`），并为 `TaskRecord` 关联补充 `created_at < now_day_end` 上界；确认 `get_backlog` 保持全量精确无缓存语义。
- [ ] 2.3 在 `tests/test_monitoring_performance.py` 补充单元测试：验证 `list_tasks` 游标翻页不重不漏且包含完整 `payload`/`receipt`；验证 `get_stats` 在无自定义超时配置时跳过两层 `JOIN`、在有自定义超时配置时保留 `JOIN` 并准确计算 `e2e_timeout_count`；验证 `get_backlog` 跨历史日期统计 `target_ready` 与 `dispatch_pending` 准确。

## 3. 回归验证

- [ ] 3.1 运行监控性能与结果派发相关测试集（`pytest tests/test_monitoring_performance.py tests/test_result_delivery.py tests/test_worker_access.py`），确认全部通过且无回归。
- [ ] 3.2 运行代码静态检查/格式化检查（如 `ruff check`），确认变更文件无 lint 错误。
