## 1. ORM 模型与历史迁移注释补全

- [x] 1.1 在 `app/models/tables.py` 中为全部 11 张表及全部字段补充表注释和字段注释（含关键枚举值与单位说明）。
- [x] 1.2 更新 `alembic/versions/0001_initial_scheduler.py`，为 `cron_jobs`、`task_records` 及其全部初始字段补充表注释与字段注释。
- [x] 1.3 更新 `alembic/versions/0002_result_delivery.py`，为 `task_records` 新增字段以及 `task_completions`、`delivery_dispatches` 及其全部字段补充表注释与字段注释。
- [x] 1.4 更新 `alembic/versions/0003_worker_access.py`，为 7 张新表与新增字段补充注释，并在 `RENAMES` 与 `set_scope_collation` 中显式保留 MySQL 列注释（含 `downgrade()`）。

## 2. 自动化校验与回归验证

- [x] 2.1 新增测试校验 `Base.metadata` 中 11 张表与全部字段均具备非空注释，且与迁移脚本保持一致。
- [x] 2.2 新增测试校验 MySQL 方言下 `alembic upgrade head --sql` 的表/字段注释输出（含 `0003` 的 `CHANGE`/`MODIFY COLUMN` 注释保留），并验证 SQLite 环境下 `upgrade head` / `downgrade base` 与全量 `pytest` / `ruff` 通过。
