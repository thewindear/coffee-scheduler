# Change: 为数据库迁移表与字段补充完整注释

## Why

当前由 Alembic 迁移脚本（`0001`–`0003`）创建的全部 11 张 MySQL 表及其字段均缺少数据库级注释（`TABLE COMMENT` 与 `COLUMN COMMENT`），ORM 模型定义 [tables.py](../../app/models/tables.py) 也未声明元数据注释。在排查线上数据、编写只读查询、审阅表结构或交接维护时，无法直接从数据库元数据理解各表职责、字段语义、时间单位与关键枚举值，只能反复回查 `openspec/` 设计文档和源码。

## What Changes

- 基于 `openspec/` 现有架构、结果派发与服务接入设计文档，为全部 11 张表及其所有字段定义统一的中文为主、保留英文专业术语的注释，并标注关键枚举值与单位（如毫秒/秒、`normal`/`source`/`processing`、`http`/`kafka` 等）。
- 直接在历史迁移脚本 `0001_initial_scheduler.py`、`0002_result_delivery.py`、`0003_worker_access.py` 中补充表级与字段级 `comment`，并确保 `0003` 中的列重命名（`RENAMES`）和排序规则变更（`set_scope_collation`）在 MySQL 下完整保留列注释。
- 同步更新 `app/models/tables.py` 中各模型表与字段的 `comment` 定义，使 SQLAlchemy `Base.metadata` 与 Alembic 迁移保持一致。
- 新增自动化测试，校验 `Base.metadata` 全量表/字段注释覆盖率、MySQL 离线迁移 DDL（`alembic upgrade head --sql`）的注释完整性，以及 SQLite 迁移升降级兼容性。

## 不包含 / Non-goals

- 不新增 `0004` 增量迁移脚本（项目尚未上线，直接更新 `0001`–`0003` 历史迁移脚本）。
- 不修改任何表名、字段名、字段类型、默认值、字符集/排序规则、主键、外键、索引或 MySQL 分区策略。
- 不修改任何业务 API、调度逻辑、Redis Lua 脚本或 CLI 行为。
- 不为索引（Index）或约束（Constraint）添加数据库注释。

## Impact

- 依赖 `init-coffee-scheduler`、`add-result-delivery` 与 `add-worker-access-and-subscriptions` 已确立的 11 张表结构。
- 仅影响 `alembic/versions/0001_initial_scheduler.py`、`alembic/versions/0002_result_delivery.py`、`alembic/versions/0003_worker_access.py`、`app/models/tables.py` 及新增测试文件；已升级至 `0003` 的本地/开发库需重建库后重新执行 `alembic upgrade head` 方可看到新注释。
