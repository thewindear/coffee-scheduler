# schema-comments Specification

## Purpose
TBD - created by archiving change add-schema-comments. Update Purpose after archive.

## Requirements

### Requirement: 迁移脚本与 ORM 模型完整声明表注释与字段注释

Alembic 迁移脚本（`0001`–`0003`）与 SQLAlchemy ORM 模型定义 SHALL 为全部 11 张数据库表及其所有字段提供非空、语义准确的中文（含英文术语）数据库注释，并在字段注释中标注关键枚举值与时间单位。

#### Scenario: MySQL 离线迁移输出完整注释
- **WHEN** 针对 MySQL 方言执行 `alembic upgrade head --sql`
- **THEN** 全部 11 张表的建表语句均包含 `TABLE COMMENT`，全部建表列与新增列均包含 `COLUMN COMMENT`，且与 `app/models/tables.py` 中的元数据注释一致。

#### Scenario: 0003 列重命名与排序规则变更保留注释
- **WHEN** `0003_worker_access.py` 在 MySQL 方言下执行 `RENAMES`（列重命名）与 `set_scope_collation`（修改 `utf8mb4_0900_bin` 排序规则）
- **THEN** 生成的 `ALTER TABLE ... CHANGE COLUMN` 与 `MODIFY COLUMN` 语句均显式携带列注释，不会将既有字段注释清空。

#### Scenario: SQLite 测试环境保持迁移兼容
- **WHEN** 在 SQLite 数据库上执行 `alembic upgrade head`、`alembic downgrade base` 以及现有自动化测试套件
- **THEN** 全部迁移升降级与既有测试均正常通过，不因表注释或字段注释产生方言错误。
