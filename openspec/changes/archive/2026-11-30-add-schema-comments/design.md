# Design: 数据库表与字段注释补全方案

## 1. 落地策略与一致性原则

- **注释范围**：覆盖全部 11 张表的 `TABLE COMMENT` 以及全部字段的 `COLUMN COMMENT`。
- **语言与格式**：中文为主，保留英文领域术语（如 `UUIDv7`、`JSON`、`Cron`、`Kafka`、`HTTP`、`SHA-256`、`Bearer token`），明确标注时间单位（毫秒 `ms` / 秒 `s`）和核心枚举值。
- **双端同步**：同时更新历史迁移脚本 `0001`–`0003` 与 `app/models/tables.py`，保证无论通过 `alembic upgrade head` 还是 `Base.metadata.create_all` 建表，表结构元数据完全一致。
- **不改结构**：所有列类型、可空性、默认值、外键、索引、字符集与排序规则保持原样。

## 2. MySQL 迁移细节与 SQLite 兼容性

1. **`0001`–`0003` 建表与加列**：
   - 在 `op.create_table(..., comment="...")` 与 `sa.Column(..., comment="...")` 中直接声明表注释和列注释。
   - SQLAlchemy / Alembic 在 SQLite 方言下会自动忽略 `comment` 参数，不会报错，因此 `tests/conftest.py` 与 SQLite 升降级兼容不受影响。
2. **`0003_worker_access.py` 的列修改注释保留**：
   - MySQL 执行 `ALTER TABLE ... CHANGE COLUMN`（对应 `RENAMES`）和 `ALTER TABLE ... MODIFY COLUMN`（对应 `set_scope_collation`）时，若未显式携带 `COMMENT`，MySQL 会将原有列注释清空。
   - 因此在 `0003` 中：
     - `RENAMES` 调用 `op.alter_column(..., new_column_name=..., existing_comment=..., comment=...)` 时必须显式传入更名后的列注释（`downgrade()` 同样传回原注释）。
     - `set_scope_collation(exact=...)` 对 `SCOPED_COLUMNS` 调用 `op.alter_column(..., type_=name_type, existing_nullable=nullable, existing_comment=comment, comment=comment)`，确保修改 `utf8mb4_0900_bin` 排序规则时不丢失注释。

## 3. 表级注释清单（共 11 张表）

| 表名 | 所属迁移 | 表级注释 |
| :--- | :--- | :--- |
| `cron_jobs` | `0001` / `0003` | Cron 定时任务规则表，存储定时调度表达式、目标队列、授权归属与下次触发时间 |
| `task_records` | `0001` / `0002` / `0003` | 任务执行流水表（MySQL 按天分区），记录普通任务、源任务与下游处理任务的状态、载荷、回执及关联关系 |
| `task_completions` | `0002` / `0003` | 源任务完成回执表，持久化保存稳定的 completion_id、结果摘要、产物引用及接收方快照 |
| `delivery_dispatches` | `0002` / `0003` | 结果派发记录表，记录每次源任务完成后的下游 HTTP 处理任务或 Kafka 兼容发布投递状态 |
| `service_identities` | `0003` | 服务身份主体表，记录稳定的服务名称、所属业务范围及管理员标记 |
| `service_credentials` | `0003` | 服务访问凭证表，存储可轮换与吊销的 Bearer token 凭证标识及校验摘要 |
| `service_grants` | `0003` | 服务操作授权表，按服务、操作类型及业务/队列/任务类型范围控制访问权限 |
| `subscription_scopes` | `0003` | 结果订阅作用域锁表，按业务与任务类型维度串行化订阅变更与完成快照并发 |
| `subscription_queues` | `0003` | 订阅消费队列归属表，绑定下游处理队列到所属业务与接收服务 |
| `result_subscriptions` | `0003` | 持久 HTTP 结果订阅表，按业务、任务类型、接收服务与步骤定义启停状态及目标队列 |
| `source_submissions` | `0003` | 源任务幂等提交映射表，按作用域幂等键唯一映射已创建的源任务 ID |

## 4. 字段注释规范要点

各表字段注释遵循以下统一约定（具体文案在实施时同步写入迁移脚本与 `app/models/tables.py`）：

- **标识与关联字段**：写明格式或关联目标（如 `任务唯一 ID（UUIDv7）`、`来源源任务 ID`、`关联的完成记录 ID`、`补跑来源任务 ID`、`父任务 ID`）。
- **状态与分类字段**：列出完整枚举值：
  - `task_records.status`：`任务状态（DELAYED/READY/RUNNING/SUCCEEDED/DEAD）`
  - `task_records.task_kind`：`任务种类（normal 普通任务 / source 源任务 / processing 下游处理任务）`
  - `delivery_dispatches.delivery_mode`：`交付方式（http/kafka）`
  - `delivery_dispatches.dispatch_kind`：`派发类型（normal 正常派发 / rerun 定向补跑）`
  - `delivery_dispatches.status`：`派发状态（PENDING/DISPATCHED/KAFKA_PUBLISHED）`
  - `service_grants.operation`：`授权操作类型（submit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）`
- **时间字段**：明确毫秒时间戳（`ms`）、秒数（`s`）或 UTC `DateTime`（如 `scheduled_at` 为计划执行时间戳（ms）、`lease_seconds` 为任务租约时长（秒）、`created_at` 为记录创建时间）。
- **空串通配语义**：`service_grants` 中的 `business_id` / `queue` / `task_type` 明确标注空字符串 `""` 表示不限该维度。

## 5. 验证方案

1. **ORM 元数据校验测试**：遍历 `Base.metadata.tables`，断言全部 11 张表的 `table.comment` 以及每张表全部列的 `column.comment` 均为非空字符串。
2. **MySQL 离线 DDL 校验测试**：通过 Alembic 离线模式针对 MySQL 方言生成从 `base` 到 `head` 的完整 SQL，校验：
   - 所有 11 张表的 `CREATE TABLE` 均包含对应的 `COMMENT='...'`；
   - `0003` 中对 `task_records`、`task_completions`、`delivery_dispatches`、`cron_jobs` 执行的 `CHANGE COLUMN` / `MODIFY COLUMN` 语句均携带 `COMMENT '...'`，不会清空注释。
3. **SQLite 迁移兼容性测试**：在临时 SQLite 库上执行 `alembic upgrade head` 与 `alembic downgrade base` 并回到 `head`，确认无方言报错；同时跑通仓库既有 `pytest` 套件。
