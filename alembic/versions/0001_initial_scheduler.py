"""Create the initial scheduler tables."""

import sqlalchemy as sa

from alembic import op
from app.core.config import get_settings
from app.core.db import (
    ensure_mysql_task_records_partitions,
    partition_task_records_sql,
    task_record_partition_definitions,
)

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    migration = op.get_context()
    connection = op.get_bind()
    existing = set() if migration.as_sql else set(sa.inspect(connection).get_table_names())
    if "cron_jobs" not in existing:
        op.create_table(
            "cron_jobs",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                comment="主键自增 ID",
            ),
            sa.Column("name", sa.String(128), nullable=False, comment="定时任务规则唯一名称"),
            sa.Column("queue", sa.String(64), nullable=False, comment="触发后投递的目标队列名"),
            sa.Column(
                "priority",
                sa.SmallInteger(),
                nullable=False,
                comment="生成任务的调度优先级（数值越大越优先，默认 5）",
            ),
            sa.Column("cron_expr", sa.String(64), nullable=False, comment="标准 Cron 定时表达式"),
            sa.Column(
                "payload", sa.JSON(), nullable=False, comment="触发时生成的任务业务载荷（JSON）"
            ),
            sa.Column(
                "max_retries",
                sa.SmallInteger(),
                nullable=False,
                comment="生成任务的最大重试次数（默认 3）",
            ),
            sa.Column(
                "lease_seconds",
                sa.Integer(),
                nullable=False,
                comment="生成任务的租约时长（秒，默认 60）",
            ),
            sa.Column(
                "enabled",
                sa.Boolean(),
                nullable=False,
                comment="规则是否启用（true 启用 / false 停用）",
            ),
            sa.Column(
                "next_run_at",
                sa.BigInteger(),
                nullable=False,
                comment="下一次计划触发时间戳（ms）",
            ),
            sa.Column(
                "version",
                sa.Integer(),
                nullable=False,
                comment="乐观锁版本号，防并发重复触发",
            ),
            sa.Column(
                "created_at",
                sa.DateTime(),
                server_default=sa.func.now(),
                nullable=False,
                comment="记录创建时间（UTC）",
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(),
                server_default=sa.func.now(),
                nullable=False,
                comment="记录最后更新时间（UTC）",
            ),
            sa.UniqueConstraint("name", name="uk_name"),
            comment="Cron 定时任务规则表，存储定时调度表达式、目标队列、授权归属与下次触发时间",
        )
        op.create_index("idx_scan", "cron_jobs", ["enabled", "next_run_at"])
    if "task_records" not in existing:
        op.create_table(
            "task_records",
            sa.Column("task_id", sa.String(36), nullable=False, comment="任务唯一 ID（UUIDv7）"),
            sa.Column("queue", sa.String(64), nullable=False, comment="任务所属逻辑队列名"),
            sa.Column(
                "priority",
                sa.SmallInteger(),
                nullable=False,
                comment="任务调度优先级（数值越大越优先，默认 5）",
            ),
            sa.Column(
                "status",
                sa.String(16),
                nullable=False,
                comment="任务状态（DELAYED 延迟 / READY 就绪 / RUNNING 执行中 / SUCCEEDED 成功 / DEAD 死信）",
            ),
            sa.Column("idempotency_key", sa.String(128), comment="调用方提交的幂等防重键"),
            sa.Column("payload", sa.JSON(), nullable=False, comment="任务业务输入载荷（JSON）"),
            sa.Column("receipt", sa.JSON(), comment="任务执行回执（JSON，单条上限 16KB）"),
            sa.Column(
                "retry_count", sa.SmallInteger(), nullable=False, comment="已重试次数（默认 0）"
            ),
            sa.Column(
                "worker_id", sa.String(128), comment="最近领取该任务的 Worker 实例 ID"
            ),
            sa.Column(
                "scheduled_at", sa.BigInteger(), nullable=False, comment="计划执行时间戳（ms）"
            ),
            sa.Column(
                "pulled_at", sa.BigInteger(), comment="最近一次被 Worker 领取的时间戳（ms）"
            ),
            sa.Column("finished_at", sa.BigInteger(), comment="任务进入终态的时间戳（ms）"),
            sa.Column(
                "created_at",
                sa.DateTime(),
                nullable=False,
                comment="记录创建时间（UTC，MySQL 分区键）",
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(),
                server_default=sa.func.now(),
                nullable=False,
                comment="记录最后更新时间（UTC）",
            ),
            sa.PrimaryKeyConstraint("task_id", "created_at"),
            mysql_charset="utf8mb4",
            mysql_engine="InnoDB",
            comment="任务执行流水表（MySQL 按天分区），记录普通任务、源任务与下游处理任务的状态、载荷、回执及关联关系",
        )
        op.create_index("idx_queue_status", "task_records", ["queue", "status", "created_at"])
        op.create_index("idx_worker", "task_records", ["worker_id", "pulled_at"])
    if migration.dialect.name == "mysql":
        days_ahead = get_settings().partition_precreate_days
        if migration.as_sql:
            op.execute(partition_task_records_sql(task_record_partition_definitions(days_ahead)))
        else:
            ensure_mysql_task_records_partitions(connection, days_ahead)


def downgrade() -> None:
    op.drop_table("task_records")
    op.drop_table("cron_jobs")
