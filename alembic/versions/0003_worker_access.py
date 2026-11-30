"""Persist service access, subscriptions, and the owners of leases and Cron rules."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

TABLE_NAMES = (
    "service_identities",
    "service_credentials",
    "service_grants",
    "subscription_scopes",
    "subscription_queues",
    "result_subscriptions",
    "source_submissions",
)
OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_bin"}
RENAMES = (
    ("task_records", "collection_type", "task_type", 64, True, "采集任务类型", "使用者定义的任务类型"),
    (
        "task_completions",
        "collection_type",
        "task_type",
        64,
        False,
        "采集任务类型",
        "使用者定义的任务类型",
    ),
    (
        "task_completions",
        "collection_task_id",
        "source_task_id",
        36,
        False,
        "来源采集任务 ID（全局唯一）",
        "来源源任务 ID（全局唯一）",
    ),
    (
        "delivery_dispatches",
        "collection_task_id",
        "source_task_id",
        36,
        False,
        "关联的来源采集任务 ID",
        "关联的来源源任务 ID",
    ),
)

SCOPED_COLUMNS = (
    ("cron_jobs", "queue", False, "触发后投递的目标队列名"),
    ("cron_jobs", "business_id", True, "规则所属业务标识"),
    ("task_records", "queue", False, "任务所属逻辑队列名"),
    ("task_records", "business_id", True, "所属业务标识"),
    ("task_records", "task_type", True, "使用者定义的任务类型"),
    ("task_records", "recipient_service", True, "下游处理任务的接收服务身份"),
    ("task_records", "step", True, "下游处理任务对应的订阅步骤名"),
    ("task_completions", "business_id", False, "所属业务标识"),
    ("task_completions", "task_type", False, "使用者定义的任务类型"),
    ("delivery_dispatches", "business_id", False, "所属业务标识"),
    ("delivery_dispatches", "recipient_service", False, "目标接收服务身份"),
    ("delivery_dispatches", "target_queue", False, "下游处理任务投递的目标逻辑队列名"),
    ("delivery_dispatches", "step", False, "目标接收服务的订阅步骤名"),
)


def set_scope_collation(*, exact):
    if op.get_context().dialect.name == "mysql":
        name_type = (
            mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin")
            if exact
            else sa.String(64)
        )
        for table, name, nullable, comment in SCOPED_COLUMNS:
            op.alter_column(
                table,
                name,
                type_=name_type,
                existing_nullable=nullable,
                existing_comment=comment,
                comment=comment,
            )


def column(name, *, primary_key=False, comment=None):
    return sa.Column(name, sa.String(64), primary_key=primary_key, nullable=False, comment=comment)


def service_name(name="service_name", *, primary_key=False, comment=None):
    return sa.Column(
        name,
        sa.String(64),
        sa.ForeignKey("service_identities.name"),
        primary_key=primary_key,
        nullable=False,
        comment=comment,
    )


def upgrade() -> None:
    op.create_table(
        "service_identities",
        column("name", primary_key=True, comment="服务身份唯一名称"),
        sa.Column(
            "business_id", sa.String(64), comment="服务归属的业务标识（全局管理员可为空）"
        ),
        sa.Column(
            "administrator",
            sa.Boolean(),
            nullable=False,
            comment="是否具备部署级管理员权限（true 是 / false 否）",
        ),
        comment="服务身份主体表，记录稳定的服务名称、所属业务范围及管理员标记",
        **OPTIONS,
    )
    op.create_table(
        "service_credentials",
        sa.Column("credential_id", sa.String(32), primary_key=True, comment="凭证唯一标识"),
        service_name(comment="所属服务身份名称，关联 service_identities.name"),
        column("digest", comment="Bearer token 校验摘要（SHA-256），不存明文"),
        sa.Column(
            "revoked",
            sa.Boolean(),
            nullable=False,
            comment="凭证是否已吊销（true 已吊销 / false 有效）",
        ),
        comment="服务访问凭证表，存储可轮换与吊销的 Bearer token 凭证标识及校验摘要",
        **OPTIONS,
    )
    op.create_index("ix_service_credentials_service_name", "service_credentials", ["service_name"])
    op.create_table(
        "service_grants",
        service_name(primary_key=True, comment="被授权服务身份名称，关联 service_identities.name"),
        sa.Column(
            "operation",
            sa.String(24),
            primary_key=True,
            comment="授权操作类型（submit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）",
        ),
        column("business_id", primary_key=True, comment="授权限定的业务标识（空字符串表示不限）"),
        column("queue", primary_key=True, comment="授权限定的逻辑队列名（空字符串表示不限）"),
        column("task_type", primary_key=True, comment="授权限定的任务类型（空字符串表示不限）"),
        comment="服务操作授权表，按服务、操作类型及业务/队列/任务类型范围控制访问权限",
        **OPTIONS,
    )
    op.create_table(
        "subscription_scopes",
        column("business_id", primary_key=True, comment="作用域所属业务标识"),
        column("task_type", primary_key=True, comment="作用域对应的任务类型"),
        comment="结果订阅作用域锁表，按业务与任务类型维度串行化订阅变更与完成快照并发",
        **OPTIONS,
    )
    op.create_table(
        "subscription_queues",
        column("queue", primary_key=True, comment="下游处理队列唯一名称"),
        column("business_id", comment="队列所属业务标识"),
        service_name(
            "recipient_service", comment="队列归属的接收服务身份，关联 service_identities.name"
        ),
        comment="订阅消费队列归属表，绑定下游处理队列到所属业务与接收服务",
        **OPTIONS,
    )
    op.create_table(
        "result_subscriptions",
        column("business_id", primary_key=True, comment="订阅所属业务标识"),
        column("task_type", primary_key=True, comment="订阅监听的源任务类型"),
        service_name(
            "recipient_service",
            primary_key=True,
            comment="接收结果的服务身份，关联 service_identities.name",
        ),
        column("step", primary_key=True, comment="接收服务对应的处理步骤名"),
        sa.Column(
            "queue",
            sa.String(64),
            sa.ForeignKey("subscription_queues.queue"),
            nullable=False,
            comment="派发目标处理队列名，关联 subscription_queues.queue",
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            comment="订阅是否启用（true 启用 / false 停用）",
        ),
        comment="持久 HTTP 结果订阅表，按业务、任务类型、接收服务与步骤定义启停状态及目标队列",
        **OPTIONS,
    )
    op.create_table(
        "source_submissions",
        column("scope_key", primary_key=True, comment="按业务与幂等键派生的作用域唯一键"),
        sa.Column("task_id", sa.String(36), nullable=False, comment="已创建的源任务 ID（UUIDv7）"),
        comment="源任务幂等提交映射表，按作用域幂等键唯一映射已创建的源任务 ID",
        **OPTIONS,
    )
    is_mysql = op.get_context().dialect.name == "mysql"
    for table, old, new, length, nullable, old_comment, new_comment in RENAMES:
        comment_kwargs = (
            {"existing_comment": old_comment, "comment": new_comment} if is_mysql else {}
        )
        op.alter_column(
            table,
            old,
            new_column_name=new,
            existing_type=sa.String(length),
            existing_nullable=nullable,
            **comment_kwargs,
        )
    op.execute("UPDATE task_records SET task_kind = 'source' WHERE task_kind = 'collection'")
    op.add_column(
        "cron_jobs",
        sa.Column(
            "owner_service",
            sa.String(64),
            comment="规则所属服务身份，调度触发时代表该主体校验目标队列提交权限",
        ),
    )
    op.add_column(
        "cron_jobs", sa.Column("business_id", sa.String(64), comment="规则所属业务标识")
    )
    op.add_column(
        "task_records",
        sa.Column("worker_service", sa.String(64), comment="最近领取该任务的执行服务身份"),
    )
    op.add_column(
        "task_records", sa.Column("lease_seconds", sa.Integer(), comment="本次任务的租约时长（秒）")
    )
    op.add_column(
        "task_records",
        sa.Column("max_retries", sa.SmallInteger(), comment="本次任务允许的最大重试次数"),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "requested_recipients",
            sa.JSON(),
            comment="提交时显式指定的附加接收服务列表（JSON）",
        ),
    )
    op.add_column(
        "task_completions",
        sa.Column("worker_service", sa.String(64), comment="提交完成回执的执行服务身份"),
    )
    set_scope_collation(exact=True)


def downgrade() -> None:
    set_scope_collation(exact=False)
    op.drop_column("task_completions", "worker_service")
    for name in ("requested_recipients", "max_retries", "lease_seconds", "worker_service"):
        op.drop_column("task_records", name)
    op.drop_column("cron_jobs", "business_id")
    op.drop_column("cron_jobs", "owner_service")
    op.execute("UPDATE task_records SET task_kind = 'collection' WHERE task_kind = 'source'")
    is_mysql = op.get_context().dialect.name == "mysql"
    for table, old, new, length, nullable, old_comment, new_comment in reversed(RENAMES):
        comment_kwargs = (
            {"existing_comment": new_comment, "comment": old_comment} if is_mysql else {}
        )
        op.alter_column(
            table,
            new,
            new_column_name=old,
            existing_type=sa.String(length),
            existing_nullable=nullable,
            **comment_kwargs,
        )
    for table in reversed(TABLE_NAMES):
        op.drop_table(table)
