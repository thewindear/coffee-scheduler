"""Unify Task and Event orthogonal scheduling model."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None

OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_bin"}
TASK_OPTIONS = {"mysql_engine": "InnoDB", "mysql_charset": "utf8mb4"}
SCOPE_TYPE = sa.String(64).with_variant(
    mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"), "mysql"
)


def upgrade() -> None:
    # 1. Replace legacy tables with orthogonal Event/Subscription tables
    op.drop_table("result_subscriptions")
    op.drop_table("subscription_scopes")
    op.drop_table("source_submissions")
    op.drop_index("idx_task_type_configs_queue", table_name="task_type_configs")
    op.drop_index("idx_task_type_configs_task_type", table_name="task_type_configs")
    op.drop_table("task_type_configs")
    op.drop_index("idx_dispatch_business", table_name="delivery_dispatches")
    op.drop_index("idx_dispatch_collection", table_name="delivery_dispatches")
    op.drop_index("idx_dispatch_pending", table_name="delivery_dispatches")
    op.drop_table("delivery_dispatches")
    op.drop_index("idx_comp_business_time", table_name="task_completions")
    op.drop_table("task_completions")

    op.create_table(
        "event_records",
        sa.Column("event_id", sa.String(36), primary_key=True, comment="事件唯一 ID（UUIDv7）"),
        sa.Column("business_id", SCOPE_TYPE, nullable=False, comment="所属业务标识"),
        sa.Column("event_type", SCOPE_TYPE, nullable=False, comment="使用者定义的事件类型"),
        sa.Column(
            "business_request_id",
            sa.String(128),
            nullable=True,
            comment="上游业务侧请求追踪 ID",
        ),
        sa.Column("trace_id", sa.String(36), nullable=False, comment="全局链路追踪 ID（UUIDv7）"),
        sa.Column(
            "parent_event_id",
            sa.String(36),
            nullable=True,
            comment="父事件 ID（多层串联时指向上游触发事件）",
        ),
        sa.Column(
            "source_task_id",
            sa.String(36),
            nullable=True,
            comment="发射该事件的任务 ID（自驱直接上报时为空）",
        ),
        sa.Column(
            "depth",
            sa.SmallInteger(),
            nullable=False,
            server_default=sa.text("0"),
            comment="事件所处的链路深度（根事件为 0）",
        ),
        sa.Column(
            "producer_service", sa.String(64), nullable=True, comment="发射该事件的服务身份"
        ),
        sa.Column(
            "producer_id",
            sa.String(128),
            nullable=False,
            comment="发射该事件的生产者或 Worker 实例 ID",
        ),
        sa.Column(
            "idempotency_key",
            sa.String(128),
            nullable=True,
            comment="调用方传入的事件幂等防重键",
        ),
        sa.Column("emitted_at_ms", sa.BigInteger(), nullable=False, comment="事件发射时间戳（ms）"),
        sa.Column(
            "receipt_hash",
            sa.String(64),
            nullable=False,
            comment="事件内容校验哈希（SHA-256），用于幂等重放与冲突检测",
        ),
        sa.Column("summary", sa.JSON(), nullable=False, comment="事件结果摘要对象（JSON）"),
        sa.Column(
            "artifacts",
            sa.JSON(),
            nullable=False,
            comment="版本化产物引用列表（JSON，含 storage/uri/meta）",
        ),
        sa.Column("extra", sa.JSON(), nullable=False, comment="事件扩展信息（JSON）"),
        sa.Column(
            "recipient_snapshot",
            sa.JSON(),
            nullable=False,
            comment="发射事务内固化的下游接收方快照列表（JSON）",
        ),
        sa.Column(
            "artifact_expires_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="产物可补跑保留截止时间戳（ms）",
        ),
        sa.Column(
            "artifact_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("0"),
            comment="产物是否已确认删除（true 已删除不可补跑 / false 未删除）",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="记录创建时间（UTC）",
        ),
        sa.UniqueConstraint("source_task_id", name="uk_event_source_task"),
        sa.UniqueConstraint(
            "business_id", "event_type", "idempotency_key", name="uk_event_idempotency"
        ),
        comment="不可变结果事件表，存储自驱上报与任务 ACK 发射的事件摘要、产物引用、血缘及接收方快照",
        **TASK_OPTIONS,
    )
    op.create_index("idx_event_business_time", "event_records", ["business_id", "emitted_at_ms"])
    op.create_index("idx_event_trace", "event_records", ["trace_id", "emitted_at_ms"])

    op.create_table(
        "delivery_dispatches",
        sa.Column("dispatch_id", sa.String(36), primary_key=True, comment="派发记录唯一 ID（UUIDv7）"),
        sa.Column("event_id", sa.String(36), nullable=False, comment="关联的事件唯一 ID"),
        sa.Column("trace_id", sa.String(36), nullable=False, comment="关联的全局链路追踪 ID"),
        sa.Column("business_id", SCOPE_TYPE, nullable=False, comment="所属业务标识"),
        sa.Column("recipient_service", SCOPE_TYPE, nullable=False, comment="目标接收服务身份"),
        sa.Column("step", SCOPE_TYPE, nullable=False, comment="目标接收服务的订阅步骤名"),
        sa.Column(
            "target_queue", SCOPE_TYPE, nullable=False, comment="下游任务投递的目标逻辑队列名"
        ),
        sa.Column(
            "delivery_mode",
            sa.String(16),
            nullable=False,
            comment="交付方式（http 下游拉取任务 / kafka 兼容发布）",
        ),
        sa.Column(
            "dispatch_kind",
            sa.String(16),
            nullable=False,
            server_default="normal",
            comment="派发类型（normal 正常派发 / rerun 定向补跑）",
        ),
        sa.Column(
            "normal_dedup_key",
            sa.String(160),
            nullable=True,
            comment="正常派发唯一去重键，基于 event_id/recipient_service/step",
        ),
        sa.Column(
            "rerun_idempotency_key",
            sa.String(128),
            nullable=True,
            comment="定向补跑请求的幂等防重键",
        ),
        sa.Column(
            "status",
            sa.String(24),
            nullable=False,
            server_default="PENDING",
            comment="派发状态（PENDING 待派发 / DISPATCHED 已创建下游任务 / KAFKA_PUBLISHED 已发布至 Kafka）",
        ),
        sa.Column("target_task_id", sa.String(36), nullable=True, comment="关联创建的下游任务 ID"),
        sa.Column(
            "parent_dispatch_id",
            sa.String(36),
            nullable=True,
            comment="补跑派发关联的原派发记录 ID",
        ),
        sa.Column(
            "kafka_delivery_id",
            sa.String(64),
            nullable=True,
            comment="Kafka 兼容发布的固定交付标识，用于重试幂等",
        ),
        sa.Column(
            "kafka_topic", sa.String(128), nullable=True, comment="Kafka 兼容发布的目标 Topic 名"
        ),
        sa.Column(
            "kafka_published_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="Kafka Broker 确认发布的时间戳（ms）",
        ),
        sa.Column(
            "last_error",
            sa.String(512),
            nullable=True,
            comment="最近一次派发或发布失败的错误信息",
        ),
        sa.Column(
            "emitted_at_ms",
            sa.BigInteger(),
            nullable=False,
            comment="关联事件的发射时间戳（ms），用于积压与超时统计",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="记录创建时间（UTC）",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="记录最后更新时间（UTC）",
        ),
        sa.UniqueConstraint("normal_dedup_key", name="uk_normal_dispatch"),
        sa.UniqueConstraint("rerun_idempotency_key", name="uk_rerun_idemp"),
        comment="结果派发记录表，记录每次事件发射后的下游 HTTP 任务或 Kafka 兼容发布投递状态",
        **TASK_OPTIONS,
    )
    op.create_index(
        "idx_dispatch_pending", "delivery_dispatches", ["status", "delivery_mode", "created_at"]
    )
    op.create_index("idx_dispatch_event", "delivery_dispatches", ["event_id", "created_at"])
    op.create_index("idx_dispatch_trace", "delivery_dispatches", ["trace_id", "created_at"])
    op.create_index(
        "idx_dispatch_business",
        "delivery_dispatches",
        ["business_id", "recipient_service", "status", "emitted_at_ms"],
    )

    op.create_table(
        "subscription_scopes",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True, comment="作用域所属业务标识"),
        sa.Column("event_type", SCOPE_TYPE, primary_key=True, comment="作用域对应的事件类型"),
        comment="事件订阅作用域锁表，按业务与事件类型维度串行化管理端订阅变更并发",
        **OPTIONS,
    )

    op.create_table(
        "event_subscriptions",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True, comment="订阅所属业务标识"),
        sa.Column("event_type", SCOPE_TYPE, primary_key=True, comment="订阅监听的事件类型"),
        sa.Column(
            "recipient_service",
            SCOPE_TYPE,
            sa.ForeignKey("service_identities.name"),
            primary_key=True,
            comment="接收事件的服务身份，关联 service_identities.name",
        ),
        sa.Column("step", SCOPE_TYPE, primary_key=True, comment="接收服务对应的处理步骤名"),
        sa.Column(
            "queue",
            SCOPE_TYPE,
            sa.ForeignKey("subscription_queues.queue"),
            nullable=False,
            comment="派发目标处理队列名，关联 subscription_queues.queue",
        ),
        sa.Column(
            "delivery_mode",
            sa.String(16),
            nullable=False,
            server_default="http",
            comment="订阅交付方式（http 下游拉取任务 / kafka 兼容发布）",
        ),
        sa.Column(
            "kafka_topic", sa.String(128), nullable=True, comment="Kafka 兼容发布的目标 Topic 名"
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("1"),
            comment="订阅是否启用（true 启用 / false 停用）",
        ),
        comment="持久事件订阅表，按业务、事件类型、接收服务与步骤定义启停状态及目标队列",
        **OPTIONS,
    )

    op.create_table(
        "event_type_configs",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True, comment="所属业务标识"),
        sa.Column("event_type", SCOPE_TYPE, primary_key=True, comment="使用者定义的事件类型"),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("1"),
            comment="该事件类型是否允许发射与派发",
        ),
        sa.Column(
            "default_services",
            sa.JSON(),
            nullable=False,
            comment="默认派发规则列表（仅允许 Kafka 模式规则）",
        ),
        sa.Column(
            "shared_grants",
            sa.JSON(),
            nullable=False,
            comment="允许发射方按需附加的共享接收方规则列表",
        ),
        sa.Column(
            "artifact_retention_seconds",
            sa.Integer(),
            nullable=True,
            comment="产物保留时长覆盖值（秒）",
        ),
        sa.Column(
            "e2e_timeout_seconds",
            sa.Integer(),
            nullable=True,
            comment="端到端超时阈值覆盖值（秒）",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="配置创建时间（UTC）",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="配置最后更新时间（UTC）",
        ),
        comment="动态事件类型与结果派发配置表（独立于执行队列）",
        **OPTIONS,
    )
    op.create_index("idx_event_type_configs_event_type", "event_type_configs", ["event_type"])

    # 2. Update task_records
    op.drop_index("idx_kind_status_created", table_name="task_records")
    op.drop_index("idx_completion", table_name="task_records")
    op.drop_index("idx_source_task", table_name="task_records")
    with op.batch_alter_table("task_records") as batch_op:
        batch_op.drop_column("requested_recipients")
        batch_op.drop_column("task_kind")
        batch_op.drop_column("business_request_id")
        batch_op.drop_column("task_type")
        batch_op.drop_column("source_task_id")
        batch_op.drop_column("completion_id")
        batch_op.drop_column("parent_task_id")
        batch_op.drop_column("processing_result")
        batch_op.add_column(
            sa.Column(
                "trace_id",
                sa.String(36),
                nullable=True,
                comment="全局链路追踪 ID（UUIDv7）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "trigger_event_id",
                sa.String(36),
                nullable=True,
                comment="触发该任务的上游事件 ID",
            )
        )
        batch_op.add_column(
            sa.Column(
                "depth",
                sa.SmallInteger(),
                nullable=False,
                server_default=sa.text("0"),
                comment="任务所处的事件链路深度（根任务为 0）",
            )
        )
        batch_op.alter_column(
            "recipient_service",
            existing_type=SCOPE_TYPE,
            nullable=True,
            comment="订阅派发任务的目标接收服务身份",
        )
        batch_op.alter_column(
            "step",
            existing_type=SCOPE_TYPE,
            nullable=True,
            comment="订阅派发任务对应的订阅步骤名",
        )
    op.create_index("idx_status_created", "task_records", ["status", "created_at"])
    op.create_index("idx_task_trace_created", "task_records", ["trace_id", "created_at"])
    op.create_index("idx_task_trigger_event", "task_records", ["trigger_event_id"])
    if op.get_context().dialect.name == "mysql":
        op.execute(
            "ALTER TABLE task_records COMMENT='任务执行流水表（MySQL 按天分区），记录统一队列任务的状态、载荷、回执、链路追踪与触发来源'"
        )
        op.execute(
            "ALTER TABLE service_grants COMMENT='服务操作授权表，按服务、操作类型及业务/队列/事件类型范围控制访问权限'"
        )

    # 3. Update service_grants
    with op.batch_alter_table("service_grants") as batch_op:
        batch_op.alter_column(
            "operation",
            existing_type=sa.String(24),
            nullable=False,
            comment="授权操作类型（submit/event_emit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）",
        )
        batch_op.alter_column(
            "task_type",
            new_column_name="event_type",
            existing_type=SCOPE_TYPE,
            nullable=False,
            comment="授权限定的事件类型（空字符串表示不限）",
        )


def downgrade() -> None:
    with op.batch_alter_table("service_grants") as batch_op:
        batch_op.alter_column(
            "event_type",
            new_column_name="task_type",
            existing_type=SCOPE_TYPE,
            nullable=False,
            comment="授权限定的任务类型（空字符串表示不限）",
        )
        batch_op.alter_column(
            "operation",
            existing_type=sa.String(24),
            nullable=False,
            comment="授权操作类型（submit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）",
        )

    if op.get_context().dialect.name == "mysql":
        op.execute(
            "ALTER TABLE task_records COMMENT='任务执行流水表（MySQL 按天分区），记录普通任务、源任务与下游处理任务的状态、载荷、回执及关联关系'"
        )
        op.execute(
            "ALTER TABLE service_grants COMMENT='服务操作授权表，按服务、操作类型及业务/队列/任务类型范围控制访问权限'"
        )
    op.drop_index("idx_task_trigger_event", table_name="task_records")
    op.drop_index("idx_task_trace_created", table_name="task_records")
    op.drop_index("idx_status_created", table_name="task_records")
    with op.batch_alter_table("task_records") as batch_op:
        batch_op.drop_column("depth")
        batch_op.drop_column("trigger_event_id")
        batch_op.drop_column("trace_id")
        batch_op.add_column(sa.Column("requested_recipients", sa.JSON(), nullable=True))
        batch_op.add_column(
            sa.Column("task_kind", sa.String(24), nullable=False, server_default="normal")
        )
        batch_op.add_column(sa.Column("business_request_id", sa.String(128), nullable=True))
        batch_op.add_column(sa.Column("task_type", SCOPE_TYPE, nullable=True))
        batch_op.add_column(sa.Column("source_task_id", sa.String(36), nullable=True))
        batch_op.add_column(sa.Column("completion_id", sa.String(36), nullable=True))
        batch_op.add_column(sa.Column("parent_task_id", sa.String(36), nullable=True))
        batch_op.add_column(sa.Column("processing_result", sa.JSON(), nullable=True))
    op.create_index("idx_source_task", "task_records", ["source_task_id"])
    op.create_index("idx_completion", "task_records", ["completion_id"])
    op.create_index("idx_kind_status_created", "task_records", ["task_kind", "status", "created_at"])

    op.drop_index("idx_event_type_configs_event_type", table_name="event_type_configs")
    op.drop_table("event_type_configs")
    op.drop_table("event_subscriptions")
    op.drop_table("subscription_scopes")
    op.drop_index("idx_dispatch_business", table_name="delivery_dispatches")
    op.drop_index("idx_dispatch_trace", table_name="delivery_dispatches")
    op.drop_index("idx_dispatch_event", table_name="delivery_dispatches")
    op.drop_index("idx_dispatch_pending", table_name="delivery_dispatches")
    op.drop_table("delivery_dispatches")
    op.drop_index("idx_event_trace", table_name="event_records")
    op.drop_index("idx_event_business_time", table_name="event_records")
    op.drop_table("event_records")

    op.create_table(
        "task_completions",
        sa.Column("completion_id", sa.String(36), primary_key=True),
        sa.Column("source_task_id", sa.String(36), nullable=False),
        sa.Column("lease_generation", sa.Integer(), nullable=False),
        sa.Column("business_id", SCOPE_TYPE, nullable=False),
        sa.Column("task_type", SCOPE_TYPE, nullable=False),
        sa.Column("business_request_id", sa.String(128), nullable=True),
        sa.Column("worker_id", sa.String(128), nullable=False),
        sa.Column("worker_service", sa.String(64), nullable=True),
        sa.Column("completed_at_ms", sa.BigInteger(), nullable=False),
        sa.Column("receipt_hash", sa.String(64), nullable=False),
        sa.Column("summary", sa.JSON(), nullable=False),
        sa.Column("artifacts", sa.JSON(), nullable=False),
        sa.Column("extra", sa.JSON(), nullable=False),
        sa.Column("recipient_snapshot", sa.JSON(), nullable=False),
        sa.Column("artifact_expires_at_ms", sa.BigInteger(), nullable=True),
        sa.Column("artifact_deleted", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column(
            "created_at", sa.DateTime(timezone=False), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("source_task_id", name="uk_completion_collection_task"),
    )
    op.create_index("idx_comp_business_time", "task_completions", ["business_id", "completed_at_ms"])

    op.create_table(
        "delivery_dispatches",
        sa.Column("dispatch_id", sa.String(36), primary_key=True),
        sa.Column("completion_id", sa.String(36), nullable=False),
        sa.Column("source_task_id", sa.String(36), nullable=False),
        sa.Column("business_id", SCOPE_TYPE, nullable=False),
        sa.Column("recipient_service", SCOPE_TYPE, nullable=False),
        sa.Column("step", SCOPE_TYPE, nullable=False),
        sa.Column("target_queue", SCOPE_TYPE, nullable=False),
        sa.Column("delivery_mode", sa.String(16), nullable=False),
        sa.Column("dispatch_kind", sa.String(16), nullable=False, server_default="normal"),
        sa.Column("normal_dedup_key", sa.String(160), nullable=True),
        sa.Column("rerun_idempotency_key", sa.String(128), nullable=True),
        sa.Column("status", sa.String(24), nullable=False, server_default="PENDING"),
        sa.Column("processing_task_id", sa.String(36), nullable=True),
        sa.Column("parent_dispatch_id", sa.String(36), nullable=True),
        sa.Column("kafka_delivery_id", sa.String(64), nullable=True),
        sa.Column("kafka_topic", sa.String(128), nullable=True),
        sa.Column("kafka_published_at_ms", sa.BigInteger(), nullable=True),
        sa.Column("last_error", sa.String(512), nullable=True),
        sa.Column("completed_at_ms", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=False), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=False), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("normal_dedup_key", name="uk_normal_dispatch"),
        sa.UniqueConstraint("rerun_idempotency_key", name="uk_rerun_idemp"),
    )
    op.create_index(
        "idx_dispatch_pending", "delivery_dispatches", ["status", "delivery_mode", "created_at"]
    )
    op.create_index("idx_dispatch_collection", "delivery_dispatches", ["source_task_id", "created_at"])
    op.create_index(
        "idx_dispatch_business",
        "delivery_dispatches",
        ["business_id", "recipient_service", "status", "completed_at_ms"],
    )

    op.create_table(
        "task_type_configs",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True),
        sa.Column("task_type", SCOPE_TYPE, primary_key=True),
        sa.Column("queue", SCOPE_TYPE, nullable=False),
        sa.Column("delivery_enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("default_services", sa.JSON(), nullable=False),
        sa.Column("shared_grants", sa.JSON(), nullable=False),
        sa.Column("artifact_retention_seconds", sa.Integer(), nullable=True),
        sa.Column("e2e_timeout_seconds", sa.Integer(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=False), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=False), nullable=False, server_default=sa.func.now()
        ),
    )
    op.create_index("idx_task_type_configs_task_type", "task_type_configs", ["task_type"])
    op.create_index("idx_task_type_configs_queue", "task_type_configs", ["queue"])

    op.create_table(
        "source_submissions",
        sa.Column("scope_key", sa.String(64), primary_key=True),
        sa.Column("task_id", sa.String(36), nullable=False),
    )
    op.create_table(
        "subscription_scopes",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True),
        sa.Column("task_type", SCOPE_TYPE, primary_key=True),
    )
    op.create_table(
        "result_subscriptions",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True),
        sa.Column("task_type", SCOPE_TYPE, primary_key=True),
        sa.Column(
            "recipient_service",
            SCOPE_TYPE,
            sa.ForeignKey("service_identities.name"),
            primary_key=True,
        ),
        sa.Column("step", SCOPE_TYPE, primary_key=True),
        sa.Column("queue", SCOPE_TYPE, sa.ForeignKey("subscription_queues.queue"), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
    )
