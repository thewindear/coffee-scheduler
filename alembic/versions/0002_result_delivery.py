"""Add result delivery columns, task_completions, and delivery_dispatches tables."""

import sqlalchemy as sa

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "task_records",
        sa.Column(
            "task_kind",
            sa.String(24),
            nullable=False,
            server_default="normal",
            comment="任务种类（normal 普通任务 / source 源任务 / processing 下游处理任务）",
        ),
    )
    op.add_column(
        "task_records",
        sa.Column("business_id", sa.String(64), nullable=True, comment="所属业务标识"),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "business_request_id", sa.String(128), nullable=True, comment="上游业务侧请求追踪 ID"
        ),
    )
    op.add_column(
        "task_records",
        sa.Column("collection_type", sa.String(64), nullable=True, comment="采集任务类型"),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "lease_generation",
            sa.Integer(),
            nullable=False,
            server_default="0",
            comment="租约代次，每次成功领取递增，用于防止过期持有者提交回执",
        ),
    )
    op.add_column(
        "task_records",
        sa.Column("source_task_id", sa.String(36), nullable=True, comment="关联的来源源任务 ID"),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "completion_id", sa.String(36), nullable=True, comment="关联的源任务完成记录 ID"
        ),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "recipient_service", sa.String(64), nullable=True, comment="下游处理任务的接收服务身份"
        ),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "step", sa.String(64), nullable=True, comment="下游处理任务对应的订阅步骤名"
        ),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "parent_task_id",
            sa.String(36),
            nullable=True,
            comment="父任务 ID，用于追踪衍生或补跑链路",
        ),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "rerun_of_task_id", sa.String(36), nullable=True, comment="显式补跑时的原任务 ID"
        ),
    )
    op.add_column(
        "task_records",
        sa.Column(
            "processing_result",
            sa.JSON(),
            nullable=True,
            comment="下游处理任务回报的业务处理结果（JSON）",
        ),
    )

    op.create_index("idx_business_created", "task_records", ["business_id", "created_at"])
    op.create_index("idx_source_task", "task_records", ["source_task_id"])
    op.create_index("idx_completion", "task_records", ["completion_id"])

    op.create_table(
        "task_completions",
        sa.Column(
            "completion_id", sa.String(36), primary_key=True, comment="完成记录唯一 ID（UUIDv7）"
        ),
        sa.Column(
            "collection_task_id",
            sa.String(36),
            nullable=False,
            comment="来源采集任务 ID（全局唯一）",
        ),
        sa.Column(
            "lease_generation",
            sa.Integer(),
            nullable=False,
            comment="确认完成时的有效租约代次",
        ),
        sa.Column("business_id", sa.String(64), nullable=False, comment="所属业务标识"),
        sa.Column("collection_type", sa.String(64), nullable=False, comment="采集任务类型"),
        sa.Column(
            "business_request_id", sa.String(128), nullable=True, comment="上游业务侧请求追踪 ID"
        ),
        sa.Column(
            "worker_id",
            sa.String(128),
            nullable=False,
            comment="提交完成回执的 Worker 实例 ID",
        ),
        sa.Column(
            "completed_at_ms",
            sa.BigInteger(),
            nullable=False,
            comment="源任务完成确认时间戳（ms）",
        ),
        sa.Column(
            "receipt_hash",
            sa.String(64),
            nullable=False,
            comment="回执内容校验哈希（SHA-256），用于幂等重放与冲突检测",
        ),
        sa.Column(
            "summary", sa.JSON(), nullable=False, comment="源任务回报的结果摘要对象（JSON）"
        ),
        sa.Column(
            "artifacts",
            sa.JSON(),
            nullable=False,
            comment="版本化产物引用列表（JSON，含 storage/uri/meta）",
        ),
        sa.Column("extra", sa.JSON(), nullable=False, comment="回执扩展信息（JSON）"),
        sa.Column(
            "recipient_snapshot",
            sa.JSON(),
            nullable=False,
            comment="完成事务内固化的下游接收方快照列表（JSON）",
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
            server_default=sa.false(),
            comment="产物是否已确认删除（true 已删除不可补跑 / false 未删除）",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(),
            server_default=sa.func.now(),
            nullable=False,
            comment="记录创建时间（UTC）",
        ),
        sa.UniqueConstraint("collection_task_id", name="uk_completion_collection_task"),
        mysql_charset="utf8mb4",
        mysql_engine="InnoDB",
        comment="源任务完成回执表，持久化保存稳定的 completion_id、结果摘要、产物引用及接收方快照",
    )
    op.create_index("idx_comp_business_time", "task_completions", ["business_id", "completed_at_ms"])

    op.create_table(
        "delivery_dispatches",
        sa.Column(
            "dispatch_id", sa.String(36), primary_key=True, comment="派发记录唯一 ID（UUIDv7）"
        ),
        sa.Column(
            "completion_id", sa.String(36), nullable=False, comment="关联的源任务完成记录 ID"
        ),
        sa.Column(
            "collection_task_id", sa.String(36), nullable=False, comment="关联的来源采集任务 ID"
        ),
        sa.Column("business_id", sa.String(64), nullable=False, comment="所属业务标识"),
        sa.Column(
            "recipient_service", sa.String(64), nullable=False, comment="目标接收服务身份"
        ),
        sa.Column(
            "step", sa.String(64), nullable=False, comment="目标接收服务的订阅步骤名"
        ),
        sa.Column(
            "target_queue",
            sa.String(64),
            nullable=False,
            comment="下游处理任务投递的目标逻辑队列名",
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
            comment="正常派发唯一去重键，基于 completion_id/recipient_service/step",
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
            comment="派发状态（PENDING 待派发 / DISPATCHED 已创建处理任务 / KAFKA_PUBLISHED 已发布至 Kafka）",
        ),
        sa.Column(
            "processing_task_id",
            sa.String(36),
            nullable=True,
            comment="关联创建的下游处理任务 ID",
        ),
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
            "kafka_topic",
            sa.String(128),
            nullable=True,
            comment="Kafka 兼容发布的目标 Topic 名",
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
            "completed_at_ms",
            sa.BigInteger(),
            nullable=False,
            comment="关联源任务的完成时间戳（ms），用于积压与超时统计",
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
        sa.UniqueConstraint("normal_dedup_key", name="uk_normal_dispatch"),
        sa.UniqueConstraint("rerun_idempotency_key", name="uk_rerun_idemp"),
        mysql_charset="utf8mb4",
        mysql_engine="InnoDB",
        comment="结果派发记录表，记录每次源任务完成后的下游 HTTP 处理任务或 Kafka 兼容发布投递状态",
    )
    op.create_index("idx_dispatch_pending", "delivery_dispatches", ["status", "delivery_mode", "created_at"])
    op.create_index("idx_dispatch_collection", "delivery_dispatches", ["collection_task_id", "created_at"])
    op.create_index(
        "idx_dispatch_business",
        "delivery_dispatches",
        ["business_id", "recipient_service", "status", "completed_at_ms"],
    )


def downgrade() -> None:
    op.drop_table("delivery_dispatches")
    op.drop_table("task_completions")
    op.drop_index("idx_completion", table_name="task_records")
    op.drop_index("idx_source_task", table_name="task_records")
    op.drop_index("idx_business_created", table_name="task_records")
    for col in (
        "processing_result",
        "rerun_of_task_id",
        "parent_task_id",
        "step",
        "recipient_service",
        "completion_id",
        "source_task_id",
        "lease_generation",
        "collection_type",
        "business_request_id",
        "business_id",
        "task_kind",
    ):
        op.drop_column("task_records", col)
