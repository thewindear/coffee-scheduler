"""Add Kafka event delivery, service Kafka configs, and event Kafka outbox."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None

OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_bin"}
OUTBOX_OPTIONS = {"mysql_engine": "InnoDB", "mysql_charset": "utf8mb4"}
SCOPE_TYPE = sa.String(64).with_variant(
    mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"), "mysql"
)


def _is_sqlite() -> bool:
    return op.get_bind().dialect.name == "sqlite"


def upgrade() -> None:
    op.add_column(
        "event_type_configs",
        sa.Column(
            "kafka_topic",
            sa.String(128),
            nullable=True,
            comment="Kafka 共享 Topic 名称（未配置时默认 cs.events.{business_id}.{event_type}）",
        ),
    )

    if _is_sqlite():
        with op.batch_alter_table("event_subscriptions") as batch_op:
            batch_op.alter_column(
                "queue",
                existing_type=SCOPE_TYPE,
                nullable=True,
                existing_comment="派发目标处理队列名，关联 subscription_queues.queue",
                comment="派发目标处理队列名，关联 subscription_queues.queue（queue 模式必填）",
            )
    else:
        op.alter_column(
            "event_subscriptions",
            "queue",
            existing_type=SCOPE_TYPE,
            nullable=True,
            existing_comment="派发目标处理队列名，关联 subscription_queues.queue",
            comment="派发目标处理队列名，关联 subscription_queues.queue（queue 模式必填）",
        )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "delivery_mode",
            sa.String(16),
            nullable=False,
            server_default="queue",
            comment="交付模式（queue 队列拉取 / kafka 共享 Topic）",
        ),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "kafka_group_id",
            sa.String(128),
            nullable=True,
            comment="Kafka 模式下该订阅方的独立消费组 ID",
        ),
    )

    if _is_sqlite():
        with op.batch_alter_table("delivery_dispatches") as batch_op:
            batch_op.alter_column(
                "target_queue",
                existing_type=SCOPE_TYPE,
                nullable=True,
                existing_comment="下游任务投递的目标逻辑队列名",
                comment="下游任务投递的目标逻辑队列名（queue 模式必填）",
            )
    else:
        op.alter_column(
            "delivery_dispatches",
            "target_queue",
            existing_type=SCOPE_TYPE,
            nullable=True,
            existing_comment="下游任务投递的目标逻辑队列名",
            comment="下游任务投递的目标逻辑队列名（queue 模式必填）",
        )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "delivery_mode",
            sa.String(16),
            nullable=False,
            server_default="queue",
            comment="交付模式（queue 队列拉取 / kafka 共享 Topic）",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "kafka_topic",
            sa.String(128),
            nullable=True,
            comment="Kafka 交付目标共享 Topic 名称",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "kafka_group_id",
            sa.String(128),
            nullable=True,
            comment="Kafka 订阅方独立消费组 ID",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "kafka_published_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="事件成功写入 Kafka 的时间戳（ms）",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "consumed_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="SDK 上报消费完成或失败的时间戳（ms）",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "duration_ms",
            sa.Integer(),
            nullable=True,
            comment="SDK 业务回调执行耗时（ms）",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "receipt",
            sa.JSON(),
            nullable=True,
            comment="SDK 上报的消费回执摘要（JSON）",
        ),
    )

    op.create_table(
        "service_kafka_configs",
        sa.Column(
            "service_name",
            sa.String(64),
            sa.ForeignKey("service_identities.name"),
            primary_key=True,
            comment="关联的服务身份名称，关联 service_identities.name",
        ),
        sa.Column(
            "bootstrap_servers",
            sa.String(512),
            nullable=False,
            comment="下发给该服务 SDK 的 Kafka Broker 地址列表",
        ),
        sa.Column(
            "security_protocol",
            sa.String(32),
            nullable=False,
            server_default="PLAINTEXT",
            comment="Kafka 安全协议（PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL）",
        ),
        sa.Column(
            "sasl_mechanism",
            sa.String(32),
            nullable=True,
            comment="SASL 认证机制（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）",
        ),
        sa.Column(
            "sasl_username",
            sa.String(128),
            nullable=True,
            comment="SASL 认证用户名",
        ),
        sa.Column(
            "sasl_password_encrypted",
            sa.Text(),
            nullable=True,
            comment="对称加密存储的 SASL 认证密码",
        ),
        sa.Column(
            "ssl_ca_pem",
            sa.Text(),
            nullable=True,
            comment="可选 TLS CA 证书内容（PEM 格式）",
        ),
        sa.Column(
            "config_version",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
            comment="配置递增版本号，变更时递增触发 SDK 热更新",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="配置最后更新时间（UTC）",
        ),
        comment="服务级 Kafka 消费端接入配置表，支持按服务绑定跨局域网接入地址与加密凭证",
        **OPTIONS,
    )

    op.create_table(
        "event_kafka_outbox",
        sa.Column(
            "outbox_id",
            sa.String(36),
            primary_key=True,
            comment="Outbox 记录唯一 ID（UUIDv7）",
        ),
        sa.Column(
            "event_id",
            sa.String(36),
            nullable=False,
            comment="关联的事件唯一 ID",
        ),
        sa.Column(
            "trace_id",
            sa.String(36),
            nullable=False,
            comment="全局链路追踪 ID（兼作 Kafka Partition Key）",
        ),
        sa.Column(
            "business_id",
            SCOPE_TYPE,
            nullable=False,
            comment="所属业务标识",
        ),
        sa.Column(
            "event_type",
            SCOPE_TYPE,
            nullable=False,
            comment="事件类型",
        ),
        sa.Column(
            "topic",
            sa.String(128),
            nullable=False,
            comment="目标 Kafka Topic 名称",
        ),
        sa.Column(
            "dispatch_kind",
            sa.String(16),
            nullable=False,
            server_default="normal",
            comment="投递类型（normal 共享广播 / rerun 单步定向补跑 / shared 按需共享）",
        ),
        sa.Column(
            "target_service",
            SCOPE_TYPE,
            nullable=True,
            comment="定向投递的目标接收服务身份",
        ),
        sa.Column(
            "target_step",
            SCOPE_TYPE,
            nullable=True,
            comment="定向投递的目标处理步骤名",
        ),
        sa.Column(
            "target_dispatch_id",
            sa.String(36),
            nullable=True,
            comment="定向投递关联的 DeliveryDispatch ID",
        ),
        sa.Column(
            "status",
            sa.String(24),
            nullable=False,
            server_default="PENDING",
            comment="Outbox 发布状态（PENDING 待发布 / PUBLISHED 已发布）",
        ),
        sa.Column(
            "partition",
            sa.Integer(),
            nullable=True,
            comment="写入成功的 Kafka 分区号",
        ),
        sa.Column(
            "offset",
            sa.BigInteger(),
            nullable=True,
            comment="写入成功的 Kafka Offset",
        ),
        sa.Column(
            "last_error",
            sa.String(512),
            nullable=True,
            comment="最近一次发布失败的错误信息",
        ),
        sa.Column(
            "published_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="成功发布到 Kafka 的时间戳（ms）",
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
        comment="事件级 Kafka 可靠发布 Outbox 表，保证同一事件向共享 Topic 仅发布一次及定向补跑投递",
        **OUTBOX_OPTIONS,
    )
    op.create_index("idx_kafka_outbox_pending", "event_kafka_outbox", ["status", "created_at"])
    op.create_index("idx_kafka_outbox_event", "event_kafka_outbox", ["event_id"])


def downgrade() -> None:
    op.drop_index("idx_kafka_outbox_event", table_name="event_kafka_outbox")
    op.drop_index("idx_kafka_outbox_pending", table_name="event_kafka_outbox")
    op.drop_table("event_kafka_outbox")
    op.drop_table("service_kafka_configs")

    op.drop_column("delivery_dispatches", "receipt")
    op.drop_column("delivery_dispatches", "duration_ms")
    op.drop_column("delivery_dispatches", "consumed_at_ms")
    op.drop_column("delivery_dispatches", "kafka_published_at_ms")
    op.drop_column("delivery_dispatches", "kafka_group_id")
    op.drop_column("delivery_dispatches", "kafka_topic")
    op.drop_column("delivery_dispatches", "delivery_mode")
    if _is_sqlite():
        with op.batch_alter_table("delivery_dispatches") as batch_op:
            batch_op.alter_column(
                "target_queue",
                existing_type=SCOPE_TYPE,
                nullable=False,
                comment="下游任务投递的目标逻辑队列名",
            )
    else:
        op.alter_column(
            "delivery_dispatches",
            "target_queue",
            existing_type=SCOPE_TYPE,
            nullable=False,
            comment="下游任务投递的目标逻辑队列名",
        )

    op.drop_column("event_subscriptions", "kafka_group_id")
    op.drop_column("event_subscriptions", "delivery_mode")
    if _is_sqlite():
        with op.batch_alter_table("event_subscriptions") as batch_op:
            batch_op.alter_column(
                "queue",
                existing_type=SCOPE_TYPE,
                nullable=False,
                comment="派发目标处理队列名，关联 subscription_queues.queue",
            )
    else:
        op.alter_column(
            "event_subscriptions",
            "queue",
            existing_type=SCOPE_TYPE,
            nullable=False,
            comment="派发目标处理队列名，关联 subscription_queues.queue",
        )

    op.drop_column("event_type_configs", "kafka_topic")
