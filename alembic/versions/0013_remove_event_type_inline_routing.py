"""Remove default_services and shared_grants from event_type_configs."""

import sqlalchemy as sa

from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_column("event_type_configs", "shared_grants")
    op.drop_column("event_type_configs", "default_services")
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "event_kafka_outbox",
            "dispatch_kind",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="投递类型（normal 共享广播 / rerun 单步定向补跑）",
        )


def downgrade() -> None:
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "event_kafka_outbox",
            "dispatch_kind",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="投递类型（normal 共享广播 / rerun 单步定向补跑 / shared 按需共享）",
        )
    op.add_column(
        "event_type_configs",
        sa.Column(
            "default_services",
            sa.JSON(),
            nullable=False,
            comment="默认派发规则列表（仅允许 Kafka 模式规则）",
        ),
    )
    op.add_column(
        "event_type_configs",
        sa.Column(
            "shared_grants",
            sa.JSON(),
            nullable=False,
            comment="允许发射方按需附加的共享接收方规则列表",
        ),
    )
