"""Add kafka_partitions to event_type_configs."""

import sqlalchemy as sa

from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "event_type_configs",
        sa.Column(
            "kafka_partitions",
            sa.Integer(),
            nullable=True,
            comment="Kafka 共享 Topic 分区数覆盖值（1..128，未配置时回退全局 KAFKA_DEFAULT_PARTITIONS）",
        ),
    )


def downgrade() -> None:
    op.drop_column("event_type_configs", "kafka_partitions")
