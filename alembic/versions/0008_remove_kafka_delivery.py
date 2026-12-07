"""Remove legacy Kafka delivery mode and columns."""

import sqlalchemy as sa

from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_index("idx_dispatch_pending", table_name="delivery_dispatches")
    op.drop_column("delivery_dispatches", "kafka_published_at_ms")
    op.drop_column("delivery_dispatches", "kafka_topic")
    op.drop_column("delivery_dispatches", "kafka_delivery_id")
    op.drop_column("delivery_dispatches", "delivery_mode")
    op.create_index("idx_dispatch_pending", "delivery_dispatches", ["status", "created_at"])

    op.drop_column("event_subscriptions", "kafka_topic")
    op.drop_column("event_subscriptions", "delivery_mode")


def downgrade() -> None:
    op.add_column(
        "event_subscriptions",
        sa.Column("delivery_mode", sa.String(16), nullable=False, server_default="http"),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column("kafka_topic", sa.String(128), nullable=True),
    )

    op.drop_index("idx_dispatch_pending", table_name="delivery_dispatches")
    op.add_column(
        "delivery_dispatches",
        sa.Column("delivery_mode", sa.String(16), nullable=False, server_default="http"),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column("kafka_delivery_id", sa.String(64), nullable=True),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column("kafka_topic", sa.String(128), nullable=True),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column("kafka_published_at_ms", sa.BigInteger(), nullable=True),
    )
    op.create_index(
        "idx_dispatch_pending",
        "delivery_dispatches",
        ["status", "delivery_mode", "created_at"],
    )
