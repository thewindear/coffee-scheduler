"""Add default_event_type to queues."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "queues",
        sa.Column(
            "default_event_type",
            sa.String(64).with_variant(
                mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"),
                "mysql",
            ),
            nullable=True,
            comment="队列任务 ACK 时默认自动触发的事件类型（需同业务下存在对应 EventTypeConfig）",
        ),
    )


def downgrade() -> None:
    op.drop_column("queues", "default_event_type")
