"""Add dlq_retry_count column to task_records."""

import sqlalchemy as sa

from alembic import op

revision = "0017"
down_revision = "0016"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "task_records",
        sa.Column(
            "dlq_retry_count",
            sa.SmallInteger(),
            nullable=False,
            server_default="0",
            comment="从死信队列累计重跑次数（默认 0）",
        ),
    )


def downgrade() -> None:
    op.drop_column("task_records", "dlq_retry_count")
