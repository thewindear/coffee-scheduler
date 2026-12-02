"""Add composite index on task_records(task_kind, status, created_at) for bounded reconciliation."""

from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index(
        "idx_kind_status_created",
        "task_records",
        ["task_kind", "status", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("idx_kind_status_created", table_name="task_records")
