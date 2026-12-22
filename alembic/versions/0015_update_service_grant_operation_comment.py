"""Update service_grants.operation comment with task_delete and dlq_delete."""

import sqlalchemy as sa

from alembic import op

revision = "0015"
down_revision = "0014"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "service_grants",
            "operation",
            existing_type=sa.String(24),
            existing_nullable=False,
            comment="授权操作类型（submit/event_emit/pull/task_read/task_retry/task_rerun/task_delete/dlq_read/dlq_retry/dlq_delete/monitor/metrics/cron_read/cron_manage）",
        )


def downgrade() -> None:
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "service_grants",
            "operation",
            existing_type=sa.String(24),
            existing_nullable=False,
            comment="授权操作类型（submit/event_emit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）",
        )
