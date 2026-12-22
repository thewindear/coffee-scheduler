"""Add task retention columns to queues and update task_records.status comment."""

import sqlalchemy as sa

from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "queues",
        sa.Column(
            "task_retention_seconds",
            sa.Integer(),
            nullable=True,
            comment="队列级任务保留时长（秒，为空回退全局默认，0 表示永不过期）",
        ),
    )
    op.add_column(
        "queues",
        sa.Column(
            "task_retention_action",
            sa.String(16),
            nullable=True,
            comment="队列级任务超期清理策略（expire 标记过期 / delete 物理删除，为空回退全局默认）",
        ),
    )
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "task_records",
            "status",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="任务状态（DELAYED 延迟 / READY 就绪 / RUNNING 执行中 / SUCCEEDED 成功 / DEAD 死信 / EXPIRED 已过期）",
        )


def downgrade() -> None:
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "task_records",
            "status",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="任务状态（DELAYED 延迟 / READY 就绪 / RUNNING 执行中 / SUCCEEDED 成功 / DEAD 死信）",
        )
    op.drop_column("queues", "task_retention_action")
    op.drop_column("queues", "task_retention_seconds")
