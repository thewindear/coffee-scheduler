"""Add system_settings table for global runtime configuration."""

import sqlalchemy as sa

from alembic import op

revision = "0016"
down_revision = "0015"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "system_settings",
        sa.Column("key", sa.String(64), primary_key=True, comment="配置项唯一键名"),
        sa.Column("value", sa.JSON(), nullable=False, comment="配置项 JSON 值"),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            onupdate=sa.func.now(),
            comment="配置最后更新时间（UTC）",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        comment="通用系统配置表，持久化全局运维策略与后台任务最近执行快照",
    )


def downgrade() -> None:
    op.drop_table("system_settings")
