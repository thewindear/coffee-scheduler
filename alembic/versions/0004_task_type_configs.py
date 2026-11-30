"""Persist dynamic task_type routing and result delivery configurations."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_bin"}
SCOPE_TYPE = sa.String(64).with_variant(
    mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"), "mysql"
)


def upgrade() -> None:
    op.create_table(
        "task_type_configs",
        sa.Column("business_id", SCOPE_TYPE, primary_key=True, comment="所属业务标识"),
        sa.Column("task_type", SCOPE_TYPE, primary_key=True, comment="使用者定义的源任务类型"),
        sa.Column("queue", SCOPE_TYPE, nullable=False, comment="源任务投递的目标逻辑队列名"),
        sa.Column(
            "delivery_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("1"),
            comment="源任务完成后是否启用下游结果派发",
        ),
        sa.Column(
            "default_services",
            sa.JSON(),
            nullable=False,
            comment="默认派发规则列表（仅允许 Kafka 模式规则）",
        ),
        sa.Column(
            "shared_grants",
            sa.JSON(),
            nullable=False,
            comment="允许提交方按需附加的共享接收方规则列表",
        ),
        sa.Column(
            "artifact_retention_seconds",
            sa.Integer(),
            nullable=True,
            comment="产物保留时长覆盖值（秒）",
        ),
        sa.Column(
            "e2e_timeout_seconds",
            sa.Integer(),
            nullable=True,
            comment="端到端超时阈值覆盖值（秒）",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="配置创建时间（UTC）",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="配置最后更新时间（UTC）",
        ),
        comment="动态源任务类型路由与结果派发配置表",
        **OPTIONS,
    )
    op.create_index("idx_task_type_configs_task_type", "task_type_configs", ["task_type"])
    op.create_index("idx_task_type_configs_queue", "task_type_configs", ["queue"])


def downgrade() -> None:
    op.drop_index("idx_task_type_configs_queue", table_name="task_type_configs")
    op.drop_index("idx_task_type_configs_task_type", table_name="task_type_configs")
    op.drop_table("task_type_configs")
