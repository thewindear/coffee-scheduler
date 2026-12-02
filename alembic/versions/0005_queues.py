"""Persist queue metadata, default overrides, and pause state."""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_bin"}
SCOPE_TYPE = sa.String(64).with_variant(
    mysql.VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"), "mysql"
)


def upgrade() -> None:
    op.create_table(
        "queues",
        sa.Column("queue", SCOPE_TYPE, primary_key=True, comment="逻辑队列唯一名称"),
        sa.Column(
            "business_id",
            SCOPE_TYPE,
            nullable=True,
            comment="队列归属的业务标识（为空表示全局/未限定）",
        ),
        sa.Column("description", sa.String(256), nullable=True, comment="队列用途与说明描述"),
        sa.Column(
            "default_max_retries",
            sa.SmallInteger(),
            nullable=True,
            comment="队列级默认最大重试次数（为空则回退全局配置）",
        ),
        sa.Column(
            "default_lease_seconds",
            sa.Integer(),
            nullable=True,
            comment="队列级默认租约时长（秒，为空则回退全局配置）",
        ),
        sa.Column(
            "paused",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("0"),
            comment="是否暂停消费（true 暂停拉取但允许入队 / false 正常消费）",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="记录创建时间（UTC）",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=False),
            nullable=False,
            server_default=sa.func.now(),
            comment="记录最后更新时间（UTC）",
        ),
        comment="队列元数据与运行控制表，存储显式注册队列的归属业务、描述、默认参数覆盖及暂停消费状态",
        **OPTIONS,
    )
    op.create_index("idx_queues_business", "queues", ["business_id"])


def downgrade() -> None:
    op.drop_index("idx_queues_business", table_name="queues")
    op.drop_table("queues")
