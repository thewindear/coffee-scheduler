"""Add webhook event delivery columns and index."""

import sqlalchemy as sa

from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "webhook_url",
            sa.String(1024),
            nullable=True,
            comment="Webhook 模式下事件推送的目标 HTTP/HTTPS URL",
        ),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "webhook_secret_encrypted",
            sa.Text(),
            nullable=True,
            comment="Webhook 模式下对称加密存储的 HMAC-SHA256 签名密钥",
        ),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "webhook_headers",
            sa.JSON(),
            nullable=True,
            comment="Webhook 模式下附加的自定义 HTTP 请求头（JSON）",
        ),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "webhook_timeout_seconds",
            sa.Integer(),
            nullable=True,
            comment="Webhook 单次 HTTP 请求超时时长（秒，为空则回退全局配置）",
        ),
    )
    op.add_column(
        "event_subscriptions",
        sa.Column(
            "webhook_max_retries",
            sa.SmallInteger(),
            nullable=True,
            comment="Webhook 推送失败最大重试次数（为空则回退全局配置）",
        ),
    )

    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "webhook_url",
            sa.String(1024),
            nullable=True,
            comment="Webhook 推送目标 URL",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "webhook_attempts",
            sa.SmallInteger(),
            nullable=False,
            server_default="0",
            comment="Webhook 已尝试推送次数",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "webhook_next_retry_at_ms",
            sa.BigInteger(),
            nullable=True,
            comment="Webhook 下次重试时间戳（ms）",
        ),
    )
    op.add_column(
        "delivery_dispatches",
        sa.Column(
            "webhook_http_status",
            sa.SmallInteger(),
            nullable=True,
            comment="最近一次 Webhook 推送返回的 HTTP 状态码",
        ),
    )
    op.create_index(
        "idx_dispatch_webhook_retry",
        "delivery_dispatches",
        ["delivery_mode", "status", "webhook_next_retry_at_ms"],
    )
    if op.get_bind().dialect.name != "sqlite":
        op.alter_column(
            "event_subscriptions",
            "delivery_mode",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="交付模式（queue 队列拉取 / kafka 共享 Topic / webhook HTTP 推送）",
        )
        op.alter_column(
            "delivery_dispatches",
            "delivery_mode",
            existing_type=sa.String(16),
            existing_nullable=False,
            comment="交付模式（queue 队列拉取 / kafka 共享 Topic / webhook HTTP 推送）",
        )
        op.alter_column(
            "delivery_dispatches",
            "status",
            existing_type=sa.String(24),
            existing_nullable=False,
            comment="派发状态（PENDING 待派发 / DISPATCHED 已创建下游任务 / KAFKA_PUBLISHED 已发布至 Kafka / WEBHOOK_SUCCEEDED Webhook 推送成功 / WEBHOOK_FAILED Webhook 推送失败）",
        )


def downgrade() -> None:
    op.drop_index("idx_dispatch_webhook_retry", table_name="delivery_dispatches")
    op.drop_column("delivery_dispatches", "webhook_http_status")
    op.drop_column("delivery_dispatches", "webhook_next_retry_at_ms")
    op.drop_column("delivery_dispatches", "webhook_attempts")
    op.drop_column("delivery_dispatches", "webhook_url")
    op.drop_column("event_subscriptions", "webhook_max_retries")
    op.drop_column("event_subscriptions", "webhook_timeout_seconds")
    op.drop_column("event_subscriptions", "webhook_headers")
    op.drop_column("event_subscriptions", "webhook_secret_encrypted")
    op.drop_column("event_subscriptions", "webhook_url")
