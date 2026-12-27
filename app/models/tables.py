from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.mysql import VARCHAR
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

ScopeName = String(64).with_variant(
    VARCHAR(64, charset="utf8mb4", collation="utf8mb4_0900_bin"), "mysql"
)


class Base(DeclarativeBase):
    pass


class CronJob(Base):
    __tablename__ = "cron_jobs"
    __table_args__ = (
        UniqueConstraint("name", name="uk_name"),
        Index("idx_scan", "enabled", "next_run_at"),
        {
            "comment": "Cron 定时任务规则表，存储定时调度表达式、目标队列、授权归属与下次触发时间",
        },
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
        comment="主键自增 ID",
    )
    name: Mapped[str] = mapped_column(
        String(128), nullable=False, comment="定时任务规则唯一名称"
    )
    owner_service: Mapped[str | None] = mapped_column(
        String(64), comment="规则所属服务身份，调度触发时代表该主体校验目标队列提交权限"
    )
    business_id: Mapped[str | None] = mapped_column(ScopeName, comment="规则所属业务标识")
    queue: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="触发后投递的目标队列名"
    )
    priority: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=5,
        comment="生成任务的调度优先级（数值越大越优先，默认 5）",
    )
    cron_expr: Mapped[str] = mapped_column(
        String(64), nullable=False, comment="标准 Cron 定时表达式"
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="触发时生成的任务业务载荷（JSON）"
    )
    max_retries: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, default=3, comment="生成任务的最大重试次数（默认 3）"
    )
    lease_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=60, comment="生成任务的租约时长（秒，默认 60）"
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, comment="规则是否启用（true 启用 / false 停用）"
    )
    next_run_at: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="下一次计划触发时间戳（ms）"
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, comment="乐观锁版本号，防并发重复触发"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="记录创建时间（UTC）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="记录最后更新时间（UTC）",
    )


class TaskRecord(Base):
    __tablename__ = "task_records"
    __table_args__ = (
        PrimaryKeyConstraint("task_id", "created_at"),
        Index("idx_queue_status", "queue", "status", "created_at"),
        Index("idx_worker", "worker_id", "pulled_at"),
        Index("idx_business_created", "business_id", "created_at"),
        Index("idx_status_created", "status", "created_at"),
        Index("idx_task_trace_created", "trace_id", "created_at"),
        Index("idx_task_trigger_event", "trigger_event_id"),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "任务执行流水表（MySQL 按天分区），记录统一队列任务的状态、载荷、回执、链路追踪与触发来源",
        },
    )

    task_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="任务唯一 ID（UUIDv7）"
    )
    queue: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="任务所属逻辑队列名"
    )
    priority: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=5,
        comment="任务调度优先级（数值越大越优先，默认 5）",
    )
    status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        comment="任务状态（DELAYED 延迟 / READY 就绪 / RUNNING 执行中 / SUCCEEDED 成功 / DEAD 死信 / EXPIRED 已过期）",
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="调用方提交的幂等防重键"
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="任务业务输入载荷（JSON）"
    )
    receipt: Mapped[dict[str, Any] | None] = mapped_column(
        JSON, nullable=True, comment="任务执行回执（JSON，单条上限 16KB）"
    )
    retry_count: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, default=0, comment="已重试次数（默认 0）"
    )
    dlq_retry_count: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="从死信队列累计重跑次数（默认 0）",
    )
    worker_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="最近领取该任务的 Worker 实例 ID"
    )
    worker_service: Mapped[str | None] = mapped_column(
        String(64), comment="最近领取该任务的执行服务身份"
    )
    lease_seconds: Mapped[int | None] = mapped_column(
        Integer, comment="本次任务的租约时长（秒）"
    )
    max_retries: Mapped[int | None] = mapped_column(
        SmallInteger, comment="本次任务允许的最大重试次数"
    )
    scheduled_at: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="计划执行时间戳（ms）"
    )
    pulled_at: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="最近一次被 Worker 领取的时间戳（ms）"
    )
    finished_at: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="任务进入终态的时间戳（ms）"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        comment="记录创建时间（UTC，MySQL 分区键）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="记录最后更新时间（UTC）",
    )

    business_id: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="所属业务标识"
    )
    lease_generation: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        comment="租约代次，每次成功领取递增，用于防止过期持有者提交回执",
    )
    trace_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="全局链路追踪 ID（UUIDv7）"
    )
    trigger_event_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="触发该任务的上游事件 ID"
    )
    depth: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=0,
        comment="任务所处的事件链路深度（根任务为 0）",
    )
    recipient_service: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="订阅派发任务的目标接收服务身份"
    )
    step: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="订阅派发任务对应的订阅步骤名"
    )
    rerun_of_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="显式补跑时的原任务 ID"
    )


class EventRecord(Base):
    __tablename__ = "event_records"
    __table_args__ = (
        UniqueConstraint("source_task_id", name="uk_event_source_task"),
        UniqueConstraint("business_id", "event_type", "idempotency_key", name="uk_event_idempotency"),
        Index("idx_event_business_time", "business_id", "emitted_at_ms"),
        Index("idx_event_trace", "trace_id", "emitted_at_ms"),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "不可变结果事件表，存储自驱上报与任务 ACK 发射的事件摘要、产物引用、血缘及接收方快照",
        },
    )

    event_id: Mapped[str] = mapped_column(
        String(36), primary_key=True, comment="事件唯一 ID（UUIDv7）"
    )
    business_id: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="所属业务标识"
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="使用者定义的事件类型"
    )
    business_request_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="上游业务侧请求追踪 ID"
    )
    trace_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="全局链路追踪 ID（UUIDv7）"
    )
    parent_event_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="父事件 ID（多层串联时指向上游触发事件）"
    )
    source_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="发射该事件的任务 ID（自驱直接上报时为空）"
    )
    depth: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, default=0, comment="事件所处的链路深度（根事件为 0）"
    )
    producer_service: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="发射该事件的服务身份"
    )
    producer_id: Mapped[str] = mapped_column(
        String(128), nullable=False, comment="发射该事件的生产者或 Worker 实例 ID"
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="调用方传入的事件幂等防重键"
    )
    emitted_at_ms: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="事件发射时间戳（ms）"
    )
    receipt_hash: Mapped[str] = mapped_column(
        String(64), nullable=False, comment="事件内容校验哈希（SHA-256），用于幂等重放与冲突检测"
    )
    summary: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="事件结果摘要对象（JSON）"
    )
    artifacts: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON, nullable=False, comment="版本化产物引用列表（JSON，含 storage/uri/meta）"
    )
    extra: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="事件扩展信息（JSON）"
    )
    recipient_snapshot: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON, nullable=False, comment="发射事务内固化的下游接收方快照列表（JSON）"
    )
    artifact_expires_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="产物可补跑保留截止时间戳（ms）"
    )
    artifact_deleted: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        comment="产物是否已确认删除（true 已删除不可补跑 / false 未删除）",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="记录创建时间（UTC）",
    )


class DeliveryDispatch(Base):
    __tablename__ = "delivery_dispatches"
    __table_args__ = (
        UniqueConstraint("normal_dedup_key", name="uk_normal_dispatch"),
        UniqueConstraint("rerun_idempotency_key", name="uk_rerun_idemp"),
        Index("idx_dispatch_pending", "status", "delivery_mode", "created_at"),
        Index(
            "idx_dispatch_webhook_retry",
            "delivery_mode",
            "status",
            "webhook_next_retry_at_ms",
        ),
        Index("idx_dispatch_event", "event_id", "created_at"),
        Index("idx_dispatch_trace", "trace_id", "created_at"),
        Index(
            "idx_dispatch_business", "business_id", "recipient_service", "status", "emitted_at_ms"
        ),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "结果派发记录表，记录每次事件发射后的下游 HTTP 任务或 Kafka 兼容发布投递状态",
        },
    )

    dispatch_id: Mapped[str] = mapped_column(
        String(36), primary_key=True, comment="派发记录唯一 ID（UUIDv7）"
    )
    event_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="关联的事件唯一 ID"
    )
    trace_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="关联的全局链路追踪 ID"
    )
    business_id: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="所属业务标识"
    )
    recipient_service: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="目标接收服务身份"
    )
    step: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="目标接收服务的订阅步骤名"
    )
    target_queue: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="下游任务投递的目标逻辑队列名（queue 模式必填）"
    )
    delivery_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="queue",
        comment="交付模式（queue 队列拉取 / kafka 共享 Topic / webhook HTTP 推送）",
    )
    kafka_topic: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="Kafka 交付目标共享 Topic 名称"
    )
    kafka_group_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="Kafka 订阅方独立消费组 ID"
    )
    kafka_published_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="事件成功写入 Kafka 的时间戳（ms）"
    )
    webhook_url: Mapped[str | None] = mapped_column(
        String(1024), nullable=True, comment="Webhook 推送目标 URL"
    )
    webhook_attempts: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, default=0, comment="Webhook 已尝试推送次数"
    )
    webhook_next_retry_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="Webhook 下次重试时间戳（ms）"
    )
    webhook_http_status: Mapped[int | None] = mapped_column(
        SmallInteger, nullable=True, comment="最近一次 Webhook 推送返回的 HTTP 状态码"
    )
    consumed_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="SDK 上报消费完成或失败的时间戳（ms）"
    )
    duration_ms: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="SDK 业务回调执行耗时（ms）"
    )
    receipt: Mapped[dict[str, Any] | None] = mapped_column(
        JSON, nullable=True, comment="SDK 上报的消费回执摘要（JSON）"
    )
    dispatch_kind: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="normal",
        comment="派发类型（normal 正常派发 / rerun 定向补跑）",
    )
    normal_dedup_key: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        comment="正常派发唯一去重键，基于 event_id/recipient_service/step",
    )
    rerun_idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="定向补跑请求的幂等防重键"
    )
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="PENDING",
        comment="派发状态（PENDING 待派发 / DISPATCHED 已创建下游任务 / KAFKA_PUBLISHED 已发布至 Kafka / WEBHOOK_SUCCEEDED Webhook 推送成功 / WEBHOOK_FAILED Webhook 推送失败）",
    )
    target_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="关联创建的下游任务 ID"
    )
    parent_dispatch_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="补跑派发关联的原派发记录 ID"
    )
    last_error: Mapped[str | None] = mapped_column(
        String(512), nullable=True, comment="最近一次派发或发布失败的错误信息"
    )
    emitted_at_ms: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="关联事件的发射时间戳（ms），用于积压与超时统计"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="记录创建时间（UTC）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="记录最后更新时间（UTC）",
    )


class ServiceIdentity(Base):
    __tablename__ = "service_identities"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "服务身份主体表，记录稳定的服务名称、所属业务范围及管理员标记",
    }

    name: Mapped[str] = mapped_column(String(64), primary_key=True, comment="服务身份唯一名称")
    business_id: Mapped[str | None] = mapped_column(
        ScopeName, comment="服务归属的业务标识（全局管理员可为空）"
    )
    administrator: Mapped[bool] = mapped_column(
        Boolean, default=False, comment="是否具备部署级管理员权限（true 是 / false 否）"
    )


class ServiceCredential(Base):
    __tablename__ = "service_credentials"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "服务访问凭证表，存储可轮换与吊销的 Bearer token 凭证标识及校验摘要",
    }

    credential_id: Mapped[str] = mapped_column(
        String(32), primary_key=True, comment="凭证唯一标识"
    )
    service_name: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        index=True,
        comment="所属服务身份名称，关联 service_identities.name",
    )
    digest: Mapped[str] = mapped_column(
        String(64), comment="Bearer token 校验摘要（SHA-256），不存明文"
    )
    revoked: Mapped[bool] = mapped_column(
        Boolean, default=False, comment="凭证是否已吊销（true 已吊销 / false 有效）"
    )


class ServiceGrant(Base):
    __tablename__ = "service_grants"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "服务操作授权表，按服务、操作类型及业务/队列/事件类型范围控制访问权限",
    }

    service_name: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        primary_key=True,
        comment="被授权服务身份名称，关联 service_identities.name",
    )
    operation: Mapped[str] = mapped_column(
        String(24),
        primary_key=True,
        comment="授权操作类型（submit/event_emit/pull/task_read/task_retry/task_rerun/task_delete/dlq_read/dlq_retry/dlq_delete/monitor/metrics/cron_read/cron_manage）",
    )
    business_id: Mapped[str] = mapped_column(
        ScopeName,
        primary_key=True,
        default="",
        comment="授权限定的业务标识（空字符串表示不限）",
    )
    queue: Mapped[str] = mapped_column(
        ScopeName,
        primary_key=True,
        default="",
        comment="授权限定的逻辑队列名（空字符串表示不限）",
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName,
        primary_key=True,
        default="",
        comment="授权限定的事件类型（空字符串表示不限）",
    )


class SubscriptionScope(Base):
    __tablename__ = "subscription_scopes"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "事件订阅作用域锁表，按业务与事件类型维度串行化管理端订阅变更并发",
    }

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="作用域所属业务标识"
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="作用域对应的事件类型"
    )


class SubscriptionQueue(Base):
    __tablename__ = "subscription_queues"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "订阅消费队列归属表，绑定下游处理队列到所属业务与接收服务",
    }

    queue: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="下游处理队列唯一名称"
    )
    business_id: Mapped[str] = mapped_column(ScopeName, comment="队列所属业务标识")
    recipient_service: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        comment="队列归属的接收服务身份，关联 service_identities.name",
    )


class EventSubscription(Base):
    __tablename__ = "event_subscriptions"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "持久事件订阅表，按业务、事件类型、接收服务与步骤定义启停状态及目标队列",
    }

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="订阅所属业务标识"
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="订阅监听的事件类型"
    )
    recipient_service: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        primary_key=True,
        comment="接收事件的服务身份，关联 service_identities.name",
    )
    step: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="接收服务对应的处理步骤名"
    )
    queue: Mapped[str | None] = mapped_column(
        ForeignKey("subscription_queues.queue"),
        nullable=True,
        comment="派发目标处理队列名，关联 subscription_queues.queue（queue 模式必填）",
    )
    delivery_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="queue",
        comment="交付模式（queue 队列拉取 / kafka 共享 Topic / webhook HTTP 推送）",
    )
    kafka_group_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="Kafka 模式下该订阅方的独立消费组 ID",
    )
    webhook_url: Mapped[str | None] = mapped_column(
        String(1024),
        nullable=True,
        comment="Webhook 模式下事件推送的目标 HTTP/HTTPS URL",
    )
    webhook_secret_encrypted: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Webhook 模式下对称加密存储的 HMAC-SHA256 签名密钥",
    )
    webhook_headers: Mapped[dict[str, str] | None] = mapped_column(
        JSON,
        nullable=True,
        comment="Webhook 模式下附加的自定义 HTTP 请求头（JSON）",
    )
    webhook_timeout_seconds: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="Webhook 单次 HTTP 请求超时时长（秒，为空则回退全局配置）",
    )
    webhook_max_retries: Mapped[int | None] = mapped_column(
        SmallInteger,
        nullable=True,
        comment="Webhook 推送失败最大重试次数（为空则回退全局配置）",
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, comment="订阅是否启用（true 启用 / false 停用）"
    )


class EventTypeConfigRecord(Base):
    __tablename__ = "event_type_configs"
    __table_args__ = (
        Index("idx_event_type_configs_event_type", "event_type"),
        {
            "mysql_charset": "utf8mb4",
            "mysql_collate": "utf8mb4_0900_bin",
            "comment": "动态事件类型与结果派发配置表（独立于执行队列）",
        },
    )

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="所属业务标识"
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="使用者定义的事件类型"
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        comment="该事件类型是否允许发射与派发",
    )
    kafka_topic: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="Kafka 共享 Topic 名称（未配置时默认 cs.events.{business_id}.{event_type}）",
    )
    kafka_partitions: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="Kafka 共享 Topic 分区数覆盖值（1..128，未配置时回退全局 KAFKA_DEFAULT_PARTITIONS）",
    )
    artifact_retention_seconds: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="产物保留时长覆盖值（秒）"
    )
    e2e_timeout_seconds: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="端到端超时阈值覆盖值（秒）"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="配置创建时间（UTC）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="配置最后更新时间（UTC）",
    )


class QueueRecord(Base):
    __tablename__ = "queues"
    __table_args__ = (
        Index("idx_queues_business", "business_id"),
        {
            "mysql_charset": "utf8mb4",
            "mysql_collate": "utf8mb4_0900_bin",
            "comment": "队列元数据与运行控制表，存储显式注册队列的归属业务、描述、默认参数覆盖及暂停消费状态",
        },
    )

    queue: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="逻辑队列唯一名称"
    )
    business_id: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="队列归属的业务标识（为空表示全局/未限定）"
    )
    default_event_type: Mapped[str | None] = mapped_column(
        ScopeName,
        nullable=True,
        comment="队列任务 ACK 时默认自动触发的事件类型（需同业务下存在对应 EventTypeConfig）",
    )
    description: Mapped[str | None] = mapped_column(
        String(256), nullable=True, comment="队列用途与说明描述"
    )
    default_max_retries: Mapped[int | None] = mapped_column(
        SmallInteger, nullable=True, comment="队列级默认最大重试次数（为空则回退全局配置）"
    )
    default_lease_seconds: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="队列级默认租约时长（秒，为空则回退全局配置）"
    )
    task_retention_seconds: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="队列级任务保留时长（秒，为空回退全局默认，0 表示永不过期）",
    )
    task_retention_action: Mapped[str | None] = mapped_column(
        String(16),
        nullable=True,
        comment="队列级任务超期清理策略（expire 标记过期 / delete 物理删除，为空回退全局默认）",
    )
    paused: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        comment="是否暂停消费（true 暂停拉取但允许入队 / false 正常消费）",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="记录创建时间（UTC）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="记录最后更新时间（UTC）",
    )


class ServiceKafkaConfig(Base):
    __tablename__ = "service_kafka_configs"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "服务级 Kafka 消费端接入配置表，支持按服务绑定跨局域网接入地址与加密凭证",
    }

    service_name: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        primary_key=True,
        comment="关联的服务身份名称，关联 service_identities.name",
    )
    bootstrap_servers: Mapped[str] = mapped_column(
        String(512), nullable=False, comment="下发给该服务 SDK 的 Kafka Broker 地址列表"
    )
    security_protocol: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="PLAINTEXT",
        comment="Kafka 安全协议（PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL）",
    )
    sasl_mechanism: Mapped[str | None] = mapped_column(
        String(32), nullable=True, comment="SASL 认证机制（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）"
    )
    sasl_username: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="SASL 认证用户名"
    )
    sasl_password_encrypted: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="对称加密存储的 SASL 认证密码"
    )
    ssl_ca_pem: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="可选 TLS CA 证书内容（PEM 格式）"
    )
    config_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, comment="配置递增版本号，变更时递增触发 SDK 热更新"
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="配置最后更新时间（UTC）",
    )


class EventKafkaOutbox(Base):
    __tablename__ = "event_kafka_outbox"
    __table_args__ = (
        Index("idx_kafka_outbox_pending", "status", "created_at"),
        Index("idx_kafka_outbox_event", "event_id"),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "事件级 Kafka 可靠发布 Outbox 表，保证同一事件向共享 Topic 仅发布一次及定向补跑投递",
        },
    )

    outbox_id: Mapped[str] = mapped_column(
        String(36), primary_key=True, comment="Outbox 记录唯一 ID（UUIDv7）"
    )
    event_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="关联的事件唯一 ID"
    )
    trace_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="全局链路追踪 ID（兼作 Kafka Partition Key）"
    )
    business_id: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="所属业务标识"
    )
    event_type: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="事件类型"
    )
    topic: Mapped[str] = mapped_column(
        String(128), nullable=False, comment="目标 Kafka Topic 名称"
    )
    dispatch_kind: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="normal",
        comment="投递类型（normal 共享广播 / rerun 单步定向补跑）",
    )
    target_service: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="定向投递的目标接收服务身份"
    )
    target_step: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="定向投递的目标处理步骤名"
    )
    target_dispatch_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="定向投递关联的 DeliveryDispatch ID"
    )
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="PENDING",
        comment="Outbox 发布状态（PENDING 待发布 / PUBLISHED 已发布）",
    )
    partition: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="写入成功的 Kafka 分区号"
    )
    offset: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="写入成功的 Kafka Offset"
    )
    last_error: Mapped[str | None] = mapped_column(
        String(512), nullable=True, comment="最近一次发布失败的错误信息"
    )
    published_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="成功发布到 Kafka 的时间戳（ms）"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        comment="记录创建时间（UTC）",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="记录最后更新时间（UTC）",
    )


class SystemSetting(Base):
    __tablename__ = "system_settings"
    __table_args__ = {
        "mysql_engine": "InnoDB",
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "通用系统配置表，持久化全局运维策略与后台任务最近执行快照",
    }

    key: Mapped[str] = mapped_column(
        String(64), primary_key=True, comment="配置项唯一键名"
    )
    value: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="配置项 JSON 值"
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment="配置最后更新时间（UTC）",
    )
