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
        Index("idx_source_task", "source_task_id"),
        Index("idx_completion", "completion_id"),
        Index("idx_kind_status_created", "task_kind", "status", "created_at"),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "任务执行流水表（MySQL 按天分区），记录普通任务、源任务与下游处理任务的状态、载荷、回执及关联关系",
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
        comment="任务状态（DELAYED 延迟 / READY 就绪 / RUNNING 执行中 / SUCCEEDED 成功 / DEAD 死信）",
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
    requested_recipients: Mapped[list[str] | None] = mapped_column(
        JSON, comment="提交时显式指定的附加接收服务列表（JSON）"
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

    # Result-delivery fields (defaulted/nullable for backward compatibility with normal tasks)
    task_kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="normal",
        comment="任务种类（normal 普通任务 / source 源任务 / processing 下游处理任务）",
    )
    business_id: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="所属业务标识"
    )
    business_request_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="上游业务侧请求追踪 ID"
    )
    task_type: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="使用者定义的任务类型"
    )
    lease_generation: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        comment="租约代次，每次成功领取递增，用于防止过期持有者提交回执",
    )
    source_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="关联的来源源任务 ID"
    )
    completion_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="关联的源任务完成记录 ID"
    )
    recipient_service: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="下游处理任务的接收服务身份"
    )
    step: Mapped[str | None] = mapped_column(
        ScopeName, nullable=True, comment="下游处理任务对应的订阅步骤名"
    )
    parent_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="父任务 ID，用于追踪衍生或补跑链路"
    )
    rerun_of_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="显式补跑时的原任务 ID"
    )
    processing_result: Mapped[dict[str, Any] | None] = mapped_column(
        JSON, nullable=True, comment="下游处理任务回报的业务处理结果（JSON）"
    )


class TaskCompletion(Base):
    __tablename__ = "task_completions"
    __table_args__ = (
        UniqueConstraint("source_task_id", name="uk_completion_collection_task"),
        Index("idx_comp_business_time", "business_id", "completed_at_ms"),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "源任务完成回执表，持久化保存稳定的 completion_id、结果摘要、产物引用及接收方快照",
        },
    )

    completion_id: Mapped[str] = mapped_column(
        String(36), primary_key=True, comment="完成记录唯一 ID（UUIDv7）"
    )
    source_task_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="来源源任务 ID（全局唯一）"
    )
    lease_generation: Mapped[int] = mapped_column(
        Integer, nullable=False, comment="确认完成时的有效租约代次"
    )
    business_id: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="所属业务标识"
    )
    task_type: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="使用者定义的任务类型"
    )
    business_request_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="上游业务侧请求追踪 ID"
    )
    worker_id: Mapped[str] = mapped_column(
        String(128), nullable=False, comment="提交完成回执的 Worker 实例 ID"
    )
    worker_service: Mapped[str | None] = mapped_column(
        String(64), comment="提交完成回执的执行服务身份"
    )
    completed_at_ms: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="源任务完成确认时间戳（ms）"
    )
    receipt_hash: Mapped[str] = mapped_column(
        String(64), nullable=False, comment="回执内容校验哈希（SHA-256），用于幂等重放与冲突检测"
    )
    summary: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="源任务回报的结果摘要对象（JSON）"
    )
    artifacts: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON, nullable=False, comment="版本化产物引用列表（JSON，含 storage/uri/meta）"
    )
    extra: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, comment="回执扩展信息（JSON）"
    )
    recipient_snapshot: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON, nullable=False, comment="完成事务内固化的下游接收方快照列表（JSON）"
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
        Index("idx_dispatch_collection", "source_task_id", "created_at"),
        Index(
            "idx_dispatch_business", "business_id", "recipient_service", "status", "completed_at_ms"
        ),
        {
            "mysql_engine": "InnoDB",
            "mysql_charset": "utf8mb4",
            "comment": "结果派发记录表，记录每次源任务完成后的下游 HTTP 处理任务或 Kafka 兼容发布投递状态",
        },
    )

    dispatch_id: Mapped[str] = mapped_column(
        String(36), primary_key=True, comment="派发记录唯一 ID（UUIDv7）"
    )
    completion_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="关联的源任务完成记录 ID"
    )
    source_task_id: Mapped[str] = mapped_column(
        String(36), nullable=False, comment="关联的来源源任务 ID"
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
    target_queue: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="下游处理任务投递的目标逻辑队列名"
    )
    delivery_mode: Mapped[str] = mapped_column(
        String(16), nullable=False, comment="交付方式（http 下游拉取任务 / kafka 兼容发布）"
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
        comment="正常派发唯一去重键，基于 completion_id/recipient_service/step",
    )
    rerun_idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="定向补跑请求的幂等防重键"
    )
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="PENDING",
        comment="派发状态（PENDING 待派发 / DISPATCHED 已创建处理任务 / KAFKA_PUBLISHED 已发布至 Kafka）",
    )
    processing_task_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="关联创建的下游处理任务 ID"
    )
    parent_dispatch_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="补跑派发关联的原派发记录 ID"
    )
    kafka_delivery_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="Kafka 兼容发布的固定交付标识，用于重试幂等"
    )
    kafka_topic: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="Kafka 兼容发布的目标 Topic 名"
    )
    kafka_published_at_ms: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="Kafka Broker 确认发布的时间戳（ms）"
    )
    last_error: Mapped[str | None] = mapped_column(
        String(512), nullable=True, comment="最近一次派发或发布失败的错误信息"
    )
    completed_at_ms: Mapped[int] = mapped_column(
        BigInteger, nullable=False, comment="关联源任务的完成时间戳（ms），用于积压与超时统计"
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
        "comment": "服务操作授权表，按服务、操作类型及业务/队列/任务类型范围控制访问权限",
    }

    service_name: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        primary_key=True,
        comment="被授权服务身份名称，关联 service_identities.name",
    )
    operation: Mapped[str] = mapped_column(
        String(24),
        primary_key=True,
        comment="授权操作类型（submit/pull/task_read/task_retry/task_rerun/dlq_read/dlq_retry/monitor/metrics/cron_read/cron_manage）",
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
    task_type: Mapped[str] = mapped_column(
        ScopeName,
        primary_key=True,
        default="",
        comment="授权限定的任务类型（空字符串表示不限）",
    )


class SubscriptionScope(Base):
    __tablename__ = "subscription_scopes"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "结果订阅作用域锁表，按业务与任务类型维度串行化订阅变更与完成快照并发",
    }

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="作用域所属业务标识"
    )
    task_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="作用域对应的任务类型"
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


class ResultSubscription(Base):
    __tablename__ = "result_subscriptions"
    __table_args__ = {
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
        "comment": "持久 HTTP 结果订阅表，按业务、任务类型、接收服务与步骤定义启停状态及目标队列",
    }

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="订阅所属业务标识"
    )
    task_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="订阅监听的源任务类型"
    )
    recipient_service: Mapped[str] = mapped_column(
        ForeignKey("service_identities.name"),
        primary_key=True,
        comment="接收结果的服务身份，关联 service_identities.name",
    )
    step: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="接收服务对应的处理步骤名"
    )
    queue: Mapped[str] = mapped_column(
        ForeignKey("subscription_queues.queue"),
        comment="派发目标处理队列名，关联 subscription_queues.queue",
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, comment="订阅是否启用（true 启用 / false 停用）"
    )


class SourceSubmission(Base):
    __tablename__ = "source_submissions"
    __table_args__ = {
        "comment": "源任务幂等提交映射表，按作用域幂等键唯一映射已创建的源任务 ID",
    }

    scope_key: Mapped[str] = mapped_column(
        String(64), primary_key=True, comment="按业务与幂等键派生的作用域唯一键"
    )
    task_id: Mapped[str] = mapped_column(
        String(36), comment="已创建的源任务 ID（UUIDv7）"
    )


class TaskTypeConfigRecord(Base):
    __tablename__ = "task_type_configs"
    __table_args__ = (
        Index("idx_task_type_configs_task_type", "task_type"),
        Index("idx_task_type_configs_queue", "queue"),
        {
            "mysql_charset": "utf8mb4",
            "mysql_collate": "utf8mb4_0900_bin",
            "comment": "动态源任务类型路由与结果派发配置表",
        },
    )

    business_id: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="所属业务标识"
    )
    task_type: Mapped[str] = mapped_column(
        ScopeName, primary_key=True, comment="使用者定义的源任务类型"
    )
    queue: Mapped[str] = mapped_column(
        ScopeName, nullable=False, comment="源任务投递的目标逻辑队列名"
    )
    delivery_enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        comment="源任务完成后是否启用下游结果派发",
    )
    default_services: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        comment="默认派发规则列表（仅允许 Kafka 模式规则）",
    )
    shared_grants: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        comment="允许提交方按需附加的共享接收方规则列表",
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
    description: Mapped[str | None] = mapped_column(
        String(256), nullable=True, comment="队列用途与说明描述"
    )
    default_max_retries: Mapped[int | None] = mapped_column(
        SmallInteger, nullable=True, comment="队列级默认最大重试次数（为空则回退全局配置）"
    )
    default_lease_seconds: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="队列级默认租约时长（秒，为空则回退全局配置）"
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
