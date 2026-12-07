# Design: 事件结果 Kafka 订阅交付与配置下发

## Context

当前 Coffee Scheduler 在 `0008_remove_kafka_delivery` 后已完全采用统一 `Task + Event` 正交模型，事件发射（`POST /api/v1/events` 或 `ACK + emit_event`）事务内写入 `event_records` 与 `delivery_dispatches`，再由 `DeliveryDispatcher` 创建下游 `TaskRecord` 并投影至 Redis 队列由 Worker Pull 消费。

为了满足多业务方通过共享 Kafka Topic 订阅事件结果、跨局域网服务零本地 Kafka/Redis 配置接入，以及平台可观测性与单步补跑需求（参见 [proposal.md](proposal.md)），需要在保持现有 `queue`（Pull）模式完全兼容的前提下引入 `kafka` 交付链路。

## Goals / Non-Goals

**Goals:**
- `queue` 与 `kafka` 两种交付模式正交并存，同一事件可同时触发 Pull 队列与 Kafka 消费。
- 同一 `(business_id, event_type)` 的多个 Kafka 订阅方共享一个 Topic，通过独立 `group_id` 消费；事件发射时平台仅向 Kafka 写一次。
- 管理员按 `ServiceIdentity` 手动绑定内外网或跨局域网 Kafka 连接参数与凭证（加密存储），SDK 凭 Bearer Token 自动拉取并轮询热更新。
- 保留平台可观测性（异步微批回执更新 `CONSUMED` / `FAILED`、耗时与错误）及单步定向补跑（Header 路由）。

**Non-Goals:**
- 不实现 Python SDK 消费端代码（由 `add-sdk-kafka-consumer` 负责）和 Web 管理台 UI（由 `adapt-web-ui-kafka-subscriptions` 负责）。
- 不调用 Kafka Admin API 自动管理 SCRAM 用户或 ACL，仅支持 Topic 检测与可选自动创建。
- 不支持平台生产端路由到多个 Kafka 集群。

## Decisions

### 1. 数据模型扩展与事件级 Outbox 去重发布
- **`event_type_configs`**：新增 `kafka_topic: str | None`（最大 128 字符，空时按 `cs.events.{business_id}.{event_type}` 规范化生成，非法字符统一校验或拒绝）。
- **`event_subscriptions`**：
  - 新增 `delivery_mode: str`（`queue` | `kafka`，默认 `queue`）；
  - `queue` 字段改为可空（`queue` 模式必填且独占绑定 `subscription_queues`；`kafka` 模式必须为空且不写入 `subscription_queues`）；
  - 新增 `kafka_group_id: str | None`（`kafka` 模式必填或自动生成 `cs.{business_id}.{recipient_service}.{step}`）。
- **事件级 Outbox（`event_kafka_outbox`）**：
  - *备选方案*：直接按 `delivery_dispatches` 逐条发布。*问题*：若 A、B 订阅同一共享 Topic，会向同一 Topic 重复写入两份消息，导致 A、B 各自收到两条。
  - *采用方案*：新增 `event_kafka_outbox` 表（`outbox_id`、`event_id`、`business_id`、`event_type`、`topic`、`dispatch_kind`、`target_service`、`target_step`、`target_dispatch_id`、`status`、`partition`、`offset`、`last_error`、`published_at_ms`）。正常事件发射时若命中至少一个 `kafka` 订阅，仅插入一条 `normal` 类型 Outbox 记录，同时为每个 Kafka 订阅方插入 `delivery_dispatches`（`delivery_mode="kafka"`、`kafka_topic`、`kafka_group_id`、`status="PENDING"`）。后台发送成功后原子更新 Outbox 为 `PUBLISHED` 并批量推进关联 `delivery_dispatches` 为 `KAFKA_PUBLISHED`。
  - *定向 Rerun / `shared_grants`*：写入携带 `target_service` / `target_step` / `target_dispatch_id` 的 Outbox 记录，发布时写入 Kafka Header 供消费端精准过滤。
- **`delivery_dispatches` 扩展字段**：新增 `delivery_mode`（默认 `queue`）、`kafka_topic`、`kafka_group_id`、`kafka_published_at_ms`、`consumed_at_ms`、`duration_ms`、`receipt`（JSON，存精简回执或错误详情）。

### 2. 服务级 Kafka 消费配置加密存储与 SDK 下发
- **表结构 `service_kafka_configs`**：主键 `service_name`（外键关联 `service_identities.name`），字段包含 `bootstrap_servers`、`security_protocol`（`PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL`）、`sasl_mechanism`（`PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512`）、`sasl_username`、`sasl_password_encrypted`、`ssl_ca_pem`、`config_version`（自增整数，每次变更递增）、`updated_at`。
- **对称加密（`app/core/crypto.py`）**：使用环境变量 `KAFKA_CONFIG_ENCRYPTION_KEY`（Fernet / AES-GCM 密钥）对 `sasl_password` 加解密；若未配置密钥且尝试写入密码则显式报错拒绝（开发环境可配置固定 dev key）。管理端接口仅返回 `has_sasl_password: bool` 与脱敏信息。
- **下发接口 `GET /api/v1/sdk/kafka-config`**：
  - 仅依赖有效服务 Bearer Token（无需管理员权限）。
  - 返回 `service_name`、`config_version`（由服务配置版本号与该服务订阅列表版本哈希组合生成，支持 `?version=` 或 `If-None-Match` 轻量比对返回 `304` 或变更标识）、解密后的连接配置（未绑定消费配置时返回 `kafka_configured: false` 与空连接对象）以及当前 `enabled=true` 且 `delivery_mode="kafka"` 的订阅列表。
  - 利用现有 `MetadataCache` 与 Redis Pub/Sub 失效机制，在服务配置更新或订阅变更时广播失效，保证热更新秒级生效。

### 3. Kafka 生产端与 Admin 抽象层
- 定义 `KafkaClientProtocol`（`ensure_topic(topic, partitions, replication_factor)`、`publish(topic, key, value, headers)`、`close()`），在 `app/services/kafka_publisher.py` 提供基于 `aiokafka` 的异步实现，并在测试中提供内存实现 `InMemoryKafkaClient`，保证 `pytest -q` 无外部 Kafka 依赖即可完整覆盖。
- 平台生产端配置集中于 `Settings`（`kafka_enabled`、`kafka_bootstrap_servers`、`kafka_security_protocol`、`kafka_sasl_mechanism`、`kafka_sasl_username`、`kafka_sasl_password`、`kafka_ssl_ca_pem`、`kafka_auto_create_topics`、`kafka_default_partitions`、`kafka_default_replication_factor`）。

### 4. Kafka 消息信封与 Header 契约
- **Partition Key**：`trace_id`（保证同一链路事件在分区内有序）。
- **Value（JSON UTF-8）**：
  ```json
  {
    "event_id": "...",
    "trace_id": "...",
    "parent_event_id": "...",
    "source_task_id": "...",
    "business_id": "...",
    "business_request_id": "...",
    "event_type": "...",
    "depth": 0,
    "emitted_at_ms": 1733560000000,
    "summary": {},
    "artifacts": [],
    "extra": {}
  }
  ```
- **Headers**：
  - `x-cs-event-id`: 事件 ID
  - `x-cs-dispatch-kind`: `normal` | `rerun` | `shared`
  - `x-cs-emitted-at-ms`: 发射时间戳字符串
  - 当 `dispatch_kind` 为 `rerun` 或 `shared` 时附加：`x-cs-target-service`、`x-cs-target-step`、`x-cs-dispatch-id`。
  - *说明*：由于 `normal` 共享广播消息被多个订阅方消费，SDK 上报回执时按 `(event_id, recipient_service, step)` 或直接携带 `dispatch_id`（定向 Rerun 时）定位对应 `DeliveryDispatch`。

### 5. SDK 异步微批回执接口
- **`POST /api/v1/events/kafka-receipts/batch`**：
  - 单批上限 500 条。每条包含 `event_id`、`step`、`dispatch_id`（可选，Rerun 时必填）、`status`（`CONSUMED` | `FAILED`）、`consumed_at_ms`、`duration_ms`、`error_message`（可选）、`receipt`（可选，受 `max_receipt_bytes` 限制）。
  - 鉴权：以当前认证服务的 `identity.service_name` 匹配 `DeliveryDispatch.recipient_service`（跨服务条目拒绝并返回 `403`）；定位目标行后幂等更新状态、时间戳、耗时及错误，避免重复回执污染统计指标。

## Risks / Trade-offs

- **[Risk] 平台生产端与某跨网服务各自连接的 Kafka 视图不一致（如 Topic 未同步或域名解析差异）** → Mitigation：平台生产端独立使用内网 `Settings` 接入同一物理/逻辑集群，管理端允许测试或核对 `kafka_topic` 与 `bootstrap_servers`，开通订阅时平台侧先执行 `ensure_topic` 校验连通性。
- **[Risk] 共享 Topic 下 `shared_grants` 或定向 Rerun 消息会被非目标 Consumer Group 拉取到客户端** → Mitigation：通过标准化 Kafka Header 明确标记目标服务与步骤，由 SDK 静默丢弃非目标消息且不上报回执；对严格隔离诉求的场景仍可使用 `queue` 模式。
- **[Risk] 微批回执在 SDK 进程崩溃时丢失最近 1 秒内的状态上报** → Mitigation：允许状态延迟或缺失（`KAFKA_PUBLISHED` 状态本身已表示事件已可靠投递至 Kafka），Trace 与运维可通过 Kafka Consumer Group Lag 辅助排查，不影响业务实际消费。

## Migration Plan

1. 新增 Alembic 迁移脚本 `0009_add_kafka_event_delivery.py`：
   - 为 `event_type_configs`、`event_subscriptions`、`delivery_dispatches` 添加可向后兼容的新列（所有既有行 `delivery_mode` 默认为 `queue`）；
   - 将 `event_subscriptions.queue` 调整为可空（仅影响新创建的 `kafka` 模式订阅）；
   - 新建 `service_kafka_configs` 与 `event_kafka_outbox` 表及必要索引。
2. 部署默认 `kafka_enabled=false` 时，不影响现有纯 Pull 队列调度与后台循环开销；开启 `kafka_enabled=true` 并配置 `KAFKA_CONFIG_ENCRYPTION_KEY` 后即可使用 Kafka 交付。
