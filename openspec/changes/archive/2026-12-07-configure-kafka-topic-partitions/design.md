# Design: 按事件类型配置 Kafka Topic 分区数与在线扩容

## Context

动机见 `proposal.md`。目前 `event_type_configs`（`EventTypeConfigRecord`）仅存储了 `kafka_topic`，`app/core/subscriptions.py` 在首次开通 Kafka 订阅时固定读取全局 `settings.kafka_default_partitions`（默认 `3`）调用 `kafka_client.ensure_topic(...)`。`app/services/kafka_publisher.py` 中的 `KafkaClientProtocol` 目前仅定义了 `ensure_topic`、`publish` 和 `close`。

## Goals / Non-Goals

**Goals:**
- 在 `event_type_configs` 表新增可选 `kafka_partitions`（`1..128`），并在事件类型 API、CLI 与管理后台 UI 中透出。
- 首次创建 Kafka 订阅时按事件类型配置的 `kafka_partitions`（未配置则回退全局默认）创建 Topic。
- 更新事件类型且 Topic 已存在时，支持通过 Kafka Admin `create_partitions`（`NewPartitions`）在线扩容，并拒绝缩容。

**Non-Goals:**
- SDK 消费端并发模式改造（由 `add-sdk-kafka-consumer-concurrency` 独立负责）。
- 事件类型级 `replication_factor` 配置或 Topic 删除重建。

## Decisions

### 1. 将 `kafka_partitions` 放在 `event_type_configs` 而非 `event_subscriptions`
- **原因**：在 Kafka 中分区数是 Topic 级属性，同一 `(business_id, event_type)` 下的所有 `delivery_mode="kafka"` 订阅共享同一个 Topic（`kafka_topic` 或 `cs.events.{business_id}.{event_type}`）。将 `kafka_partitions` 与 `kafka_topic` 同级存放在 `event_type_configs` 可保证单一数据源，避免多订阅冲突。
- **备选方案**：在「创建订阅」弹窗中指定分区数。因多个服务订阅同一 Topic 时无法确定以谁为准而被放弃。

### 2. 扩展 `KafkaClientProtocol` 支持分区查询与在线扩容
- **原因**：在 `KafkaClientProtocol` 中新增 Topic 分区数查询与扩容方法（如 `get_topic_partition_count(topic) -> int | None` 与 `increase_partitions(topic, num_partitions) -> None`），分别在 `AioKafkaClient`（调用 `admin.describe_topics([topic])` 与 `admin.create_partitions({topic: NewPartitions(total_count=num_partitions)})`）和 `InMemoryKafkaClient`（维护 `topic_partitions: dict[str, int]`）中实现。
- **`PUT /api/v1/admin/event-types/{business_id}/{event_type}` 处理流程**：
  - 解析 `topic = req.kafka_topic or default_kafka_topic(business_id, event_type)`。
  - 若 `req.kafka_partitions is not None` 且 `kafka_client is not None`：
    - 查询 Broker 上 `topic` 的当前分区数 `current_partitions`。
    - 若 `topic` 尚不存在：不做 Admin 操作，直接持久化到数据库，等待首条 Kafka 订阅创建 Topic 时生效。
    - 若 `topic` 已存在：
      - `req.kafka_partitions > current_partitions`：先调用 `increase_partitions(topic, req.kafka_partitions)`，再提交数据库更新。
      - `req.kafka_partitions < current_partitions`：抛出 HTTP 400（提示 Kafka 不支持缩减 Topic 分区）。
      - `req.kafka_partitions == current_partitions`：跳过扩容。
  - 若 `req.kafka_partitions is None`：仅更新数据库为 `None`，不改动 Broker 已有 Topic 分区。
- **备选方案**：仅在首次建 Topic 时读取，不支持后续扩容。因业务流量增长后需要在线扩容而被放弃。

### 3. 限制范围 `1..128`
- **原因**：防止误填极大数字导致 Broker 元数据或文件句柄耗尽，同时满足绝大多数业务场景；在后端 Pydantic 模型（`ge=1, le=128`）和前端输入框（`min={1} max={128}`）同步校验。

## Risks / Trade-offs

- **Kafka Admin `create_partitions` 失败导致状态不一致** → 在提交数据库事务之前先执行 Broker 检查与 `create_partitions`，并将 `KafkaAdminError` 映射为明确 HTTP 错误，确保 Broker 失败时数据库不写入脏值。
- **关闭自动建 Topic（`KAFKA_AUTO_CREATE_TOPICS=false`）** → 若运维已手动预建 Topic，`describe_topics` 仍能识别并按需扩容；若 Broker 权限拒绝 `create_partitions`，直接透传清晰的 `KafkaAdminError`。
- **扩容后分区路由分布变化** → Kafka 按 `key=trace_id` 对新分区数取模路由新消息，历史在途消息仍在原分区，属于 Kafka 标准行为。

## Migration Plan

1. 新增 Alembic 迁移 `0010_add_event_type_kafka_partitions.py`（`down_revision = "0009"`），为 `event_type_configs` 添加可空列 `kafka_partitions`（`sa.Integer()`）。
2. 发布后端与前端；存量事件类型 `kafka_partitions` 默认为 `NULL`，继续沿用 `KAFKA_DEFAULT_PARTITIONS`（`3`），零破坏性变更。
3. 回滚策略：执行 `alembic downgrade 0009` 删除 `kafka_partitions` 列即可。
