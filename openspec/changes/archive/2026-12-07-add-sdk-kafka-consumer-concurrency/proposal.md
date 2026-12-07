# Proposal: 为 SDK `KafkaEventConsumer` 增加可配置多分区并发消费

## Why

目前 `KafkaEventConsumer` 对每个订阅只运行单个 `getone()` -> `await handler(ctx)` 串行循环，即使 Topic 配置了多个分区，单进程内也只能逐条串行处理。业务方需要根据自身场景在「单 Consumer 按分区并发（同分区严格保序）」「单进程多 Consumer 实例」和「严格单协程串行」之间自由配置。

## What Changes

- **在 `KafkaEventConsumer.__init__` 新增互斥并发参数**：
  - `concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"`
  - `consumer_instances: int = 1`
  - 初始化校验：`consumer_instances >= 1`、`concurrency_mode` 必须为三种模式之一，且仅当 `concurrency_mode == "multi_consumer"` 时允许 `consumer_instances > 1`，否则抛出 `ValueError`。
- **实现 `"per_partition"` 模式（新默认模式）**：
  - 每条订阅保持 1 个 `AIOKafkaConsumer`，通过 `getmany(...)` 按 `TopicPartition` 分组拉取消息，不同分区之间通过 `asyncio.gather` 并发执行，同一分区内严格按 offset 顺序串行执行，并按分区精确提交 `{TopicPartition: OffsetAndMetadata(offset + 1, "")}`。
- **实现 `"multi_consumer"` 模式**：
  - 为每条 `(group_id, topic, step)` 订阅启动 `consumer_instances` 个独立的 `AIOKafkaConsumer` 实例（加入同一个 `group_id`，由 Kafka 自动分配分区），并在配置热更新与优雅停机时统一清理所有实例。
- **保留 `"serial"` 模式**：
  - 维持原有的单 Consumer、单协程 `getone()` 顺序消费行为。
- **更新示例与单元测试**：更新 `examples/kafka_event_consumer.py` 和 `tests/test_sdk_kafka_consumer.py` 以覆盖上述三种模式。

## Capabilities

### New Capabilities
- `sdk-kafka-consumer`: 为 `KafkaEventConsumer` 提供可配置的多分区并发消费模式（`per_partition`、`multi_consumer`、`serial`）、同分区保序与按分区精确提交 offset 能力。

### Modified Capabilities
<!-- 本变更涉及的能力目前均位于进行中的 change 内，openspec/specs/ 下暂无对应主规格。 -->

## 不包含 / Non-goals

- 不负责服务端或管理后台的 Kafka Topic 分区数配置与在线扩容（由 `configure-kafka-topic-partitions` 负责）。
- 不支持同一分区内部乱序并发执行（同一分区内必须严格按 offset 串行以保证 `trace_id` 顺序）。
- 不在 SDK 内部拉起多进程（multiprocessing）或子进程工作池。
- 不根据 Kafka Broker 分区元数据动态自动扩缩 `consumer_instances` 数量。

## Impact

- **Python SDK**：`sdk/python/coffee_scheduler_worker/kafka_consumer.py`（及必要的导出类型）。
- **示例**：`examples/kafka_event_consumer.py`。
- **测试**：`tests/test_sdk_kafka_consumer.py`。
