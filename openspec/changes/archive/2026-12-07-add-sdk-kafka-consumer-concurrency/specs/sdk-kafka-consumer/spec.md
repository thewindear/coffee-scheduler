# Spec Delta: SDK Kafka 消费端多分区并发

## Purpose

定义 `KafkaEventConsumer` 的可配置多分区并发模式（`per_partition`、`multi_consumer`、`serial`）、同分区顺序保证以及按分区精确提交 offset 的行为契约。

## ADDED Requirements

### Requirement: KafkaEventConsumer 校验互斥的并发模式参数
`KafkaEventConsumer` SHALL 接收 `concurrency_mode`（`"per_partition" | "multi_consumer" | "serial"`，默认 `"per_partition"`）与 `consumer_instances`（`int`，默认 `1`），并在初始化时拒绝不合法的参数组合。

#### Scenario: 非 multi_consumer 模式下拒绝 consumer_instances 大于 1
- **WHEN** 使用 `concurrency_mode="per_partition"`（或 `"serial"`）且 `consumer_instances=3` 初始化 `KafkaEventConsumer`
- **THEN** 初始化抛出 `ValueError`

#### Scenario: 拒绝非正整数 consumer_instances 或未知模式
- **WHEN** 使用 `consumer_instances=0` 或不支持的 `concurrency_mode` 初始化 `KafkaEventConsumer`
- **THEN** 初始化抛出 `ValueError`

### Requirement: per_partition 模式跨分区并发且同分区严格保序
在 `concurrency_mode="per_partition"` 下，`KafkaEventConsumer` SHALL 对每条订阅使用单个 Consumer 实例，并发处理不同分区的消息，同时保证同一分区内按 offset 顺序串行执行，并按分区精确提交 offset。

#### Scenario: 不同分区并发执行且同分区按顺序执行
- **WHEN** 某订阅同时收到分区 `0` 的多条消息和分区 `1` 的消息
- **THEN** 分区 `0` 与分区 `1` 的 handler 并发执行，分区 `0` 内消息严格按 offset 顺序串行执行，且每个分区各自提交 `{TopicPartition: offset + 1}`

#### Scenario: Header 过滤或无 handler 的消息仍按分区提交 offset
- **WHEN** `per_partition` 模式下某条消息因目标 Header 过滤或未注册 handler 而跳过
- **THEN** Consumer 仍为该分区提交 `{TopicPartition: offset + 1}`，且不阻塞其他分区

### Requirement: multi_consumer 模式每订阅启动多个 Consumer 实例
在 `concurrency_mode="multi_consumer"` 下，`KafkaEventConsumer` SHALL 为每个活跃的 `(group_id, topic, step)` 订阅启动 `consumer_instances` 个加入同一 `group_id` 的独立 Consumer 实例，并在订阅移除或停机时全部停止。

#### Scenario: 启动并统一停止 N 个 Consumer 实例
- **WHEN** 配置 `concurrency_mode="multi_consumer"` 与 `consumer_instances=3` 启动某条订阅
- **THEN** SDK 启动 `3` 个相同 `topic` 与 `group_id` 的 Consumer 实例，并在订阅移除或调用 `stop()` 时全部停止这 `3` 个实例

### Requirement: serial 模式保留单协程顺序消费
在 `concurrency_mode="serial"` 下，`KafkaEventConsumer` SHALL 对每条订阅使用单个 Consumer 实例，通过 `getone()` 逐条顺序拉取并处理消息。

#### Scenario: 串行模式逐条消费消息
- **WHEN** 配置 `concurrency_mode="serial"` 运行 `KafkaEventConsumer`
- **THEN** 消息通过 `getone()` 逐条顺序拉取并处理
