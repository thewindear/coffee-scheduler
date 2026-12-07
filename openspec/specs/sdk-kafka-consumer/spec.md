# sdk-kafka-consumer Specification

## Purpose

为 Python SDK 提供基于平台下发配置的 Kafka 事件订阅消费运行时，支持业务方零本地 Kafka/Redis 配置接入、配置热更新、Header 过滤、异常容错、异步微批回执及 DAG 事件续航。

## Requirements

### Requirement: 可选依赖打包与零本地配置接入
SDK SHALL 通过可选依赖扩展 `coffee-scheduler-worker[kafka]` 提供 Kafka 消费能力，保持基础 HTTP Worker 轻量无 Kafka 依赖；业务方仅需传入平台 `base_url` 与 `token` 即可启动 `KafkaEventConsumer`，无需本地配置 Kafka 或 Redis 地址。

#### Scenario: 未安装 kafka 可选依赖时给出清晰提示
- **WHEN** 用户在未安装 `aiokafka` 的环境中实例化 `KafkaEventConsumer`
- **THEN** SDK 立即抛出包含 `coffee-scheduler-worker[kafka]` 安装指引的 `ImportError`，且不影响原有 `Worker` 的导入与运行

#### Scenario: 仅凭平台地址与 Token 启动消费
- **WHEN** 业务方仅传入 `base_url` 与 `token` 并注册 `@consumer.on(event_type, step=...)` 后启动
- **THEN** SDK 自动向平台认证并获取运行所需的 Kafka 接入配置与订阅清单

### Requirement: 动态配置拉取与后台轮询热更新
`KafkaEventConsumer` SHALL 在启动时调用 `GET /api/v1/sdk/kafka-config` 获取集群连接配置、版本号与已启用订阅列表，并在后台按可配间隔轮询版本号；当检测到 `config_version` 变化时，SDK SHALL 平滑重建受影响的消费组实例使变更生效。

#### Scenario: 订阅新增、停用或凭证轮换后自动生效
- **WHEN** 平台侧新增/停用订阅或更新服务 Kafka 密码导致 `config_version` 递增
- **THEN** SDK 在下一轮配置轮询检测到版本变化，优雅停止旧消费实例并按新配置重建 Consumer，业务进程无需重启

### Requirement: 事件消息反序列化与 Header 目标过滤
SDK SHALL 解析标准 JSON 事件信封与 Kafka Header（`x-cs-dispatch-kind`、`x-cs-target-service`、`x-cs-target-step`、`x-cs-dispatch-id`）；当收到 `rerun` 或 `shared` 类型消息且目标服务或步骤与当前消费订阅不匹配时，SDK SHALL 静默跳过业务回调、提交 offset 且不上报回执。

#### Scenario: 定向补跑消息命中目标订阅方
- **WHEN** 服务 B 收到携带 `x-cs-dispatch-kind=rerun`、`x-cs-target-service=B`、`x-cs-target-step=etl` 与 `x-cs-dispatch-id` 的消息
- **THEN** 服务 B 执行对应处理函数并在回执中携带该 `dispatch_id`

#### Scenario: 定向补跑消息被非目标订阅方忽略
- **WHEN** 监听同一共享 Topic 的服务 A 收到目标为服务 B 的 `rerun` 消息
- **THEN** 服务 A 跳过业务回调、提交当前 offset 且不向平台发送任何消费回执

### Requirement: 异常容错重试与自动提交 offset
当业务处理回调抛出异常时，SDK SHALL 按可配重试次数与退避间隔执行本地重试（允许设为 0 次）；若重试耗尽仍失败，SDK SHALL 自动提交该消息 offset 以避免阻塞分区，并生成包含错误摘要与耗时的 `FAILED` 回执。

#### Scenario: 重试耗尽后不阻塞分区并上报失败
- **WHEN** 某条消息触发业务异常且达到最大本地重试次数
- **THEN** SDK 提交该条消息的 offset 继续消费后续消息，并将 `FAILED` 状态与异常摘要写入回执缓冲区

### Requirement: 异步微批消费回执缓冲与优雅退出刷盘
SDK SHALL 在本地缓冲 `CONSUMED` 与 `FAILED` 回执，按条数阈值或刷新时间间隔异步批量调用 `POST /api/v1/events/kafka-receipts/batch` 上报平台；在收到停止信号优雅退出时，SDK SHALL 尝试将缓冲区残留回执全部刷盘。

#### Scenario: 达到缓冲阈值或停机时批量上报
- **WHEN** 本地缓冲回执达到批量上限、超过刷新间隔或消费端触发优雅停机
- **THEN** SDK 聚合批次调用平台微批回执接口并在上报失败时执行有限退避重试

### Requirement: 消费上下文原生 DAG 事件续航
SDK 为处理回调提供的 `EventContext` SHALL 暴露 `emit_event(...)` 方法；调用时自动从当前消费事件继承 `business_id`、`trace_id`、`parent_event_id`（设为当前 `event_id`）及 `depth = current.depth + 1`，向平台发射下游事件。

#### Scenario: 在 Kafka 消费回调中继续发射下游事件
- **WHEN** 业务回调处理完成后调用 `await ctx.emit_event(event_type="etl.done", summary=...)`
- **THEN** 平台收到的新事件保留原 `trace_id`、`parent_event_id` 指向当前 `event_id` 且深度递增 1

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
