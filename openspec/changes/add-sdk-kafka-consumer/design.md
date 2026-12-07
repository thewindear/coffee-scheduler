# Design: Python SDK Kafka 事件订阅消费运行时

## Context

后端变更 `add-kafka-event-delivery` 提供了 `GET /api/v1/sdk/kafka-config`（按服务身份下发加密存储的连接参数与已启用订阅列表）及 `POST /api/v1/events/kafka-receipts/batch`（接收异步微批回执）。本设计定义 `coffee-scheduler-worker[kafka]` 的异步消费架构与生命周期管理，确保业务方零本地 Kafka/Redis 配置接入且不破坏原有 HTTP Pull `Worker` 的轻量特性。

## Goals / Non-Goals

**Goals:**
- 保持 `aiokafka` 为可选依赖，基础安装不引入 C/二进制或额外异步 Kafka 依赖。
- 业务代码仅通过 `base_url`、`token` 与 `@consumer.on(event_type, step)` 即可接入 Kafka 订阅消费。
- 支持配置轮询热更新、Header 精准过滤、有限重试后自动 commit offset 防卡死、微批回执缓冲与优雅停机。

**Non-Goals:**
- 不提供同步多线程版本的 Kafka Consumer。
- 不实现自动创建 Topic、SCRAM 用户或 ACL。

## Decisions

### 1. 可选依赖与可测试抽象
- 在 `sdk/python/pyproject.toml` 添加 `[project.optional-dependencies] kafka = ["aiokafka>=0.11"]`。
- `kafka_consumer.py` 采用惰性导入 `aiokafka`（未安装时在实例化 `KafkaEventConsumer` 时抛出明确的 `ImportError`），并支持注入自定义的 `consumer_factory` 以便在单元测试中使用内存假 Consumer 覆盖完整消费与热更新链路。

### 2. 按订阅分组的消费实例管理与热更新
- 平台下发的每个已启用订阅包含 `(business_id, event_type, topic, group_id, step)`。由于每个 `(recipient_service, step)` 拥有独立 `group_id`，消费端按 `(group_id, topic)` 维护对应的 `AIOKafkaConsumer` 实例与独立消费协程（`enable_auto_commit=False`，由 SDK 在处理成功、过滤跳过或重试耗尽后显式 `commit()`）。
- 后台 `config_poll_task` 按 `config_poll_interval_seconds`（默认 15s）携带当前 `config_version` 请求 `get_kafka_config`；当版本变化时对比新旧连接参数与订阅集合：
  - 连接参数变更（如密码轮换/地址切换）时重启受影响的消费实例；
  - 仅订阅增减时增量启停对应 `(group_id, topic)` 实例，避免无谓重连。

### 3. Header 路由过滤与 `EventContext`
- 收到消息后先解析 Header（`x-cs-dispatch-kind`、`x-cs-target-service`、`x-cs-target-step`、`x-cs-dispatch-id`）：
  - 若 `dispatch_kind` 为 `rerun` 或 `shared`，仅当 `target_service == self._service_name` 且 `target_step == sub.step` 时才反序列化并触发回调；否则直接 `commit()` 跳过，不上报回执。
  - 若同一 `(topic, group_id)` 上注册了多个本地 handler（如匹配 `(event_type, step)`），按消息中的 `event_type` 与订阅 `step` 精准路由；未注册本地 handler 的订阅记录警告并跳过。
- `EventContext` 封装当前消息的 `event_id`、`trace_id`、`business_id`、`event_type`、`depth`、`summary`、`artifacts`、`extra` 与 `dispatch_id`，并提供 `await ctx.emit_event(...)` 自动透传 `trace_id`、`parent_event_id=event_id`、`depth=depth + 1`。

### 4. `ReceiptBatcher` 异步微批缓冲与停机顺序
- `ReceiptBatcher` 内部维护内存队列与后台 flush 协程：达到 `receipt_batch_size`（默认 50）或 `receipt_flush_interval_seconds`（默认 1.0s）时批量调用 `client.report_kafka_receipts_batch`。
- 上报遇临时网络/5xx 错误时执行指数退避重试（默认最多 3 次），避免单次抖动丢失回执；超过队列上限时丢弃最旧条目并记录警告，防止内存无限增长。
- 收到停机信号时按顺序执行：停止拉取新消息 -> 等待在途回调完成 -> 停止配置轮询 -> `ReceiptBatcher.flush_and_close()` -> 关闭所有 Kafka Consumer。

## Risks / Trade-offs

- **[Risk] 并发处理或热更新重启 Consumer 时可能出现短暂 Rebalance 与重复投递** → Mitigation：业务回调需保持幂等（依赖 `event_id` / `dispatch_id`），平台微批回执接口也已按服务与 `dispatch_id` 设计为幂等更新。
- **[Risk] 进程被 `SIGKILL` 强杀时，未刷盘的微批回执会丢失** → Mitigation：缩短默认刷新间隔（1s）并在正常停机路径（`SIGINT` / `SIGTERM` / `async with` 退出）强制执行 `flush_and_close()`。
