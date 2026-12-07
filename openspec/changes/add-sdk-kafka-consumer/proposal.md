# Proposal: Python SDK Kafka 事件订阅消费运行时

## Why

在后端 `add-kafka-event-delivery` 提供共享 Topic 事件发布、配置下发与微批回执接口的基础上，业务方需要开箱即用的 Python SDK 消费运行时。业务服务只需配置 `SCHEDULER_URL` 与 `API_TOKEN`，即可通过 SDK 自动拉取并热更新 Kafka 接入配置，零本地 Kafka/Redis 配置完成事件消费、Header 定向过滤、异常容错、异步微批回执上报与多层 DAG 事件续航。

## What Changes

- **可选扩展依赖打包**：
  - 在 `sdk/python/pyproject.toml` 新增可选扩展 `kafka = ["aiokafka>=0.11"]`，基础 `coffee-scheduler-worker` 保持轻量无 Kafka 依赖。
- **客户端接口扩展（`SchedulerClient`）**：
  - 在 `sdk/python/coffee_scheduler_worker/client.py` 新增 `get_kafka_config(version=...)` 与 `report_kafka_receipts_batch(items)` 方法及对应数据模型。
- **Kafka 消费运行时与事件上下文（`KafkaEventConsumer` / `EventContext`）**：
  - 新增 `sdk/python/coffee_scheduler_worker/kafka_consumer.py`，支持通过 `@consumer.on(event_type, step=...)` 注册异步处理回调。
  - 启动时拉取 `/api/v1/sdk/kafka-config` 并后台定期轮询 `config_version`，实现订阅启停、新增与凭证轮换的运行期热更新。
  - 内置标准信封反序列化与 Header 过滤（自动跳过非目标服务的 `rerun` / `shared` 消息并提交 offset）、可配次数的短退避重试与失败自动提交 offset（避免毒消息阻塞分区）、本地异步微批缓冲上报 `CONSUMED` / `FAILED` 回执与耗时、以及 `ctx.emit_event(...)` 自动透传 `trace_id` / `parent_event_id` / `depth + 1` 续接多层 DAG。

## Capabilities

### New Capabilities
- `sdk-kafka-consumer`: Python SDK Kafka 事件订阅消费运行时，涵盖可选依赖、动态配置拉取与热更新、Header 路由过滤、容错重试与自动提交、微批回执缓冲及 DAG 续航。

### Modified Capabilities
<!-- 不修改现有 HTTP Pull `Worker` 的行为与接口契约。 -->

## 不包含 / Non-goals

- 不修改调度器后端 API 或数据库结构（已归属 `add-kafka-event-delivery`）。
- 不修改 Web 管理台 UI（归属 `adapt-web-ui-kafka-subscriptions`）。
- 不引入同步（非 asyncio）Kafka 消费客户端，也不改变现有 `Worker`（HTTP Pull）的调用签名与行为。
- 不在 SDK 中实现自动创建 Kafka Topic、SCRAM 用户或 ACL。

## Impact

- **SDK 包与依赖**：`sdk/python/pyproject.toml`、`sdk/python/coffee_scheduler_worker/__init__.py`、`sdk/python/coffee_scheduler_worker/client.py`、`sdk/python/coffee_scheduler_worker/kafka_consumer.py`。
- **文档与示例**：`sdk/python/README.md`、`examples/`。
- **测试**：`tests/` 新增 SDK Kafka 消费运行时单元测试与集成测试。
