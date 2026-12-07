# Tasks: Python SDK Kafka 事件订阅消费运行时

## 1. 打包依赖与客户端接口

- [x] 1.1 在 `sdk/python/pyproject.toml` 新增可选扩展依赖 `kafka = ["aiokafka>=0.11"]`，并在 `kafka_consumer.py` 实现惰性导入与清晰的缺失依赖提示；验证未安装与已安装场景的导入单测通过。
- [x] 1.2 在 `sdk/python/coffee_scheduler_worker/client.py` 新增 `KafkaConfigResponse`、`KafkaSubscriptionItem`、`KafkaReceiptItem` 等模型及 `get_kafka_config`、`report_kafka_receipts_batch` 方法；验证 mock HTTP 单元测试通过。

## 2. 消费运行时、过滤与微批回执

- [x] 2.1 实现 `EventContext`、标准 JSON 信封解析与 Kafka Header 路由过滤（含 `rerun`/`shared` 非目标跳过及 `ctx.emit_event` 血缘透传）；验证过滤与 DAG 续航单元测试通过。
- [x] 2.2 实现 `ReceiptBatcher` 异步微批缓冲（按条数/时间间隔触发、失败退避重试与停机全量刷盘）；验证缓冲区与刷盘单元测试通过。
- [x] 2.3 实现 `KafkaEventConsumer` 核心消费循环（可配短退避重试、失败自动 commit offset、按 `(group_id, topic)` 管理消费实例及后台 `config_version` 轮询热更新）；验证注入内存假 Consumer 的全流程及热更新单元测试通过。

## 3. 导出、文档与回归验证

- [x] 3.1 在 `sdk/python/coffee_scheduler_worker/__init__.py` 导出 `KafkaEventConsumer` 与 `EventContext`，更新 `sdk/python/README.md` 并在 `examples/` 补充 Kafka 订阅消费示例；验证示例脚本可导入与语法检查通过。
- [x] 3.2 运行 `pytest -q` 与 `ruff check sdk/ tests/` 验证全部测试通过且无代码规范告警。
