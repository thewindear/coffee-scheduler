# Tasks

## 1. 并发配置与参数校验

- [x] 1.1 在 `sdk/python/coffee_scheduler_worker/kafka_consumer.py` 的 `KafkaEventConsumer.__init__` 中新增 `concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"` 与 `consumer_instances: int = 1`，并实现参数校验（`consumer_instances >= 1`、合法模式检查、非 `multi_consumer` 模式禁止 `consumer_instances > 1`）；补充单元测试验证非法组合抛出 `ValueError`。

## 2. 按分区并发与多实例消费循环

- [x] 2.1 在 `sdk/python/coffee_scheduler_worker/kafka_consumer.py` 中实现按分区提交 offset 的辅助函数（`{TopicPartition: OffsetAndMetadata(offset + 1, "")}`，缺省时兼容回退），并更新 `process_message` 支持精确分区提交；补充单元测试覆盖正常消费、Header 过滤与无 handler 跳过场景。
- [x] 2.2 实现 `_consume_loop_per_partition`，使用 `getmany(timeout_ms=500)` 配合 `asyncio.gather` 跨分区并发执行、同分区内严格按 offset 串行（无 `getmany` 时回退 `getone`）；补充单元测试验证跨分区并发与同分区保序。
- [x] 2.3 将 `KafkaEventConsumer._active` 扩展为按 `(group_id, topic, step)` 管理 Consumer 实例列表，使 `"multi_consumer"` 启动并统一停止 `consumer_instances` 个实例，`"serial"` 保留单协程 `getone()` 循环；补充启停与配置热更新单元测试。

## 3. 示例与文档

- [x] 3.1 更新 `examples/kafka_event_consumer.py`，补充 `concurrency_mode` 与 `consumer_instances` 的配置示例说明；运行 `python -m py_compile` 验证示例语法无误。

## 4. 验证

- [x] 4.1 运行 `.venv/bin/pytest tests/test_sdk_kafka_consumer.py`，确认所有 SDK Kafka 消费并发、顺序性、offset 提交与生命周期测试通过。
