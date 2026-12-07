# Design: SDK `KafkaEventConsumer` 多分区并发消费

## Context

动机见 `proposal.md`。目前 `sdk/python/coffee_scheduler_worker/kafka_consumer.py` 中 `KafkaEventConsumer._active` 将 `(group_id, topic, step)` 映射到单个 `(consumer, task, sub)`，`_consume_loop` 通过 `await consumer.getone()` 逐条调用 `await self.process_message(consumer, sub, msg)`。由于无参 `consumer.commit()` 会提交所有已拉取分区的最高 offset，若直接跨分区并发而不按分区精确提交，会导致未处理完的分区 offset 被提前覆盖提交。

## Goals / Non-Goals

**Goals:**
- 提供三种互斥并发模式（`"per_partition"`、`"multi_consumer"`、`"serial"`），以 `"per_partition"` 作为安全且高吞吐的默认模式。
- 在 `"per_partition"` 模式下保证同一 `TopicPartition` 内严格按 offset 顺序执行，并按 `{TopicPartition: OffsetAndMetadata(offset + 1, "")}` 精确提交。
- 在 `"multi_consumer"` 模式下支持单订阅 `1..N` 个 Consumer 实例在配置热更新和停机时的完整生命周期管理。

**Non-Goals:**
- 在 SDK 内创建子进程或管理 Broker 端 Topic 分区数。
- 同一分区内部的乱序并发消费。

## Decisions

### 1. 互斥参数 `concurrency_mode` + `consumer_instances`
- **原因**：`concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"` 与 `consumer_instances: int = 1` 语义清晰，避免用户在选择 `multi_consumer` 时又叠加按分区并发协程造成过度并发。
- **校验规则**：
  - `concurrency_mode` 必须是 `"per_partition"`、`"multi_consumer"`、`"serial"` 之一。
  - `consumer_instances >= 1`。
  - 若 `consumer_instances > 1` 且 `concurrency_mode != "multi_consumer"`，抛出 `ValueError`。

### 2. `"per_partition"` 模式的批量拉取与按分区提交
- **原因**：调用 `await consumer.getmany(timeout_ms=500)` 获取按 `TopicPartition` 分组的 `{tp: [records]}`；每批通过 `asyncio.gather(*(self._process_partition_records(consumer, sub, tp, records) for tp, records in batch.items()))` 跨分区并发，并在 `_process_partition_records` 内逐条顺序处理。
- **提交安全**：
  - 每条消息处理完成（含被 Header 过滤或无 handler 跳过）后，若消息带有分区和 `offset`，调用 `await consumer.commit({tp: OffsetAndMetadata(msg.offset + 1, "")})` 仅提交当前分区进度。
  - 兼容回退：若自定义 `consumer_factory` 测试替身未实现 `getmany`，回退到 `getone()` 以保持对既有单消息测试替身的兼容。
- **备选方案**：为每个分区维护后台 `asyncio.Queue` 配合 `pause`/`resume`。因 `aiokafka` Rebalance 时容易出现队列残留与状态竞态，且当前 `getmany()` + `asyncio.gather()` 天然在两轮 poll 之间安全完成 Rebalance，故放弃队列方案。

### 3. `"multi_consumer"` 模式的实例注册表
- **原因**：将 `self._active` 的值类型调整为 `list[tuple[Any, asyncio.Task[None], KafkaSubscriptionItem]]`（`per_partition` 和 `serial` 模式下长度为 `1`，`multi_consumer` 模式下长度为 `consumer_instances`）。
- **生命周期**：`_start_consumer` 启动指定数量的 Consumer 与消费协程；`_stop_consumer` 取消并等待所有任务，再逐一 `stop()` 所有 Consumer。

## Risks / Trade-offs

- **单批次慢分区拖慢下一轮 `getmany`**：`asyncio.gather` 会等待当前批次所有分区完成后再发起下一轮 `getmany`，若某分区处理极慢，会短暂延迟较快分区的下一批拉取（受限于 `max_poll_records` 与 `max_poll_interval_ms`）。该设计在 Rebalance 安全性与实现复杂度间取得平衡，且不锁死后续优化空间。
- **测试替身缺少 `getmany` 或 `OffsetAndMetadata`**：通过 `hasattr(consumer, "getmany")` 回退和轻量提交辅助函数保证与已有测试替身兼容。
