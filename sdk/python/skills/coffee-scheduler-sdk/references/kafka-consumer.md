# Kafka Event Subscriptions (`KafkaEventConsumer`, `EventContext`)

Install the Kafka extra in the consumer environment:

```bash
pip install "coffee-scheduler-worker[kafka]"
```

## Basic Consumer

`KafkaEventConsumer` pulls connection credentials and active subscriptions from Coffee Scheduler using only `SCHEDULER_URL` and `SCHEDULER_TOKEN`, hot-reloads on `config_version` changes, filters targeted `rerun`/`shared` headers, and micro-batches consumption receipts back to the scheduler.

```python
import asyncio
import os

from coffee_scheduler_worker import EventContext, KafkaEventConsumer


async def main() -> None:
    consumer = KafkaEventConsumer(
        base_url=os.environ["SCHEDULER_URL"],
        token=os.environ["SCHEDULER_TOKEN"],
        max_retries=2,
        concurrency_mode="per_partition",
        consumer_instances=1,
    )

    @consumer.on("item.crawled", step="etl")
    async def handle_etl(ctx: EventContext) -> dict[str, int]:
        # Commit idempotent business writes keyed by (ctx.event_id, ctx.step) first.
        await ctx.emit_event("item.etl_done", summary={"processed": 1})
        return {"processed": 1}

    await consumer.run()


if __name__ == "__main__":
    asyncio.run(main())
```

## Concurrency Modes

`concurrency_mode` and `consumer_instances` are mutually constrained (`consumer_instances > 1` is only valid when `concurrency_mode="multi_consumer"`):

| Mode | Behavior |
| --- | --- |
| `"per_partition"` (default) | 1 `AIOKafkaConsumer` per subscription; polls with `getmany()`, processes different partitions concurrently via `asyncio.gather()`, keeps intra-partition order strict, and commits per-partition offsets |
| `"multi_consumer"` | Starts `consumer_instances` independent `AIOKafkaConsumer` instances per `(group_id, topic, step)` sharing the same `group_id` |
| `"serial"` | Single-consumer, single-coroutine `getone()` sequential loop |

## `EventContext`

- Key fields: `event_id`, `trace_id`, `business_id`, `event_type`, `step`, `depth`, `summary`, `artifacts`, `extra`, `parent_event_id`, `source_task_id`, `dispatch_id`, `dispatch_kind`.
- `await ctx.emit_event(event_type, summary=..., artifacts=..., ...)` emits a downstream event inheriting `trace_id`, `parent_event_id=ctx.event_id`, and `depth=ctx.depth + 1`.
