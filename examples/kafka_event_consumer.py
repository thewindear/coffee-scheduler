"""Example Kafka event subscription consumer using zero local Kafka/Redis config."""

import asyncio
import os

from coffee_scheduler_worker import EventContext, KafkaEventConsumer


async def main() -> None:
    consumer = KafkaEventConsumer(
        base_url=os.environ.get("SCHEDULER_URL", "http://127.0.0.1:8000"),
        token=os.environ["SCHEDULER_TOKEN"],
        max_retries=2,
        # Concurrency options:
        # - "per_partition" (default): 1 consumer per subscription, concurrent across partitions, sequential within a partition.
        # - "multi_consumer": start `consumer_instances` independent consumers per subscription sharing the group_id.
        # - "serial": 1 consumer per subscription processing one message at a time.
        concurrency_mode="per_partition",
        consumer_instances=1,
    )

    @consumer.on("item.crawled", step="etl")
    async def handle_etl(ctx: EventContext) -> dict[str, int]:
        print(f"Processing event={ctx.event_id} trace={ctx.trace_id} summary={ctx.summary}")
        # Emit a downstream event preserving trace_id and incrementing depth
        await ctx.emit_event("item.etl_done", summary={"processed": 1})
        return {"processed": 1}

    await consumer.run()


if __name__ == "__main__":
    asyncio.run(main())
