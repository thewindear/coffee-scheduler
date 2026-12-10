# Task Submission & Event Emission (`SchedulerClient`, `EmitEvent`)

Use `SchedulerClient` as an async context manager when submitting tasks or emitting autonomous events:

```python
import os
from coffee_scheduler_worker import EventEmitItem, SchedulerClient, TaskSubmitItem

async with SchedulerClient(
    os.environ["SCHEDULER_URL"],
    os.environ["SCHEDULER_TOKEN"],
) as client:
    ...
```

## Submitting Tasks

```python
# Single task
submitted = await client.submit_task(
    "documents.inspect",
    {"title": "Quarterly report", "pages": ["Summary"]},
    priority=5,
    lease_seconds=60,
)

# Batch submit (up to 500 items per request)
results = await client.submit_tasks_batch(
    [
        TaskSubmitItem("documents.inspect", {"title": f"Doc {i}"})
        for i in range(10)
    ]
)
```

## Emitting Autonomous Events

Use `emit_event` / `emit_events_batch` for collectors or API handlers not driven by a task:

```python
result = await client.emit_event(
    "feed.raw",
    summary={"item_id": "B0001"},
    artifacts=[{"storage": "oss", "uri": "oss://raw/B0001.json"}],
    idempotency_key="feed.raw:B0001",
)

# Batch emit (up to 500 items in one transaction)
batch_results = await client.emit_events_batch(
    [
        EventEmitItem(
            "feed.raw",
            summary={"item_id": item["id"]},
            idempotency_key=f"feed.raw:{item['id']}",
        )
        for item in items
    ]
)
```

- Reusing `idempotency_key` with identical content returns the original event with `deduplicated=True`.
- Reusing `idempotency_key` with different content raises `httpx.HTTPStatusError` (409).

## Emitting Downstream Events From a Worker ACK

Return `EmitEvent(...)` (or `{"receipt": ..., "emit_event": EmitEvent(...)}`) from a `WorkerApp` / `Worker` handler to publish the downstream event atomically with the task ACK:

```python
return EmitEvent(
    "feed.cleaned",
    summary={"rows": len(rows)},
    artifacts=[{"storage": "oss", "uri": f"oss://clean/{task.task_id}.parquet"}],
)
```

- The scheduler inherits `trace_id`, sets `parent_event_id`, increments `depth`, and enforces `MAX_EVENT_DEPTH`.
- If the scheduler rejects the emitted event with HTTP 422, the worker NACKs the task as non-retryable with `EMIT_EVENT_REJECTED`.
- The service token must hold the `event_emit` grant for the emitted `event_type`.
