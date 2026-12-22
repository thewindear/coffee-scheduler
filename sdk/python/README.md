# Coffee Scheduler Worker SDK

Build the independent wheel from the repository root with `uv build --wheel sdk/python`.
Install the resulting `coffee_scheduler_worker-0.3.0-py3-none-any.whl` in the Worker
environment. The package uses the public JSON API and depends on HTTPX.

## Model

There is a single kind of `Task`. A task is either submitted directly to a queue, or
dispatched to a subscriber's queue when an `Event` is emitted. Events are emitted either
autonomously (`emit_event` / `emit_events_batch`) or by any Worker as part of its ACK.
Events and tasks of one chain share a `trace_id`; each dispatched task exposes its
lineage:

| `Task` field | Meaning |
| --- | --- |
| `trace_id` | Chain identifier shared by every event and task in the pipeline |
| `trigger_event_id` | Event that dispatched this task (`None` for directly submitted tasks) |
| `depth` | Hop count from the first event (`0` for directly submitted tasks) |
| `step`, `recipient_service` | Subscription that received the event |
| `artifacts` | Artifact references of the triggering event |
| `payload` | Submitted payload, or the event envelope (`summary`, `extra`, `event_type`, ...) |

## WorkerApp & TaskRouter (Multi-Queue Decorators)

For services consuming multiple queues in a single process, use `WorkerApp` (and optional `TaskRouter` for modular handler files) instead of wiring multiple `Worker` instances manually:

```python
import asyncio
import os

from coffee_scheduler_worker import EmitEvent, Task, TaskRouter, WorkerApp

router = TaskRouter(auto_renew=True, execution_timeout=30)

@router.task("documents.inspect", capacity=4)
async def inspect_document(task: Task) -> EmitEvent:
    return EmitEvent("document.inspected", summary={"title": task.payload["title"]})

app = WorkerApp(
    base_url=os.environ["SCHEDULER_URL"],
    token=os.environ["SCHEDULER_TOKEN"],
    worker_id="doc-worker-1",  # optional; defaults to "<hostname>-<pid>"
)
app.include_router(router)

@app.task("documents.archive", capacity=2, execution_timeout=60)
async def archive_document(task: Task) -> dict:
    return {"archived": True}

asyncio.run(app.run())
```

- `capacity` configures the maximum concurrent `asyncio` coroutine slots for that queue in the single-threaded event loop (not OS threads or processes).
- **Three-tier inheritance**: Options (`worker_id`, `capacity`, `poll_interval`, `auto_renew`, `extend_seconds`, `execution_timeout`) resolve in order `@task(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` defaults. Passing `None` explicitly (e.g. `execution_timeout=None` or `extend_seconds=None`) overrides a non-`None` upper-tier default.
- **Client ownership**: Pass `base_url` + `token` to let `WorkerApp` manage and auto-close its `SchedulerClient` on `run()` / `async with app:` exit, or pass `client=external_client` (which `WorkerApp` will not close). `worker_id` defaults to `f"{socket.gethostname()}-{os.getpid()}"` and can be overridden per queue.
- **Validation & error contracts**:
  - Decorators return the original `async def` function unchanged so handlers stay directly unit-testable.
  - Sync `def` handlers raise `TypeError` at registration.
  - Duplicate `queue` or `(business_id, event_type, step)` registrations (including conflicts in `include_router`) raise `ValueError` atomically.
  - Calling `app.run()` with zero registered task or event handlers raises `RuntimeError`; calling `app.run_once(queue)` for an unregistered queue or `app.run_once_event(...)` for an unregistered event raises `KeyError`.
- **Event-name binding for queue subscriptions (`@app.on_event` / `@router.on_event`)**:
  - Instead of hardcoding generated subscription queue names (e.g. `meta.etl-service.media_download.notify`), register `@app.on_event("media.asset.download.completed")` (with optional `business_id` / `step`).
  - Before starting loops, `app.run()` calls `await app.resolve_event_subscriptions()` **only when at least one event handler is registered** (pure `@app.task` apps make zero extra requests).
  - Matching precedence is explicit `business_id` > service identity `business_id` > wildcard across businesses. For zero matches, `auto_subscribe=True` (default) calls `ensure_queue_subscription(...)` (`POST /api/v1/sdk/queue-subscriptions/ensure`) to idempotently create a default Redis queue subscription (`created=True` logs at `INFO`, different services get distinct fan-out queues while replicas of the same service share one queue for load balancing); `auto_subscribe=False` fails fast with `RuntimeError`. Ambiguous matches, `ensure` HTTP `400`/`403`/`404`/`409` (e.g. already configured as Kafka/Webhook), and target queue collisions fail fast; disabled subscriptions (`enabled=False`) log a warning and still bind so already-dispatched tasks can drain.
- **Graceful shutdown & fail-fast**: `app.run(*, install_signal_handlers=True, shutdown_timeout=30.0)` listens to `SIGINT`/`SIGTERM`, stops pulling new tasks on shutdown, waits up to `shutdown_timeout` for in-flight tasks before cancelling stragglers, and fails fast (stopping all queues and propagating the error) if any queue hits a non-transient error (e.g. HTTP 401/403).
- Single-queue `Worker(client, queue, worker_id, ...)` remains 100% supported. See [`examples/worker_app.py`](../../examples/worker_app.py).

| API / Method | Purpose |
| --- | --- |
| `WorkerApp(client=\|base_url=, token=, auto_subscribe=True, ...)` | Multi-queue host with app-level defaults, optional `SchedulerClient` ownership, and default queue auto-subscription |
| `@app.task(queue, ...)` / `app.add_task(queue, fn, ...)` | Register an `async def` handler for `queue` (returns `fn` unchanged) |
| `@app.on_event(event_type, *, business_id=None, step=None, ...)` / `app.add_event(...)` | Register an `async def` handler resolved to its server-assigned target queue on startup |
| `TaskRouter(...)` / `@router.task(...)` / `@router.on_event(...)` | Declare modular queue and event handlers in separate files with router-level defaults |
| `app.include_router(router)` | Atomically merge all queue and event routes from a `TaskRouter` into `app` |
| `await app.resolve_event_subscriptions()` | Idempotently resolve registered event handlers via `GET /sdk/queue-subscriptions` (and auto-ensure when `auto_subscribe=True`) |
| `await app.run(install_signal_handlers=True, shutdown_timeout=30.0)` | Resolve pending event handlers (if any) and run all workers concurrently until stopped or failed |
| `app.stop()` | Trigger graceful drain of all running queues |
| `await app.run_once(queue)` / `await app.run_once_event(event_type, *, business_id=None, step=None)` | Pull at most one task for a queue or event handler and execute it (`TaskAckResult \| TaskNackResult \| None`) |
| `async with app:` | Context manager that closes an app-owned `SchedulerClient` on exit |

## Worker

> `Worker.run(handler, *, stop_event=None, shutdown_timeout=None)` also accepts optional `stop_event` and `shutdown_timeout` keyword arguments for graceful draining of in-flight tasks without breaking single-queue callers.

```python
import asyncio
import os

from coffee_scheduler_worker import EmitEvent, SchedulerClient, Worker


async def clean(task):
    rows = transform(task.payload["summary"])  # commit business writes first
    # Intermediate hop: ACK this task and publish feed.cleaned in the same commit.
    return EmitEvent(
        "feed.cleaned",
        summary={"rows": len(rows)},
        artifacts=[{"storage": "oss", "uri": f"oss://clean/{task.task_id}.parquet"}],
    )


async def main():
    async with SchedulerClient(
        os.environ["SCHEDULER_URL"], os.environ["SCHEDULER_TOKEN"]
    ) as client:
        await Worker(
            client, "feed.etl", "etl-1", capacity=4, auto_renew=True, execution_timeout=120
        ).run(clean)


asyncio.run(main())
```

What a handler returns decides what the ACK carries:

| Return value | ACK |
| --- | --- |
| `None` or `{}` | Complete the task, no receipt, no event |
| any other `dict` (e.g. `{"rows": 3}`) | The dict is stored as the `receipt`; no event |
| `EmitEvent(...)` | Complete the task and emit the event |
| `{"receipt": {...}, "emit_event": EmitEvent(...) or {...}}` | Both (either key optional) |

`EmitEvent` accepts `event_type`, `summary`, `artifacts`, `extra`,
`business_id` and `business_request_id`. The scheduler inherits `trace_id` and depth
from the acknowledged task and enforces `MAX_EVENT_DEPTH`. If it rejects the event with
HTTP 422, the Worker NACKs the task as non-retryable with `EMIT_EVENT_REJECTED`. A dict
that mixes `emit_event` with unknown keys is NACKed as non-retryable `INVALID_RESULT`.
The emitting service needs the `event_emit` grant for that event type.

Use a stable instance ID for each independently polling process. Raise
`JobError(code, message, retryable=False)` for permanent failures.

Handlers are asynchronous. Use cancellable I/O with its own timeouts and release
resources in `finally`. For blocking code that cannot be cancelled, run it in a
subprocess and terminate and reap the subprocess when the handler is cancelled.
An execution timeout cancels the handler, stops renewal, and sends a retryable NACK
if the task is still owned. A lost lease cancels the handler and ends that execution.
Fixed mode uses the lease set at submission. Keep host clocks synchronized, since
the API returns absolute expiration timestamps.

Use the processing `task_id` as the idempotency key for any business write. Commit
the write before returning from the handler. An identical ACK (same receipt and
`emit_event`) is retried if its HTTP response is lost, so the event is emitted once.

## Autonomous producers

Collectors that are not driven by a task report events directly:

```python
from coffee_scheduler_worker import EventEmitItem

result = await client.emit_event(
    "feed.raw",
    summary={"item_id": "B0001"},
    artifacts=[{"storage": "oss", "uri": "oss://raw/B0001.json"}],
    idempotency_key="feed.raw:B0001",
)
print(result.event_id, result.trace_id, result.dispatch_count, result.deduplicated)

results = await client.emit_events_batch(  # one POST /api/v1/events/batch, up to 500
    [
        EventEmitItem("feed.raw", summary=item, idempotency_key=f"feed.raw:{item['id']}")
        for item in items
    ]
    # plain dicts with the same fields are accepted too
)
```

Reusing an `idempotency_key` with identical content returns the original event with
`deduplicated=True`; different content raises `httpx.HTTPStatusError` (409).

## Client reference

| Method | Endpoint |
| --- | --- |
| `submit_task(queue, payload, ...)` → `TaskSubmitResult` | `POST /tasks` |
| `submit_tasks_batch([TaskSubmitItem or dict])` → `list[TaskSubmitResult]` | `POST /tasks/batch` |
| `pull(queue, worker_id, batch_size=1)` → `list[Task]` | `POST /tasks/pull` |
| `heartbeat(task, worker_id, extend_seconds=None)` | `POST /tasks/{id}/heartbeat` |
| `ack_task(task_id, queue=, worker_id=, lease_generation=, duration_ms=, receipt=, emit_event=)` → `TaskAckResult` | `POST /tasks/{id}/ack` |
| `ack(task, worker_id, receipt=, emit_event=)` → `TaskAckResult` | same, from a pulled `Task` |
| `nack(task, worker_id, error_code=, error_message=, retryable=)` → `TaskNackResult` | `POST /tasks/{id}/nack` |
| `get_task(task_id)` | `GET /tasks/{id}` |
| `emit_event(event_type, ...)` → `EventEmitResult` | `POST /events` |
| `emit_events_batch([EventEmitItem or dict])` → `list[EventEmitResult]` | `POST /events/batch` |
| `get_event(event_id)` | `GET /events/{id}` |
| `get_event_deliveries(event_id)` | `GET /events/{id}/deliveries` |
| `get_event_artifacts(event_id)` | `GET /events/{id}/artifacts` |
| `rerun_event_delivery(event_id, recipient_service, step, idempotency_key=)` | `POST /events/{id}/deliveries/{svc}/{step}/rerun` |
| `get_trace(trace_id)` | `GET /traces/{trace_id}` |
| `get_kafka_config(version=)` → `KafkaConfigResponse \| None` | `GET /sdk/kafka-config` |
| `get_queue_subscriptions(version=)` → `QueueSubscriptionsResponse \| None` | `GET /sdk/queue-subscriptions` |
| `ensure_queue_subscription(event_type, business_id=, step=)` → `EnsureQueueSubscriptionResult` | `POST /sdk/queue-subscriptions/ensure` |
| `report_kafka_receipts_batch(receipts)` → `KafkaReceiptBatchResult` | `POST /events/kafka-receipts/batch` |

`TaskAckResult` carries `event_id`, `trace_id` and `dispatch_count` when the ACK emitted
an event. See [`examples/`](../../examples/README.md) for a complete collector → ETL / QA
pipeline.

## Kafka Event Consumer

Install the optional Kafka extra when consuming event subscriptions via Kafka:

```bash
pip install "coffee-scheduler-worker[kafka]"
```

With only `SCHEDULER_URL` and `SCHEDULER_TOKEN`, `KafkaEventConsumer` pulls connection
credentials and active subscriptions from the platform, polls `config_version` for hot
reloads, filters targeted `rerun` / `shared` headers, retries transient failures before
committing offsets, micro-batches consumption receipts back to the scheduler, and supports
downstream DAG emission via `await ctx.emit_event(...)`.

### Concurrency Modes

`KafkaEventConsumer` accepts two mutually exclusive concurrency parameters:

- `concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"`
- `consumer_instances: int = 1` (must be `1` unless `concurrency_mode="multi_consumer"`)

| Mode | Behavior |
|---|---|
| `"per_partition"` (default) | Runs 1 `AIOKafkaConsumer` per subscription, polls batches via `getmany()`, processes different partitions concurrently via `asyncio.gather()`, keeps messages within each partition strictly sequential, and commits `{TopicPartition: OffsetAndMetadata(offset + 1, "")}` per partition. |
| `"multi_consumer"` | Starts `consumer_instances` independent `AIOKafkaConsumer` instances per `(group_id, topic, step)` subscription sharing the same `group_id` so Kafka distributes partitions across them. |
| `"serial"` | Preserves the single-consumer, single-coroutine `getone()` sequential loop. |

```python
consumer = KafkaEventConsumer(
    base_url=os.environ["SCHEDULER_URL"],
    token=os.environ["SCHEDULER_TOKEN"],
    concurrency_mode="per_partition",  # or "multi_consumer" with consumer_instances=3
    consumer_instances=1,
)
```

See [`examples/kafka_event_consumer.py`](../../examples/kafka_event_consumer.py).

## Agent Skill

To let AI coding agents in other repositories automatically follow `coffee_scheduler_worker` conventions (`WorkerApp`, `TaskRouter`, `SchedulerClient`, `KafkaEventConsumer`, idempotency, and `JobError` handling), install [`skills/coffee-scheduler-sdk`](skills/coffee-scheduler-sdk/SKILL.md):

```bash
# Global (all local projects)
ln -s /path/to/coffee-scheduler/sdk/python/skills/coffee-scheduler-sdk ~/.agents/skills/coffee-scheduler-sdk

# Or per-project
cp -r /path/to/coffee-scheduler/sdk/python/skills/coffee-scheduler-sdk <your-project>/.agents/skills/coffee-scheduler-sdk
```

## Publishing to PyPI (GitHub Actions)

The workflow [`.github/workflows/publish-python-sdk.yml`](../../.github/workflows/publish-python-sdk.yml)
publishes `coffee-scheduler-worker` to PyPI automatically via **Trusted Publishing (OIDC)**
whenever `sdk/python/**` changes on `main` (or when triggered manually via `workflow_dispatch`):

1. It checks `https://pypi.org/pypi/<name>/<version>/json` against `version` in `sdk/python/pyproject.toml`.
   If that version already exists on PyPI, the workflow skips publishing cleanly (bump `version` to release a new version).
2. Otherwise it runs `ruff check sdk/python/`, executes SDK tests, builds sdist + wheel, verifies with `twine check`, and publishes to the `pypi` GitHub Environment.

### One-Time PyPI & GitHub Setup
1. On PyPI (Account / Project → **Publishing**), add a **Trusted Publisher** (or Pending Publisher) with:
   - **Owner**: your GitHub org/username
   - **Repository**: `coffee-scheduler`
   - **Workflow name**: `publish-python-sdk.yml`
   - **Environment name**: `pypi`
2. In GitHub Repository → **Settings → Environments**, create an environment named `pypi` (optionally with required reviewers).
