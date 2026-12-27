[简体中文](../zh/05-sdk-and-api-guide.md) | [English](05-sdk-and-api-guide.md)

# 05. Python Worker SDK & REST API Guide

This chapter covers the standalone Python Worker SDK (`coffee_scheduler_worker`), production worker best practices, and a complete REST API quick reference.

---

## 1. Installing the Python Worker SDK

The SDK lives in `sdk/python/` and depends only on `httpx`:

```bash
uv build --wheel sdk/python
pip install sdk/python/dist/coffee_scheduler_worker-0.1.1-py3-none-any.whl
```

---

## 2. `SchedulerClient` Methods

`SchedulerClient(base_url, token, *, timeout=10)` wraps the async HTTP API:

| Method | Purpose |
|---|---|
| `await client.submit_task(**fields)` | Submit a task to a `queue` (alias `submit(...)`) |
| `await client.submit_tasks_batch(tasks)` | Batch submit tasks (up to 500) |
| `await client.emit_event(event_type, summary=..., artifacts=..., ...)` | Autonomously emit a single event (`POST /api/v1/events`) |
| `await client.emit_events_batch(events)` | Batch emit events in one transaction (up to 500) |
| `await client.pull(queue, worker_id, batch_size=1)` | Pull tasks and return `list[Task]` (with `trace_id`, `trigger_event_id`, `depth`, `step`, `artifacts`) |
| `await client.heartbeat(task, worker_id, extend_seconds=None)` | Extend the active lease |
| `await client.ack(task, worker_id, receipt=..., emit_event=..., duration_ms=..., attempts=3)` | ACK completion (optionally emitting a downstream event) with automatic retries on transient network/5xx errors |
| `await client.nack(task, worker_id, error_code=..., error_message=..., retryable=True)` | Report failure |
| `await client.get_event(event_id)` / `await client.get_event_deliveries(event_id)` | Inspect event details and downstream deliveries |
| `await client.get_trace(trace_id)` | Inspect full multi-hop events and tasks sharing `trace_id` |
| `await client.rerun_delivery(event_id, recipient_service, step, idempotency_key=...)` | Replay a downstream step using stored event results |
| `await client.get_kafka_config(version=...)` | Fetch service-level Kafka connection config and subscriptions (`None` on 304) |
| `await client.report_kafka_receipts_batch(receipts)` | Batch-report Kafka consumption receipts (`CONSUMED` / `FAILED`) |

---

## 3. `WorkerApp` / `TaskRouter` & `Worker` Runner

### Choosing Between `WorkerApp` and `Worker`
- **Multi-queue or modular services (recommended)**: Use `WorkerApp` + `TaskRouter` (`@app.task` / `@router.task`) for multi-queue concurrency, three-tier option inheritance, and graceful `SIGINT`/`SIGTERM` shutdown.
- **Low-level single-queue embedding**: Use `Worker(client, queue, worker_id, ...)` directly.

```python
from coffee_scheduler_worker import EmitEvent, Task, TaskRouter, WorkerApp

router = TaskRouter(auto_renew=True, execution_timeout=30)

@router.task("amz.collect.product", capacity=4)
async def collect_product(task: Task) -> EmitEvent:
    return EmitEvent("amz.product.collected", summary={"asin": task.payload["asin"]})

app = WorkerApp(
    base_url="http://127.0.0.1:8000",
    token="<service-token>",
    worker_id="collect-amz-w01",  # optional; defaults to "<hostname>-<pid>"
)
app.include_router(router)

# asyncio.run(app.run())
```

> Note: `capacity` sets the maximum concurrent `asyncio` coroutine slots for that queue in the single-threaded event loop (not threads or processes); handlers must be `async def`. See [examples/worker_app.py](../../examples/worker_app.py).

| Feature / Method | Behavior |
|---|---|
| `WorkerApp(client=\|base_url=, token=, ...)` | Accepts an injected `SchedulerClient` or `base_url` + `token` (auto-closed on exit); `worker_id` defaults to `f"{socket.gethostname()}-{os.getpid()}"` |
| Three-tier option inheritance | `@task(...)` / `@on_event(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` defaults; explicit `None` (e.g. `execution_timeout=None`) overrides upper-tier defaults |
| `@app.task` / `@router.task` / `include_router` | Returns the original function unchanged for direct unit testing; sync functions raise `TypeError`, duplicate queues or event keys (including router conflicts) raise `ValueError` atomically |
| `@app.on_event(event_type, *, business_id=None, step=None, ...)` | Binds handlers by event name without hardcoding generated subscription queue names; `run()` resolves them via `/api/v1/sdk/queue-subscriptions` only when event handlers are registered (zero requests for pure `@app.task` apps). On zero matches, `auto_subscribe=True` (default) calls `POST /api/v1/sdk/queue-subscriptions/ensure` to idempotently create a default Redis queue subscription (distinct queues per service for fan-out, shared queue across replicas of the same service for load balancing; existing Kafka/Webhook subscriptions fail with `409` -> `RuntimeError`). Set `auto_subscribe=False` for strict fail-fast `RuntimeError`. Ambiguous matches raise `RuntimeError`; queue collisions raise `ValueError`; disabled subscriptions warn and still drain |
| `await app.run(install_signal_handlers=True, shutdown_timeout=30.0)` | Handles `SIGINT`/`SIGTERM`, stops pulling new tasks and drains in-flight work up to `shutdown_timeout`; fails fast on non-transient errors (e.g. `401`/`403`) |
| `app.stop()` / `await app.run_once(queue)` / `await app.run_once_event(...)` | Triggers graceful drain, or pulls and executes one task for a registered queue or event handler (`KeyError` if unregistered) |

```python
worker = Worker(
    client,
    queue="amz.collect.product",
    worker_id="collect-amz-w01",
    capacity=4,              # Pulls only into available concurrency slots
    poll_interval=0.2,       # Idle polling interval (seconds)
    auto_renew=True,         # Renews at 1/3 of remaining lease time
    extend_seconds=30,       # Lease extension per heartbeat
    execution_timeout=120,   # Hard per-task timeout (seconds or callable(task) -> float)
)
```

### Production Recommendations
1. **Distinguish retryable vs. permanent errors**: Raise `JobError("RATE_LIMITED", "429", retryable=True)` or `JobError("INVALID_ASIN", "404", retryable=False)` inside your handler.
2. **Respect the 16KB receipt limit**: `MAX_RECEIPT_BYTES` defaults to `16384` (exceeding it returns `413`). Store large payloads (HTML, Parquet, JSON snapshots) in OSS/S3 and pass URIs in `artifacts`.
3. **Idempotent downstream writes**: For event-dispatched tasks, key your business database writes by `task.task_id` before ACKing; intermediate handlers can return `EmitEvent(...)` to emit the next hop in the same ACK transaction.
4. **Automatic cancellation on lost lease**: If a heartbeat returns `403`, `404`, or `409`, `Worker` cancels the running handler immediately and skips ACKing.

---

## 3.5 `KafkaEventConsumer` (Zero-Local-Config Kafka Consumption)

When consuming event subscriptions with `delivery_mode="kafka"`, install the optional extra:

```bash
pip install "coffee-scheduler-worker[kafka]"
```

With only `SCHEDULER_URL` and `SCHEDULER_TOKEN`, `KafkaEventConsumer` fetches encrypted Kafka connection credentials and active subscriptions from the platform, hot-reloads via `config_version`, filters targeted `rerun` / `shared` headers, supports downstream `await ctx.emit_event(...)`, and micro-batches consumption receipts back to the scheduler.

### Concurrency Modes

`KafkaEventConsumer` accepts two mutually exclusive parameters:

- `concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"`
- `consumer_instances: int = 1` (only `> 1` when `concurrency_mode="multi_consumer"`)

| Mode | Behavior |
|---|---|
| `"per_partition"` (default) | 1 `AIOKafkaConsumer` per subscription; polls batches with `getmany()`, processes partitions concurrently via `asyncio.gather()`, keeps intra-partition order strict, and commits `{TopicPartition: OffsetAndMetadata(offset + 1, "")}` per partition |
| `"multi_consumer"` | Starts `consumer_instances` independent `AIOKafkaConsumer` instances per `(group_id, topic, step)` sharing the same `group_id` |
| `"serial"` | Preserves the single-consumer, single-coroutine `getone()` sequential loop |

```python
consumer = KafkaEventConsumer(
    base_url="http://127.0.0.1:8000",
    token="<service-token>",
    concurrency_mode="per_partition",
    consumer_instances=1,
)
```

See [examples/kafka_event_consumer.py](../../examples/kafka_event_consumer.py).

---

## 4. REST API Quick Reference

### Tasks
| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/tasks` | Submit a single task |
| `POST` | `/api/v1/tasks/batch` | Batch submit (up to 500 tasks) |
| `POST` | `/api/v1/tasks/pull` | Pull tasks for a worker |
| `POST` | `/api/v1/tasks/{task_id}/heartbeat` | Extend task lease |
| `POST` | `/api/v1/tasks/{task_id}/ack` | Acknowledge completion |
| `POST` | `/api/v1/tasks/{task_id}/nack` | Report failure |
| `GET` | `/api/v1/tasks` | List tasks with filters & cursor pagination |
| `GET` | `/api/v1/tasks/{task_id}` | Get task detail and receipt |
| `POST` | `/api/v1/tasks/{task_id}/retry` | Retry a single task |

### Events, Deliveries & Traces
| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/events` | Autonomously emit a single event (supports `idempotency_key`) |
| `POST` | `/api/v1/events/batch` | Batch emit events in one transaction (up to 500) |
| `GET` | `/api/v1/events` | List events with cursor pagination |
| `GET` | `/api/v1/events/{event_id}` | Get event details |
| `GET` | `/api/v1/events/{event_id}/deliveries` | Inspect event delivery lineage (includes `kafka_partition` & `kafka_offset` for Kafka) |
| `GET` | `/api/v1/events/{event_id}/artifacts` | Inspect event artifacts |
| `POST` | `/api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` | Rerun a downstream step from stored event results |
| `POST` | `/api/v1/events/kafka-receipts/batch` | Batch-report Kafka consumption receipts from SDK |
| `GET` | `/api/v1/sdk/kafka-config` | Fetch service-level Kafka connection config and enabled subscriptions |
| `GET` | `/api/v1/sdk/queue-subscriptions` | Fetch service-level queue-mode event subscriptions (includes `enabled`, supports `version` / `304`) |
| `POST` | `/api/v1/sdk/queue-subscriptions/ensure` | Idempotently get or auto-create a default Redis queue subscription and `pull` grant for an enabled `EventType` (returns `409` if already configured as Kafka/Webhook) |
| `GET` | `/api/v1/traces/{trace_id}` | Inspect multi-hop events and tasks for a `trace_id` (includes `kafka_partition` & `kafka_offset`) |
| `GET` | `/api/v1/deliveries/stats` | Delivery & processing statistics |
| `GET` | `/api/v1/deliveries/backlog` | Pending dispatch and downstream task backlog |

### DLQ, Monitoring & Cron
| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/dlq/{queue}` | List dead-letter tasks |
| `POST` | `/api/v1/dlq/{queue}/retry` | Batch retry selected or top N DLQ tasks (limit <= 500) |
| `POST` | `/api/v1/dlq/{queue}/retry-all` | Snapshot-based batched retry of all visible DLQ tasks in a queue (`seen_ids` deduplication prevents infinite loops; returns `{queue, retried_count, skipped_count}`) |
| `GET` | `/api/v1/queues` / `/api/v1/queues/{queue}/stats` | Real-time queue watermarks |
| `GET/POST/PATCH/DELETE` | `/api/v1/cron-jobs` | Cron rule CRUD |

### Admin Endpoints (`administrator=true`)
| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/admin/workers` | List recently active workers |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/queues` | Register/adopt queues, set defaults, task retention policy (`task_retention_seconds` / `task_retention_action`), pause/resume, safe delete |
| `GET/PUT/DELETE` | `/api/v1/admin/event-types` | Manage dynamic event type configs (`kafka_topic`, `kafka_partitions` online expansion) |
| `GET/POST/PATCH` | `/api/v1/admin/subscriptions` | Manage downstream subscriptions (`queue` / `kafka` delivery modes) |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/services` | Manage services, credentials, and grants |
| `GET/PUT/DELETE` | `/api/v1/admin/services/{service}/kafka-config` | Bind/inspect/clear service-level Kafka consumer connection config |

---

- Previous: [04. End-to-End Tutorial: Amazon Product Collection & ETL Pipeline](./04-tutorial-amazon-etl-pipeline.md)
- Next: [06. Web Admin UI Guide](./06-web-admin-ui.md)
