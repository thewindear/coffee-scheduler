[简体中文](../zh/05-sdk-and-api-guide.md) | [English](05-sdk-and-api-guide.md)

# 05. Python Worker SDK & REST API Guide

This chapter covers the standalone Python Worker SDK (`coffee_scheduler_worker`), production worker best practices, and a complete REST API quick reference.

---

## 1. Installing the Python Worker SDK

The SDK lives in `sdk/python/` and depends only on `httpx`:

```bash
uv build --wheel sdk/python
pip install sdk/python/dist/coffee_scheduler_worker-0.1.0-py3-none-any.whl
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

---

## 3. `Worker` Runner & Best Practices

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
| `GET` | `/api/v1/events/{event_id}/deliveries` | Inspect event delivery lineage |
| `GET` | `/api/v1/events/{event_id}/artifacts` | Inspect event artifacts |
| `POST` | `/api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` | Rerun a downstream step from stored event results |
| `GET` | `/api/v1/traces/{trace_id}` | Inspect multi-hop events and tasks for a `trace_id` |
| `GET` | `/api/v1/deliveries/stats` | Delivery & processing statistics |
| `GET` | `/api/v1/deliveries/backlog` | Pending dispatch and downstream task backlog |

### DLQ, Monitoring & Cron
| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/dlq/{queue}` | List dead-letter tasks |
| `POST` | `/api/v1/dlq/{queue}/retry` | Batch retry DLQ tasks |
| `GET` | `/api/v1/queues` / `/api/v1/queues/{queue}/stats` | Real-time queue watermarks |
| `GET/POST/PATCH/DELETE` | `/api/v1/cron-jobs` | Cron rule CRUD |

### Admin Endpoints (`administrator=true`)
| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/admin/workers` | List recently active workers |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/queues` | Register/adopt queues, set defaults, pause/resume, safe delete |
| `GET/PUT/DELETE` | `/api/v1/admin/event-types` | Manage dynamic event type configs (decoupled from queues) |
| `GET/POST/PATCH` | `/api/v1/admin/subscriptions` | Manage downstream subscriptions (HTTP / Kafka) |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/services` | Manage services, credentials, and grants |

---

- Previous: [04. End-to-End Tutorial: Amazon Product Collection & ETL Pipeline](./04-tutorial-amazon-etl-pipeline.md)
- Next: [06. Web Admin UI Guide](./06-web-admin-ui.md)
