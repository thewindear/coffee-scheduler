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
| `await client.submit(**fields)` | Submit a `normal` task (`queue=...`) or `source` task (`task_type=...`) |
| `await client.pull(queue, worker_id, batch_size=1)` | Pull tasks and return `list[Task]` |
| `await client.heartbeat(task, worker_id, extend_seconds=None)` | Extend the active lease |
| `await client.ack(task, worker_id, summary=..., artifacts=..., extra=..., processing_result=..., duration_ms=..., attempts=3)` | ACK completion with automatic retries on transient network/5xx errors |
| `await client.nack(task, worker_id, error_code=..., error_message=..., retryable=True)` | Report failure |
| `await client.deliveries(task_id)` / `await client.artifacts(task_id)` | Inspect delivery lineage and artifact references |
| `await client.rerun_delivery(task_id, recipient_service, step, idempotency_key=...)` | Replay a downstream step using stored results |
| `await client.rerun(task_id, **fields)` | Rerun a source task |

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
3. **Idempotent downstream writes**: For `processing` tasks, key your database writes by `task.task_id` before ACKing.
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

### Deliveries & Reruns
| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/tasks/{task_id}/deliveries` | Inspect delivery lineage |
| `GET` | `/api/v1/tasks/{task_id}/artifacts` | Inspect task artifacts |
| `POST` | `/api/v1/tasks/{task_id}/deliveries/{recipient_service}/{step}/rerun` | Rerun a downstream step |
| `POST` | `/api/v1/tasks/{task_id}/rerun` | Rerun a source task |
| `GET` | `/api/v1/deliveries/stats` | Delivery & processing statistics |
| `GET` | `/api/v1/deliveries/backlog` | Source, dispatch, and processing backlog |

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
| `GET/PUT/DELETE` | `/api/v1/admin/task-types` | Manage dynamic task type routing |
| `GET/POST/PATCH` | `/api/v1/admin/subscriptions` | Manage downstream HTTP subscriptions |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/services` | Manage services, credentials, and grants |

---

- Previous: [04. End-to-End Tutorial: Amazon Product Collection & ETL Pipeline](./04-tutorial-amazon-etl-pipeline.md)
- Next: [06. Web Admin UI Guide](./06-web-admin-ui.md)
