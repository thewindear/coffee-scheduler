[简体中文](../zh/04-tutorial-amazon-etl-pipeline.md) | [English](04-tutorial-amazon-etl-pipeline.md)

# 04. End-to-End Tutorial: Amazon Product Collection & ETL Pipeline

This chapter walks through a realistic distributed data pipeline using **Coffee Scheduler**:

- **Submission**: Tasks are submitted to `amz.collect.product` (`task_type="amz.collect.product"`) to scrape Amazon product pages.
- **Collection (`collect-amz`)**: **10 concurrent workers** (`collect-amz-w01` .. `collect-amz-w10`) pull tasks, auto-renew leases via heartbeats, attach raw snapshot artifacts, and ACK.
- **ETL (`etl-amz`)**: Subscribes to `amz.collect.product` completions. On ACK, Coffee Scheduler automatically dispatches a `processing` task to `amz.etl.product` (step `clean-and-load`), which `etl-amz` cleans and idempotently loads into SQLite.

---

## 1. End-to-End Data Flow

```mermaid
sequenceDiagram
    participant D as "amz-dispatcher (Producer)"
    participant S as "Coffee Scheduler"
    participant C as "collect-amz x10 (Scrapers)"
    participant E as "etl-amz x2 (ETL Consumers)"
    participant DB as "Target DB (SQLite / MySQL)"

    D->>S: "POST /tasks/batch (task_type=amz.collect.product)"
    Note over S: "Creates source tasks → enqueues into amz.collect.product"
    C->>S: "POST /tasks/pull (10 workers concurrently)"
    S-->>C: "Returns tasks + lease_generation=1"
    opt Long-running scrape
        C->>S: "POST /tasks/{id}/heartbeat (Worker auto_renew)"
    end
    C->>S: "POST /tasks/{id}/ack (summary + OSS artifacts)"
    Note over S: "Source SUCCEEDED → dispatches processing task to amz.etl.product"
    E->>S: "POST /tasks/pull (queue=amz.etl.product)"
    S-->>E: "Returns processing task (source_task_id, completion_id, summary, artifacts)"
    E->>DB: "Clean price/title → idempotent upsert by task_id"
    E->>S: "POST /tasks/{proc_id}/ack (processing_result)"
```

---

## 2. Step 1: Bootstrap Services, Queues, Task Type & Subscription

### 2.1 Create Services & Least-Privilege Grants

```bash
# Admin
python -m app.admin create-service amz-ops-admin --admin
python -m app.admin issue amz-ops-admin

# 1. Producer & troubleshooting service
python -m app.admin create-service amz-dispatcher --business amz
python -m app.admin grant amz-dispatcher submit --business amz
python -m app.admin grant amz-dispatcher task_read --business amz
python -m app.admin grant amz-dispatcher task_retry --business amz
python -m app.admin grant amz-dispatcher task_rerun --business amz
python -m app.admin grant amz-dispatcher cron_read --business amz
python -m app.admin grant amz-dispatcher cron_manage --business amz
python -m app.admin grant amz-dispatcher monitor --business amz
python -m app.admin issue amz-dispatcher

# 2. Collector service (restricted to pulling amz.collect.product)
python -m app.admin create-service collect-amz --business amz
python -m app.admin grant collect-amz pull --business amz --queue amz.collect.product
python -m app.admin issue collect-amz

# 3. ETL service (subscription auto-grants pull on amz.etl.product)
python -m app.admin create-service etl-amz --business amz
python -m app.admin grant etl-amz task_read --business amz
python -m app.admin issue etl-amz
```

Export the tokens as `AMZ_OPS_TOKEN`, `AMZ_DISPATCHER_TOKEN`, `COLLECT_AMZ_TOKEN`, and `ETL_AMZ_TOKEN`.

### 2.2 Register Queues, Task Type & Subscription (No Restart Required)

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.collect.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.etl.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

curl -sS -X PUT http://127.0.0.1:8000/api/v1/admin/task-types/amz/amz.collect.product \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.collect.product","delivery_enabled":true}'

curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/subscriptions \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"business_id":"amz","task_type":"amz.collect.product","recipient_service":"etl-amz","step":"clean-and-load","queue":"amz.etl.product"}'
```

---

## 3. Step 2: Batch Submit & Run 10 Concurrent Collectors

```python
import asyncio, os, random
from coffee_scheduler_worker import SchedulerClient, Task, Worker

def make_collect_handler(worker_id: str):
    async def handle_collect(task: Task) -> dict:
        asin = task.payload["asin"]
        await asyncio.sleep(3.2 if task.payload.get("simulate_slow") else random.uniform(0.15, 0.35))
        return {
            "summary": {
                "asin": asin,
                "title": f"  Amazon Product {asin}  ",
                "raw_price": "$37.99",
                "rating": 4.6,
                "worker_id": worker_id,
            },
            "artifacts": [
                {"storage": "oss", "uri": f"oss://amz-raw/{asin}.json", "meta": {"format": "json"}}
            ],
        }
    return handle_collect

async def run_10_collectors():
    async with SchedulerClient("http://127.0.0.1:8000", os.environ["COLLECT_AMZ_TOKEN"]) as client:
        workers = [
            Worker(
                client,
                queue="amz.collect.product",
                worker_id=f"collect-amz-w{i:02d}",
                capacity=1,
                poll_interval=0.1,
                auto_renew=True,
                extend_seconds=10,
            )
            for i in range(1, 11)
        ]
        await asyncio.gather(*(w.run(make_collect_handler(w.worker_id)) for w in workers))
```

---

## 4. Step 3: ETL Consumer Cleans & Idempotently Loads ACKed Results

Use `task.task_id` as the primary key (`ON CONFLICT(task_id) DO NOTHING`) so retries or worker restarts never create duplicate rows:

```python
import sqlite3
from pathlib import Path
from coffee_scheduler_worker import Task

def clean_and_load_etl(db_path: Path, task: Task) -> dict:
    summary = task.payload.get("summary") or {}
    artifacts = task.payload.get("artifacts") or []
    cleaned_price = float(str(summary["raw_price"]).replace("$", "").replace(",", "").strip())
    title = str(summary["title"]).strip()

    with sqlite3.connect(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO amz_products (
                task_id, source_task_id, completion_id, asin, title, price_usd, artifact_uri
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_id) DO NOTHING
            """,
            (
                task.task_id,
                task.source_task_id,
                task.completion_id,
                summary["asin"],
                title,
                cleaned_price,
                artifacts[0]["uri"] if artifacts else "",
            ),
        )
        conn.commit()
    return {"processing_result": {"inserted": cur.rowcount == 1, "asin": summary["asin"], "price_usd": cleaned_price}}
```

---

## 5. Step 4: Lineage Tracing, Recovery & Reruns

1. **Inspect Deliveries & Artifacts**:
   - `GET /api/v1/tasks/{source_task_id}/deliveries` shows `etl-amz / clean-and-load` (`status: DISPATCHED`, `processing_status: SUCCEEDED`, and `processing_task.processing_result`).
   - `GET /api/v1/tasks/{source_task_id}/artifacts` returns the attached OSS artifact references.
2. **Pause & Resume Consumption**:
   - `PATCH /api/v1/admin/queues/amz.collect.product` `{"paused": true}` immediately stops workers from pulling without losing queued tasks; set `{"paused": false}` to resume.
3. **Lease Reaper & Stale-Generation `409`**:
   - If a collector crashes, Lease Reaper reclaims the expired lease and increments `lease_generation`. Any late ACK carrying an older generation is rejected with `409 Conflict`.
4. **Retries & DLQ**:
   - Transient rate limits (`503`) can NACK with `retryable=true` for exponential backoff; permanent failures (`404`) can NACK with `retryable=false` to move straight to `DEAD` / DLQ for later `/retry` or `/dlq/{queue}/retry`.
5. **Two-Level Reruns**:
   - **ETL-only rerun (no re-scrape)**: `POST /api/v1/tasks/{source_task_id}/deliveries/etl-amz/clean-and-load/rerun` replays the stored summary & artifacts.
   - **Full source rerun**: `POST /api/v1/tasks/{source_task_id}/rerun` creates a linked new source task.

---

## 6. Run the Built-In Full-Flow Verification Script

Run [scripts/test_amz_full_flow.py](../../scripts/test_amz_full_flow.py) to execute all 7 verification phases automatically against a live local server:

```bash
# Terminal 1: Start server
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --host 127.0.0.1 --port 8000

# Terminal 2: Run full-flow verification
python scripts/test_amz_full_flow.py --url http://127.0.0.1:8000
```

---

- Previous: [03. Service Onboarding, Credentials & RBAC](./03-auth-and-rbac.md)
- Next: [05. Python Worker SDK & REST API Guide](./05-sdk-and-api-guide.md)
