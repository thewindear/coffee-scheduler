[简体中文](../zh/01-quickstart.md) | [English](01-quickstart.md)

# 01. Quickstart (Run Your First Task in 5 Minutes)

This chapter walks you through starting Coffee Scheduler locally, completing a full **submit → pull → ACK** cycle on a simple **`normal`** queue, and inspecting the result in the built-in Web Admin UI.

---

## 1. Prerequisites

- **Python** `3.12+` (`uv` or `python3 -m venv`)
- **Docker & Docker Compose** (for Redis 7.4 and MySQL 8.0)
- **Node.js** `20+` (only needed if you develop or rebuild the `web/` frontend)

---

## 2. Start Dependencies & Initialize

### 2.1 Start Redis and MySQL

From the repository root:

```bash
docker compose up -d
```

Default ports:
- **Redis**: `127.0.0.1:6379`
- **MySQL**: `127.0.0.1:3306` (default password in `docker-compose.yml`)

### 2.2 Install Python Dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 2.3 Configure Environment & Run Migrations

```bash
cp .env.example .env
# Adjust MYSQL_DSN / REDIS_URL in .env if needed
alembic upgrade head
```

---

## 3. Start the Scheduler Server

For local development, disable HTTPS enforcement (`REQUIRE_HTTPS=false`) and keep the embedded scheduler enabled (`EMBEDDED_SCHEDULER=true`):

```bash
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --reload --host 127.0.0.1 --port 8000
```

Verify the server is healthy:

```bash
curl -sS http://127.0.0.1:8000/health
# Expected: {"status":"ok"}
```

---

## 4. Bootstrap Services & Credentials

All business endpoints require a `Bearer Token`. Create three minimal service identities using the admin CLI:

```bash
# 1. Submitter: allowed to submit and read tasks on queue "crawl"
python -m app.admin create-service submitter
python -m app.admin grant submitter submit --queue crawl
python -m app.admin grant submitter task_read --queue crawl
python -m app.admin issue submitter

# 2. Worker: allowed to pull and ack/nack from queue "crawl"
python -m app.admin create-service crawler
python -m app.admin grant crawler pull --queue crawl
python -m app.admin issue crawler

# 3. Admin: full access to the Web UI and admin APIs
python -m app.admin create-service ops --admin
python -m app.admin issue ops
```

> [!TIP]
> Plaintext `token` values from `issue` are displayed **only once**. Export them as `SUBMIT_TOKEN`, `WORKER_TOKEN`, and `OPS_TOKEN`.

---

## 5. Submit & Consume Your First Task

### Option A: Using `curl`

**1) Submit a task to `crawl`:**

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/tasks \
  -H "Authorization: Bearer $SUBMIT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "payload": {"url": "https://example.com", "depth": 1},
    "priority": 7,
    "lease_seconds": 60
  }'
```

**2) Pull the task as a Worker:**

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/tasks/pull \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "crawler-node-01",
    "batch_size": 1
  }'
```

The response includes `task_id` and `lease_generation` (`1` on first pull).

**3) ACK completion:**

```bash
curl -sS -X POST "http://127.0.0.1:8000/api/v1/tasks/$TASK_ID/ack" \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "crawler-node-01",
    "lease_generation": 1,
    "duration_ms": 320,
    "summary": {"status_code": 200, "links": 12}
  }'
```

### Option B: Using the Python Worker SDK

Build and install the standalone SDK wheel:

```bash
uv build --wheel sdk/python
pip install sdk/python/dist/coffee_scheduler_worker-0.1.0-py3-none-any.whl
```

```python
import asyncio
import os
from coffee_scheduler_worker import SchedulerClient, Task, WorkerApp

BASE_URL = "http://127.0.0.1:8000"

async def main() -> None:
    async with SchedulerClient(BASE_URL, os.environ["SUBMIT_TOKEN"]) as submitter:
        res = await submitter.submit(
            queue="crawl",
            payload={"url": "https://example.com", "depth": 1},
            priority=7,
        )
        print("Submitted:", res)

    async with WorkerApp(
        base_url=BASE_URL,
        token=os.environ["WORKER_TOKEN"],
        worker_id="crawler-sdk-01",
    ) as app:
        @app.task("crawl", auto_renew=True)
        async def handle_crawl(task: Task) -> dict:
            url = task.payload["url"]
            print(f"Crawling {url} (task_id={task.task_id})")
            return {"summary": {"url": url, "status_code": 200}}

        receipt = await app.run_once("crawl")
        print("ACK receipt:", receipt)
        # In production daemon mode, call: await app.run()

asyncio.run(main())
```

> Tip: Alongside the decorator-based `WorkerApp`, the SDK also preserves the low-level single-queue `Worker` class; see [05. Python Worker SDK & REST API Guide](./05-sdk-and-api-guide.md).

---

## 6. Open the Web Admin UI

If `web/dist/index.html` is built, open in your browser:

- **Web Admin UI**: http://127.0.0.1:8000
- **OpenAPI Docs**: http://127.0.0.1:8000/docs

Sign in with `OPS_TOKEN` to inspect the completed `SUCCEEDED` task and its receipt in the Task Center.

---

- Index: [Handbook Index](./README.md)
- Next: [02. Architecture & Core Concepts](./02-architecture-and-concepts.md)
