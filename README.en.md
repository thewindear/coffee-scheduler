[简体中文](README.md) | English

# ☕ Coffee Scheduler

A high-throughput, pull-based asynchronous task scheduler built with Python, **Redis** (atomic Lua hot-path scheduling), and **MySQL** (daily RANGE-partitioned persistence). Ideal for distributed web scraping, asynchronous ETL pipelines, and scheduled workflows.

---

## ✨ Key Features

| Feature | Description |
|---|---|
| **Pull Model** | Workers actively pull tasks for natural load balancing without inbound webhooks |
| **Priority & Delayed Queues** | `0–9` priority levels (FIFO within each level) plus `delay_seconds` and `run_at_ms` scheduling |
| **Leases, Heartbeats & Anti-Split-Brain** | Monotonic `lease_generation` on every pull, `auto_renew` heartbeats, automatic lease reaping, and `409 Conflict` protection against stale ACKs |
| **Exponential Backoff & DLQ** | Automatic retries with exponential backoff; exhausted or non-retryable tasks enter `DEAD` / DLQ for single or batch replay |
| **Queue Task Retention & Cleanup** | Global 3-day default retention (`0` = never expire) with per-queue overrides, configurable `expire` (`EXPIRED` status) / `delete` (physical removal) actions, and atomic skipping of in-flight `RUNNING` tasks |
| **Multi-Stage Result Delivery (Task + Event)** | Supports autonomous event emission (`POST /api/v1/events`) and Worker ACK `emit_event`, dual Pull-queue and Kafka shared-topic delivery, per-event-type `kafka_partitions` with online expansion, `partition`/`offset` dispatch tracing, and step-level reruns |
| **Multi-Tenant Scoped RBAC** | Service identities, rotatable credentials, and grants scoped by `business_id`, `queue`, and `event_type` |
| **Zero-Restart Dynamic Config** | Hot-update queue defaults, pause/resume consumption, event type configs, and subscriptions |
| **Built-In Web Admin UI** | React 19 + TypeScript console in `web/`, served at `/` in single-container deployments with EN/ZH, timezone, and theme toggles |
| **Python Worker SDK** | Standalone `coffee_scheduler_worker` package with decorator-based multi-queue `WorkerApp` + `TaskRouter`, single-queue `Worker`, and zero-config `KafkaEventConsumer` |
| **Observability** | Prometheus `/metrics` endpoint and `X-Request-ID` structured logging with strict secret/payload redaction |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    P["Producers / Cron"] -->|"POST /api/v1/tasks"| API["Stateless FastAPI Gateway"]
    W["Worker Pool (Pull / Heartbeat / ACK / NACK)"] <-->|"Bearer Token"| API
    API <-->|"Atomic Lua Scripts"| R["Redis (Delay / Ready / Lease / DLQ)"]
    API <-->|"Sync / Async Flush"| M["MySQL (Daily RANGE Partitions)"]
    S["Scheduler Engine (Pump / Reaper / Retention / Cron / Flusher / Delivery)"] <--> R
    S --> M
```

---

## 🚀 3-Minute Quickstart

```bash
# 1. Start Redis 7.4 and MySQL 8.0
docker compose up -d

# 2. Install dependencies & run database migrations
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env && alembic upgrade head

# 3. Start the server (disable HTTPS check for local dev)
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --reload --host 127.0.0.1 --port 8000
```

Once running:
- **Web Admin UI**: http://127.0.0.1:8000
- **OpenAPI / Swagger**: http://127.0.0.1:8000/docs
- **Health Check**: http://127.0.0.1:8000/health

---

## 📚 Full Documentation (English / 中文)

Browse the complete handbook in [English Documentation Hub](docs/en/README.md) ([中文文档中心](docs/zh/README.md)):

| Chapter | English Guide | 中文教程 |
|---|---|---|
| **01. Quickstart** | [01-quickstart.md](docs/en/01-quickstart.md) | [01-quickstart.md](docs/zh/01-quickstart.md) |
| **02. Architecture & Core Concepts** | [02-architecture-and-concepts.md](docs/en/02-architecture-and-concepts.md) | [02-architecture-and-concepts.md](docs/zh/02-architecture-and-concepts.md) |
| **03. Service Onboarding, Credentials & RBAC** | [03-auth-and-rbac.md](docs/en/03-auth-and-rbac.md) | [03-auth-and-rbac.md](docs/zh/03-auth-and-rbac.md) |
| **04. Tutorial: Amazon Product Collection (10 Workers) + ETL** | [04-tutorial-amazon-etl-pipeline.md](docs/en/04-tutorial-amazon-etl-pipeline.md) | [04-tutorial-amazon-etl-pipeline.md](docs/zh/04-tutorial-amazon-etl-pipeline.md) |
| **05. Python Worker SDK & REST API Guide** | [05-sdk-and-api-guide.md](docs/en/05-sdk-and-api-guide.md) | [05-sdk-and-api-guide.md](docs/zh/05-sdk-and-api-guide.md) |
| **06. Web Admin UI Guide** | [06-web-admin-ui.md](docs/en/06-web-admin-ui.md) | [06-web-admin-ui.md](docs/zh/06-web-admin-ui.md) |
| **07. Production Deployment & Operations** | [07-deployment-and-operations.md](docs/en/07-deployment-and-operations.md) | [07-deployment-and-operations.md](docs/zh/07-deployment-and-operations.md) |

Additional resources:
- Multi-hop autonomous collector & ETL example: [examples/feed_pipeline.py](examples/feed_pipeline.py) ([examples/README.md](examples/README.md))
- Decorator-based multi-queue Worker example: [examples/worker_app.py](examples/worker_app.py)
- Zero-local-config Kafka event consumer example: [examples/kafka_event_consumer.py](examples/kafka_event_consumer.py)
- Python Worker SDK reference: [sdk/python/README.md](sdk/python/README.md)
- Managed Kafka note: When using cloud-managed Kafka that disables Admin API topic creation or partition expansion, set `KAFKA_AUTO_CREATE_TOPICS=false`. The scheduler skips Admin write calls, keeps read-only verification, and displays red notices in the Web UI with the exact topic name and partition count to pre-create.
- Concurrency benchmark: [scripts/bench_local.py](scripts/bench_local.py)
- End-to-end verification script: [scripts/test_amz_full_flow.py](scripts/test_amz_full_flow.py)

---

## 🧪 Testing & Linting

```bash
# Run full test suite (uses fakeredis + aiosqlite, no external services required)
pytest -q

# Lint
ruff check app/ tests/
```

---

## 📂 Project Layout

```text
coffee-scheduler/
├── app/                # FastAPI gateway, Lua scripts, scheduler engine, CLI (app.admin)
├── sdk/python/         # Standalone Python Worker SDK (coffee_scheduler_worker)
├── web/                # React 19 + TypeScript Admin UI
├── docs/               # Bilingual handbook (docs/zh/, docs/en/)
├── examples/           # Multi-subscriber end-to-end example
├── scripts/            # Benchmark & full-flow verification scripts
├── tests/              # Unit & API integration tests
├── e2e_tests/          # Full-stack acceptance tests
└── alembic/            # MySQL schema migrations
```

## 📄 License

MIT
