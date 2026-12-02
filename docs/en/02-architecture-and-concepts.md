[简体中文](../zh/02-architecture-and-concepts.md) | [English](02-architecture-and-concepts.md)

# 02. Architecture & Core Concepts

This chapter explains Coffee Scheduler's pull-based architecture, dual-store design, `task_kind` semantics, task lifecycle state machine, and reliability guarantees.

---

## 1. Pull-Based Architecture

Coffee Scheduler uses a **Pull model**: instead of pushing HTTP webhooks to workers, workers actively poll `/api/v1/tasks/pull`. This provides natural load balancing, effortless horizontal scaling, and firewall-friendly worker deployments.

```mermaid
flowchart LR
    P["Producers / Cron"] -->|"POST /api/v1/tasks"| API["Stateless FastAPI Gateway"]
    W["Worker Pool (Pull / Heartbeat / ACK / NACK)"] <-->|"HTTP + Bearer Token"| API
    API <-->|"Atomic Lua Scripts (Hot Path)"| R["Redis (Delay / Ready / Lease / DLQ)"]
    API <-->|"Sync / Async Flush"| M["MySQL (Daily RANGE Partitions + Configs)"]
    S["Scheduler Engine"] -->|"Delay Pump"| R
    S -->|"Lease Reaper"| R
    S -->|"Cron Scanner"| R
    S -->|"Async Flusher"| M
    S -->|"Result Delivery"| M
```

### Why Redis + MySQL?

- **Redis (Hot Path)**: Every high-frequency scheduling transition (`enqueue`, `pull`, `heartbeat`, `ack`, `nack`, `pump`, `reap_lease`) executes atomically inside **Redis Lua scripts** with sub-millisecond latency.
- **MySQL (Persistent Store)**: `task_records` uses **daily RANGE partitioning + UUIDv7** for automatic partition pruning. Normal tasks flush asynchronously via `Async Flusher`, while delivery-pipeline tasks sync key state transitions directly for end-to-end auditability.

### Redis Key Layout

| Key | Type | Purpose |
|---|---|---|
| `cs:task:{task_id}` | Hash | Holds minimal scheduling fields while active; prunes `payload`/`receipt` upon `SUCCEEDED`/`DEAD` and keeps a compact tombstone (default TTL 300s), falling back to MySQL for full details |
| `cs:idemp:{key}` | String | Idempotency deduplication key (`SET NX EX`) |
| `cs:delay:{shard}` | ZSET | Delayed tasks (`score = run_at_ms`), 16 shards by default |
| `cs:ready:{queue}` | ZSET | Priority-ordered ready queue |
| `cs:lease:{queue}` | ZSET | Active leases (`score = lease_expire_at_ms`) |
| `cs:dlq:{queue}` | List | Dead-letter queue holding `DEAD` task IDs |
| `cs:queue_cfg:{queue}` | Hash | Runtime queue config cache (`paused`, `default_max_retries`, `default_lease_seconds`) |

---

## 2. Three Task Kinds: `normal`, `source`, `processing`

| Dimension | `normal` | `source` | `processing` |
|---|---|---|---|
| **How Created** | `POST /api/v1/tasks` with **`queue`** | `POST /api/v1/tasks` with **`task_type`** (delivery enabled) | **Automatically dispatched** by the scheduler when a `source` task ACKs |
| **Typical Use Case** | Standalone async jobs (emails, one-off crawls) | Upstream collection/compute jobs (e.g., `amz.collect.product`) | Downstream ETL/load/notification jobs (e.g., `etl-amz` `clean-and-load`) |
| **Payload** | User-defined JSON | Raw upstream input (e.g., ASIN, URL) | Auto-wrapped upstream ACK output: `summary`, `artifacts`, `step`, `source_task_id`, `completion_id` |
| **ACK Output** | Optional `summary` / `artifacts` | `summary` + `artifacts`, triggers downstream dispatch (`dispatch_count`) | `processing_result` receipt; does not fan out further |
| **Persistence** | Batched via `Async Flusher` | Synced to MySQL at key transitions for lineage tracking | Synced to MySQL, linked via `source_task_id` & `completion_id` |
| **Rerun / Retry** | `POST /tasks/{id}/retry` (from DLQ) | `POST /tasks/{id}/rerun` (re-executes upstream source task) | `POST /tasks/{source_id}/deliveries/{svc}/{step}/rerun` (replays saved result without re-scraping) |

> [!IMPORTANT]
> When submitting a task, provide **either** `queue` **or** `task_type` — never both (`422` validation error).

---

## 3. Task Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> DELAYED: "delay_seconds > 0 or future run_at_ms"
    [*] --> READY: "Immediate execution"
    DELAYED --> READY: "Delay Pump moves due tasks"
    READY --> RUNNING: "Worker Pulls & acquires lease"
    RUNNING --> SUCCEEDED: "Worker ACK (validates lease_generation)"
    RUNNING --> DELAYED: "Worker NACK (retryable=true & retries left)"
    RUNNING --> DELAYED: "Lease Reaper reclaims expired lease"
    RUNNING --> DEAD: "NACK (retryable=false) or retries exhausted"
    DEAD --> READY: "Manual single retry or DLQ batch retry"
```

---

## 4. Core Scheduling Mechanisms

- **Priority Queue (0–9)**: `0` (lowest) to `9` (highest), default `5`. Higher priority tasks are pulled first; same-priority tasks are FIFO.
- **Delayed & Scheduled Delivery**: Use `delay_seconds` (relative) or `run_at_ms` (absolute Unix ms). Tasks wait in `cs:delay:{shard}` until **Delay Pump** (default every `50ms`) moves them to `cs:ready:{queue}`.
- **Idempotency (`idempotency_key`)**: Duplicate submissions within `IDEMPOTENCY_TTL_SECONDS` (default 24h) return the existing `task_id` with `deduplicated: true`.
- **Leases & `lease_generation`**: Every `pull` assigns `lease_expire_at_ms` and increments `lease_generation` (`1` on first pull). Long-running tasks renew via `/heartbeat` (or `Worker(..., auto_renew=True)`). If a lease expires and another worker re-pulls (`lease_generation=2`), a stale ACK with `lease_generation=1` is rejected with **`409 Conflict`**.
- **Exponential Backoff & DLQ**: Retryable failures re-enter `DELAYED` with `RETRY_BASE_DELAY_MS * 2^(retry_count - 1)`. Exhausted retries or `retryable=false` move the task to `DEAD` and push its ID onto `cs:dlq:{queue}`.

---

- Previous: [01. Quickstart](./01-quickstart.md)
- Next: [03. Service Onboarding, Credentials & RBAC](./03-auth-and-rbac.md)
