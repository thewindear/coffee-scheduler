[简体中文](../zh/02-architecture-and-concepts.md) | [English](02-architecture-and-concepts.md)

# 02. Architecture & Core Concepts

This chapter explains Coffee Scheduler's pull-based architecture, dual-store design, unified `Task + Event` orthogonal model, task lifecycle state machine, and reliability guarantees.

---

## 1. Pull-Based Architecture

Coffee Scheduler uses a **Pull model**: instead of pushing HTTP webhooks to workers, workers actively poll `/api/v1/tasks/pull`. This provides natural load balancing, effortless horizontal scaling, and firewall-friendly worker deployments.

```mermaid
flowchart LR
    P["Producers / Cron"] -->|"POST /api/v1/tasks"| API["Stateless FastAPI Gateway"]
    C["Autonomous Producers"] -->|"POST /api/v1/events(/batch)"| API
    W["Worker Pool (Pull / Heartbeat / ACK+emit_event / NACK)"] <-->|"HTTP + Bearer Token"| API
    API <-->|"Atomic Lua Scripts (Hot Path)"| R["Redis (Delay / Ready / Lease / DLQ)"]
    API <-->|"Sync / Async Flush"| M["MySQL (Daily RANGE Partitions + Events/Subscriptions)"]
    S["Scheduler Engine"] -->|"Delay Pump"| R
    S -->|"Lease Reaper"| R
    S -->|"Retention Cleaner"| R
    S -->|"Cron Scanner"| R
    S -->|"Async Flusher"| M
    S -->|"Delivery Dispatcher"| M
```

### Why Redis + MySQL?

- **Redis (Hot Path)**: Every high-frequency scheduling transition (`enqueue`, `pull`, `heartbeat`, `ack`, `nack`, `pump`, `reap_lease`, `expire_task`) executes atomically inside **Redis Lua scripts** with sub-millisecond latency.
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
| `cs:worker_activity:{queue_hash}:{worker_hash}` | String | Active worker heartbeat snapshot JSON (with `EX` TTL) |
| `cs:worker_index` | ZSET | Active worker key index (`score = expire_at_ms`) for O(active workers) queue/worker monitoring without full-keyspace `SCAN` |

---

## 2. Unified `Task + Event` Orthogonal Model

Coffee Scheduler decouples **task execution scheduling (`Task`)** from **business result propagation (`Event`)** into two orthogonal primitives, eliminating the legacy `normal` / `source` / `processing` split:

| Concept | Responsibility & Key Fields | How It Is Created |
|---|---|---|
| **Task (`task_records`)** | Unified executable unit sharing one lifecycle (`enqueue -> pull -> heartbeat -> ack/nack`, retries, DLQ, `lease_generation`). Carries lineage fields `trace_id`, `trigger_event_id`, `depth`, `step`, `recipient_service` | 1. Submitted directly to a `queue` via `POST /api/v1/tasks`<br/>2. Dispatched by the scheduler to a subscriber's `target_queue` when an event is emitted |
| **Event (`event_records`)** | Immutable business output event recording `event_id`, `event_type`, `business_id`, `trace_id`, `parent_event_id`, `source_task_id`, `depth`, `summary`, `artifacts`, `extra`, and `idempotency_key` | 1. **Autonomous emission**: `POST /api/v1/events` or `POST /api/v1/events/batch` (up to 500 per transaction)<br/>2. **Task ACK emission**: `POST /api/v1/tasks/{task_id}/ack` with optional `emit_event` |
| **EventTypeConfig (`event_type_configs`)** | Keyed by `(business_id, event_type)` with `enabled`, `kafka_topic`, `kafka_partitions`, `artifact_retention_seconds`, and `e2e_timeout_seconds` — **no queue binding required** | Hot-updated via `/api/v1/admin/event-types` or `python -m app.admin upsert-event-type` |
| **EventSubscription (`event_subscriptions`)** | Routes `(business_id, event_type, recipient_service, step)` to `target_queue` | Hot-updated via `/api/v1/admin/subscriptions` or `python -m app.admin open-subscription` |

> [!TIP]
> **Multi-Hop DAG & Loop Guard**: Any worker ACKing a task can emit a downstream event (inheriting `trace_id`, `parent_event_id = task.trigger_event_id`, `depth = task.depth + 1`), natively supporting arbitrary multi-hop pipelines while enforcing `MAX_EVENT_DEPTH` (default `8`) to prevent cycles. Individual downstream steps can be replayed via `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` using persisted `summary` and `artifacts`.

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
    DELAYED --> EXPIRED: "Exceeded retention (expire action)"
    READY --> EXPIRED: "Exceeded retention (expire action)"
    DEAD --> EXPIRED: "Exceeded retention (expire action)"
```

---

## 4. Core Scheduling Mechanisms

- **Priority Queue (0–9)**: `0` (lowest) to `9` (highest), default `5`. Higher priority tasks are pulled first; same-priority tasks are FIFO.
- **Delayed & Scheduled Delivery**: Use `delay_seconds` (relative) or `run_at_ms` (absolute Unix ms). Tasks wait in `cs:delay:{shard}` until **Delay Pump** (default every `50ms`) moves them to `cs:ready:{queue}`.
- **Idempotency (`idempotency_key`)**: Duplicate submissions within `IDEMPOTENCY_TTL_SECONDS` (default 24h) return the existing `task_id` with `deduplicated: true`.
- **Leases & `lease_generation`**: Every `pull` assigns `lease_expire_at_ms` and increments `lease_generation` (`1` on first pull). Long-running tasks renew via `/heartbeat` (or `Worker(..., auto_renew=True)`). If a lease expires and another worker re-pulls (`lease_generation=2`), a stale ACK with `lease_generation=1` is rejected with **`409 Conflict`**.
- **Exponential Backoff & DLQ**: Retryable failures re-enter `DELAYED` with `RETRY_BASE_DELAY_MS * 2^(retry_count - 1)`. Exhausted retries or `retryable=false` move the task to `DEAD` and push its ID onto `cs:dlq:{queue}`. `retry_count` tracks per-run worker retries and resets to `0` on retry, whereas `dlq_retry_count` tracks cumulative retries triggered from `DEAD` (persisted in MySQL `task_records` as the source of truth and left unchanged by manual `SUCCEEDED` reruns).
- **DLQ Index Self-Healing & Reconciliation**: `cs:dlq:{queue}` serves as a Redis index list of `DEAD` task IDs. Reading or retrying DLQ entries (including auto-retry) lazily prunes stale (404 / non-`DEAD` / cross-queue) and duplicate pointers, backed by the periodic `sched-dlq-reconcile` loop (default every 5 minutes with a distributed lock) and an automatic pass whenever historical task cleanup deletes `DEAD` records. Pruning uses an atomic Lua guard and never deletes real `DEAD` tasks.
- **Queue Task Retention & Auto-Cleanup**: Global default retention is **3 days (`259200s`)**, overridable per queue via `task_retention_seconds` (`0` = never expire) and `task_retention_action`:
  - `expire` (default): evicts Redis data and updates MySQL `task_records.status` to `EXPIRED` with a `RETENTION_EXPIRED` receipt for auditing.
  - `delete`: evicts Redis data and physically deletes overdue `task_records` rows in batches (preserving `event_records` and `delivery_dispatches`).
  - The background `sched-retention` loop uses atomic `app/lua/expire_task.lua` to clean overdue `READY` / `DELAYED` / `DEAD` tasks while strictly skipping in-flight `RUNNING` tasks.

---

- Previous: [01. Quickstart](./01-quickstart.md)
- Next: [03. Service Onboarding, Credentials & RBAC](./03-auth-and-rbac.md)
