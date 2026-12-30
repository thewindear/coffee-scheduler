[简体中文](../zh/07-deployment-and-operations.md) | [English](07-deployment-and-operations.md)

# 07. Production Deployment & Operations

This chapter covers production high-availability topology, full environment configuration, benchmarking, observability, and troubleshooting.

---

## 1. Production Topology (Decoupled API & Scheduler)

Development mode defaults to `EMBEDDED_SCHEDULER=true`. **In production, run stateless API gateways separately from standalone Scheduler Engine nodes**:

```bash
# 1. Stateless API Gateways (scale horizontally)
EMBEDDED_SCHEDULER=false REQUIRE_HTTPS=true \
  uvicorn app.main:app --no-proxy-headers --host 0.0.0.0 --port 8000 --workers 4

# 2. Standalone Scheduler Engine (multi-replica supported via Redis leader election)
python -m app.worker_scheduler
```

> [!TIP]
> The root `Dockerfile` performs a multi-stage build (including `web/dist`) and can run either the API gateway or `python -m app.worker_scheduler` by overriding the container command.

---

## 2. Environment Variable Reference

### Service & Security
| Variable | Default | Description |
|---|---|---|
| `APP_ENV` | `dev` | Environment name |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | Listen host and port |
| `EMBEDDED_SCHEDULER` | `true` | Run scheduler loops inside the API process |
| `REQUIRE_HTTPS` | `true` | Enforce HTTPS (`false` for local plaintext dev) |
| `TRUSTED_PROXY_IPS` | `[]` | Trusted reverse proxy IP / CIDR list |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `LOG_FORMAT` | `text` | `text` or `json` |
| `WEB_DIST_DIR` | `web/dist` | Built frontend directory |

### Redis & MySQL
| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis connection URL |
| `REDIS_KEY_PREFIX` | `cs` | Key prefix |
| `DELAY_SHARD_COUNT` | `16` | Delay ZSET shard count |
| `MYSQL_DSN` | `mysql+asyncmy://root:...@127.0.0.1:3306/coffee_scheduler` | Async MySQL DSN |
| `DB_POOL_SIZE` / `DB_MAX_OVERFLOW` | `20` / `20` | SQLAlchemy pool size & overflow |

### Scheduler & Task Policy
| Variable | Default | Description |
|---|---|---|
| `PUMP_INTERVAL_MS` / `PUMP_BATCH_SIZE` | `50` / `200` | Delay Pump interval & batch size |
| `LEASE_REAP_INTERVAL_MS` | `500` | Lease Reaper interval |
| `CRON_SCAN_INTERVAL_MS` | `1000` | Cron Scanner interval |
| `FLUSHER_BATCH_SIZE` / `FLUSHER_FLUSH_INTERVAL_MS` | `500` / `100` | Async Flusher batch size & interval |
| `DEFAULT_MAX_RETRIES` / `DEFAULT_LEASE_SECONDS` | `3` / `60` | Global defaults (overridable per queue) |
| `RETRY_BASE_DELAY_MS` | `1000` | Exponential backoff base (ms) |
| `MAX_RECEIPT_BYTES` | `16384` | Maximum ACK/NACK body size (16KB) |
| `TASK_HASH_TTL_SECONDS` | `300` | Redis terminal tombstone TTL (seconds) |
| `DEFAULT_TASK_RETENTION_SECONDS` | `259200` | Global default queue task retention in seconds (3 days; `0` = never expire; overridable per queue via `task_retention_seconds`) |
| `DEFAULT_TASK_RETENTION_ACTION` | `expire` | Default MySQL action for expired tasks (`expire` marks `EXPIRED` / `delete` physically removes `task_records`; overridable per queue via `task_retention_action`) |
| `TASK_RETENTION_INTERVAL_MS` / `TASK_RETENTION_BATCH_SIZE` | `60000` / `200` | Background retention cleanup loop (`sched-retention`) interval (ms) & batch size limit |
| `DLQ_RECONCILE_INTERVAL_MS` / `DLQ_RECONCILE_MAX_SCAN_PER_QUEUE` | `300000` / `5000` | Background DLQ index reconciliation loop (`sched-dlq-reconcile`) interval (ms) & per-queue scan cap per tick |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | Idempotency key TTL (seconds) |
| `WORKER_HEARTBEAT_TTL_SECONDS` | `60` | Active worker window (seconds) |
| `PARTITION_PRECREATE_DAYS` / `MAX_QUERY_SPAN_DAYS` | `7` / `7` | Daily MySQL partition pre-creation & max query span |

### Kafka Event Delivery (Optional)
| Variable | Default | Description |
|---|---|---|
| `KAFKA_ENABLED` | `false` | Enable Kafka event publishing and SDK config distribution |
| `KAFKA_BOOTSTRAP_SERVERS` | `""` | Broker bootstrap servers for the scheduler producer |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Producer security protocol (`PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL`) |
| `KAFKA_SASL_MECHANISM` / `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | `None` | Producer SASL mechanism and credentials |
| `KAFKA_SSL_CA_PEM` | `None` | Producer TLS CA certificate content (PEM) |
| `KAFKA_AUTO_CREATE_TOPICS` | `true` | Auto-create missing topics on first Kafka subscription |
| `KAFKA_DEFAULT_PARTITIONS` / `KAFKA_DEFAULT_REPLICATION_FACTOR` | `3` / `1` | Default partitions (overridable per event type via `kafka_partitions`) and replication factor |
| `KAFKA_PUBLISH_INTERVAL_MS` | `100` | Background `EventKafkaOutbox` publish poll interval (ms) |
| `KAFKA_CONFIG_ENCRYPTION_KEY` | `""` | Fernet 32-byte base64 key for encrypting per-service Kafka credentials |

---

## 3. Benchmarking (`scripts/bench_local.py`)

```bash
# In-memory benchmark (FakeRedis + SQLite)
python -m scripts.bench_local --tasks 5000 --producers 16 --workers 16

# Real Redis + MySQL benchmark (use a test instance)
python -m scripts.bench_local --real --tasks 5000 --producers 16 --workers 16
```

---

## 4. Observability: Prometheus & Structured Logging

- **Prometheus**: Query `GET /metrics` with a token granted `metrics` for queue watermarks, Lua latencies, flush timings, and delivery counters.
- **Structured Logging**: Set `LOG_FORMAT=json` in production. Every request propagates `X-Request-ID`, and logs **strictly redact tokens, `payload`, and `receipt`**.

---

## 5. Historical Task Cleanup (`task_records`)

To prevent terminal task history from growing unbounded in MySQL `task_records`, the system provides a configurable daily cleanup engine persisted in `system_settings` (admin API: `/api/v1/admin/settings/task-cleanup`, UI: `/admin/settings`):

- **Defaults**: `enabled=false`, `retention_days=7`, `schedule_time="03:00"` (server local time `HH:MM`), `statuses=["SUCCEEDED", "EXPIRED"]`.
- **Mandatory protection**: Active statuses `DELAYED`, `READY`, and `RUNNING` can never be selected or deleted; only non-empty subsets of `{"SUCCEEDED", "EXPIRED", "DEAD"}` are accepted.
- **Execution strategy**:
  - **MySQL**: Reuses the partition maintenance advisory lock to inspect expired UTC partitions `pYYYYMMDD` (always keeping at least 1 partition). Clean partitions are dropped via `ALTER TABLE task_records DROP PARTITION` to reclaim `.ibd` disk space immediately; partitions with protected residuals are skipped and cleaned via batched `DELETE` within that day range.
  - **SQLite / non-partitioned DBs**: Deletes matching terminal rows older than the cutoff in batches.
- **At-most-once daily trigger**: The scheduler checks every minute and coordinates via Redis lock `{prefix}:lock:task_history_cleanup` plus `last_scheduled_date`. Manual triggers share the same lock and return `409 Conflict` when a run is already in progress.
- **Redis DLQ reconciliation**: When `DEAD` is included in `statuses` and partitions or rows are deleted, cleanup automatically triggers a Redis DLQ index reconciliation pass (`cs:dlq:{queue}`) to prune stale ghost IDs and keep `dlq_count` aligned with DLQ task details.

### Rollout & Emergency Rollback

1. **Migrate database**: Run `alembic upgrade head` (adds `system_settings` without altering existing large tables).
2. **Deploy app**: Roll out backend API / Scheduler and frontend assets. Auto-cleanup defaults to `enabled=false`, so no data is removed on deploy.
3. **Verify off-peak & enable**: Visit `/admin/settings`, click **Run now** during off-peak hours to verify dropped/skipped partitions, deleted rows, and duration, then enable automatic cleanup.
4. **Emergency rollback**: Toggle automatic cleanup off in `/admin/settings` (or `PATCH /api/v1/admin/settings/task-cleanup` with `enabled=false`). No schema rollback is required.

---

## 6. Historical Event Cleanup (`event_records` / `delivery_dispatches` / `event_kafka_outbox`)

The system reuses the `system_settings` table to persist event history cleanup policies (keys: `event_history_cleanup` and `event_history_cleanup_last_run`; admin API: `/api/v1/admin/settings/event-cleanup`; UI: `/admin/settings`). No database migration is required:

- **Defaults**: `enabled=false`, `retention_days=30`, `schedule_time="03:30"` (server local time `HH:MM`, staggered 30 minutes after task history cleanup).
- **Dependency-ordered batched deletion & protection** (default batch size 1000, each batch in its own short transaction):
  1. `event_kafka_outbox`: deletes only rows with `created_at < cutoff_utc` and `status = 'PUBLISHED'`; `PENDING` rows are always preserved.
  2. `delivery_dispatches`: deletes only rows with `created_at < cutoff_utc` and `status != 'PENDING'`; `PENDING` rows are always preserved.
  3. `event_records`: deletes only rows with `created_at < cutoff_utc` that have no remaining associated `delivery_dispatches` or `event_kafka_outbox` rows. Events still referenced by `PENDING` or recent rerun child rows are preserved and counted in `skipped_event_rows`.
- **At-most-once daily trigger**: The scheduler checks every minute and coordinates via Redis lock `{prefix}:lock:event_history_cleanup` plus `last_scheduled_date`. Manual triggers share the same lock and return `409 Conflict` when a run is already in progress.

### Rollout & Emergency Rollback

1. **Deploy app**: Roll out backend API / Scheduler and frontend assets (reuses `system_settings`; no migration needed). Auto-cleanup defaults to `enabled=false`.
2. **Verify off-peak & enable**: Visit `/admin/settings`, click **Run now** on the **Event History Cleanup** card during off-peak hours to check deleted outbox/dispatch/event counts, skipped events, and duration, then enable automatic cleanup.
3. **Emergency rollback**: Toggle automatic cleanup off in `/admin/settings` (or `PATCH /api/v1/admin/settings/event-cleanup` with `enabled=false`).

---

## 7. DLQ Auto-Retry

The system reuses the `system_settings` table to persist DLQ auto-retry policies (keys: `dlq_auto_retry` and `dlq_auto_retry_last_run`; admin API: `/api/v1/admin/settings/dlq-auto-retry`; UI: `/admin/settings`). No additional settings table is required:

- **Prerequisite**: Apply the migration that adds `task_records.dlq_retry_count` (`alembic upgrade head`, introduced by `dlq-retry-count`).
- **Defaults**: `enabled=false`, `schedule_time="04:00"` (server local time `HH:MM`), `max_dlq_retries=3`, `excluded_queues=[]`.
- **Execution & skip rules**:
  - Automatically skips queues with `paused=true` (`skipped_paused_queues`) and queues listed in `excluded_queues` (`skipped_excluded_queues`).
  - Snapshots each eligible queue's Redis DLQ `task_id` list and deduplicates with `seen_ids` so tasks that fail immediately cannot cause an infinite retry loop.
  - Skips tasks with `dlq_retry_count >= max_dlq_retries` (`skipped_max_retries_count`) and retries all remaining `DEAD` tasks (no per-run cap or error-code filter), incrementing `dlq_retry_count` on each retry. Manual retries remain unrestricted.
- **At-most-once daily trigger**: The scheduler checks every minute and coordinates via Redis lock `{prefix}:lock:dlq_auto_retry` plus `last_scheduled_date`. Manual triggers share the same lock and return `409 Conflict` when a run is already in progress.

### Rollout & Emergency Rollback

1. **Migrate & deploy**: Ensure the `task_records.dlq_retry_count` migration is applied (`0017_add_task_dlq_retry_count.py`; because `task_records` is daily-partitioned in MySQL, confirm MySQL 8.0+ on large tables so `ADD COLUMN ... DEFAULT 0` uses `ALGORITHM=INSTANT`), then roll out backend API / Scheduler and frontend assets. Auto-retry defaults to `enabled=false`.
2. **Verify off-peak & enable**: Configure `max_dlq_retries` and `excluded_queues` in the **DLQ Auto-Retry** card at `/admin/settings`, click **Run now** during off-peak hours to check processed/skipped queues, retried tasks, and skipped max-retry counts, then enable automatic retry.
3. **Emergency rollback**: Toggle automatic retry off in `/admin/settings` (or `PATCH /api/v1/admin/settings/dlq-auto-retry` with `enabled=false`).

---

## 8. Troubleshooting FAQ

| Symptom / Status | Likely Cause | Resolution |
|---|---|---|
| `401 Unauthorized` | Invalid/revoked token or missing `Bearer ` prefix | Check `/api/v1/admin/services/{name}/credentials` to verify `revoked=false` |
| `403 Forbidden` | Missing grant or mismatched scope; or plaintext HTTP when `REQUIRE_HTTPS=true` | Check grants; verify `TRUSTED_PROXY_IPS` and `--no-proxy-headers` behind TLS proxies |
| `409 Conflict` on ACK | Lease expired, reclaimed by Lease Reaper, and `lease_generation` incremented | Increase `lease_seconds` or enable `Worker(..., auto_renew=True)` |
| `413 Payload Too Large` on ACK | Receipt body exceeds `MAX_RECEIPT_BYTES` (16KB) | Store large outputs in OSS/S3 and pass URIs via `artifacts` |
| `pull` always returns `[]` | Queue is `paused=true` or tasks are still `DELAYED` | Check `GET /api/v1/admin/queues/{queue}` and resume via `PATCH` |
| History query rejected for span | Time range exceeds `MAX_QUERY_SPAN_DAYS` (default 7 days) | Narrow `start_time`/`end_time` and paginate with `next_cursor` |

---

- Previous: [06. Web Admin UI Guide](./06-web-admin-ui.md)
- Index: [Handbook Index](./README.md)
