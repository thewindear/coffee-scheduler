[简体中文](../zh/06-web-admin-ui.md) | [English](06-web-admin-ui.md)

# 06. Web Admin UI Guide

The `web/` directory provides a built-in management console built with `React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + shadcn/ui + TanStack Router/Query/Table`, served directly at `/` by FastAPI in single-container deployments.

---

## 1. Authentication & RBAC-Aware UI

- Open `http://<host>:<port>/` and sign in with any Bearer Token issued via `python -m app.admin issue <service>` or the **Services & Access** page.
- The UI calls `GET /api/v1/auth/me` to inspect `administrator` and `grants`, dynamically showing or hiding menus and actions according to your permissions.
- The top bar includes **English / 简体中文 switcher**, **Local / UTC timezone toggle**, **Light / Dark theme toggle**, and **configurable auto-polling**.

---

## 2. Core Modules

| Route | Module | Capabilities |
|---|---|---|
| `/` | **Overview Dashboard** | Queue watermarks, success/failure breakdown, delivery backlog, and active worker summary |
| `/tasks` | **Task Center** | Filter by `queue`, `status` (including `EXPIRED`), `worker_id`, `business_id`, `trace_id`, and time range with cursor pagination; submit tasks by `queue`; open the detail drawer for Payload, Receipt, `trace_id`/`trigger_event_id`/`depth`, and multi-hop trace timeline |
| `/events` | **Event Center** | Browse autonomous and task-emitted events; manually emit test events; open the event detail drawer to inspect `summary`, `artifacts`, downstream `deliveries` (showing Kafka topic, group, and `P{partition} · offset {offset}`), and trigger step-level reruns |
| `/dlq` | **Dead Letter Queue** | Inspect `DEAD` tasks and trigger **Retry Selected**, **Retry Top N** (limit <= 500), or single-queue **Retry All** with a confirmation dialog showing queue name and total DLQ count (gated by `dlq_retry`, unrestricted by auto-retry limits); admins see `dlq_retry_count / max_dlq_retries` with a visual badge for tasks at or above the auto-retry limit |
| `/queues` | **Queue Management** | View registered and **unmanaged active queues** (Ready / Running / DLQ / Workers) and effective retention policies; admins can register/adopt queues, set `default_max_retries`, `default_lease_seconds`, task retention (`task_retention_seconds`, days/hours or `0` for never expire), and expiry action (`expire` / `delete`), pause/resume consumption, and safely delete (`409` if backlogged or referenced) |
| `/workers` | **Workers Monitor** | Inspect recently active workers by service and queue, last-seen IP, and heartbeat window |
| `/cron-jobs` | **Cron Jobs** | Create/edit/toggle Cron rules with **human-readable descriptions** and **next 5 trigger previews** |
| `/admin/event-types` | **Event Types** | Dynamically configure `business_id + event_type` (no queue binding), `kafka_topic` and `kafka_partitions` (`1..128`, online expansion on existing topics, shrink rejected), retention, and `e2e_timeout_seconds` without restarts |
| `/admin/subscriptions` | **Subscriptions** | Create, disable, and re-enable downstream subscriptions bound to an `event_type` (supporting `queue` and `kafka` delivery modes plus `kafka_group_id`) |
| `/admin/services` | **Services & Access** | Manage services, bind encrypted per-service Kafka consumer configs, issue/rotate/revoke credentials (one-time copy prompt), and add/remove grants with self-lockout and last-admin protection |
| `/admin/settings` | **System Settings** | Admin-only; configure global **Task History Cleanup** (enable toggle, retention days, daily local run time `HH:MM`, eligible terminal statuses `SUCCEEDED`/`EXPIRED`/`DEAD` with `DELAYED`/`READY`/`RUNNING` always protected), **Event History Cleanup** (enable toggle, retention days, daily local run time `HH:MM`, dependency-ordered batched cleanup protecting `PENDING` and referenced events), and **DLQ Auto-Retry** (enable toggle, daily local run time `HH:MM`, global `max_dlq_retries`, `excluded_queues`), inspect last run summaries, and trigger manual runs with confirmation |

---

## 3. Frontend Development & Production Build

### Development Mode (HMR)

From `web/` (Node.js 20 / 22 recommended; automatically proxies `/api`, `/health`, and `/metrics` to `127.0.0.1:8000`):

```bash
cd web
npm install
npm run dev
# Open http://localhost:5173
```

### Production Build (Single-Container Hosting)

```bash
cd web
npm run typecheck && npm run build
```

Outputs to `web/dist/`. When `WEB_DIST_DIR=web/dist` contains `index.html`, FastAPI automatically serves it at `/` with SPA fallback (integrated into the multi-stage `Dockerfile`).

---

- Previous: [05. Python Worker SDK & REST API Guide](./05-sdk-and-api-guide.md)
- Next: [07. Production Deployment & Operations](./07-deployment-and-operations.md)
