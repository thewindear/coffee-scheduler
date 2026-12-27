[简体中文](../zh/03-auth-and-rbac.md) | [English](03-auth-and-rbac.md)

# 03. Service Onboarding, Credentials & RBAC

Coffee Scheduler enforces multi-tenant RBAC across all business, admin, and `/metrics` endpoints via `Authorization: Bearer <token>` (only `/health` is unauthenticated).

---

## 1. Identity Model: Service, Credential, Grant

```mermaid
flowchart LR
    S["ServiceIdentity<br/>service_name, business_id, administrator"] --> C["ServiceCredential<br/>credential_id, token_hash, revoked"]
    S --> G["ServiceGrant<br/>operation, business_id, queue, event_type"]
```

- **ServiceIdentity**: Represents a microservice or operator account (e.g., `amz-dispatcher`, `collect-amz`, `etl-amz`, `ops`). May have a default `business_id` and `administrator=true`.
- **ServiceCredential**: A service can hold multiple active credentials for **zero-downtime rotation**. Plaintext tokens are shown only once at `issue`/`rotate` time; only hashes are stored.
- **ServiceGrant**: Authorizes an `operation` scoped by `business_id`, `queue`, and/or `event_type`. Omitting a scope field (`""`) matches all values in that dimension.

---

## 2. Operations & Scope Matrix

| Operation | Description | Supported Scopes |
|---|---|---|
| `submit` | Submit tasks to a queue | `business_id`, `queue` |
| `event_emit` | Emit events autonomously or via `emit_event` on task ACK | `business_id`, `event_type` |
| `pull` | Pull tasks, send heartbeats, ACK, and NACK | `business_id`, `queue` |
| `task_read` | Read task details, lists, events, traces, deliveries, and artifacts | `business_id`, `queue`, `event_type` |
| `task_retry` | Manually retry a single failed/dead task (also requires `task_read`) | `business_id`, `queue` |
| `task_rerun` | Rerun a downstream delivery step for an event (also requires `task_read`) | `business_id`, `queue`, `event_type` |
| `dlq_read` | Inspect dead-letter queue entries | `business_id`, `queue` |
| `dlq_retry` | Batch retry or retry all dead-letter queue entries in a queue (`/dlq/{queue}/retry`, `/dlq/{queue}/retry-all`) | `business_id`, `queue` |
| `monitor` | Read queue stats, delivery stats, and backlog | `business_id`, `queue` |
| `metrics` | Access `/metrics` Prometheus endpoint | Global |
| `cron_read` | List and inspect Cron rules | `business_id`, `queue` |
| `cron_manage` | Create, update, delete Cron rules (also checks `submit` on target queue) | `business_id`, `queue` |
| `administrator` (flag) | Full admin access: services/credentials/grants, queues, event types, subscriptions, active workers | Global |

---

## 3. Managing Services via CLI (`app.admin`)

Run in an environment with MySQL access:

```bash
# Create a service bound to business "amz"
python -m app.admin create-service collect-amz --business amz

# Grant pull access strictly on amz.collect.product
python -m app.admin grant collect-amz pull --business amz --queue amz.collect.product

# Issue a credential (token printed once)
python -m app.admin issue collect-amz

# List credentials, rotate, and revoke the old one
python -m app.admin list-credentials collect-amz
python -m app.admin rotate collect-amz
python -m app.admin revoke-credential <old_credential_id>

# Revoke a grant
python -m app.admin revoke-grant collect-amz pull --business amz --queue amz.collect.product
```

---

## 4. Admin API & Self-Lockout Protection

Authenticated admins can also manage services via `/api/v1/admin/services` or the Web UI ("Services & Access"):

- `GET /api/v1/admin/services` / `POST /api/v1/admin/services`
- `GET /api/v1/admin/services/{service_name}` / `PATCH` / `DELETE`
- `POST /api/v1/admin/services/{service_name}/credentials`
- `POST /api/v1/admin/services/{service_name}/credentials/{credential_id}/revoke`
- `POST /api/v1/admin/services/{service_name}/grants` & `grants/revoke`

Built-in safeguards:
1. Admins cannot revoke the credential currently authenticating their own session.
2. The last remaining `administrator` account cannot be demoted or deleted.
3. Services referenced by active subscriptions or Cron rules cannot be deleted until references are removed.

Use `GET /api/v1/auth/me` to introspect the current token's `service_name`, `credential_id`, `administrator` flag, and grants.

---

## 5. Transport Security (HTTPS & Trusted Proxies)

- Production defaults to `REQUIRE_HTTPS=true` (set `REQUIRE_HTTPS=false` only for local plaintext dev).
- When terminating TLS behind Nginx / Envoy / ALB:
  1. Set `TRUSTED_PROXY_IPS=["10.0.0.10","10.0.1.0/24"]` in `.env`.
  2. Start Uvicorn with `--no-proxy-headers` so the app validates `X-Forwarded-Proto` and client IPs strictly against `TRUSTED_PROXY_IPS`.

---

- Previous: [02. Architecture & Core Concepts](./02-architecture-and-concepts.md)
- Next: [04. End-to-End Tutorial: Amazon Product Collection & ETL Pipeline](./04-tutorial-amazon-etl-pipeline.md)
