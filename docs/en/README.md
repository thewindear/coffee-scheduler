[简体中文](../zh/README.md) | [English](README.md)

# Coffee Scheduler Official Handbook

Welcome to the **Coffee Scheduler** documentation hub! This handbook takes you step by step from local setup to production deployment, and from simple normal queues to multi-stage result delivery pipelines.

## Recommended Learning Path

| Chapter | Title | Audience | Key Topics |
|---|---|---|---|
| **01** | [Quickstart](./01-quickstart.md) | Everyone | Start Redis/MySQL, bootstrap services & tokens, submit and consume your first task, open the Web Admin UI |
| **02** | [Architecture & Core Concepts](./02-architecture-and-concepts.md) | Everyone | Pull-based architecture, Redis hot-path + MySQL daily partitions, unified `Task + Event` orthogonal model, lifecycle state machine, leases/retries/DLQ |
| **03** | [Service Onboarding, Credentials & RBAC](./03-auth-and-rbac.md) | Architects / Admins | Service/Credential/Grant model, 12 scoped operations + admin role, CLI & Admin API, rotation & self-lockout protection, HTTPS & proxies |
| **04** | [End-to-End Tutorial: Multi-Hop Collection & ETL Pipeline](./04-tutorial-amazon-etl-pipeline.md) | Developers | Autonomous event emission or task-triggered `emit_event` → multi-hop DAG fan-out, `trace_id` lineage, failure recovery & step reruns |
| **05** | [Python Worker SDK & REST API Guide](./05-sdk-and-api-guide.md) | Developers | `SchedulerClient` (`emit_event` / `get_trace`) & `Worker` (`EmitEvent`), auto-renew, timeouts, 16KB receipt limit & external artifacts, complete REST API reference |
| **06** | [Web Admin UI Guide](./06-web-admin-ui.md) | Operators / Admins | Overview, Task Center, Event Center & multi-hop trace timeline, step reruns, DLQ batch retry, Queue pause/adopt, Workers monitor, Cron preview, Event Types & Service RBAC |
| **07** | [Production Deployment & Operations](./07-deployment-and-operations.md) | Ops / SRE | Decoupled API & Scheduler topology, multi-stage Docker build, full env var reference, benchmarking, Prometheus metrics, structured logging & FAQ |

## Quick Links

- Repository Homepage: [README.en.md](../../README.en.md)
- One-Command Full-Flow Test Script: [scripts/test_amz_full_flow.py](../../scripts/test_amz_full_flow.py)
- Dual-Subscriber Document Example: [examples/README.md](../../examples/README.md)
