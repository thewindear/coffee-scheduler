---
name: coffee-scheduler-sdk
description: Guide for integrating coffee-scheduler / coffee_scheduler_worker in Python projects. Use when creating HTTP queue workers (WorkerApp, TaskRouter, Worker), submitting tasks (submit_task, submit_tasks_batch), emitting events (emit_event, EmitEvent), or consuming Kafka event subscriptions (KafkaEventConsumer, EventContext).
---

# Coffee Scheduler Python SDK

Use this skill when writing or reviewing code that integrates `coffee_scheduler_worker`. Adapt to the target repository's existing directory structure instead of forcing a fixed scaffold.

## Branch Routing

Read only the reference file matching the task:

1. **HTTP queue workers** (`WorkerApp`, `TaskRouter`, `Worker`): [`references/worker-app.md`](references/worker-app.md)
2. **Task submission & event emission** (`SchedulerClient`, `EmitEvent`): [`references/producer-and-events.md`](references/producer-and-events.md)
3. **Kafka event subscriptions** (`KafkaEventConsumer`, `EventContext`): [`references/kafka-consumer.md`](references/kafka-consumer.md)

## Universal Invariants

- **Environment variables**: Read `SCHEDULER_URL`, `SCHEDULER_TOKEN`, and optional `WORKER_ID` from environment variables; keep tokens out of source code.
- **Async-only handlers**: Every task or event handler MUST be `async def`. `capacity` sets the maximum concurrent `asyncio` coroutine slots in the single-threaded event loop (isolate CPU-bound or blocking calls into subprocesses or separate worker processes).
- **Idempotent writes before ACK**: Key business writes by `task.task_id` (or `event_id + step` for Kafka) and commit before returning from the handler.
- **Receipt size budget**: Keep ACK receipts compact (<= 16KB `MAX_RECEIPT_BYTES`); store large payloads (HTML, Parquet, JSON snapshots) in OSS/S3 and pass URIs in `artifacts`.
- **Typed failure signaling**: Raise `JobError(code, message, retryable=True|False)` to distinguish transient retries from permanent DLQ failures.

## Completion Criteria

Before finishing any integration:
- Every registered handler is `async def`, handles idempotency, and classifies permanent vs. retryable failures with `JobError`.
- Unit tests cover each new handler (calling the decorated function directly and verifying return values / `EmitEvent` / `JobError` behavior).
