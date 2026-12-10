# HTTP Queue Workers (`WorkerApp`, `TaskRouter`, `Worker`)

Prefer `WorkerApp` + `TaskRouter` for services consuming one or more queues. Use `Worker` directly only when embedding a low-level single-queue loop into custom lifecycle management.

## Multi-Queue Pattern (`WorkerApp` + `TaskRouter`)

```python
# routers/documents.py
from coffee_scheduler_worker import EmitEvent, JobError, Task, TaskRouter

router = TaskRouter(auto_renew=True, execution_timeout=30)


@router.task("documents.inspect", capacity=4)
async def inspect_document(task: Task) -> EmitEvent:
    title = task.payload.get("title")
    if not title:
        raise JobError("MISSING_TITLE", "title is required", retryable=False)
    # Commit idempotent business writes keyed by task.task_id before returning.
    return EmitEvent("document.inspected", summary={"title": title})


@router.task("documents.archive", capacity=2, execution_timeout=60)
async def archive_document(task: Task) -> dict:
    return {"archived": True, "task_id": task.task_id}
```

```python
# main.py
import asyncio
import os

from coffee_scheduler_worker import Task, WorkerApp
from routers.documents import router as documents_router

app = WorkerApp(
    base_url=os.environ["SCHEDULER_URL"],
    token=os.environ["SCHEDULER_TOKEN"],
    worker_id=os.environ.get("WORKER_ID"),  # optional; defaults to "<hostname>-<pid>"
)
app.include_router(documents_router)


@app.task("documents.notify", capacity=1)
async def notify(task: Task) -> None:
    return None


if __name__ == "__main__":
    asyncio.run(app.run())
```

## Configuration & Lifecycle Rules

- **Three-tier inheritance**: `worker_id`, `capacity`, `poll_interval`, `auto_renew`, `extend_seconds`, and `execution_timeout` resolve in order `@task(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` defaults. Passing `None` explicitly (e.g. `execution_timeout=None` or `extend_seconds=None`) overrides an upper-tier non-`None` default.
- **Client ownership**:
  - `WorkerApp(base_url=..., token=...)` creates and auto-closes its `SchedulerClient` when `run()` or `async with app:` exits.
  - `WorkerApp(client=existing_client)` reuses `existing_client` without closing it.
- **Registration contracts**:
  - Decorators return the original `async def` function unchanged for direct unit testing.
  - Sync `def` functions raise `TypeError` at registration.
  - Duplicate `queue` registrations (including conflicts in `include_router`) raise `ValueError` atomically.
  - Calling `app.run()` with no registered handlers raises `RuntimeError`; `app.run_once(queue)` raises `KeyError` for an unregistered queue.
- **Graceful shutdown & fail-fast**:
  - `await app.run(install_signal_handlers=True, shutdown_timeout=30.0)` stops pulling new tasks on `SIGINT`/`SIGTERM` or `app.stop()`, waits up to `shutdown_timeout` for in-flight tasks before cancelling stragglers.
  - Non-transient `pull` errors (e.g. HTTP `401`/`403`) fail fast: all other queues stop pulling and the exception propagates.

## Handler Return Contract (`resolve_result`)

| Return Value | ACK Behavior |
| --- | --- |
| `None` or `{}` | Complete task with no receipt and no event |
| Any other `dict` | Store dict as ACK `receipt` (<= 16KB); no event |
| `EmitEvent(...)` | Complete task and atomically emit downstream event |
| `{"receipt": {...}, "emit_event": EmitEvent \| {...}}` | Both receipt and downstream event (either key optional) |

Mixing `emit_event` with unknown keys in a dict NACKs as non-retryable `INVALID_RESULT`.

## Single-Queue Low-Level `Worker`

```python
async with SchedulerClient(os.environ["SCHEDULER_URL"], os.environ["SCHEDULER_TOKEN"]) as client:
    worker = Worker(client, "feed.etl", "etl-1", capacity=4, auto_renew=True, execution_timeout=120)
    await worker.run(clean)  # supports optional stop_event= and shutdown_timeout=
```

## Unit Test Template

```python
import pytest
from coffee_scheduler_worker import EmitEvent, JobError, Task


def make_task(payload: dict) -> Task:
    return Task(
        task_id="t-1",
        queue="documents.inspect",
        lease_generation=1,
        lease_expire_at_ms=9_999_999_999_999,
        payload=payload,
    )


async def test_inspect_document():
    result = await inspect_document(make_task({"title": "Report"}))
    assert isinstance(result, EmitEvent)
    assert result.event_type == "document.inspected"

    with pytest.raises(JobError) as exc_info:
        await inspect_document(make_task({}))
    assert exc_info.value.retryable is False
```
