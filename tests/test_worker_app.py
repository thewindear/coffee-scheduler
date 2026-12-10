import asyncio
import os
import socket
from collections import defaultdict
from typing import Any

import httpx
import pytest
from coffee_scheduler_worker import (
    EmitEvent,
    JobError,
    SchedulerClient,
    Task,
    TaskAckResult,
    TaskNackResult,
    TaskRouter,
    WorkerApp,
)


class _FakeClient:
    """Minimal in-memory SchedulerClient double for unit testing WorkerApp."""

    def __init__(self) -> None:
        self.queues: dict[str, list[Task]] = defaultdict(list)
        self.pull_calls: list[tuple[str, str, int]] = []
        self.acks: list[tuple[str, str, dict[str, Any] | None, EmitEvent | None]] = []
        self.nacks: list[tuple[str, str, str, str, bool]] = []
        self.closed = False
        self.fail_pull_on: dict[str, Exception] = {}

    async def pull(self, queue: str, worker_id: str, batch_size: int = 1) -> list[Task]:
        self.pull_calls.append((queue, worker_id, batch_size))
        if queue in self.fail_pull_on:
            raise self.fail_pull_on[queue]
        items = self.queues[queue][:batch_size]
        del self.queues[queue][:batch_size]
        return items

    async def ack(
        self,
        task: Task,
        worker_id: str,
        *,
        duration_ms: int | None = None,
        receipt: dict[str, Any] | None = None,
        emit_event: EmitEvent | None = None,
    ) -> TaskAckResult:
        self.acks.append((task.task_id, worker_id, receipt, emit_event))
        return TaskAckResult(
            task_id=task.task_id,
            status="SUCCEEDED",
            event_id="evt-1" if emit_event else None,
            trace_id=task.trace_id,
            dispatch_count=1 if emit_event else None,
        )

    async def nack(
        self,
        task: Task,
        worker_id: str,
        *,
        error_code: str,
        error_message: str,
        retryable: bool = True,
    ) -> TaskNackResult:
        self.nacks.append((task.task_id, worker_id, error_code, error_message, retryable))
        return TaskNackResult(
            task_id=task.task_id,
            outcome="FAILED",
            retry_count=0,
            next_run_at_ms=None,
        )

    async def aclose(self) -> None:
        self.closed = True


def _make_task(task_id: str, queue: str, *, payload: dict[str, Any] | None = None) -> Task:
    return Task(
        task_id=task_id,
        queue=queue,
        lease_generation=1,
        lease_expire_at_ms=9_999_999_999_999,
        payload=payload or {"ok": True},
        trace_id=f"trace-{task_id}",
    )


async def test_worker_app_init_and_client_ownership():
    with pytest.raises(ValueError, match="client"):
        WorkerApp()
    with pytest.raises(ValueError, match="client"):
        WorkerApp(base_url="http://127.0.0.1:8000")
    with pytest.raises(ValueError, match="worker_id"):
        WorkerApp(base_url="http://127.0.0.1:8000", token="tok", worker_id="  ")

    async with WorkerApp(base_url="http://127.0.0.1:8000", token="tok") as owned_app:
        assert owned_app.worker_id == f"{socket.gethostname()}-{os.getpid()}"
        assert isinstance(owned_app.client, SchedulerClient)
        assert not owned_app.client._http.is_closed
    assert owned_app.client._http.is_closed

    external = _FakeClient()
    async with WorkerApp(client=external, worker_id="custom-w1") as injected_app:  # type: ignore[arg-type]
        assert injected_app.worker_id == "custom-w1"
        assert injected_app.client is external
    assert not external.closed


async def test_decorator_rejects_sync_and_returns_original_function():
    app = WorkerApp(client=_FakeClient())  # type: ignore[arg-type]
    router = TaskRouter()

    def sync_fn(task: Task) -> None:
        return None

    with pytest.raises(TypeError, match="async def"):
        app.task("q.sync")(sync_fn)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="async def"):
        router.task("q.sync")(sync_fn)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="async def"):
        app.add_task("q.sync", sync_fn)  # type: ignore[arg-type]

    async def original(task: Task) -> dict[str, Any]:
        return {"echo": task.payload["x"]}

    decorated = router.task("q.async")(original)
    assert decorated is original
    assert await decorated(_make_task("t1", "q.async", payload={"x": 42})) == {"echo": 42}


def test_duplicate_queue_rejection_and_atomic_include_router():
    app = WorkerApp(client=_FakeClient())  # type: ignore[arg-type]

    @app.task("q.a")
    async def handle_a(task: Task) -> None:
        return None

    with pytest.raises(ValueError, match="q.a"):

        @app.task("q.a")
        async def handle_a_dup(task: Task) -> None:
            return None

    router = TaskRouter()

    @router.task("q.b")
    async def handle_b(task: Task) -> None:
        return None

    with pytest.raises(ValueError, match="q.b"):

        @router.task("q.b")
        async def handle_b_dup(task: Task) -> None:
            return None

    @router.task("q.a")
    async def handle_a_conflict(task: Task) -> None:
        return None

    # Conflict on q.a must reject atomically without partially registering q.b
    with pytest.raises(ValueError, match="q.a"):
        app.include_router(router)
    assert app.queues == ("q.a",)


def test_three_tier_config_inheritance_and_explicit_none_override():
    app = WorkerApp(
        client=_FakeClient(),  # type: ignore[arg-type]
        worker_id="app-worker",
        capacity=2,
        poll_interval=0.25,
        auto_renew=True,
        extend_seconds=45,
        execution_timeout=30,
    )
    router = TaskRouter(
        capacity=4,
        execution_timeout=60,
        extend_seconds=90,
    )

    @router.task("q.inherited")
    async def inherited(task: Task) -> None:
        return None

    @router.task(
        "q.overridden",
        worker_id="q-worker",
        capacity=8,
        auto_renew=False,
        extend_seconds=None,
        execution_timeout=None,
    )
    async def overridden(task: Task) -> None:
        return None

    app.include_router(router)

    w_inherited, _ = app._workers["q.inherited"]
    assert w_inherited.worker_id == "app-worker"
    assert w_inherited.capacity == 4
    assert w_inherited.poll_interval == 0.25
    assert w_inherited.auto_renew is True
    assert w_inherited.extend_seconds == 90
    assert w_inherited.execution_timeout == 60

    w_overridden, _ = app._workers["q.overridden"]
    assert w_overridden.worker_id == "q-worker"
    assert w_overridden.capacity == 8
    assert w_overridden.poll_interval == 0.25
    assert w_overridden.auto_renew is False
    assert w_overridden.extend_seconds is None
    assert w_overridden.execution_timeout is None


async def test_run_once_and_empty_run_error():
    client = _FakeClient()
    app = WorkerApp(client=client, worker_id="w-once")  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="No task handlers"):
        await app.run(install_signal_handlers=False)

    @app.task("q.one")
    async def handle_one(task: Task) -> dict[str, Any]:
        return {"got": task.task_id}

    with pytest.raises(KeyError, match="q.missing"):
        await app.run_once("q.missing")

    assert await app.run_once("q.one") is None

    client.queues["q.one"].append(_make_task("t-1", "q.one"))
    result = await app.run_once("q.one")
    assert isinstance(result, TaskAckResult)
    assert result.task_id == "t-1"
    assert client.acks == [("t-1", "w-once", {"got": "t-1"}, None)]


async def test_multi_queue_concurrency_emit_event_and_nack():
    client = _FakeClient()
    app = WorkerApp(
        client=client,  # type: ignore[arg-type]
        worker_id="w-multi",
        poll_interval=0.01,
    )
    active_inspect = 0
    max_inspect = 0
    all_done = asyncio.Event()

    @app.task("docs.inspect", capacity=2)
    async def inspect_doc(task: Task) -> EmitEvent:
        nonlocal active_inspect, max_inspect
        active_inspect += 1
        max_inspect = max(max_inspect, active_inspect)
        try:
            await asyncio.sleep(0.03)
            return EmitEvent("docs.inspected", summary={"id": task.task_id})
        finally:
            active_inspect -= 1

    @app.task("docs.archive", capacity=1)
    async def archive_doc(task: Task) -> dict[str, Any]:
        if task.payload.get("bad"):
            raise JobError("BAD_DOC", "corrupted", retryable=False)
        all_done.set()
        return {"archived": True}

    client.queues["docs.inspect"].extend(
        [_make_task("i1", "docs.inspect"), _make_task("i2", "docs.inspect"), _make_task("i3", "docs.inspect")]
    )
    client.queues["docs.archive"].extend(
        [
            _make_task("a1", "docs.archive", payload={"bad": True}),
            _make_task("a2", "docs.archive", payload={"bad": False}),
        ]
    )

    runner = asyncio.create_task(app.run(install_signal_handlers=False))
    await asyncio.wait_for(all_done.wait(), timeout=2.0)
    # Wait briefly for remaining inspect tasks to ACK
    for _ in range(50):
        if len(client.acks) >= 4:
            break
        await asyncio.sleep(0.02)
    app.stop()
    await asyncio.wait_for(runner, timeout=2.0)

    assert max_inspect == 2
    assert len(client.acks) == 4
    assert any(
        tid == "i1" and emit is not None and emit.event_type == "docs.inspected"
        for tid, _, _, emit in client.acks
    )
    assert client.nacks == [("a1", "w-multi", "BAD_DOC", "corrupted", False)]


async def test_graceful_shutdown_waits_for_inflight_and_respects_timeout():
    client = _FakeClient()
    app = WorkerApp(client=client, worker_id="w-graceful", poll_interval=0.01)  # type: ignore[arg-type]
    started = asyncio.Event()
    release = asyncio.Event()

    @app.task("q.slow")
    async def slow(task: Task) -> dict[str, Any]:
        started.set()
        await release.wait()
        return {"finished": True}

    client.queues["q.slow"].append(_make_task("t-slow", "q.slow"))
    runner = asyncio.create_task(app.run(install_signal_handlers=False, shutdown_timeout=2.0))
    await asyncio.wait_for(started.wait(), timeout=1.0)

    pulls_before_stop = len(client.pull_calls)
    app.stop()
    await asyncio.sleep(0.03)
    assert not runner.done()
    assert len(client.pull_calls) == pulls_before_stop

    release.set()
    await asyncio.wait_for(runner, timeout=1.0)
    assert client.acks == [("t-slow", "w-graceful", {"finished": True}, None)]
    assert not client.closed  # injected client is not closed

    # Now test shutdown_timeout cancelling a stuck task
    client2 = _FakeClient()
    app2 = WorkerApp(client=client2, worker_id="w-timeout", poll_interval=0.01)  # type: ignore[arg-type]
    started2 = asyncio.Event()
    cancelled2 = asyncio.Event()

    @app2.task("q.stuck")
    async def stuck(task: Task) -> None:
        started2.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled2.set()
            raise

    client2.queues["q.stuck"].append(_make_task("t-stuck", "q.stuck"))
    runner2 = asyncio.create_task(app2.run(install_signal_handlers=False, shutdown_timeout=0.05))
    await asyncio.wait_for(started2.wait(), timeout=1.0)
    app2.stop()
    await asyncio.wait_for(runner2, timeout=1.0)
    assert cancelled2.is_set()
    assert client2.acks == []


async def test_fail_fast_stops_other_queues_and_propagates_error():
    client = _FakeClient()
    req = httpx.Request("POST", "http://test/api/v1/tasks/pull")
    resp = httpx.Response(401, request=req, json={"detail": "Unauthorized"})
    client.fail_pull_on["q.auth_fail"] = httpx.HTTPStatusError(
        "401 Unauthorized", request=req, response=resp
    )

    app = WorkerApp(client=client, worker_id="w-ff", poll_interval=0.01)  # type: ignore[arg-type]

    @app.task("q.auth_fail")
    async def handle_fail(task: Task) -> None:
        return None

    @app.task("q.healthy")
    async def handle_healthy(task: Task) -> None:
        return None

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await asyncio.wait_for(app.run(install_signal_handlers=False), timeout=1.0)
    assert exc_info.value.response.status_code == 401
    pulls_after_error = len(client.pull_calls)
    await asyncio.sleep(0.05)
    assert len(client.pull_calls) == pulls_after_error
