import asyncio
import json
import time

import httpx
import pytest
from coffee_scheduler_worker import (
    EmitEvent,
    EventEmitItem,
    EventEmitResult,
    SchedulerClient,
    Task,
    TaskSubmitItem,
    Worker,
    resolve_result,
)

from app.core.access import Grant
from tests.conftest import seed_service


class ObservedTransport(httpx.AsyncBaseTransport):
    def __init__(self, app):
        self.asgi = httpx.ASGITransport(app=app)
        self.requests = []
        self.lose_ack = False

    async def handle_async_request(self, request):
        self.requests.append((request.url.path, await request.aread()))
        response = await self.asgi.handle_async_request(request)
        if self.lose_ack and request.url.path.endswith("/ack"):
            self.lose_ack = False
            assert response.status_code == 200
            raise httpx.ReadError("ACK response lost after commit", request=request)
        return response

    def bodies(self, suffix):
        return [json.loads(body) for path, body in self.requests if path.endswith(suffix)]


def sdk(app, http, transport):
    return SchedulerClient(
        "http://test", http.headers["Authorization"].split()[1], transport=transport
    )


def service_sdk(headers, transport):
    return SchedulerClient("http://test", headers["Authorization"].split()[1], transport=transport)


async def open_feed_pipeline(app, http, business="feeds"):
    """feed.raw -> etl-svc(clean) & qa-svc(inspect); feed.cleaned -> mart-svc(load)."""
    for event_type in ("feed.raw", "feed.cleaned"):
        response = await http.put(
            f"/api/v1/admin/event-types/{business}/{event_type}", json={"enabled": True}
        )
        assert response.status_code == 200
    _, collector = await seed_service(
        app,
        "feed-collector",
        business=business,
        grants=[Grant("event_emit", business, "", "feed.raw"), Grant("task_read", business)],
    )
    _, etl = await seed_service(
        app,
        "etl-svc",
        business=business,
        grants=[Grant("event_emit", business, "", "feed.cleaned")],
    )
    _, qa = await seed_service(app, "qa-svc", business=business)
    _, mart = await seed_service(app, "mart-svc", business=business)
    for event_type, service, step, queue in (
        ("feed.raw", "etl-svc", "clean", "feed.etl"),
        ("feed.raw", "qa-svc", "inspect", "feed.qa"),
        ("feed.cleaned", "mart-svc", "load", "feed.mart"),
    ):
        response = await http.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": business,
                "event_type": event_type,
                "recipient_service": service,
                "step": step,
                "queue": queue,
            },
        )
        assert response.status_code == 201
    return {"collector": collector, "etl": etl, "qa": qa, "mart": mart}


def test_resolve_result_contract():
    event = EmitEvent("feed.cleaned", summary={"rows": 3})
    assert resolve_result(None) == (None, None)
    assert resolve_result({}) == (None, None)
    assert resolve_result({"rows": 3}) == ({"rows": 3}, None)
    assert resolve_result({"summary": {"a": 1}}) == ({"summary": {"a": 1}}, None)
    assert resolve_result(event) == (None, event)
    assert resolve_result({"receipt": {"ok": True}}) == ({"ok": True}, None)
    assert resolve_result({"receipt": {"ok": True}, "emit_event": event}) == ({"ok": True}, event)
    assert resolve_result(
        {"emit_event": {"event_type": "feed.cleaned", "summary": {"rows": 3}}}
    ) == (
        None,
        event,
    )
    with pytest.raises(ValueError):
        resolve_result({"emit_event": event, "rows": 3})
    with pytest.raises(ValueError):
        resolve_result({"emit_event": {"event_type": "x", "unknown": 1}})
    with pytest.raises(TypeError):
        resolve_result(["not", "a", "mapping"])
    assert EmitEvent("x").to_payload() == {
        "event_type": "x",
        "summary": {},
        "artifacts": [],
        "extra": {},
    }
    with pytest.raises(ValueError, match="Unknown emit_event fields"):
        EmitEvent.from_value({"event_type": "x", "recipient_services": ["svc"]})
    assert EventEmitItem(
        "x", idempotency_key="k", producer_id="p"
    ).to_payload() == {
        "event_type": "x",
        "producer_id": "p",
        "idempotency_key": "k",
        "summary": {},
        "artifacts": [],
        "extra": {},
    }
    with pytest.raises(ValueError, match="Unknown event fields"):
        EventEmitItem.from_value({"event_type": "x", "recipient_services": ["svc"]})
    assert not hasattr(Task, "task_kind") and "task_kind" not in Task.__dataclass_fields__


async def test_emit_event_and_batch_bodies_idempotency_and_results(app_bundle):
    app, http, _, _ = app_bundle
    services = await open_feed_pipeline(app, http)
    transport = ObservedTransport(app)
    async with service_sdk(services["collector"], transport) as collector:
        first = await collector.emit_event(
            "feed.raw",
            summary={"item_id": "100"},
            artifacts=[{"storage": "oss", "uri": "oss://raw/100.json"}],
            extra={"platform": "app"},
            idempotency_key="item-100",
        )
        assert isinstance(first, EventEmitResult)
        assert first.event_type == "feed.raw" and first.business_id == "feeds"
        assert first.trace_id and first.depth == 0
        assert first.dispatch_count == 2 and first.deduplicated is False
        (body,) = transport.bodies("/events")
        assert body == {
            "event_type": "feed.raw",
            "idempotency_key": "item-100",
            "summary": {"item_id": "100"},
            "artifacts": [{"storage": "oss", "uri": "oss://raw/100.json"}],
            "extra": {"platform": "app"},
        }

        replay = await collector.emit_event(
            "feed.raw",
            summary={"item_id": "100"},
            artifacts=[{"storage": "oss", "uri": "oss://raw/100.json"}],
            extra={"platform": "app"},
            idempotency_key="item-100",
        )
        assert replay.deduplicated is True and replay.event_id == first.event_id
        with pytest.raises(httpx.HTTPStatusError) as conflict:
            await collector.emit_event(
                "feed.raw", summary={"item_id": "other"}, idempotency_key="item-100"
            )
        assert conflict.value.response.status_code == 409

        results = await collector.emit_events_batch(
            [
                EventEmitItem("feed.raw", summary={"item_id": "101"}, idempotency_key="item-101"),
                {"event_type": "feed.raw", "summary": {"item_id": "102"}},
                {
                    "event_type": "feed.raw",
                    "summary": {"item_id": "100"},
                    "artifacts": [{"storage": "oss", "uri": "oss://raw/100.json"}],
                    "extra": {"platform": "app"},
                    "idempotency_key": "item-100",
                },
            ]
        )
        (batch_body,) = transport.bodies("/events/batch")
        assert [event["summary"]["item_id"] for event in batch_body["events"]] == [
            "101",
            "102",
            "100",
        ]
        assert "idempotency_key" not in batch_body["events"][1]
        assert all(isinstance(result, EventEmitResult) for result in results)
        assert [result.deduplicated for result in results] == [False, False, True]
        assert results[2].event_id == first.event_id
        assert [result.dispatch_count for result in results[:2]] == [2, 2]
        assert len({result.trace_id for result in results}) == 3

        with pytest.raises(ValueError):
            await collector.emit_events_batch([{"event_type": "feed.raw", "bogus": 1}])

        detail = await collector.get_event(results[0].event_id)
        assert detail["trace_id"] == results[0].trace_id
        assert detail["idempotency_key"] == "item-101"
        assert await app.state.delivery_dispatcher.dispatch_once() == 6
        deliveries = await collector.get_event_deliveries(results[0].event_id)
        assert {item["recipient_service"] for item in deliveries["deliveries"]} == {
            "etl-svc",
            "qa-svc",
        }
        artifacts = await collector.get_event_artifacts(first.event_id)
        assert artifacts["artifacts"][0]["uri"] == "oss://raw/100.json"
        async with sdk(app, http, transport) as admin:
            rerun = await admin.rerun_event_delivery(
                first.event_id, "etl-svc", "clean", idempotency_key="rerun-1"
            )
        assert rerun["event_id"] == first.event_id and rerun["deduplicated"] is False


async def test_worker_multihop_emits_on_ack_and_terminal_consumer_does_not(app_bundle):
    app, http, _, _ = app_bundle
    services = await open_feed_pipeline(app, http)
    transport = ObservedTransport(app)
    async with (
        service_sdk(services["collector"], transport) as collector,
        service_sdk(services["etl"], transport) as etl,
        service_sdk(services["qa"], transport) as qa,
        service_sdk(services["mart"], transport) as mart,
    ):
        raw = await collector.emit_event(
            "feed.raw",
            summary={"item_id": "7"},
            artifacts=[{"storage": "oss", "uri": "oss://raw/7.json"}],
        )
        assert await app.state.delivery_dispatcher.dispatch_once() == 2

        seen: dict[str, Task] = {}

        async def clean(task: Task):
            seen["etl"] = task
            return EmitEvent(
                "feed.cleaned",
                summary={"rows": 3},
                artifacts=[{"storage": "oss", "uri": "oss://clean/7.parquet"}],
            )

        async def inspect(task: Task):
            seen["qa"] = task
            return {"passed": True}

        async def load(task: Task):
            seen["mart"] = task
            return {"receipt": {"loaded": 3}}

        (etl_task,) = await etl.pull("feed.etl", "etl-1")
        cleaned = await Worker(etl, "feed.etl", "etl-1").execute(etl_task, clean)
        (qa_task,) = await qa.pull("feed.qa", "qa-1")
        inspected = await Worker(qa, "feed.qa", "qa-1").execute(qa_task, inspect)

        task = seen["etl"]
        assert task.trace_id == raw.trace_id and task.trigger_event_id == raw.event_id
        assert task.depth == 1 and task.step == "clean" and task.recipient_service == "etl-svc"
        assert task.artifacts[0]["uri"] == "oss://raw/7.json"
        assert seen["qa"].trigger_event_id == raw.event_id and seen["qa"].step == "inspect"

        assert cleaned.status == "SUCCEEDED"
        assert cleaned.event_id and cleaned.trace_id == raw.trace_id
        assert cleaned.dispatch_count == 1
        assert inspected.status == "SUCCEEDED"
        assert inspected.event_id is None and inspected.dispatch_count == 0

        etl_ack, qa_ack = transport.bodies("/ack")
        assert etl_ack["emit_event"] == {
            "event_type": "feed.cleaned",
            "summary": {"rows": 3},
            "artifacts": [{"storage": "oss", "uri": "oss://clean/7.parquet"}],
            "extra": {},
        }
        assert "receipt" not in etl_ack
        assert "emit_event" not in qa_ack and qa_ack["receipt"] == {"passed": True}
        assert etl_ack["lease_generation"] == etl_task.lease_generation

        assert await app.state.delivery_dispatcher.dispatch_once() == 1
        (mart_task,) = await mart.pull("feed.mart", "mart-1")
        loaded = await Worker(mart, "feed.mart", "mart-1").execute(mart_task, load)
        assert loaded.status == "SUCCEEDED" and loaded.event_id is None
        assert seen["mart"].trigger_event_id == cleaned.event_id
        assert seen["mart"].trace_id == raw.trace_id and seen["mart"].depth == 2
        assert seen["mart"].artifacts[0]["uri"] == "oss://clean/7.parquet"

        trace = await collector.get_trace(raw.trace_id)
        assert [event["event_type"] for event in trace["events"]] == ["feed.raw", "feed.cleaned"]
        assert len(trace["tasks"]) == 3 and len(trace["dispatches"]) == 3
        detail = await collector.get_task(mart_task.task_id)
        assert detail["receipt"]["receipt"] == {"loaded": 3}


async def test_lost_ack_response_with_emit_event_is_replayed_once(app_bundle):
    app, http, _, _ = app_bundle
    services = await open_feed_pipeline(app, http)
    transport = ObservedTransport(app)
    async with (
        service_sdk(services["collector"], transport) as collector,
        service_sdk(services["etl"], transport) as etl,
    ):
        raw = await collector.emit_event("feed.raw", summary={"item_id": "lost"})
        assert await app.state.delivery_dispatcher.dispatch_once() == 2
        (task,) = await etl.pull("feed.etl", "etl-1")

        async def clean(job):
            return EmitEvent("feed.cleaned", summary={"rows": 1})

        transport.lose_ack = True
        result = await Worker(etl, "feed.etl", "etl-1").execute(task, clean)
        assert result.status == "SUCCEEDED" and result.replayed is True
        first, second = transport.bodies("/ack")
        assert first == second and first["emit_event"]["event_type"] == "feed.cleaned"
        trace = await collector.get_trace(raw.trace_id)
        assert [event["event_type"] for event in trace["events"]] == ["feed.raw", "feed.cleaned"]
        if result.event_id is not None:
            assert result.event_id == trace["events"][1]["event_id"]


async def test_worker_nacks_rejected_emit_event_without_retry(app_bundle):
    app, http, _, _ = app_bundle
    app.state.settings.max_event_depth = 1
    services = await open_feed_pipeline(app, http)
    transport = ObservedTransport(app)
    async with (
        service_sdk(services["collector"], transport) as collector,
        service_sdk(services["etl"], transport) as etl,
    ):
        await collector.emit_event("feed.raw", summary={"item_id": "loop"})
        assert await app.state.delivery_dispatcher.dispatch_once() == 2

        async def clean(task: Task):
            return {
                "receipt": {"rows": 1},
                "emit_event": {"event_type": "feed.cleaned", "summary": {"rows": 1}},
            }

        (task,) = await etl.pull("feed.etl", "etl-1")
        result = await Worker(etl, "feed.etl", "etl-1").execute(task, clean)
        assert result.outcome == "DEAD"
        (ack,) = transport.bodies("/ack")
        assert ack["receipt"] == {"rows": 1} and ack["emit_event"]["event_type"] == "feed.cleaned"
        (nack,) = transport.bodies("/nack")
        assert nack["error_code"] == "EMIT_EVENT_REJECTED" and nack["retryable"] is False
        assert "depth" in nack["error_message"]


async def test_invalid_handler_result_is_nacked_permanently(app_bundle):
    app, http, _, _ = app_bundle
    transport = ObservedTransport(app)
    async with sdk(app, http, transport) as scheduler:
        await scheduler.submit_task("invalid", max_retries=3)
        (task,) = await scheduler.pull("invalid", "w-1")

        async def handler(job):
            return {"emit_event": {"event_type": "x"}, "summary": {}}

        result = await Worker(scheduler, "invalid", "w-1").execute(task, handler)
        assert result.outcome == "DEAD"
        (nack,) = transport.bodies("/nack")
        assert nack["error_code"] == "INVALID_RESULT" and nack["retryable"] is False
        assert not transport.bodies("/ack")


async def test_submit_task_and_batch_are_queue_only(app_bundle):
    app, http, _, _ = app_bundle
    transport = ObservedTransport(app)
    async with sdk(app, http, transport) as scheduler:
        single = await scheduler.submit_task(
            "plain", {"n": 0}, priority=7, idempotency_key="plain-0"
        )
        assert single.queue == "plain" and single.deduplicated is False and single.trace_id
        (body,) = transport.bodies("/tasks")
        assert body == {
            "queue": "plain",
            "payload": {"n": 0},
            "priority": 7,
            "idempotency_key": "plain-0",
        }

        batch = await scheduler.submit_tasks_batch(
            [
                TaskSubmitItem("plain", {"n": 1}),
                {"queue": "plain", "payload": {"n": 2}, "lease_seconds": 30},
                {
                    "queue": "plain",
                    "payload": {"n": 0},
                    "priority": 7,
                    "idempotency_key": "plain-0",
                },
            ]
        )
        assert [item.deduplicated for item in batch] == [False, False, True]
        assert batch[2].task_id == single.task_id
        (batch_body,) = transport.bodies("/tasks/batch")
        assert batch_body["tasks"][0] == {"queue": "plain", "payload": {"n": 1}}
        with pytest.raises(ValueError):
            await scheduler.submit_tasks_batch([{"task_type": "legacy"}])

        pulled = await scheduler.pull("plain", "w-1", batch_size=10)
        assert len(pulled) == 3
        assert all(task.depth == 0 and task.trigger_event_id is None for task in pulled)


async def test_fixed_lease_15_minutes_and_lost_ack_response(app_bundle, monkeypatch):
    app, http, _, _ = app_bundle
    transport = ObservedTransport(app)
    now_ms = [int(time.time() * 1000)]
    monkeypatch.setattr("app.services.dispatcher._now_ms", lambda: now_ms[0])
    start = now_ms[0]
    async with sdk(app, http, transport) as scheduler:
        task = await scheduler.submit_task("fixed", lease_seconds=20 * 60)
        (pulled,) = await scheduler.pull("fixed", "fixed-1")
        assert pulled.task_id == task.task_id
        assert pulled.lease_expire_at_ms - start == 20 * 60 * 1000

        async def handler(job):
            now_ms[0] += 15 * 60 * 1000
            return {"summary": {"minutes": 15}}

        transport.lose_ack = True
        result = await Worker(scheduler, "fixed", "fixed-1").execute(pulled, handler)
        assert result.status == "SUCCEEDED" and result.replayed is True
        ack = [body for path, body in transport.requests if path.endswith("/ack")]
        assert len(ack) == 2 and ack[0] == ack[1]
        assert not any(path.endswith("/heartbeat") for path, _ in transport.requests)


async def test_blocked_IO_cancels_on_deadline_and_other_task_renews_independently(app_bundle):
    app, http, _, _ = app_bundle
    transport = ObservedTransport(app)
    operation_closed = asyncio.Event()

    async def external_server(request):
        try:
            await asyncio.Event().wait()
        finally:
            operation_closed.set()

    async with (
        sdk(app, http, transport) as scheduler,
        httpx.AsyncClient(transport=httpx.MockTransport(external_server)) as dependency,
    ):
        slow = await scheduler.submit_task("concurrent", {"slow": True}, lease_seconds=1)
        fast = await scheduler.submit_task("concurrent", lease_seconds=1)
        worker_id = "shared-poller"
        tasks = await scheduler.pull("concurrent", worker_id, batch_size=2)
        worker = Worker(
            scheduler,
            "concurrent",
            worker_id,
            capacity=2,
            auto_renew=True,
            execution_timeout=lambda task: 0.9 if task.payload.get("slow") else 2,
        )

        async def handler(job):
            if job.payload.get("slow"):
                await dependency.get("https://dependency.test/report")
            await asyncio.sleep(1.1)
            return {"summary": {"complete": True}}

        results = await asyncio.gather(*(worker.execute(task, handler) for task in tasks))
        outcomes = {task.task_id: result for task, result in zip(tasks, results, strict=True)}
        assert operation_closed.is_set()
        assert outcomes[slow.task_id].outcome == "RETRY"
        assert outcomes[fast.task_id].status == "SUCCEEDED"
        heartbeats = {task.task_id: 0 for task in tasks}
        for path, _ in transport.requests:
            if path.endswith("/heartbeat"):
                heartbeats[path.split("/")[-2]] += 1
        assert all(count >= 2 for count in heartbeats.values())
        count = len(transport.requests)
        await asyncio.sleep(0.4)
        assert len(transport.requests) == count


async def test_lost_lease_cancels_inflight_work_without_receipt(app_bundle):
    app, http, redis, _ = app_bundle
    transport = ObservedTransport(app)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def long_running(task):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async with sdk(app, http, transport) as scheduler:
        await scheduler.submit_task("lost", lease_seconds=1)
        (task,) = await scheduler.pull("lost", "former")
        worker = Worker(scheduler, "lost", "former", auto_renew=True)
        runner = asyncio.create_task(worker.execute(task, long_running))
        await asyncio.wait_for(started.wait(), 2)
        await redis.zadd(app.state.redis_mgr.lease_key("lost"), {task.task_id: 1})
        assert await asyncio.wait_for(runner, 2) is None
        assert cancelled.is_set()
        assert any(path.endswith("/heartbeat") for path, _ in transport.requests)
        assert not any(path.endswith(("/ack", "/nack")) for path, _ in transport.requests)


async def test_worker_polls_empty_and_never_pulls_more_than_free_slots(app_bundle):
    app, http, _, _ = app_bundle
    transport = ObservedTransport(app)
    release = asyncio.Event()
    two_running = asyncio.Event()
    completed = asyncio.Event()
    running = 0
    maximum = 0
    seen = []

    async def handler(task):
        nonlocal running, maximum
        running += 1
        maximum = max(maximum, running)
        if running == 2:
            two_running.set()
        await release.wait()
        running -= 1
        seen.append(task.task_id)
        if len(seen) == 3:
            completed.set()
        return {}

    async with sdk(app, http, transport) as scheduler:
        worker = Worker(scheduler, "bounded", "pool", capacity=2, poll_interval=0.04)
        running_task = asyncio.create_task(worker.run(handler))
        try:
            async with asyncio.timeout(3):
                while not any(path.endswith("/pull") for path, _ in transport.requests):
                    await asyncio.sleep(0.01)
                for _ in range(3):
                    await scheduler.submit_task("bounded")
                await two_running.wait()
                pulls = sum(path.endswith("/pull") for path, _ in transport.requests)
                await asyncio.sleep(0.1)
                assert sum(path.endswith("/pull") for path, _ in transport.requests) == pulls
                release.set()
                await completed.wait()
                while sum(path.endswith("/ack") for path, _ in transport.requests) != 3:
                    await asyncio.sleep(0.01)
        finally:
            running_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running_task
        assert maximum == 2 and len(set(seen)) == 3
