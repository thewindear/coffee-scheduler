import asyncio
import time

from sqlalchemy import event, select

from app.core.access import Grant
from app.models.tables import EventRecord, TaskRecord
from tests.conftest import seed_service


def _attach_sql_counter(engine) -> list[str]:
    queries: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _record(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    return queries


async def test_concurrent_event_ack_lock_free_and_fast_ack_before_running_flush(app_bundle):
    app, client, _, engine = app_bundle

    await app.state.flusher.stop()

    assert (
        await client.put("/api/v1/admin/event-types/biz-hp/video", json={"enabled": True})
    ).status_code == 200
    assert (
        await client.put("/api/v1/admin/event-types/biz-hp/video.done", json={"enabled": True})
    ).status_code == 200

    _, headers = await seed_service(
        app,
        "hp-worker",
        business="biz-hp",
        grants=[
            Grant("event_emit", "biz-hp", "", "video"),
            Grant("event_emit", "biz-hp", "", "video.done"),
            Grant("pull", "biz-hp", "hp_q"),
        ],
    )
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-hp",
                "event_type": "video",
                "recipient_service": "hp-worker",
                "step": "process",
                "queue": "hp_q",
            },
        )
    ).status_code == 201

    # Emit 5 upstream events -> dispatch to hp_q
    for i in range(5):
        r = await client.post(
            "/api/v1/events",
            headers=headers,
            json={"event_type": "video", "business_id": "biz-hp", "summary": {"i": i}},
        )
        assert r.status_code == 200
    assert await app.state.delivery_dispatcher.dispatch_once() == 5

    # Pull all 5 tasks and assert ZERO MySQL UPDATEs occurred synchronously on pull
    queries = _attach_sql_counter(engine)
    pulled = await client.post(
        "/api/v1/tasks/pull",
        headers=headers,
        json={"queue": "hp_q", "worker_id": "w-hp", "batch_size": 10},
    )
    assert pulled.status_code == 200
    pulled_tasks = pulled.json()["tasks"]
    assert len(pulled_tasks) == 5
    task_ids = [t["task_id"] for t in pulled_tasks]
    assert not any("UPDATE task_records" in q for q in queries), queries

    # Ensure subscription_scopes & FOR UPDATE on event_subscriptions are NOT executed on ACK
    queries.clear()
    ack_resps = await asyncio.gather(
        *(
            client.post(
                f"/api/v1/tasks/{t['task_id']}/ack",
                headers=headers,
                json={
                    "queue": "hp_q",
                    "worker_id": "w-hp",
                    "lease_generation": t["lease_generation"],
                    "duration_ms": 5,
                    "emit_event": {
                        "event_type": "video.done",
                        "business_id": "biz-hp",
                        "summary": {"ok": True},
                    },
                },
            )
            for t in pulled_tasks
        )
    )
    for r in ack_resps:
        assert r.status_code == 200, r.text
        assert r.json()["status"] == "SUCCEEDED"
        assert r.json()["event_id"] is not None

    assert not any("subscription_scopes" in q for q in queries)
    assert not any("event_subscriptions" in q and "FOR UPDATE" in q for q in queries)

    # Drain queued async RUNNING updates -> must NOT overwrite SUCCEEDED!
    drained = await app.state.flusher.drain_once()
    assert drained == 5

    async with app.state.session_factory() as session:
        rows = (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id.in_(task_ids)))
        ).all()
        assert len(rows) == 5
        assert all(row.status == "SUCCEEDED" and row.lease_generation == 1 for row in rows)
        evs = (
            await session.scalars(
                select(EventRecord).where(EventRecord.source_task_id.in_(task_ids))
            )
        ).all()
        assert len(evs) == 5


async def test_fast_nack_before_running_flush_and_stale_lease_rejection(app_bundle):
    app, client, fake_redis, _ = app_bundle
    await app.state.flusher.stop()

    assert (
        await client.put("/api/v1/admin/event-types/biz-nack/video", json={"enabled": True})
    ).status_code == 200
    _, headers = await seed_service(
        app,
        "nack-worker",
        business="biz-nack",
        grants=[Grant("event_emit", "biz-nack", "", "video")],
    )
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-nack",
                "event_type": "video",
                "recipient_service": "nack-worker",
                "step": "process",
                "queue": "nack_q",
            },
        )
    ).status_code == 201

    assert (
        await client.post(
            "/api/v1/events",
            headers=headers,
            json={"event_type": "video", "business_id": "biz-nack", "summary": {}},
        )
    ).status_code == 200
    assert await app.state.delivery_dispatcher.dispatch_once() == 1

    t1 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=headers,
            json={"queue": "nack_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    tid = t1["task_id"]

    n1 = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        headers=headers,
        json={
            "queue": "nack_q",
            "worker_id": "w1",
            "lease_generation": t1["lease_generation"],
            "error_code": "TMP",
            "error_message": "boom",
            "retryable": True,
        },
    )
    assert n1.status_code == 200
    assert n1.json()["outcome"] == "RETRY"

    await app.state.flusher.drain_once()
    async with app.state.session_factory() as session:
        row = (await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid))).one()
        assert row.status == "DELAYED"
        assert row.lease_generation == 1

    await fake_redis.zadd(
        app.state.redis_mgr.delay_key(app.state.redis_mgr.delay_shard_for(tid)),
        {tid: int(time.time() * 1000) - 1000},
    )
    await app.state.scheduler.pump_once()
    t2 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=headers,
            json={"queue": "nack_q", "worker_id": "w2", "batch_size": 1},
        )
    ).json()["tasks"][0]
    assert t2["lease_generation"] == 2

    stale_ack = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        headers=headers,
        json={
            "queue": "nack_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "duration_ms": 1,
            "summary": {},
        },
    )
    assert stale_ack.status_code == 409


async def test_authorize_receipt_uses_hmget_and_pull_lua_max_scan_cap(app_bundle, monkeypatch):
    app, client, fake_redis, _ = app_bundle

    _, sub_other = await seed_service(
        app,
        "scan-sub-other",
        business="biz-other",
        grants=[Grant("submit", "biz-other", "scan_q")],
    )
    _, sub_scan = await seed_service(
        app,
        "scan-sub-b",
        business="biz-scan",
        grants=[Grant("submit", "biz-scan", "scan_q")],
    )
    _, worker_b_headers = await seed_service(
        app,
        "scan-wb",
        business="biz-scan",
        grants=[Grant("pull", "biz-scan", "scan_q")],
    )

    # Enqueue 600 tasks for biz-other (priority 9), followed by 1 task for biz-scan (priority 1)
    for i in range(600):
        r = await client.post(
            "/api/v1/tasks",
            headers=sub_other,
            json={"queue": "scan_q", "business_id": "biz-other", "priority": 9, "payload": {"i": i}},
        )
        assert r.status_code == 200
    r_b = await client.post(
        "/api/v1/tasks",
        headers=sub_scan,
        json={"queue": "scan_q", "business_id": "biz-scan", "priority": 1, "payload": {"b": 1}},
    )
    assert r_b.status_code == 200

    # Pull with batch_size=1 -> default max_scan = max(1*10, 512) = 512, stops before reaching #601
    pulled = await client.post(
        "/api/v1/tasks/pull",
        headers=worker_b_headers,
        json={"queue": "scan_q", "worker_id": "wb", "batch_size": 1},
    )
    assert pulled.status_code == 200
    assert pulled.json()["tasks"] == []

    # Verify _authorize_receipt uses hmget rather than hgetall on heartbeat
    _, worker_a_headers = await seed_service(
        app,
        "scan-wa",
        business="biz-other",
        grants=[Grant("pull", "biz-other", "scan_q")],
    )
    t_a = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=worker_a_headers,
            json={"queue": "scan_q", "worker_id": "wa", "batch_size": 1},
        )
    ).json()["tasks"][0]

    hgetall_calls = 0
    orig_hgetall = fake_redis.hgetall

    async def _counted_hgetall(*args, **kwargs):
        nonlocal hgetall_calls
        hgetall_calls += 1
        return await orig_hgetall(*args, **kwargs)

    monkeypatch.setattr(fake_redis, "hgetall", _counted_hgetall)
    hb = await client.post(
        f"/api/v1/tasks/{t_a['task_id']}/heartbeat",
        headers=worker_a_headers,
        json={"queue": "scan_q", "worker_id": "wa", "lease_generation": t_a["lease_generation"]},
    )
    assert hb.status_code == 200
    assert hgetall_calls == 0
