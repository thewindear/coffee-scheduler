import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import event, select

from app.core.access import Grant
from app.core.config import Settings
from app.core.uuidv7 import uuid7
from app.models.tables import DeliveryDispatch, EventRecord, TaskRecord
from tests.conftest import seed_service


def _attach_sql_counter(engine) -> list[str]:
    queries: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _record(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    return queries


def test_reconcile_default_settings():
    cfg = Settings()
    assert cfg.delivery_reconcile_interval_ms == 30000
    assert cfg.delivery_reconcile_window_hours == 24


async def test_dispatch_once_continuous_drain_and_batch_event_load(app_bundle):
    app, client, fake_redis, engine = app_bundle
    app.state.settings.delivery_batch_size = 5
    app.state.delivery_dispatcher.settings.delivery_batch_size = 5

    now_ms = int(time.time() * 1000)
    ev_id = uuid7(now_ms)
    trace_id = ev_id

    async with app.state.session_factory.begin() as session:
        session.add(
            EventRecord(
                event_id=ev_id,
                business_id="biz-loop",
                event_type="video",
                trace_id=trace_id,
                depth=0,
                producer_id="w-src",
                producer_service="src-svc",
                emitted_at_ms=now_ms,
                receipt_hash="h" * 64,
                summary={"ok": True},
                artifacts=[],
                extra={},
                recipient_snapshot=[],
            )
        )
        for idx in range(12):
            session.add(
                DeliveryDispatch(
                    dispatch_id=uuid7(now_ms + idx),
                    event_id=ev_id,
                    trace_id=trace_id,
                    business_id="biz-loop",
                    recipient_service=f"rec-{idx}",
                    step="step-1",
                    target_queue="proc_q",
                    delivery_mode="http",
                    dispatch_kind="normal",
                    normal_dedup_key=f"dedup-{idx}",
                    status="PENDING",
                    emitted_at_ms=now_ms,
                )
            )

    queries = _attach_sql_counter(engine)
    dispatched = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched == 12

    # 12 items with batch_size=5 takes 3 batches (5, 5, 2) -> at most 3 EventRecord IN queries
    ev_selects = [q for q in queries if "FROM event_records" in q]
    assert len(ev_selects) <= 3

    ready_count = await fake_redis.zcard(app.state.redis_mgr.ready_key("proc_q"))
    assert ready_count == 12


async def test_reconcile_once_respects_time_window_and_batches_checks(app_bundle):
    app, _, fake_redis, _ = app_bundle
    app.state.settings.delivery_reconcile_window_hours = 24
    app.state.delivery_dispatcher.settings.delivery_reconcile_window_hours = 24

    now_ms = int(time.time() * 1000)
    now_dt = datetime.now(UTC).replace(tzinfo=None)
    old_dt = now_dt - timedelta(hours=30)
    old_ms = int(old_dt.replace(tzinfo=UTC).timestamp() * 1000)

    old_tid = uuid7(old_ms)
    recent_tids = [uuid7(now_ms + i) for i in range(3)]
    ev_id = uuid7(now_ms)

    async with app.state.session_factory.begin() as session:
        session.add(
            TaskRecord(
                task_id=old_tid,
                queue="rec_q",
                priority=5,
                status="READY",
                payload={"old": True},
                scheduled_at=old_ms,
                created_at=old_dt,
                business_id="biz-rec",
                trace_id=ev_id,
                trigger_event_id=ev_id,
                depth=1,
            )
        )
        for tid in recent_tids:
            session.add(
                TaskRecord(
                    task_id=tid,
                    queue="rec_q",
                    priority=5,
                    status="READY",
                    payload={"recent": True},
                    scheduled_at=now_ms,
                    created_at=now_dt,
                    business_id="biz-rec",
                    trace_id=ev_id,
                    trigger_event_id=ev_id,
                    depth=1,
                )
            )

    repaired = await app.state.delivery_dispatcher.reconcile_once()
    assert repaired == 3

    for tid in recent_tids:
        assert await fake_redis.zscore(app.state.redis_mgr.ready_key("rec_q"), tid) is not None
    assert await fake_redis.zscore(app.state.redis_mgr.ready_key("rec_q"), old_tid) is None


async def test_reap_once_batches_db_updates_and_redis_cleanup(app_bundle):
    app, client, fake_redis, engine = app_bundle

    assert (
        await client.put("/api/v1/admin/event-types/biz-reap/video", json={"enabled": True})
    ).status_code == 200

    _, headers = await seed_service(
        app,
        "reap-worker",
        business="biz-reap",
        grants=[
            Grant("event_emit", "biz-reap", "", "video"),
            Grant("submit", "biz-reap", "reap_norm_q"),
            Grant("pull", "biz-reap", "reap_norm_q"),
        ],
    )
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-reap",
                "event_type": "video",
                "recipient_service": "reap-worker",
                "step": "process",
                "queue": "reap_q",
            },
        )
    ).status_code == 201

    # Emit 2 events -> 2 event-triggered tasks in reap_q (set max_retries=1 and 0)
    for i in range(2):
        assert (
            await client.post(
                "/api/v1/events",
                headers=headers,
                json={"event_type": "video", "business_id": "biz-reap", "summary": {"i": i}},
            )
        ).status_code == 200
    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    pulled_ev = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=headers,
            json={"queue": "reap_q", "worker_id": "w-reap", "batch_size": 10},
        )
    ).json()["tasks"]
    assert len(pulled_ev) == 2
    s1, s2 = pulled_ev[0]["task_id"], pulled_ev[1]["task_id"]
    await fake_redis.hset(app.state.redis_mgr.task_key(s1), "max_retries", "1")
    await fake_redis.hset(app.state.redis_mgr.task_key(s2), "max_retries", "0")

    n1 = (
        await client.post(
            "/api/v1/tasks",
            headers=headers,
            json={"queue": "reap_norm_q", "max_retries": 0, "lease_seconds": 1, "payload": {"i": 3}},
        )
    ).json()["task_id"]
    assert (
        await client.post(
            "/api/v1/tasks/pull",
            headers=headers,
            json={"queue": "reap_norm_q", "worker_id": "w-reap", "batch_size": 1},
        )
    ).status_code == 200

    # Force all 3 leases to expire in Redis
    past_ms = int(time.time() * 1000) - 5000
    await fake_redis.zadd(app.state.redis_mgr.lease_key("reap_q"), {s1: past_ms, s2: past_ms})
    await fake_redis.zadd(app.state.redis_mgr.lease_key("reap_norm_q"), {n1: past_ms})

    queries = _attach_sql_counter(engine)
    reaped = await app.state.scheduler.reap_once()
    assert reaped == 3

    task_selects = [q for q in queries if "FROM task_records" in q]
    assert len(task_selects) == 1

    await app.state.flusher.drain_once()

    async with app.state.session_factory() as session:
        r_s1 = (await session.scalars(select(TaskRecord).where(TaskRecord.task_id == s1))).one()
        r_s2 = (await session.scalars(select(TaskRecord).where(TaskRecord.task_id == s2))).one()
        r_n1 = (await session.scalars(select(TaskRecord).where(TaskRecord.task_id == n1))).one()
        assert r_s1.status == "DELAYED"
        assert r_s1.retry_count == 1
        assert r_s2.status == "DEAD"
        assert r_n1.status == "DEAD"

    assert await fake_redis.hget(app.state.redis_mgr.task_key(s2), "payload") is None
    assert await fake_redis.hget(app.state.redis_mgr.task_key(n1), "payload") is None
