import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from app.core.uuidv7 import uuid7 as generate_uuid7
from app.models.tables import DeliveryDispatch, EventRecord, TaskRecord


async def _insert_task_record(
    app,
    *,
    task_id: str,
    queue: str,
    status: str,
    created_at: datetime,
    business_id: str | None = None,
) -> None:
    scheduled_at = int(created_at.timestamp() * 1000)
    async with app.state.session_factory.begin() as session:
        session.add(
            TaskRecord(
                task_id=task_id,
                queue=queue,
                priority=5,
                status=status,
                payload={"x": 1},
                retry_count=0,
                scheduled_at=scheduled_at,
                created_at=created_at,
                business_id=business_id,
            )
        )


async def test_queue_retention_crud_and_validation(app_bundle):
    _app, client, _redis, _engine = app_bundle

    # Default inheritance when omitted
    resp = await client.post("/api/v1/admin/queues", json={"queue": "ret.default"})
    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["task_retention_seconds"] is None
    assert data["task_retention_action"] is None
    assert data["effective_task_retention_seconds"] == 259200
    assert data["effective_task_retention_action"] == "expire"

    # Override to 7 days + delete
    resp = await client.patch(
        "/api/v1/admin/queues/ret.default",
        json={"task_retention_seconds": 604800, "task_retention_action": "delete"},
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["task_retention_seconds"] == 604800
    assert data["task_retention_action"] == "delete"
    assert data["effective_task_retention_seconds"] == 604800
    assert data["effective_task_retention_action"] == "delete"

    # Clear overrides back to inherit global default
    resp = await client.patch(
        "/api/v1/admin/queues/ret.default",
        json={"task_retention_seconds": None, "task_retention_action": None},
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["task_retention_seconds"] is None
    assert data["task_retention_action"] is None
    assert data["effective_task_retention_seconds"] == 259200
    assert data["effective_task_retention_action"] == "expire"

    # 0 means never expire
    resp = await client.patch(
        "/api/v1/admin/queues/ret.default",
        json={"task_retention_seconds": 0},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["effective_task_retention_seconds"] == 0

    # Validation rejects negative seconds and invalid action
    bad_sec = await client.patch(
        "/api/v1/admin/queues/ret.default",
        json={"task_retention_seconds": -10},
    )
    assert bad_sec.status_code == 422

    bad_action = await client.patch(
        "/api/v1/admin/queues/ret.default",
        json={"task_retention_action": "archive"},
    )
    assert bad_action.status_code == 422


async def test_expire_task_lua_handles_all_states(app_bundle):
    app, _client, redis, _engine = app_bundle
    redis_mgr = app.state.redis_mgr
    script = redis_mgr.get_script("expire_task")
    now_ms = str(int(time.time() * 1000))

    async def run_expire(tid: str, queue: str) -> str:
        raw = await script(
            keys=[
                redis_mgr.task_key(tid),
                redis_mgr.ready_key(queue),
                redis_mgr.delay_key(redis_mgr.delay_shard_for(tid)),
                redis_mgr.dlq_key(queue),
            ],
            args=[tid, now_ms],
        )
        return raw.decode() if isinstance(raw, bytes) else str(raw)

    # READY task evicted
    tid_ready = generate_uuid7()
    await redis.hset(redis_mgr.task_key(tid_ready), mapping={"status": "READY", "queue": "q.lua"})
    await redis.zadd(redis_mgr.ready_key("q.lua"), {tid_ready: 100})
    assert await run_expire(tid_ready, "q.lua") == "EVICTED"
    assert await redis.exists(redis_mgr.task_key(tid_ready)) == 0
    assert await redis.zscore(redis_mgr.ready_key("q.lua"), tid_ready) is None

    # DELAYED task evicted
    tid_delay = generate_uuid7()
    delay_k = redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_delay))
    await redis.hset(redis_mgr.task_key(tid_delay), mapping={"status": "DELAYED", "queue": "q.lua"})
    await redis.zadd(delay_k, {tid_delay: 999999999})
    assert await run_expire(tid_delay, "q.lua") == "EVICTED"
    assert await redis.exists(redis_mgr.task_key(tid_delay)) == 0
    assert await redis.zscore(delay_k, tid_delay) is None

    # DEAD task whose hash already expired is cleaned from DLQ and returns MISSING
    tid_missing = generate_uuid7()
    await redis.lpush(redis_mgr.dlq_key("q.lua"), tid_missing)
    assert await run_expire(tid_missing, "q.lua") == "MISSING"
    assert await redis.lrange(redis_mgr.dlq_key("q.lua"), 0, -1) == []

    # RUNNING task is skipped untouched
    tid_running = generate_uuid7()
    await redis.hset(
        redis_mgr.task_key(tid_running), mapping={"status": "RUNNING", "queue": "q.lua"}
    )
    assert await run_expire(tid_running, "q.lua") == "SKIPPED_RUNNING"
    assert await redis.hget(redis_mgr.task_key(tid_running), "status") == b"RUNNING"


async def test_scheduler_expire_retention_default_expire_and_skip_running(app_bundle):
    app, client, redis, _engine = app_bundle
    redis_mgr = app.state.redis_mgr
    scheduler = app.state.scheduler

    now_utc = datetime.now(UTC).replace(tzinfo=None)
    old_ts = now_utc - timedelta(days=4)
    fresh_ts = now_utc - timedelta(hours=1)

    await client.post("/api/v1/admin/queues", json={"queue": "q.exp"})

    tid_ready = generate_uuid7()
    tid_delayed = generate_uuid7()
    tid_dead = generate_uuid7()
    tid_running = generate_uuid7()
    tid_fresh = generate_uuid7()

    for tid, st, ts in [
        (tid_ready, "READY", old_ts),
        (tid_delayed, "DELAYED", old_ts),
        (tid_dead, "DEAD", old_ts),
        (tid_running, "RUNNING", old_ts),
        (tid_fresh, "READY", fresh_ts),
    ]:
        await _insert_task_record(app, task_id=tid, queue="q.exp", status=st, created_at=ts)

    # Also test a task whose DB status is still READY while Redis already transitioned to RUNNING
    tid_race = generate_uuid7()
    await _insert_task_record(app, task_id=tid_race, queue="q.exp", status="READY", created_at=old_ts)

    await redis.hset(redis_mgr.task_key(tid_ready), mapping={"status": "READY", "queue": "q.exp"})
    await redis.zadd(redis_mgr.ready_key("q.exp"), {tid_ready: 1})

    await redis.hset(
        redis_mgr.task_key(tid_delayed), mapping={"status": "DELAYED", "queue": "q.exp"}
    )
    await redis.zadd(redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_delayed)), {tid_delayed: 99})

    await redis.hset(redis_mgr.task_key(tid_dead), mapping={"status": "DEAD", "queue": "q.exp"})
    await redis.lpush(redis_mgr.dlq_key("q.exp"), tid_dead)

    await redis.hset(redis_mgr.task_key(tid_race), mapping={"status": "RUNNING", "queue": "q.exp"})
    await redis.hset(redis_mgr.task_key(tid_fresh), mapping={"status": "READY", "queue": "q.exp"})
    await redis.zadd(redis_mgr.ready_key("q.exp"), {tid_fresh: 2})

    evicted = await scheduler.expire_retention_once()
    assert evicted == 3

    # Redis cleanup verified
    assert await redis.exists(redis_mgr.task_key(tid_ready)) == 0
    assert await redis.exists(redis_mgr.task_key(tid_delayed)) == 0
    assert await redis.exists(redis_mgr.task_key(tid_dead)) == 0
    assert await redis.lrange(redis_mgr.dlq_key("q.exp"), 0, -1) == []
    assert await redis.hget(redis_mgr.task_key(tid_race), "status") == b"RUNNING"
    assert await redis.exists(redis_mgr.task_key(tid_fresh)) == 1

    # MySQL status verified
    async with app.state.session_factory() as session:
        rows = (await session.scalars(select(TaskRecord).where(TaskRecord.queue == "q.exp"))).all()
        by_id = {r.task_id: r for r in rows}

    for tid in (tid_ready, tid_delayed, tid_dead):
        assert by_id[tid].status == "EXPIRED"
        assert by_id[tid].finished_at is not None
        assert by_id[tid].receipt == {
            "error_code": "RETENTION_EXPIRED",
            "error_message": "Task exceeded retention window",
        }
    assert by_id[tid_race].status == "READY"
    assert by_id[tid_running].status == "RUNNING"
    assert by_id[tid_fresh].status == "READY"


async def test_scheduler_expire_retention_delete_and_never_expire_and_unregistered(app_bundle):
    app, client, redis, _engine = app_bundle
    redis_mgr = app.state.redis_mgr
    scheduler = app.state.scheduler

    now_utc = datetime.now(UTC).replace(tzinfo=None)
    old_ts = now_utc - timedelta(days=5)

    # Queue with delete policy (1 day retention)
    await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "q.del",
            "task_retention_seconds": 86400,
            "task_retention_action": "delete",
        },
    )
    # Queue with never expire (0)
    await client.post(
        "/api/v1/admin/queues",
        json={"queue": "q.forever", "task_retention_seconds": 0},
    )

    tid_del = generate_uuid7()
    tid_forever = generate_uuid7()
    tid_unreg = generate_uuid7()
    event_id = generate_uuid7()
    dispatch_id = generate_uuid7()
    now_ms = int(time.time() * 1000)

    await _insert_task_record(app, task_id=tid_del, queue="q.del", status="READY", created_at=old_ts)
    await _insert_task_record(
        app, task_id=tid_forever, queue="q.forever", status="READY", created_at=old_ts
    )
    await _insert_task_record(
        app, task_id=tid_unreg, queue="q.unreg", status="READY", created_at=old_ts
    )

    # Related EventRecord and DeliveryDispatch must NOT be deleted
    async with app.state.session_factory.begin() as session:
        session.add(
            EventRecord(
                event_id=event_id,
                business_id="biz",
                event_type="evt",
                trace_id=event_id,
                producer_id="p1",
                emitted_at_ms=now_ms,
                receipt_hash="abc",
                summary={},
                artifacts=[],
                extra={},
                recipient_snapshot=[],
            )
        )
        session.add(
            DeliveryDispatch(
                dispatch_id=dispatch_id,
                event_id=event_id,
                trace_id=event_id,
                business_id="biz",
                recipient_service="svc",
                step="step1",
                target_queue="q.del",
                target_task_id=tid_del,
                emitted_at_ms=now_ms,
            )
        )

    for tid, q in [(tid_del, "q.del"), (tid_forever, "q.forever"), (tid_unreg, "q.unreg")]:
        await redis.hset(redis_mgr.task_key(tid), mapping={"status": "READY", "queue": q})
        await redis.zadd(redis_mgr.ready_key(q), {tid: 1})

    evicted = await scheduler.expire_retention_once()
    assert evicted == 2

    assert await redis.exists(redis_mgr.task_key(tid_del)) == 0
    assert await redis.exists(redis_mgr.task_key(tid_unreg)) == 0
    assert await redis.exists(redis_mgr.task_key(tid_forever)) == 1

    async with app.state.session_factory() as session:
        assert await session.scalar(select(TaskRecord).where(TaskRecord.task_id == tid_del)) is None
        forever_row = await session.scalar(
            select(TaskRecord).where(TaskRecord.task_id == tid_forever)
        )
        assert forever_row is not None and forever_row.status == "READY"
        unreg_row = await session.scalar(select(TaskRecord).where(TaskRecord.task_id == tid_unreg))
        assert unreg_row is not None and unreg_row.status == "EXPIRED"
        # EventRecord and DeliveryDispatch remain intact
        assert await session.get(EventRecord, event_id) is not None
        assert await session.get(DeliveryDispatch, dispatch_id) is not None


async def test_scheduler_registers_retention_task(app_bundle):
    app, _client, _redis, _engine = app_bundle
    scheduler = app.state.scheduler
    scheduler.start()
    try:
        names = {task.get_name() for task in scheduler._tasks}
        assert "sched-retention" in names
    finally:
        await scheduler.stop()
