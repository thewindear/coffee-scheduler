from datetime import datetime, timedelta

from sqlalchemy import update

from app.core.access import Grant
from app.core.system_settings import run_task_history_cleanup, save_task_cleanup_policy
from app.models.tables import TaskRecord
from tests.conftest import seed_service


async def _submit_and_dlq(client, queue: str, payload: dict, *, headers=None) -> str:
    r = await client.post(
        "/api/v1/tasks",
        json={"queue": queue, "payload": payload, "max_retries": 0},
        headers=headers,
    )
    assert r.status_code == 200, r.text
    tid = r.json()["task_id"]

    pull = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": queue, "worker_id": "w1", "batch_size": 1},
        headers=headers,
    )
    assert pull.status_code == 200, pull.text
    gen = pull.json()["tasks"][0]["lease_generation"]

    nack = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        json={
            "queue": queue,
            "worker_id": "w1",
            "lease_generation": gen,
            "retryable": False,
            "error_code": "BOOM",
            "error_message": "failed",
        },
        headers=headers,
    )
    assert nack.status_code == 200, nack.text
    assert nack.json()["outcome"] == "DEAD"
    return tid


async def test_lazy_prune_ghost_ids_on_list_dlq(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_ghost_q"
    valid_tid = await _submit_and_dlq(client, queue, {"k": 1})
    await app.state.flusher.drain_once()

    # Inject two ghost IDs (not in Redis hash and not in DB)
    dlq_key = app.state.redis_mgr.dlq_key(queue)
    await fake_redis.rpush(dlq_key, "ghost-1", "ghost-2")

    before = (await client.get(f"/api/v1/queues/{queue}/stats")).json()
    assert before["dlq_count"] == 3

    items = (await client.get(f"/api/v1/dlq/{queue}")).json()
    assert [it["task_id"] for it in items] == [valid_tid]

    after = (await client.get(f"/api/v1/queues/{queue}/stats")).json()
    assert after["dlq_count"] == 1


async def test_non_dead_and_wrong_queue_ids_pruned(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue_a = "dlq_mix_a"
    queue_b = "dlq_mix_b"

    valid_a = await _submit_and_dlq(client, queue_a, {"k": "valid"})
    other_q_dead = await _submit_and_dlq(client, queue_b, {"k": "other"})

    # Submit and SUCCEED a task in queue_a
    r_ok = await client.post("/api/v1/tasks", json={"queue": queue_a, "payload": {"k": "ok"}})
    ok_tid = r_ok.json()["task_id"]
    pull = await client.post(
        "/api/v1/tasks/pull", json={"queue": queue_a, "worker_id": "w1", "batch_size": 1}
    )
    await client.post(
        f"/api/v1/tasks/{ok_tid}/ack",
        json={
            "queue": queue_a,
            "worker_id": "w1",
            "lease_generation": pull.json()["tasks"][0]["lease_generation"],
            "summary": {"ok": True},
        },
    )

    # Submit an EXPIRED-in-DB task
    r_exp = await client.post("/api/v1/tasks", json={"queue": queue_a, "payload": {"k": "exp"}})
    exp_tid = r_exp.json()["task_id"]
    await app.state.flusher.drain_once()
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskRecord).where(TaskRecord.task_id == exp_tid).values(status="EXPIRED")
        )
    await fake_redis.delete(app.state.redis_mgr.task_key(exp_tid))

    # Pollute queue_a DLQ with wrong-queue, SUCCEEDED, and EXPIRED IDs
    await fake_redis.rpush(app.state.redis_mgr.dlq_key(queue_a), other_q_dead, ok_tid, exp_tid)
    assert (await client.get(f"/api/v1/queues/{queue_a}/stats")).json()["dlq_count"] == 4

    # Reconcile cleans all 3 invalid pointers while keeping valid_a and queue_b's DLQ intact
    removed = await app.state.scheduler.reconcile_dlq_once()
    assert removed == 3
    assert (await client.get(f"/api/v1/queues/{queue_a}/stats")).json()["dlq_count"] == 1
    assert (await client.get(f"/api/v1/queues/{queue_b}/stats")).json()["dlq_count"] == 1

    # Also verify lazy prune via list_dlq
    await fake_redis.rpush(app.state.redis_mgr.dlq_key(queue_a), ok_tid, other_q_dead)
    items = (await client.get(f"/api/v1/dlq/{queue_a}")).json()
    assert [it["task_id"] for it in items] == [valid_a]
    assert (await client.get(f"/api/v1/queues/{queue_a}/stats")).json()["dlq_count"] == 1


async def test_duplicate_dlq_entries_deduplicated(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_dup_q"
    tid = await _submit_and_dlq(client, queue, {"k": 1})
    await app.state.flusher.drain_once()

    dlq_key = app.state.redis_mgr.dlq_key(queue)
    await fake_redis.rpush(dlq_key, tid, tid)
    assert await fake_redis.llen(dlq_key) == 3

    removed = await app.state.scheduler.reconcile_dlq_once()
    assert removed == 2
    assert await fake_redis.llen(dlq_key) == 1
    items = (await client.get(f"/api/v1/dlq/{queue}")).json()
    assert [it["task_id"] for it in items] == [tid]


async def test_reconcile_preserves_fresh_dead_task_not_flushed_to_db(app_bundle):
    app, client, _, _ = app_bundle
    queue = "dlq_fresh_q"
    tid = await _submit_and_dlq(client, queue, {"k": "fresh"})
    # Deliberately do NOT call flusher.drain_once()

    removed = await app.state.scheduler.reconcile_dlq_once()
    assert removed == 0
    stats = (await client.get(f"/api/v1/queues/{queue}/stats")).json()
    assert stats["dlq_count"] == 1
    items = (await client.get(f"/api/v1/dlq/{queue}")).json()
    assert [it["task_id"] for it in items] == [tid]


async def test_task_history_cleanup_dead_reconciles_redis_dlq(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_cleanup_q"
    tid = await _submit_and_dlq(client, queue, {"k": "old"})
    await app.state.flusher.drain_once()

    old_created_at = datetime.utcnow() - timedelta(days=10)
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskRecord).where(TaskRecord.task_id == tid).values(created_at=old_created_at)
        )
    # Simulate task hash TTL expiration in Redis while cs:dlq still holds tid
    await fake_redis.delete(app.state.redis_mgr.task_key(tid))
    assert (await client.get(f"/api/v1/queues/{queue}/stats")).json()["dlq_count"] == 1

    # Direct run_task_history_cleanup with dispatcher
    summary = await run_task_history_cleanup(
        app.state.engine,
        app.state.session_factory,
        policy={"enabled": True, "retention_days": 7, "schedule_time": "03:00", "statuses": ["DEAD"]},
        triggered_by="manual",
        dispatcher=app.state.dispatcher,
    )
    assert summary["error"] is None
    assert summary["deleted_rows"] == 1
    assert (await client.get(f"/api/v1/queues/{queue}/stats")).json()["dlq_count"] == 0

    # Also verify via POST /api/v1/admin/settings/task-cleanup/run
    tid2 = await _submit_and_dlq(client, queue, {"k": "old2"})
    await app.state.flusher.drain_once()
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskRecord).where(TaskRecord.task_id == tid2).values(created_at=old_created_at)
        )
    await fake_redis.delete(app.state.redis_mgr.task_key(tid2))
    await save_task_cleanup_policy(
        app.state.session_factory,
        {"enabled": True, "retention_days": 7, "schedule_time": "03:00", "statuses": ["DEAD"]},
    )
    res = await client.post("/api/v1/admin/settings/task-cleanup/run")
    assert res.status_code == 200, res.text
    assert res.json()["deleted_rows"] == 1
    assert (await client.get(f"/api/v1/queues/{queue}/stats")).json()["dlq_count"] == 0


async def test_scoped_non_admin_queue_stats_ignores_non_dead_in_dlq(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_scoped_q"

    _, svc_headers = await seed_service(
        app,
        "scoped-dlq-svc",
        business="biz-a",
        grants=(
            Grant("submit", "biz-a", queue),
            Grant("pull", "biz-a", queue),
            Grant("monitor", "biz-a", queue),
            Grant("dlq_read", "biz-a", queue),
        ),
    )

    valid_tid = await _submit_and_dlq(client, queue, {"k": "dead"}, headers=svc_headers)

    r_ok = await client.post(
        "/api/v1/tasks",
        json={"queue": queue, "payload": {"k": "ok"}},
        headers=svc_headers,
    )
    ok_tid = r_ok.json()["task_id"]
    pull = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": queue, "worker_id": "w1", "batch_size": 1},
        headers=svc_headers,
    )
    await client.post(
        f"/api/v1/tasks/{ok_tid}/ack",
        json={
            "queue": queue,
            "worker_id": "w1",
            "lease_generation": pull.json()["tasks"][0]["lease_generation"],
            "summary": {"ok": True},
        },
        headers=svc_headers,
    )

    await fake_redis.rpush(app.state.redis_mgr.dlq_key(queue), ok_tid)

    stats = (await client.get(f"/api/v1/queues/{queue}/stats", headers=svc_headers)).json()
    assert stats["dlq_count"] == 1
    items = (await client.get(f"/api/v1/dlq/{queue}", headers=svc_headers)).json()
    assert [it["task_id"] for it in items] == [valid_tid]
