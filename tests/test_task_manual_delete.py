from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from app.core.access import OPERATIONS, Grant, validate_grant_scope
from app.core.uuidv7 import uuid7
from app.models.tables import TaskRecord
from tests.conftest import seed_service


def _decode(val) -> str:
    return val.decode("utf-8") if isinstance(val, bytes) else str(val)


async def _drive_to_dead(client, queue: str, task_id: str, *, worker_id: str = "w-dead") -> None:
    pulled = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": queue, "worker_id": worker_id, "batch_size": 10},
    )
    assert pulled.status_code == 200
    task = next(t for t in pulled.json()["tasks"] if t["task_id"] == task_id)
    nack = await client.post(
        f"/api/v1/tasks/{task_id}/nack",
        json={
            "queue": queue,
            "worker_id": worker_id,
            "error_code": "FATAL",
            "error_message": "boom",
            "retryable": False,
            "lease_generation": task["lease_generation"],
        },
    )
    assert nack.status_code == 200
    assert nack.json()["outcome"] == "DEAD"


def test_rbac_delete_operations_and_scope_validation() -> None:
    assert "task_delete" in OPERATIONS
    assert "dlq_delete" in OPERATIONS

    validate_grant_scope("task_delete", business_id="biz-a", queue="q1")
    validate_grant_scope("dlq_delete", business_id="biz-a", queue="q1")
    validate_grant_scope("task_delete")
    validate_grant_scope("dlq_delete")

    with pytest.raises(ValueError, match="scoped by business and queue"):
        validate_grant_scope("task_delete", business_id="biz-a", queue="q1", event_type="evt")
    with pytest.raises(ValueError, match="scoped by business and queue"):
        validate_grant_scope("dlq_delete", business_id="biz-a", queue="q1", event_type="evt")


async def test_delete_task_lua_statuses_and_idempotency_guards(app_bundle) -> None:
    app, _, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr
    script = redis_mgr.get_script("delete_task")
    queue = "lua_q"

    async def _run(task_id: str, mode: str = "ALL") -> str:
        raw = await script(
            keys=[
                redis_mgr.task_key(task_id),
                redis_mgr.ready_key(queue),
                redis_mgr.delay_key(redis_mgr.delay_shard_for(task_id)),
                redis_mgr.dlq_key(queue),
            ],
            args=[redis_mgr.prefix, task_id, mode],
        )
        return _decode(raw)

    # MISSING cleans up stale index entries
    tid_missing = uuid7()
    await fake_redis.zadd(redis_mgr.ready_key(queue), {tid_missing: 1.0})
    await fake_redis.zadd(
        redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_missing)), {tid_missing: 1.0}
    )
    await fake_redis.rpush(redis_mgr.dlq_key(queue), tid_missing)
    assert await _run(tid_missing) == "MISSING"
    assert await fake_redis.zscore(redis_mgr.ready_key(queue), tid_missing) is None
    assert (
        await fake_redis.zscore(
            redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_missing)), tid_missing
        )
        is None
    )
    assert await fake_redis.lrange(redis_mgr.dlq_key(queue), 0, -1) == []

    # Conflicts on RUNNING, SUCCEEDED, EXPIRED leave Redis intact
    for bad_status in ("RUNNING", "SUCCEEDED", "EXPIRED"):
        tid = uuid7()
        await fake_redis.hset(redis_mgr.task_key(tid), mapping={"status": bad_status, "queue": queue})
        assert await _run(tid) == f"STATUS_CONFLICT:{bad_status}"
        assert _decode(await fake_redis.hget(redis_mgr.task_key(tid), "status")) == bad_status

    # Mode DEAD rejects READY; mode PENDING rejects DEAD
    tid_ready = uuid7()
    await fake_redis.hset(redis_mgr.task_key(tid_ready), mapping={"status": "READY", "queue": queue})
    await fake_redis.zadd(redis_mgr.ready_key(queue), {tid_ready: 1.0})
    assert await _run(tid_ready, mode="DEAD") == "STATUS_CONFLICT:READY"
    assert await fake_redis.zscore(redis_mgr.ready_key(queue), tid_ready) is not None
    assert await _run(tid_ready, mode="PENDING") == "DELETED"
    assert await fake_redis.exists(redis_mgr.task_key(tid_ready)) == 0

    tid_dead = uuid7()
    await fake_redis.hset(redis_mgr.task_key(tid_dead), mapping={"status": "DEAD", "queue": queue})
    await fake_redis.rpush(redis_mgr.dlq_key(queue), tid_dead)
    assert await _run(tid_dead, mode="PENDING") == "STATUS_CONFLICT:DEAD"
    assert await _run(tid_dead, mode="DEAD") == "DELETED"
    assert await fake_redis.lrange(redis_mgr.dlq_key(queue), 0, -1) == []

    # Idempotency key pointing to ANOTHER task is NOT deleted
    tid_old = uuid7()
    tid_new = uuid7()
    scope_key = "scope-shared"
    await fake_redis.set(redis_mgr.idemp_key(scope_key), tid_new)
    await fake_redis.hset(
        redis_mgr.task_key(tid_old),
        mapping={"status": "READY", "queue": queue, "idemp_scope_key": scope_key},
    )
    assert await _run(tid_old) == "DELETED"
    assert _decode(await fake_redis.get(redis_mgr.idemp_key(scope_key))) == tid_new

    # Legacy task without idemp_scope_key deletes cleanly without error
    tid_legacy = uuid7()
    await fake_redis.hset(
        redis_mgr.task_key(tid_legacy), mapping={"status": "DELAYED", "queue": queue}
    )
    await fake_redis.zadd(
        redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_legacy)), {tid_legacy: 9999999999.0}
    )
    assert await _run(tid_legacy) == "DELETED"
    assert await fake_redis.exists(redis_mgr.task_key(tid_legacy)) == 0


async def test_delete_single_task_statuses_and_idempotency_release(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr

    # 404 for unknown task
    assert (await client.delete(f"/api/v1/tasks/{uuid7()}")).status_code == 404

    # READY task with idempotency_key -> delete -> resubmit with same key
    sub1 = await client.post(
        "/api/v1/tasks",
        json={"queue": "del_q", "payload": {"n": 1}, "idempotency_key": "idem-1"},
    )
    assert sub1.status_code == 200
    tid1 = sub1.json()["task_id"]
    await app.state.flusher.drain_once()

    del1 = await client.delete(f"/api/v1/tasks/{tid1}")
    assert del1.status_code == 200
    assert del1.json() == {"task_id": tid1, "queue": "del_q", "status": "READY"}
    assert await fake_redis.exists(redis_mgr.task_key(tid1)) == 0
    assert await fake_redis.zscore(redis_mgr.ready_key("del_q"), tid1) is None

    async with app.state.session_factory() as session:
        rows = (await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid1))).all()
        assert rows == []

    sub2 = await client.post(
        "/api/v1/tasks",
        json={"queue": "del_q", "payload": {"n": 2}, "idempotency_key": "idem-1"},
    )
    assert sub2.status_code == 200
    assert sub2.json()["deduplicated"] is False
    assert sub2.json()["task_id"] != tid1

    # DELAYED task deletion
    sub_delay = await client.post(
        "/api/v1/tasks",
        json={"queue": "del_q", "payload": {"n": 3}, "delay_seconds": 3600},
    )
    tid_delay = sub_delay.json()["task_id"]
    await app.state.flusher.drain_once()
    del_delay = await client.delete(f"/api/v1/tasks/{tid_delay}")
    assert del_delay.status_code == 200
    assert del_delay.json()["status"] == "DELAYED"
    assert (
        await fake_redis.zscore(
            redis_mgr.delay_key(redis_mgr.delay_shard_for(tid_delay)), tid_delay
        )
        is None
    )

    # DEAD task deletion also releases idempotency key
    sub_dead = await client.post(
        "/api/v1/tasks",
        json={"queue": "dead_q", "payload": {"n": 4}, "idempotency_key": "idem-dead"},
    )
    tid_dead = sub_dead.json()["task_id"]
    await _drive_to_dead(client, "dead_q", tid_dead)
    await app.state.flusher.drain_once()
    del_dead = await client.delete(f"/api/v1/tasks/{tid_dead}")
    assert del_dead.status_code == 200
    assert del_dead.json()["status"] == "DEAD"
    assert await fake_redis.lrange(redis_mgr.dlq_key("dead_q"), 0, -1) == []
    resub_dead = await client.post(
        "/api/v1/tasks",
        json={"queue": "dead_q", "payload": {"n": 5}, "idempotency_key": "idem-dead"},
    )
    assert resub_dead.json()["deduplicated"] is False
    assert resub_dead.json()["task_id"] != tid_dead

    # RUNNING -> 409
    sub_run = await client.post("/api/v1/tasks", json={"queue": "run_q", "payload": {}})
    tid_run = sub_run.json()["task_id"]
    pulled = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "run_q", "worker_id": "w1", "batch_size": 1},
    )
    gen = pulled.json()["tasks"][0]["lease_generation"]
    assert (await client.delete(f"/api/v1/tasks/{tid_run}")).status_code == 409

    # SUCCEEDED -> 409
    ack = await client.post(
        f"/api/v1/tasks/{tid_run}/ack",
        json={"queue": "run_q", "worker_id": "w1", "lease_generation": gen, "summary": {}},
    )
    assert ack.status_code == 200
    assert (await client.delete(f"/api/v1/tasks/{tid_run}")).status_code == 409

    # EXPIRED (DB-only) -> 409
    tid_exp = uuid7()
    async with app.state.session_factory.begin() as session:
        session.add(
            TaskRecord(
                task_id=tid_exp,
                queue="exp_q",
                status="EXPIRED",
                priority=5,
                payload={},
                retry_count=0,
                scheduled_at=0,
                created_at=datetime.now(UTC).replace(tzinfo=None),
            )
        )
    assert (await client.delete(f"/api/v1/tasks/{tid_exp}")).status_code == 409


async def test_flusher_ghost_record_protection(app_bundle) -> None:
    app, client, _, _ = app_bundle

    # Submit task and do NOT drain flusher yet
    sub = await client.post("/api/v1/tasks", json={"queue": "ghost_q", "payload": {"k": "v"}})
    tid = sub.json()["task_id"]
    assert app.state.flusher.queue.qsize() == 1

    # Delete before flusher drains
    deleted = await client.delete(f"/api/v1/tasks/{tid}")
    assert deleted.status_code == 200

    # Simulate a late concurrent enqueue after delete suppression
    await app.state.flusher.enqueue(
        {
            "task_id": tid,
            "queue": "ghost_q",
            "priority": 5,
            "status": "READY",
            "idempotency_key": None,
            "payload": {"k": "late"},
            "receipt": None,
            "retry_count": 0,
            "worker_id": None,
            "worker_service": None,
            "scheduled_at": 0,
            "pulled_at": None,
            "finished_at": None,
            "created_at": datetime.now(UTC).replace(tzinfo=None),
            "business_id": None,
            "lease_generation": 0,
        }
    )

    await app.state.flusher.drain_once()

    async with app.state.session_factory() as session:
        row = (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid))
        ).one_or_none()
        assert row is None
    assert (await client.get(f"/api/v1/tasks/{tid}")).status_code == 404


async def test_single_delete_rbac(app_bundle) -> None:
    app, client, _, _ = app_bundle

    _, task_del_headers = await seed_service(
        app,
        "svc-task-del",
        business="biz-a",
        grants=(Grant("task_delete", "biz-a", "q-a"),),
    )
    _, dlq_del_headers = await seed_service(
        app,
        "svc-dlq-del",
        business="biz-a",
        grants=(Grant("dlq_delete", "biz-a", "q-a"),),
    )
    _, no_grant_headers = await seed_service(app, "svc-none", business="biz-a")

    sub_a = await client.post(
        "/api/v1/tasks", json={"queue": "q-a", "business_id": "biz-a", "payload": {}}
    )
    tid_a = sub_a.json()["task_id"]
    sub_b = await client.post(
        "/api/v1/tasks", json={"queue": "q-b", "business_id": "biz-b", "payload": {}}
    )
    tid_b = sub_b.json()["task_id"]

    # No grant -> 403
    assert (await client.delete(f"/api/v1/tasks/{tid_a}", headers=no_grant_headers)).status_code == 403
    # dlq_delete cannot delete READY
    assert (await client.delete(f"/api/v1/tasks/{tid_a}", headers=dlq_del_headers)).status_code == 403
    # task_delete cannot delete other queue/business
    assert (await client.delete(f"/api/v1/tasks/{tid_b}", headers=task_del_headers)).status_code == 403
    # task_delete CAN delete READY in its scope
    assert (await client.delete(f"/api/v1/tasks/{tid_a}", headers=task_del_headers)).status_code == 200

    # dlq_delete CAN delete DEAD in its scope
    sub_dead = await client.post(
        "/api/v1/tasks", json={"queue": "q-a", "business_id": "biz-a", "payload": {}}
    )
    tid_dead = sub_dead.json()["task_id"]
    await _drive_to_dead(client, "q-a", tid_dead)
    assert (await client.delete(f"/api/v1/tasks/{tid_dead}", headers=dlq_del_headers)).status_code == 200

    # task_delete CAN also delete DEAD in its scope
    sub_dead2 = await client.post(
        "/api/v1/tasks", json={"queue": "q-a", "business_id": "biz-a", "payload": {}}
    )
    tid_dead2 = sub_dead2.json()["task_id"]
    await _drive_to_dead(client, "q-a", tid_dead2)
    assert (await client.delete(f"/api/v1/tasks/{tid_dead2}", headers=task_del_headers)).status_code == 200


async def test_dlq_batch_delete(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr

    _, dlq_headers = await seed_service(
        app,
        "svc-dlq-batch",
        business="biz-a",
        grants=(Grant("dlq_delete", "biz-a", "dlq_q"),),
    )
    _, no_perm_headers = await seed_service(
        app,
        "svc-no-dlq-del",
        business="biz-a",
        grants=(Grant("task_delete", "biz-a", "dlq_q"),),
    )

    # Create 3 DEAD tasks and 1 READY task in dlq_q, plus 1 DEAD in other_q
    dead_ids = []
    for i in range(3):
        sub = await client.post(
            "/api/v1/tasks",
            json={
                "queue": "dlq_q",
                "business_id": "biz-a",
                "payload": {"i": i},
                "idempotency_key": f"dlq-idem-{i}",
            },
        )
        tid = sub.json()["task_id"]
        await _drive_to_dead(client, "dlq_q", tid)
        dead_ids.append(tid)

    ready_sub = await client.post(
        "/api/v1/tasks",
        json={"queue": "dlq_q", "business_id": "biz-a", "payload": {"ready": True}},
    )
    ready_tid = ready_sub.json()["task_id"]

    other_sub = await client.post(
        "/api/v1/tasks",
        json={"queue": "other_q", "business_id": "biz-a", "payload": {}},
    )
    other_tid = other_sub.json()["task_id"]
    await _drive_to_dead(client, "other_q", other_tid)
    await app.state.flusher.drain_once()

    # Missing dlq_delete -> 403
    assert (
        await client.post("/api/v1/dlq/dlq_q/delete", json={}, headers=no_perm_headers)
    ).status_code == 403

    # Cross-queue task_id -> 403
    assert (
        await client.post(
            "/api/v1/dlq/dlq_q/delete",
            json={"task_ids": [dead_ids[0], other_tid]},
            headers=dlq_headers,
        )
    ).status_code == 403

    # Delete specific task_ids (including 1 non-DEAD ready task -> skipped_count=1)
    resp = await client.post(
        "/api/v1/dlq/dlq_q/delete",
        json={"task_ids": [dead_ids[0], ready_tid]},
        headers=dlq_headers,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["deleted_count"] == 1
    assert body["skipped_count"] == 1
    assert body["deleted_task_ids"] == [dead_ids[0]]

    # Released idempotency key for dead_ids[0]
    resub = await client.post(
        "/api/v1/tasks",
        json={"queue": "dlq_q", "business_id": "biz-a", "idempotency_key": "dlq-idem-0"},
    )
    assert resub.json()["deduplicated"] is False

    # Delete remaining by limit
    resp2 = await client.post(
        "/api/v1/dlq/dlq_q/delete",
        json={"limit": 10},
        headers=dlq_headers,
    )
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["deleted_count"] == 2
    assert set(body2["deleted_task_ids"]) == {dead_ids[1], dead_ids[2]}
    assert body2["skipped_count"] == 0
    assert await fake_redis.llen(redis_mgr.dlq_key("dlq_q")) == 0


async def test_admin_purge_queue(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr

    _, non_admin_headers = await seed_service(
        app,
        "svc-non-admin",
        business="biz-a",
        grants=(Grant("task_delete", "biz-a", "purge_q"),),
    )

    # Non-admin denied even with task_delete
    assert (
        await client.post("/api/v1/admin/queues/purge_q/purge", headers=non_admin_headers)
    ).status_code == 403

    # RUNNING task (submit and pull first so it doesn't grab r1)
    run_id = (
        await client.post("/api/v1/tasks", json={"queue": "purge_q", "payload": {"k": "run"}})
    ).json()["task_id"]
    pulled = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "purge_q", "worker_id": "w1", "batch_size": 10},
    )
    run_task = next(t for t in pulled.json()["tasks"] if t["task_id"] == run_id)
    # DEAD task
    dead_id = (
        await client.post("/api/v1/tasks", json={"queue": "purge_q", "payload": {"k": "dead"}})
    ).json()["task_id"]
    await _drive_to_dead(client, "purge_q", dead_id)
    # SUCCEEDED task
    ok_id = (
        await client.post("/api/v1/tasks", json={"queue": "purge_q", "payload": {"k": "ok"}})
    ).json()["task_id"]
    ok_pulled = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "purge_q", "worker_id": "w2", "batch_size": 10},
    )
    ok_task = next(t for t in ok_pulled.json()["tasks"] if t["task_id"] == ok_id)
    await client.post(
        f"/api/v1/tasks/{ok_id}/ack",
        json={
            "queue": "purge_q",
            "worker_id": "w2",
            "lease_generation": ok_task["lease_generation"],
            "summary": {},
        },
    )
    # Flushed READY & DELAYED tasks
    r1 = (
        await client.post(
            "/api/v1/tasks",
            json={"queue": "purge_q", "payload": {"k": "r1"}, "idempotency_key": "p-r1"},
        )
    ).json()["task_id"]
    d1 = (
        await client.post(
            "/api/v1/tasks",
            json={"queue": "purge_q", "payload": {"k": "d1"}, "delay_seconds": 3600},
        )
    ).json()["task_id"]

    await app.state.flusher.drain_once()

    # Un-flushed READY & DELAYED tasks (still only in Redis + flusher buffer)
    r2 = (
        await client.post("/api/v1/tasks", json={"queue": "purge_q", "payload": {"k": "r2"}})
    ).json()["task_id"]
    d2 = (
        await client.post(
            "/api/v1/tasks",
            json={"queue": "purge_q", "payload": {"k": "d2"}, "delay_seconds": 3600},
        )
    ).json()["task_id"]

    # Also put a READY task in another queue to ensure it is untouched
    other_id = (
        await client.post("/api/v1/tasks", json={"queue": "keep_q", "payload": {}})
    ).json()["task_id"]

    # Simulate a stale DB row claiming run_id is still READY so purge encounters STATUS_CONFLICT:RUNNING
    async with app.state.session_factory.begin() as session:
        row = (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id == run_id))
        ).one()
        row.status = "READY"

    resp = await client.post("/api/v1/admin/queues/purge_q/purge")
    assert resp.status_code == 200
    body = resp.json()
    assert body["queue"] == "purge_q"
    assert body["deleted_count"] == 4
    assert body["skipped_running_count"] == 1

    # Flush any remaining buffered tasks; purged ones must not reappear
    await app.state.flusher.drain_once()

    for tid in (r1, d1, r2, d2):
        assert await fake_redis.exists(redis_mgr.task_key(tid)) == 0
        assert (await client.get(f"/api/v1/tasks/{tid}")).status_code == 404

    # Idempotency key released for purged task r1
    resub = await client.post(
        "/api/v1/tasks",
        json={"queue": "purge_q", "payload": {"k": "r1-new"}, "idempotency_key": "p-r1"},
    )
    assert resub.json()["deduplicated"] is False

    # RUNNING, DEAD, SUCCEEDED, and other-queue tasks preserved
    assert (await client.get(f"/api/v1/tasks/{run_id}")).json()["status"] == "RUNNING"
    assert run_task["task_id"] == run_id
    assert (await client.get(f"/api/v1/tasks/{dead_id}")).json()["status"] == "DEAD"
    assert (await client.get(f"/api/v1/tasks/{ok_id}")).json()["status"] == "SUCCEEDED"
    assert (await client.get(f"/api/v1/tasks/{other_id}")).json()["status"] == "READY"


async def test_delete_task_handles_mysql_second_precision_truncation_and_midnight_rounding(
    app_bundle,
) -> None:
    app, client, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr
    queue = "mysql_fsp0_q"

    # Case 1: DB truncates fractional seconds to .000 while UUIDv7/Redis has non-zero ms
    now = datetime.now(UTC).replace(tzinfo=None)
    trunc_dt = now.replace(microsecond=0)
    trunc_ms = int(trunc_dt.replace(tzinfo=UTC).timestamp() * 1000) + 456
    tid_trunc = uuid7(trunc_ms)

    await fake_redis.hset(
        redis_mgr.task_key(tid_trunc),
        mapping={
            "queue": queue,
            "priority": "5",
            "status": "READY",
            "payload": "{}",
            "scheduled_at": str(trunc_ms),
            "retry_count": "0",
            "lease_generation": "0",
            "created_at_ms": str(trunc_ms),
        },
    )
    await fake_redis.zadd(redis_mgr.ready_key(queue), {tid_trunc: 1.0})

    # Case 2: DB rounds 23:59:59.654 up across midnight to next_day 00:00:00
    base_midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    prev_sec_ms = int((base_midnight.replace(tzinfo=UTC).timestamp() - 1) * 1000) + 654
    tid_round = uuid7(prev_sec_ms)

    await fake_redis.hset(
        redis_mgr.task_key(tid_round),
        mapping={
            "queue": queue,
            "priority": "5",
            "status": "READY",
            "payload": "{}",
            "scheduled_at": str(prev_sec_ms),
            "retry_count": "0",
            "lease_generation": "0",
            "created_at_ms": str(prev_sec_ms),
        },
    )
    await fake_redis.zadd(redis_mgr.ready_key(queue), {tid_round: 1.0})

    async with app.state.session_factory.begin() as session:
        session.add_all(
            [
                TaskRecord(
                    task_id=tid_trunc,
                    queue=queue,
                    priority=5,
                    status="READY",
                    payload={},
                    scheduled_at=trunc_ms,
                    created_at=trunc_dt,
                    retry_count=0,
                    lease_generation=0,
                ),
                TaskRecord(
                    task_id=tid_round,
                    queue=queue,
                    priority=5,
                    status="READY",
                    payload={},
                    scheduled_at=prev_sec_ms,
                    created_at=base_midnight,
                    retry_count=0,
                    lease_generation=0,
                ),
            ]
        )

    for tid in (tid_trunc, tid_round):
        resp = await client.delete(f"/api/v1/tasks/{tid}")
        assert resp.status_code == 200
        assert await fake_redis.exists(redis_mgr.task_key(tid)) == 0
        async with app.state.session_factory() as session:
            row = (
                await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid))
            ).one_or_none()
            assert row is None

    listing = await client.get("/api/v1/tasks", params={"queue": queue})
    assert listing.status_code == 200
    listed_ids = {item["task_id"] for item in listing.json()["items"]}
    assert tid_trunc not in listed_ids
    assert tid_round not in listed_ids


async def test_reconcile_once_skips_suppressed_deleted_task(app_bundle) -> None:
    app, _, fake_redis, _ = app_bundle
    redis_mgr = app.state.redis_mgr
    now = datetime.now(UTC).replace(tzinfo=None)
    now_ms = int(now.replace(tzinfo=UTC).timestamp() * 1000)

    tid_suppressed = uuid7(now_ms)
    tid_normal = uuid7(now_ms)
    queue = "reconcile_suppress_q"

    async with app.state.session_factory.begin() as session:
        session.add_all(
            [
                TaskRecord(
                    task_id=tid_suppressed,
                    queue=queue,
                    priority=5,
                    status="READY",
                    payload={"artifacts": []},
                    scheduled_at=now_ms,
                    created_at=now,
                    retry_count=0,
                    lease_generation=0,
                    trigger_event_id=uuid7(now_ms),
                ),
                TaskRecord(
                    task_id=tid_normal,
                    queue=queue,
                    priority=5,
                    status="READY",
                    payload={"artifacts": []},
                    scheduled_at=now_ms,
                    created_at=now,
                    retry_count=0,
                    lease_generation=0,
                    trigger_event_id=uuid7(now_ms),
                ),
            ]
        )

    await app.state.flusher.suppress_deleted([tid_suppressed])
    repaired = await app.state.delivery_dispatcher.reconcile_once()
    assert repaired == 1
    assert await fake_redis.exists(redis_mgr.task_key(tid_suppressed)) == 0
    assert await fake_redis.exists(redis_mgr.task_key(tid_normal)) == 1
