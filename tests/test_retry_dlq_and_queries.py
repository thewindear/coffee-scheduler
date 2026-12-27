import asyncio
import time

from fastapi import HTTPException

from app.core.access import Grant
from tests.conftest import seed_service


async def test_nack_retry_dlq_and_batch_retry(app_bundle):
    app, client, _, _ = app_bundle

    # Submit task with max_retries=1
    r = await client.post(
        "/api/v1/tasks",
        json={"queue": "dlq_q", "payload": {"url": "bad"}, "max_retries": 1},
    )
    tid = r.json()["task_id"]

    # First pull -> nack(retryable=True) -> RETRY
    await client.post(
        "/api/v1/tasks/pull", json={"queue": "dlq_q", "worker_id": "w1", "batch_size": 1}
    )
    n1 = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        json={
            "queue": "dlq_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "error_code": "TIMEOUT",
            "error_message": "upstream 504",
            "retryable": True,
        },
    )
    assert n1.status_code == 200
    assert n1.json()["outcome"] == "RETRY"
    assert n1.json()["retry_count"] == 1

    # Pump retry back to ready
    await asyncio.sleep(0.03)
    await app.state.scheduler.pump_once()

    # Second pull -> nack -> DEAD
    await client.post(
        "/api/v1/tasks/pull", json={"queue": "dlq_q", "worker_id": "w1", "batch_size": 1}
    )
    n2 = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        json={
            "queue": "dlq_q",
            "worker_id": "w1",
            "lease_generation": 2,
            "error_code": "TIMEOUT",
            "error_message": "still 504",
            "retryable": True,
        },
    )
    assert n2.json()["outcome"] == "DEAD"

    # Fast-fail task (retryable=False) directly into DEAD
    r_fast = await client.post(
        "/api/v1/tasks",
        json={"queue": "dlq_q", "payload": {"url": "404"}, "max_retries": 5},
    )
    tid_fast = r_fast.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull", json={"queue": "dlq_q", "worker_id": "w1", "batch_size": 1}
    )
    nf = await client.post(
        f"/api/v1/tasks/{tid_fast}/nack",
        json={
            "queue": "dlq_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "error_code": "NOT_FOUND",
            "error_message": "404",
            "retryable": False,
        },
    )
    assert nf.json()["outcome"] == "DEAD"

    await app.state.flusher.drain_once()

    # Check queue stats
    stats = (await client.get("/api/v1/queues/dlq_q/stats")).json()
    assert stats["dlq_count"] == 2
    assert stats["worker_count"] == 1

    # Batch retry DLQ
    batch_retry = await client.post("/api/v1/dlq/dlq_q/retry", json={"limit": 10})
    assert batch_retry.status_code == 200
    assert len(batch_retry.json()) == 2

    stats_after = (await client.get("/api/v1/queues/dlq_q/stats")).json()
    assert stats_after["dlq_count"] == 0
    assert stats_after["ready_count"] == 2


async def test_lease_reap_cold_hot_lookup_and_cursor_pagination(app_bundle):
    app, client, fake_redis, _ = app_bundle

    # Create 3 tasks and complete them
    tids = []
    for idx in range(3):
        r = await client.post("/api/v1/tasks", json={"queue": "page_q", "payload": {"idx": idx}})
        tid = r.json()["task_id"]
        tids.append(tid)
        await client.post(
            "/api/v1/tasks/pull", json={"queue": "page_q", "worker_id": "w1", "batch_size": 1}
        )
        await client.post(
            f"/api/v1/tasks/{tid}/ack",
            json={
                "queue": "page_q",
                "worker_id": "w1",
                "lease_generation": 1,
                "summary": {"idx": idx},
            },
        )

    await app.state.flusher.drain_once()

    # Delete Redis key for first task to test DB fallback via UUIDv7 partition pruning
    await fake_redis.delete(app.state.redis_mgr.task_key(tids[0]))
    db_detail = (await client.get(f"/api/v1/tasks/{tids[0]}")).json()
    assert db_detail["source"] == "db"
    assert db_detail["status"] == "SUCCEEDED"

    # Cursor pagination with limit=2
    p1 = (await client.get("/api/v1/tasks?queue=page_q&status=SUCCEEDED&limit=2")).json()
    assert len(p1["items"]) == 2
    assert p1["next_cursor"] is not None

    p2 = (
        await client.get(
            f"/api/v1/tasks?queue=page_q&status=SUCCEEDED&limit=2&cursor={p1['next_cursor']}"
        )
    ).json()
    assert len(p2["items"]) == 1
    assert p2["next_cursor"] is None

    # Lease expiration reap test
    r_exp = await client.post(
        "/api/v1/tasks",
        json={"queue": "reap_q", "payload": {}, "max_retries": 0, "lease_seconds": 1},
    )
    tid_exp = r_exp.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull", json={"queue": "reap_q", "worker_id": "w-dead", "batch_size": 1}
    )
    # Force lease score into the past
    await fake_redis.zadd(
        app.state.redis_mgr.lease_key("reap_q"), {tid_exp: int(time.time() * 1000) - 1000}
    )
    reaped = await app.state.scheduler.reap_once()
    assert reaped == 1
    # Before flusher drains, Redis tombstone still reflects DEAD status immediately
    tombstone_detail = (await client.get(f"/api/v1/tasks/{tid_exp}")).json()
    assert tombstone_detail["status"] == "DEAD"
    await app.state.flusher.drain_once()
    dead_detail = (await client.get(f"/api/v1/tasks/{tid_exp}")).json()
    assert dead_detail["status"] == "DEAD"
    assert dead_detail["receipt"]["error_code"] == "LEASE_TIMEOUT"


async def test_cron_job_crud_and_trigger(app_bundle):
    app, client, _, _ = app_bundle

    c_resp = await client.post(
        "/api/v1/cron-jobs",
        json={
            "name": "daily-crawl",
            "queue": "cron_q",
            "priority": 8,
            "cron_expr": "* * * * *",
            "payload": {"target": "news"},
        },
    )
    assert c_resp.status_code == 201
    job_id = c_resp.json()["id"]

    # Force next_run_at into past so scan_cron_once triggers immediately
    from sqlalchemy import update

    from app.models.tables import CronJob

    async with app.state.session_factory() as session:
        await session.execute(
            update(CronJob)
            .where(CronJob.id == job_id)
            .values(next_run_at=int(time.time() * 1000) - 1000)
        )
        await session.commit()

    triggered = await app.state.scheduler.scan_cron_once()
    assert triggered == 1

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "cron_q", "worker_id": "w-cron", "batch_size": 5},
        )
    ).json()["tasks"]
    assert len(pulled) == 1
    assert pulled[0]["priority"] == 8
    assert pulled[0]["payload"] == {"target": "news"}


async def test_dlq_retry_count_tracking_and_persistence(app_bundle):
    app, client, _, _ = app_bundle

    # 1. Newly created and directly succeeded task keeps dlq_retry_count == 0
    r_ok = await client.post(
        "/api/v1/tasks", json={"queue": "dlq_cnt_q", "payload": {"case": "ok"}}
    )
    assert r_ok.status_code == 200
    ok_tid = r_ok.json()["task_id"]
    assert (await client.get(f"/api/v1/tasks/{ok_tid}")).json()["dlq_retry_count"] == 0

    pulled_ok = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_ok = await client.post(
        f"/api/v1/tasks/{ok_tid}/ack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled_ok["lease_generation"],
            "summary": {"done": True},
        },
    )
    assert ack_ok.status_code == 200
    await app.state.flusher.drain_once()

    ok_detail = (await client.get(f"/api/v1/tasks/{ok_tid}")).json()
    assert ok_detail["dlq_retry_count"] == 0

    # Manual retry of SUCCEEDED task does NOT increment dlq_retry_count
    retry_ok = await client.post(f"/api/v1/tasks/{ok_tid}/retry", json={})
    assert retry_ok.status_code == 200
    assert (await client.get(f"/api/v1/tasks/{ok_tid}")).json()["dlq_retry_count"] == 0

    # Drain retried ok task so pull only picks up the next task
    pulled_ok2 = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    await client.post(
        f"/api/v1/tasks/{ok_tid}/ack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled_ok2["lease_generation"],
            "summary": {"done": True},
        },
    )
    await app.state.flusher.drain_once()

    # 2. Task enters DEAD -> initial dlq_retry_count == 0
    r_dead = await client.post(
        "/api/v1/tasks",
        json={"queue": "dlq_cnt_q", "payload": {"case": "poison"}, "max_retries": 0},
    )
    assert r_dead.status_code == 200
    dead_tid = r_dead.json()["task_id"]

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    nack = await client.post(
        f"/api/v1/tasks/{dead_tid}/nack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled["lease_generation"],
            "error_code": "ERR",
            "error_message": "boom",
            "retryable": False,
        },
    )
    assert nack.json()["outcome"] == "DEAD"
    await app.state.flusher.drain_once()

    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 0
    dlq_list = (await client.get("/api/v1/dlq/dlq_cnt_q")).json()
    assert len(dlq_list) == 1
    assert dlq_list[0]["dlq_retry_count"] == 0

    # Single retry from DEAD -> dlq_retry_count == 1 immediately in Redis hot path
    r1 = await client.post(f"/api/v1/tasks/{dead_tid}/retry", json={})
    assert r1.status_code == 200
    hot_detail = (await client.get(f"/api/v1/tasks/{dead_tid}")).json()
    assert hot_detail["dlq_retry_count"] == 1
    assert hot_detail["status"] == "READY"

    # Fail again into DEAD (Redis Hash pruned by nack.lua); MySQL preserves dlq_retry_count == 1
    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    nack = await client.post(
        f"/api/v1/tasks/{dead_tid}/nack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled["lease_generation"],
            "error_code": "ERR",
            "error_message": "boom again",
            "retryable": False,
        },
    )
    assert nack.json()["outcome"] == "DEAD"
    await app.state.flusher.drain_once()

    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 1
    task_items = (await client.get("/api/v1/tasks?queue=dlq_cnt_q&status=DEAD")).json()["items"]
    assert task_items[0]["task_id"] == dead_tid
    assert task_items[0]["dlq_retry_count"] == 1
    dlq_list = (await client.get("/api/v1/dlq/dlq_cnt_q")).json()
    assert dlq_list[0]["dlq_retry_count"] == 1

    # 3. Batch retry increments 1 -> 2, and further manual retries (2 -> 3) are not blocked
    batch = await client.post("/api/v1/dlq/dlq_cnt_q/retry", json={"limit": 10})
    assert batch.status_code == 200
    assert len(batch.json()) == 1
    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 2

    # Fail again into DEAD
    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    await client.post(
        f"/api/v1/tasks/{dead_tid}/nack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled["lease_generation"],
            "error_code": "ERR",
            "error_message": "boom 3",
            "retryable": False,
        },
    )
    await app.state.flusher.drain_once()
    d2 = (await client.get(f"/api/v1/tasks/{dead_tid}")).json()
    assert d2["status"] == "DEAD"
    assert d2["dlq_retry_count"] == 2

    # Retry a 3rd time (manual retry not blocked, keeps incrementing)
    r3 = await client.post(f"/api/v1/tasks/{dead_tid}/retry", json={})
    assert r3.status_code == 200
    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 3

    # 4. Task succeeds after 3 DLQ retries -> manual retry of SUCCEEDED preserves 3
    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "dlq_cnt_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_final = await client.post(
        f"/api/v1/tasks/{dead_tid}/ack",
        json={
            "queue": "dlq_cnt_q",
            "worker_id": "w1",
            "lease_generation": pulled["lease_generation"],
            "summary": {"recovered": True},
        },
    )
    assert ack_final.status_code == 200
    await app.state.flusher.drain_once()
    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 3

    r_rerun = await client.post(f"/api/v1/tasks/{dead_tid}/retry", json={})
    assert r_rerun.status_code == 200
    assert (await client.get(f"/api/v1/tasks/{dead_tid}")).json()["dlq_retry_count"] == 3


async def _fail_tasks_to_dlq(client, queue: str, count: int, *, business_id: str | None = None):
    task_ids: list[str] = []
    for start in range(0, count, 500):
        batch_size = min(500, count - start)
        items = []
        for i in range(batch_size):
            item = {"queue": queue, "payload": {"idx": start + i}, "max_retries": 0}
            if business_id is not None:
                item["business_id"] = business_id
            items.append(item)
        resp = await client.post("/api/v1/tasks/batch", json={"tasks": items})
        assert resp.status_code == 200
        task_ids.extend(r["task_id"] for r in resp.json())

    remaining = len(task_ids)
    while remaining > 0:
        pull = await client.post(
            "/api/v1/tasks/pull",
            json={"queue": queue, "worker_id": "w-fail", "batch_size": min(100, remaining)},
        )
        assert pull.status_code == 200
        pulled = pull.json()["tasks"]
        assert pulled
        for task in pulled:
            nack = await client.post(
                f"/api/v1/tasks/{task['task_id']}/nack",
                json={
                    "queue": queue,
                    "worker_id": "w-fail",
                    "lease_generation": task["lease_generation"],
                    "error_code": "UPSTREAM_SSL",
                    "error_message": "handshake failed",
                    "retryable": False,
                },
            )
            assert nack.status_code == 200
            assert nack.json()["outcome"] == "DEAD"
        remaining -= len(pulled)

    return task_ids


async def test_dlq_retry_all_over_500_batches(app_bundle):
    app, client, _, _ = app_bundle
    queue = "dlq_all_large_q"

    await _fail_tasks_to_dlq(client, queue, 520)
    await app.state.flusher.drain_once()

    stats_before = (await client.get(f"/api/v1/queues/{queue}/stats")).json()
    assert stats_before["dlq_count"] == 520

    resp = await client.post(f"/api/v1/dlq/{queue}/retry-all")
    assert resp.status_code == 200
    assert resp.json() == {
        "queue": queue,
        "retried_count": 520,
        "skipped_count": 0,
    }

    stats_after = (await client.get(f"/api/v1/queues/{queue}/stats")).json()
    assert stats_after["dlq_count"] == 0
    assert stats_after["ready_count"] == 520


async def test_dlq_retry_all_snapshot_prevents_infinite_loop(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_all_loop_q"

    expected_ids = await _fail_tasks_to_dlq(client, queue, 3)
    await app.state.flusher.drain_once()

    dispatcher = app.state.dispatcher
    real_retry_task = dispatcher._retry_task
    retried_ids: list[str] = []

    async def failing_retry_task(detail, req):
        res = await real_retry_task(detail, req)
        retried_ids.append(detail.task_id)
        # Simulate task immediately failing and being pushed back to Redis DLQ
        await fake_redis.rpush(app.state.redis_mgr.dlq_key(queue), detail.task_id)
        return res

    dispatcher._retry_task = failing_retry_task
    try:
        resp = await client.post(f"/api/v1/dlq/{queue}/retry-all")
    finally:
        dispatcher._retry_task = real_retry_task

    assert resp.status_code == 200
    assert resp.json() == {
        "queue": queue,
        "retried_count": 3,
        "skipped_count": 0,
    }
    assert len(retried_ids) == 3
    assert set(retried_ids) == set(expected_ids)


async def test_dlq_retry_all_skips_non_dead_conflict_and_out_of_scope(app_bundle):
    app, client, fake_redis, _ = app_bundle
    queue = "dlq_all_scope_q"

    biz_a_ids = await _fail_tasks_to_dlq(client, queue, 4, business_id="biz-a")
    biz_b_ids = await _fail_tasks_to_dlq(client, queue, 1, business_id="biz-b")
    await app.state.flusher.drain_once()

    # Retry one biz-a task to READY, then re-push its ID as a stale entry into Redis DLQ
    stale_tid = biz_a_ids[0]
    conflict_tid = biz_a_ids[1]
    retry_one = await client.post(f"/api/v1/tasks/{stale_tid}/retry", json={})
    assert retry_one.status_code == 200
    await fake_redis.rpush(app.state.redis_mgr.dlq_key(queue), stale_tid)

    _, biz_a_headers = await seed_service(
        app,
        "dlq-retry-biz-a",
        business="biz-a",
        grants=[Grant("dlq_retry", "biz-a", queue)],
    )

    dispatcher = app.state.dispatcher
    real_retry_task = dispatcher._retry_task

    async def conflict_retry_task(detail, req):
        if detail.task_id == conflict_tid:
            raise HTTPException(status_code=409, detail="Concurrent status conflict")
        return await real_retry_task(detail, req)

    dispatcher._retry_task = conflict_retry_task
    try:
        resp = await client.post(f"/api/v1/dlq/{queue}/retry-all", headers=biz_a_headers)
    finally:
        dispatcher._retry_task = real_retry_task

    assert resp.status_code == 200
    assert resp.json() == {
        "queue": queue,
        "retried_count": 2,
        "skipped_count": 2,
    }

    # Verify biz-b task was untouched and remains DEAD
    biz_b_detail = (await client.get(f"/api/v1/tasks/{biz_b_ids[0]}")).json()
    assert biz_b_detail["status"] == "DEAD"


async def test_dlq_retry_all_forbidden_without_permission(app_bundle):
    app, client, _, _ = app_bundle
    queue = "dlq_all_auth_q"

    _, read_only_headers = await seed_service(
        app,
        "dlq-read-only",
        business="biz-a",
        grants=[Grant("dlq_read", "biz-a", queue)],
    )
    _, other_queue_headers = await seed_service(
        app,
        "dlq-other-queue",
        business="biz-a",
        grants=[Grant("dlq_retry", "biz-a", "other_queue")],
    )

    r1 = await client.post(f"/api/v1/dlq/{queue}/retry-all", headers=read_only_headers)
    assert r1.status_code == 403

    r2 = await client.post(f"/api/v1/dlq/{queue}/retry-all", headers=other_queue_headers)
    assert r2.status_code == 403
