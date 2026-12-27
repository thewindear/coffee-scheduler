from datetime import datetime

from sqlalchemy import update

from app.core.access import Grant
from app.core.system_settings import (
    dlq_auto_retry_lock_key,
    get_dlq_auto_retry_last_run,
    get_dlq_auto_retry_policy,
    run_dlq_auto_retry,
    save_dlq_auto_retry_policy,
)
from app.models.tables import QueueRecord, TaskRecord
from tests.conftest import seed_service


async def _submit_and_move_to_dlq(client, queue: str, payload: dict) -> str:
    res = await client.post(
        "/api/v1/tasks",
        json={"queue": queue, "payload": payload, "max_retries": 0},
    )
    assert res.status_code == 200, res.text
    task_id = res.json()["task_id"]

    pull = await client.post(
        "/api/v1/tasks/pull",
        json={"worker_id": "w-test", "queue": queue, "batch_size": 1},
    )
    assert pull.status_code == 200, pull.text
    pulled_items = pull.json()["tasks"]
    assert len(pulled_items) == 1
    pulled = pulled_items[0]
    assert pulled["task_id"] == task_id

    nack = await client.post(
        f"/api/v1/tasks/{task_id}/nack",
        json={
            "queue": queue,
            "worker_id": "w-test",
            "lease_generation": pulled["lease_generation"],
            "retryable": False,
            "error_code": "SSL_TIMEOUT",
            "error_message": "Simulated transient upstream failure",
        },
    )
    assert nack.status_code == 200, nack.text
    assert nack.json()["outcome"] == "DEAD"
    return task_id


async def _set_dlq_retry_count(app, task_id: str, count: int) -> None:
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskRecord)
            .where(TaskRecord.task_id == task_id)
            .values(dlq_retry_count=count)
        )
    await app.state.redis.hset(
        app.state.redis_mgr.task_key(task_id),
        "dlq_retry_count",
        str(count),
    )


async def test_dlq_auto_retry_api_defaults_permissions_validation_and_patch(app_bundle) -> None:
    app, client, _, _ = app_bundle

    # Default GET
    res = await client.get("/api/v1/admin/settings/dlq-auto-retry")
    assert res.status_code == 200
    assert res.json() == {
        "enabled": False,
        "schedule_time": "04:00",
        "max_dlq_retries": 3,
        "excluded_queues": [],
        "last_scheduled_date": None,
        "last_run": None,
    }

    # Non-admin 403
    _, svc_headers = await seed_service(
        app,
        "non-admin-dlq-retry-svc",
        business="biz-a",
        grants=(Grant("monitor", "biz-a"),),
    )
    for method, path, kwargs in (
        ("GET", "/api/v1/admin/settings/dlq-auto-retry", {}),
        ("PATCH", "/api/v1/admin/settings/dlq-auto-retry", {"json": {"enabled": True}}),
        ("POST", "/api/v1/admin/settings/dlq-auto-retry/run", {}),
    ):
        r = await client.request(method, path, headers=svc_headers, **kwargs)
        assert r.status_code == 403

    # Validation 422
    for bad_payload in (
        {"max_dlq_retries": 0},
        {"max_dlq_retries": -2},
        {"max_dlq_retries": True},
        {"schedule_time": "25:00"},
        {"schedule_time": "4:00"},
        {"unknown_field": 123},
    ):
        r = await client.patch("/api/v1/admin/settings/dlq-auto-retry", json=bad_payload)
        assert r.status_code == 422, f"Expected 422 for {bad_payload}, got {r.status_code}"

    # Preserve last_scheduled_date and deduplicate/strip excluded_queues
    await save_dlq_auto_retry_policy(
        app.state.session_factory,
        {
            "enabled": False,
            "schedule_time": "04:00",
            "max_dlq_retries": 3,
            "excluded_queues": [],
            "last_scheduled_date": "2026-12-26",
        },
    )
    patch_res = await client.patch(
        "/api/v1/admin/settings/dlq-auto-retry",
        json={
            "enabled": True,
            "schedule_time": "05:15",
            "max_dlq_retries": 5,
            "excluded_queues": ["  q-skip ", "", "q-skip", "q-other"],
        },
    )
    assert patch_res.status_code == 200
    patched = patch_res.json()
    assert patched["enabled"] is True
    assert patched["schedule_time"] == "05:15"
    assert patched["max_dlq_retries"] == 5
    assert patched["excluded_queues"] == ["q-skip", "q-other"]
    assert patched["last_scheduled_date"] == "2026-12-26"


async def test_dlq_auto_retry_skips_paused_excluded_and_max_retries(app_bundle) -> None:
    app, client, _, _ = app_bundle

    async with app.state.session_factory.begin() as session:
        session.add_all(
            [
                QueueRecord(queue="q-paused", paused=False),
                QueueRecord(queue="q-excluded", paused=False),
                QueueRecord(queue="q-normal", paused=False),
            ]
        )

    tid_paused = await _submit_and_move_to_dlq(client, "q-paused", {"k": "paused"})
    tid_excluded = await _submit_and_move_to_dlq(client, "q-excluded", {"k": "excluded"})
    tid_retry = await _submit_and_move_to_dlq(client, "q-normal", {"k": "retry"})
    tid_capped = await _submit_and_move_to_dlq(client, "q-normal", {"k": "capped"})

    async with app.state.session_factory.begin() as session:
        paused_row = await session.get(QueueRecord, "q-paused")
        assert paused_row is not None
        paused_row.paused = True

    await _set_dlq_retry_count(app, tid_retry, 2)
    await _set_dlq_retry_count(app, tid_capped, 3)

    summary = await run_dlq_auto_retry(
        app.state.dispatcher,
        app.state.session_factory,
        policy={
            "enabled": False,
            "schedule_time": "04:00",
            "max_dlq_retries": 3,
            "excluded_queues": ["q-excluded"],
            "last_scheduled_date": None,
        },
        triggered_by="manual",
    )

    assert summary["error"] is None
    assert summary["processed_queues"] == ["q-normal"]
    assert summary["skipped_paused_queues"] == ["q-paused"]
    assert summary["skipped_excluded_queues"] == ["q-excluded"]
    assert summary["retried_count"] == 1
    assert summary["skipped_max_retries_count"] == 1

    # Verify task states and dlq_retry_count
    d_paused = await client.get(f"/api/v1/tasks/{tid_paused}")
    assert d_paused.json()["status"] == "DEAD"

    d_excluded = await client.get(f"/api/v1/tasks/{tid_excluded}")
    assert d_excluded.json()["status"] == "DEAD"

    d_capped = await client.get(f"/api/v1/tasks/{tid_capped}")
    assert d_capped.json()["status"] == "DEAD"
    assert d_capped.json()["dlq_retry_count"] == 3

    d_retry = await client.get(f"/api/v1/tasks/{tid_retry}")
    assert d_retry.json()["status"] == "READY"
    assert d_retry.json()["dlq_retry_count"] == 3

    last_run = await get_dlq_auto_retry_last_run(app.state.session_factory)
    assert last_run is not None
    assert last_run["retried_count"] == 1
    assert last_run["skipped_max_retries_count"] == 1


async def test_dlq_auto_retry_snapshot_prevents_infinite_loop(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle

    tid = await _submit_and_move_to_dlq(client, "q-loop", {"k": "loop"})
    # Push duplicate reference to the DLQ list to simulate duplicate entries
    await fake_redis.rpush(app.state.redis_mgr.dlq_key("q-loop"), tid)

    calls = 0
    original_retry = app.state.dispatcher._retry_task

    async def failing_retry(detail, req):
        nonlocal calls
        calls += 1
        res = await original_retry(detail, req)
        # Immediately push task back to DLQ to simulate rapid failure recirculation
        await fake_redis.rpush(app.state.redis_mgr.dlq_key("q-loop"), detail.task_id)
        return res

    app.state.dispatcher._retry_task = failing_retry
    try:
        summary = await run_dlq_auto_retry(
            app.state.dispatcher,
            app.state.session_factory,
            policy={
                "enabled": False,
                "schedule_time": "04:00",
                "max_dlq_retries": 3,
                "excluded_queues": [],
                "last_scheduled_date": None,
            },
            triggered_by="manual",
        )
    finally:
        app.state.dispatcher._retry_task = original_retry

    assert summary["error"] is None
    assert summary["retried_count"] == 1
    assert calls == 1


async def test_scheduler_dlq_auto_retry_daily_trigger_and_lock(app_bundle) -> None:
    app, _, fake_redis, _ = app_bundle
    scheduler = app.state.scheduler
    now = datetime(2026, 12, 27, 4, 5).astimezone()

    # Disabled by default -> skipped
    assert await scheduler.auto_retry_dlq_once(now_local=now) is None

    await save_dlq_auto_retry_policy(
        app.state.session_factory,
        {
            "enabled": True,
            "schedule_time": "04:00",
            "max_dlq_retries": 3,
            "excluded_queues": [],
            "last_scheduled_date": None,
        },
    )

    # Before schedule_time -> skipped
    before = datetime(2026, 12, 27, 3, 59).astimezone()
    assert await scheduler.auto_retry_dlq_once(now_local=before) is None

    # Redis lock held -> skipped
    lock = fake_redis.lock(
        dlq_auto_retry_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        assert await scheduler.auto_retry_dlq_once(now_local=now) is None
    finally:
        await lock.release()

    # At/after schedule_time -> runs once
    summary = await scheduler.auto_retry_dlq_once(now_local=now)
    assert summary is not None
    assert summary["triggered_by"] == "scheduled"
    assert summary["error"] is None

    policy = await get_dlq_auto_retry_policy(app.state.session_factory)
    assert policy["last_scheduled_date"] == "2026-12-27"
    assert await get_dlq_auto_retry_last_run(app.state.session_factory) is not None

    # Same local date -> skipped
    later = datetime(2026, 12, 27, 23, 59).astimezone()
    assert await scheduler.auto_retry_dlq_once(now_local=later) is None


async def test_manual_dlq_auto_retry_run_and_409_conflict(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle

    tid = await _submit_and_move_to_dlq(client, "q-manual", {"k": "manual"})

    # Runs even when enabled=false
    run_res = await client.post("/api/v1/admin/settings/dlq-auto-retry/run")
    assert run_res.status_code == 200
    run_data = run_res.json()
    assert run_data["triggered_by"] == "manual"
    assert run_data["processed_queues"] == ["q-manual"]
    assert run_data["retried_count"] == 1
    assert run_data["skipped_max_retries_count"] == 0
    assert run_data["error"] is None

    task_res = await client.get(f"/api/v1/tasks/{tid}")
    assert task_res.json()["status"] == "READY"
    assert task_res.json()["dlq_retry_count"] == 1

    # GET includes persisted last_run
    after_run = await client.get("/api/v1/admin/settings/dlq-auto-retry")
    assert after_run.status_code == 200
    assert after_run.json()["last_run"]["retried_count"] == 1

    # Manual trigger returns 409 when Redis lock is held
    lock = fake_redis.lock(
        dlq_auto_retry_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        conflict = await client.post("/api/v1/admin/settings/dlq-auto-retry/run")
        assert conflict.status_code == 409
    finally:
        await lock.release()
