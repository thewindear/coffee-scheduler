import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import event

from app.core.access import Grant
from app.core.uuidv7 import uuid7
from app.models.tables import (
    DeliveryDispatch,
    EventRecord,
    EventTypeConfigRecord,
    QueueRecord,
    TaskRecord,
)
from tests.conftest import seed_service


def _attach_sql_counter(engine) -> list[str]:
    queries: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _record(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    return queries


async def test_get_stats_sql_aggregation_constant_queries_and_span_limit(app_bundle):
    app, client, _, engine = app_bundle

    _, monitor_headers = await seed_service(
        app,
        "mon-svc",
        business="biz-mon",
        grants=[Grant("monitor", "biz-mon")],
    )

    # Warm auth cache
    assert (await client.get("/api/v1/deliveries/stats", headers=monitor_headers)).status_code == 200

    now_ms = int(time.time() * 1000)
    now_dt = datetime.now(UTC).replace(tzinfo=None)

    async with app.state.session_factory.begin() as session:
        session.add(
            EventTypeConfigRecord(
                business_id="biz-mon",
                event_type="t1",
                enabled=True,
                e2e_timeout_seconds=10,  # 10s e2e timeout
            )
        )
        # Seed 2 events + 20 mixed dispatches
        for s_idx in range(2):
            ev_id = uuid7(now_ms + 100 + s_idx)
            trace_id = ev_id
            session.add(
                EventRecord(
                    event_id=ev_id,
                    business_id="biz-mon",
                    event_type="t1",
                    trace_id=trace_id,
                    depth=0,
                    producer_id="w1",
                    producer_service="src-svc",
                    emitted_at_ms=now_ms - 30_000,  # 30s ago (> 10s timeout)
                    receipt_hash="h" * 64,
                    summary={},
                    artifacts=[],
                    extra={},
                    recipient_snapshot=[],
                )
            )
            for d_idx in range(10):
                disp_id = uuid7(now_ms + 1000 + s_idx * 10 + d_idx)
                if d_idx < 3:
                    # HTTP SUCCEEDED within 5s (not timed out), 1 retry
                    proc_id = uuid7(now_ms + 2000 + s_idx * 10 + d_idx)
                    session.add(
                        TaskRecord(
                            task_id=proc_id,
                            queue="proc_q",
                            priority=5,
                            status="SUCCEEDED",
                            payload={},
                            retry_count=1,
                            scheduled_at=now_ms,
                            finished_at=(now_ms - 30_000) + 5_000,
                            created_at=now_dt,
                            business_id="biz-mon",
                            trace_id=trace_id,
                            trigger_event_id=ev_id,
                            depth=1,
                        )
                    )
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            event_id=ev_id,
                            trace_id=trace_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s1",
                            target_queue="proc_q",
                            dispatch_kind="normal",
                            normal_dedup_key=f"d-{s_idx}-{d_idx}",
                            status="DISPATCHED",
                            target_task_id=proc_id,
                            emitted_at_ms=now_ms - 30_000,
                        )
                    )
                else:
                    # DEAD (2 retries) -> timed out
                    proc_id = uuid7(now_ms + 2000 + s_idx * 10 + d_idx)
                    session.add(
                        TaskRecord(
                            task_id=proc_id,
                            queue="proc_q",
                            priority=5,
                            status="DEAD",
                            payload={},
                            retry_count=2,
                            scheduled_at=now_ms,
                            created_at=now_dt,
                            business_id="biz-mon",
                            trace_id=trace_id,
                            trigger_event_id=ev_id,
                            depth=1,
                        )
                    )
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            event_id=ev_id,
                            trace_id=trace_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s2",
                            target_queue="proc_q",
                            dispatch_kind="rerun",
                            rerun_idempotency_key=f"r-{s_idx}-{d_idx}",
                            status="DISPATCHED",
                            target_task_id=proc_id,
                            emitted_at_ms=now_ms - 30_000,
                        )
                    )

    queries = _attach_sql_counter(engine)
    resp = await client.get("/api/v1/deliveries/stats", headers=monitor_headers)
    assert resp.status_code == 200
    body = resp.json()

    assert body["event_emitted_count"] == 2
    assert body["target_succeeded_count"] == 6
    assert body["target_failed_count"] == 14
    assert body["auto_retry_count"] == 6 * 1 + 14 * 2
    assert body["manual_rerun_count"] == 14
    assert body["e2e_timeout_count"] == 14

    # Constant number of SQL queries (2 aggregate queries), never N+1
    assert len(queries) <= 3

    # Span exceeding max_query_span_days returns 400
    too_wide_start = (datetime.now(UTC) - timedelta(days=30)).isoformat()
    bad_resp = await client.get(
        "/api/v1/deliveries/stats",
        headers=monitor_headers,
        params={"start_time": too_wide_start},
    )
    assert bad_resp.status_code == 400


async def test_queue_stats_fast_path_and_list_queues_single_worker_scan(app_bundle, monkeypatch):
    app, client, _, _ = app_bundle

    # Create a business-owned queue and a shared queue
    async with app.state.session_factory.begin() as session:
        session.add(QueueRecord(queue="owned_q", business_id="biz-a"))
        session.add(QueueRecord(queue="shared_q", business_id=None))

    _, biz_a_headers = await seed_service(
        app,
        "biz-a-svc",
        business="biz-a",
        grants=[
            Grant("submit", "biz-a", "owned_q"),
            Grant("submit", "biz-a", "shared_q"),
            Grant("monitor", "biz-a", "owned_q"),
            Grant("monitor", "biz-a", "shared_q"),
        ],
    )
    _, biz_b_headers = await seed_service(
        app,
        "biz-b-svc",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "shared_q")],
    )

    for _ in range(3):
        assert (
            await client.post(
                "/api/v1/tasks", headers=biz_a_headers, json={"queue": "owned_q", "payload": {}}
            )
        ).status_code == 200
    for _ in range(2):
        assert (
            await client.post(
                "/api/v1/tasks", headers=biz_a_headers, json={"queue": "shared_q", "payload": {}}
            )
        ).status_code == 200
    assert (
        await client.post(
            "/api/v1/tasks", headers=biz_b_headers, json={"queue": "shared_q", "payload": {}}
        )
    ).status_code == 200

    # Ensure _get_task is NEVER called by get_queue_stats or list_queues_stats
    async def _forbid_get_task(*args, **kwargs):
        raise AssertionError("_get_task must not be called during queue stats")

    monkeypatch.setattr(app.state.dispatcher, "_get_task", _forbid_get_task)

    owned_stats = (await client.get("/api/v1/queues/owned_q/stats", headers=biz_a_headers)).json()
    assert owned_stats["ready_count"] == 3

    shared_stats = (await client.get("/api/v1/queues/shared_q/stats", headers=biz_a_headers)).json()
    assert shared_stats["ready_count"] == 2

    # Verify list_queues_stats calls worker_activity exactly once
    scan_calls = 0
    orig_worker_activity = app.state.dispatcher.worker_activity

    async def _counted_worker_activity(queue=None):
        nonlocal scan_calls
        scan_calls += 1
        return await orig_worker_activity(queue)

    monkeypatch.setattr(app.state.dispatcher, "worker_activity", _counted_worker_activity)

    all_stats_resp = await client.get("/api/v1/queues", headers=biz_a_headers)
    assert all_stats_resp.status_code == 200
    all_stats = all_stats_resp.json()
    by_q = {item["queue"]: item for item in all_stats}
    assert by_q["owned_q"]["ready_count"] == 3
    assert by_q["shared_q"]["ready_count"] == 2
    assert scan_calls == 1


async def test_admin_queues_no_redis_scan_and_constant_sql_queries(app_bundle, monkeypatch):
    app, client, _, engine = app_bundle

    _, admin_headers = await seed_service(
        app,
        "admin-perf",
        administrator=True,
    )
    _, worker_headers = await seed_service(
        app,
        "worker-perf",
        business="biz-p",
        grants=[
            Grant("submit", "biz-p"),
            Grant("pull", "biz-p"),
        ],
    )

    async with app.state.session_factory.begin() as session:
        for idx in range(5):
            session.add(QueueRecord(queue=f"task_q_{idx}", business_id="biz-p"))

    # Warm auth cache
    assert (await client.get("/api/v1/admin/queues", headers=admin_headers)).status_code == 200

    # Pull + heartbeat to populate worker_index
    submit_resp = await client.post(
        "/api/v1/tasks",
        headers=worker_headers,
        json={"queue": "task_q_0", "payload": {}},
    )
    assert submit_resp.status_code == 200
    task_id = submit_resp.json()["task_id"]

    pull_resp = await client.post(
        "/api/v1/tasks/pull",
        headers=worker_headers,
        json={"queue": "task_q_0", "worker_id": "w-perf"},
    )
    assert pull_resp.status_code == 200
    pulled = pull_resp.json()["tasks"]
    assert len(pulled) == 1

    hb_resp = await client.post(
        f"/api/v1/tasks/{task_id}/heartbeat",
        headers=worker_headers,
        json={
            "queue": "task_q_0",
            "worker_id": "w-perf",
            "lease_generation": pulled[0]["lease_generation"],
        },
    )
    assert hb_resp.status_code == 200

    # Forbid full-keyspace scan_iter on worker_activity
    def _forbid_scan_iter(*args, **kwargs):
        raise AssertionError("redis.scan_iter must not be called by worker_activity")

    monkeypatch.setattr(app.state.redis, "scan_iter", _forbid_scan_iter)

    queries = _attach_sql_counter(engine)
    admin_queues_resp = await client.get("/api/v1/admin/queues", headers=admin_headers)
    assert admin_queues_resp.status_code == 200
    by_q = {item["queue"]: item for item in admin_queues_resp.json()}
    assert by_q["task_q_0"]["worker_count"] == 1
    assert by_q["task_q_0"]["running_count"] == 1
    assert by_q["task_q_1"]["worker_count"] == 0
    # Single DB session with 4 bounded queries (queues, subscription_queues, event_subscriptions, cron_jobs)
    assert len(queries) <= 5

    workers_resp = await client.get("/api/v1/admin/workers", headers=admin_headers)
    assert workers_resp.status_code == 200
    assert workers_resp.json()["online_count"] == 1
    workers_q = await client.get(
        "/api/v1/admin/workers", headers=admin_headers, params={"queue": "task_q_0"}
    )
    assert workers_q.status_code == 200
    assert workers_q.json()["online_count"] == 1
    workers_other = await client.get(
        "/api/v1/admin/workers", headers=admin_headers, params={"queue": "task_q_1"}
    )
    assert workers_other.status_code == 200
    assert workers_other.json()["online_count"] == 0
