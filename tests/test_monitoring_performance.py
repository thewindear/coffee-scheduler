import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import event

from app.core.access import Grant
from app.core.uuidv7 import uuid7
from app.models.tables import (
    DeliveryDispatch,
    QueueRecord,
    TaskCompletion,
    TaskRecord,
    TaskTypeConfigRecord,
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
            TaskTypeConfigRecord(
                business_id="biz-mon",
                task_type="t1",
                queue="src_q",
                delivery_enabled=True,
                default_services=[],
                shared_grants=[],
                e2e_timeout_seconds=10,  # 10s e2e timeout
            )
        )
        # Seed 2 source completions + 20 mixed dispatches
        for s_idx in range(2):
            src_id = uuid7(now_ms + s_idx)
            comp_id = uuid7(now_ms + 100 + s_idx)
            session.add(
                TaskRecord(
                    task_id=src_id,
                    queue="src_q",
                    priority=5,
                    status="SUCCEEDED",
                    payload={},
                    scheduled_at=now_ms,
                    created_at=now_dt,
                    task_kind="source",
                    business_id="biz-mon",
                    task_type="t1",
                )
            )
            session.add(
                TaskCompletion(
                    completion_id=comp_id,
                    source_task_id=src_id,
                    lease_generation=1,
                    business_id="biz-mon",
                    task_type="t1",
                    worker_id="w1",
                    worker_service="src-svc",
                    completed_at_ms=now_ms - 30_000,  # 30s ago (> 10s timeout)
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
                            task_kind="processing",
                            business_id="biz-mon",
                            task_type="t1",
                        )
                    )
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            completion_id=comp_id,
                            source_task_id=src_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s1",
                            target_queue="proc_q",
                            delivery_mode="http",
                            dispatch_kind="normal",
                            normal_dedup_key=f"d-{s_idx}-{d_idx}",
                            status="DISPATCHED",
                            processing_task_id=proc_id,
                            completed_at_ms=now_ms - 30_000,
                        )
                    )
                elif d_idx < 5:
                    # HTTP DEAD (2 retries) -> timed out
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
                            task_kind="processing",
                            business_id="biz-mon",
                            task_type="t1",
                        )
                    )
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            completion_id=comp_id,
                            source_task_id=src_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s2",
                            target_queue="proc_q",
                            delivery_mode="http",
                            dispatch_kind="rerun",
                            rerun_idempotency_key=f"r-{s_idx}-{d_idx}",
                            status="DISPATCHED",
                            processing_task_id=proc_id,
                            completed_at_ms=now_ms - 30_000,
                        )
                    )
                elif d_idx < 8:
                    # Kafka published (not timed out)
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            completion_id=comp_id,
                            source_task_id=src_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s3",
                            target_queue="proc_q",
                            delivery_mode="kafka",
                            dispatch_kind="normal",
                            normal_dedup_key=f"d-{s_idx}-{d_idx}",
                            status="KAFKA_PUBLISHED",
                            completed_at_ms=now_ms - 30_000,
                        )
                    )
                else:
                    # Kafka failed -> timed out
                    session.add(
                        DeliveryDispatch(
                            dispatch_id=disp_id,
                            completion_id=comp_id,
                            source_task_id=src_id,
                            business_id="biz-mon",
                            recipient_service="rec",
                            step="s4",
                            target_queue="proc_q",
                            delivery_mode="kafka",
                            dispatch_kind="normal",
                            normal_dedup_key=f"d-{s_idx}-{d_idx}",
                            status="PENDING",
                            last_error="broker_down",
                            completed_at_ms=now_ms - 30_000,
                        )
                    )

    queries = _attach_sql_counter(engine)
    resp = await client.get("/api/v1/deliveries/stats", headers=monitor_headers)
    assert resp.status_code == 200
    body = resp.json()

    assert body["source_succeeded_count"] == 2
    assert body["processing_succeeded_count"] == 6
    assert body["processing_failed_count"] == 4
    assert body["auto_retry_count"] == 6 * 1 + 4 * 2
    assert body["manual_rerun_count"] == 4
    assert body["kafka_published_count"] == 6
    assert body["kafka_failed_count"] == 4
    assert body["kafka_unknown_processing_count"] == 6
    assert body["e2e_timeout_count"] == 4 + 4  # 4 HTTP DEAD + 4 Kafka failed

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
