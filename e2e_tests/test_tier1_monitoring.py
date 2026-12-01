import re
from datetime import UTC, datetime, timedelta

import pytest

from app.core.access import Grant
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    ack_task,
    assert_route_wired,
    complete_normal_task,
    create_cron_job,
    create_subscription,
    heartbeat_leased_task,
    nack_task,
    pull_tasks,
    read_feature_sources,
    read_frontend_file,
    register_worker_heartbeat,
    seed_source_and_dispatch,
    send_task_to_dlq,
    strip_ts_comments,
    submit_task,
    upsert_task_type,
)

pytestmark = pytest.mark.tier1


# ---------------------------------------------------------------------------
# F01: Queue Stats API (`web/src/api/queues.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f01_list_queues_aggregates_redis_and_mysql_sorted(app_bundle):
    app, client, _, _ = app_bundle

    await upsert_task_type(
        client,
        "biz-q",
        "doc.alpha",
        queue="q-alpha",
        delivery_enabled=False,
    )
    await submit_task(client, queue="q-beta", payload={"item": 1})
    await create_cron_job(client, name="cron-gamma", queue="q-gamma")

    resp = await client.get("/api/v1/queues")
    assert resp.status_code == 200
    data = resp.json()
    assert [item["queue"] for item in data] == ["q-alpha", "q-beta", "q-gamma"]
    expected_keys = {"queue", "ready_count", "running_count", "dlq_count", "worker_count"}
    for item in data:
        assert set(item.keys()) == expected_keys
    beta = next(item for item in data if item["queue"] == "q-beta")
    assert beta["ready_count"] == 1


async def test_f01_get_queue_stats_live_ready_running_dlq_worker_counts(app_bundle):
    _, client, _, _ = app_bundle

    await submit_task(client, queue="q-live", payload={"idx": 1})
    await submit_task(client, queue="q-live", payload={"idx": 2})
    await submit_task(client, queue="q-live", payload={"idx": 3})

    pulled = await pull_tasks(client, queue="q-live", worker_id="w1", batch_size=2)
    assert len(pulled) == 2

    await nack_task(
        client,
        pulled[0]["task_id"],
        queue="q-live",
        worker_id="w1",
        lease_generation=pulled[0]["lease_generation"],
        retryable=False,
    )

    resp = await client.get("/api/v1/queues/q-live/stats")
    assert resp.status_code == 200
    assert resp.json() == {
        "queue": "q-live",
        "ready_count": 1,
        "running_count": 1,
        "dlq_count": 1,
        "worker_count": 1,
    }


async def test_f01_scoped_monitor_isolates_queues_and_business_counts(app_bundle):
    app, client, _, _ = app_bundle

    _, sub_a = await seed_service(
        app,
        "sub-a",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q-shared"), Grant("submit", "biz-a", "q-other")],
    )
    _, sub_b = await seed_service(
        app,
        "sub-b",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "q-shared")],
    )
    _, mon_a = await seed_service(
        app,
        "mon-a",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "q-shared")],
    )

    await submit_task(client, headers=sub_a, queue="q-shared", payload={"b": "a"})
    await submit_task(client, headers=sub_b, queue="q-shared", payload={"b": "b"})
    await submit_task(client, headers=sub_a, queue="q-other", payload={"b": "a2"})

    listed = await client.get("/api/v1/queues", headers=mon_a)
    assert listed.status_code == 200
    assert listed.json() == [
        {
            "queue": "q-shared",
            "ready_count": 1,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        }
    ]

    denied = await client.get("/api/v1/queues/q-other/stats", headers=mon_a)
    assert denied.status_code == 403


async def test_f01_queues_api_forbidden_without_monitor_grant(app_bundle):
    app, client, _, _ = app_bundle
    _, reader = await seed_service(
        app,
        "reader-only",
        business="biz-r",
        grants=[Grant("task_read", "biz-r", "q1")],
    )

    assert (await client.get("/api/v1/queues", headers=reader)).status_code == 403
    assert (await client.get("/api/v1/queues/q1/stats", headers=reader)).status_code == 403


def test_f01_frontend_queues_api_module_exports_and_endpoints():
    content = read_frontend_file("src/api/queues.ts")
    assert "apiClient" in content
    assert "QueueStats" in content
    for field in ("queue", "ready_count", "running_count", "dlq_count", "worker_count"):
        assert field in content, f"Missing QueueStats field {field!r} in src/api/queues.ts"
    assert "/api/v1/queues" in content
    assert "/stats" in content


# ---------------------------------------------------------------------------
# F02: Tasks CRUD & Retry API (`web/src/api/tasks.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f02_submit_and_get_task_detail_lifecycle(app_bundle):
    app, client, _, _ = app_bundle

    sub = await submit_task(client, queue="q-crud", payload={"job": "test"}, priority=7)
    assert sub["status"] == "READY"
    assert sub["task_kind"] == "normal"
    assert sub["deduplicated"] is False
    assert sub["queue"] == "q-crud"

    await app.state.flusher.drain_once()

    detail_resp = await client.get(f"/api/v1/tasks/{sub['task_id']}")
    assert detail_resp.status_code == 200
    detail = detail_resp.json()
    assert detail["task_id"] == sub["task_id"]
    assert detail["payload"] == {"job": "test"}
    assert detail["priority"] == 7
    assert detail["status"] == "READY"


async def test_f02_list_tasks_multidim_filter_and_cursor_pagination(app_bundle):
    app, client, _, _ = app_bundle

    await upsert_task_type(
        client,
        "biz-x",
        "doc.crawl",
        queue="q-list",
        delivery_enabled=False,
    )
    _, sub_x = await seed_service(
        app,
        "sub-x",
        business="biz-x",
        grants=[Grant("submit", "biz-x"), Grant("task_read", "biz-x")],
    )

    submitted_ids = set()
    for i in range(3):
        sub = await submit_task(
            client,
            headers=sub_x,
            task_type="doc.crawl",
            payload={"seq": i},
        )
        submitted_ids.add(sub["task_id"])

    await app.state.flusher.drain_once()

    p1_resp = await client.get(
        "/api/v1/tasks",
        params={"business_id": "biz-x", "task_type": "doc.crawl", "limit": 2},
    )
    assert p1_resp.status_code == 200
    p1 = p1_resp.json()
    assert len(p1["items"]) == 2
    assert p1["next_cursor"] is not None

    p2_resp = await client.get(
        "/api/v1/tasks",
        params={
            "business_id": "biz-x",
            "task_type": "doc.crawl",
            "limit": 2,
            "cursor": p1["next_cursor"],
        },
    )
    assert p2_resp.status_code == 200
    p2 = p2_resp.json()
    assert len(p2["items"]) == 1
    assert p2["next_cursor"] is None

    collected_ids = {item["task_id"] for item in p1["items"] + p2["items"]}
    assert collected_ids == submitted_ids


async def test_f02_retry_dead_and_succeeded_normal_tasks(app_bundle):
    app, client, _, _ = app_bundle

    dead = await send_task_to_dlq(app, client, queue="q-retry-t", payload={"fixed": False})
    done = await complete_normal_task(app, client, queue="q-retry-t", payload={"ok": True})

    retry_a = await client.post(
        f"/api/v1/tasks/{dead['task_id']}/retry",
        json={"payload": {"fixed": True}, "priority": 9},
    )
    assert retry_a.status_code == 200
    assert retry_a.json()["status"] == "READY"

    retry_b = await client.post(f"/api/v1/tasks/{done['task_id']}/retry", json={})
    assert retry_b.status_code == 200
    assert retry_b.json()["status"] == "READY"

    detail_a = await client.get(f"/api/v1/tasks/{dead['task_id']}")
    assert detail_a.status_code == 200
    assert detail_a.json()["payload"] == {"fixed": True}
    assert detail_a.json()["priority"] == 9


async def test_f02_submit_with_idempotency_key_deduplicates(app_bundle):
    _, client, _, _ = app_bundle

    first = await submit_task(
        client,
        queue="q-idem",
        payload={"v": 1},
        idempotency_key="idem-k1",
    )
    second = await submit_task(
        client,
        queue="q-idem",
        payload={"v": 1},
        idempotency_key="idem-k1",
    )
    assert first["deduplicated"] is False
    assert second["deduplicated"] is True
    assert second["task_id"] == first["task_id"]


def test_f02_frontend_tasks_api_module_exports_and_types():
    content = read_frontend_file("src/api/tasks.ts")
    assert "apiClient" in content
    for field in (
        "task_id",
        "task_kind",
        "business_id",
        "task_type",
        "receipt",
        "processing_result",
        "next_cursor",
    ):
        assert field in content, f"Missing field {field!r} in src/api/tasks.ts"
    assert "/api/v1/tasks" in content
    assert "/retry" in content


# ---------------------------------------------------------------------------
# F03: Deliveries, Artifacts & Stats API (`web/src/api/deliveries.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def _setup_source_pipeline(
    app,
    client,
    *,
    biz: str = "biz-vid",
    task_type: str = "video.transcode",
    src_queue: str = "q-src",
    proc_queue: str = "q-proc",
    recipient_service: str = "worker-svc",
    step: str = "encode",
) -> dict[str, str]:
    _, recipient_headers = await seed_service(app, recipient_service)
    await upsert_task_type(
        client,
        biz,
        task_type,
        queue=src_queue,
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id=biz,
        task_type=task_type,
        recipient_service=recipient_service,
        step=step,
        queue=proc_queue,
    )
    return recipient_headers


async def test_f03_source_completion_populates_artifacts_and_deliveries_with_processing_task_id(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        payload={"video": "raw.mp4"},
        summary={"duration": 12},
        artifacts=[{"storage": "s3", "uri": "s3://b/v.mp4", "meta": {"size": 42}}],
    )
    assert seeded["dispatched_count"] == 1
    task_id = seeded["task_id"]

    artifacts_resp = await client.get(f"/api/v1/tasks/{task_id}/artifacts")
    assert artifacts_resp.status_code == 200
    artifacts = artifacts_resp.json()["artifacts"]
    assert len(artifacts) == 1
    assert artifacts[0]["uri"] == "s3://b/v.mp4"
    assert artifacts[0]["meta"] == {"size": 42}

    deliv_resp = await client.get(f"/api/v1/tasks/{task_id}/deliveries")
    assert deliv_resp.status_code == 200
    deliveries = deliv_resp.json()["deliveries"]
    assert len(deliveries) == 1
    d0 = deliveries[0]
    assert d0["processing_task_id"]
    assert d0["status"] == "DISPATCHED"
    assert d0["processing_task"]["task_id"] == d0["processing_task_id"]


async def test_f03_rerun_delivery_step_and_idempotency_deduplication(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        artifacts=[{"storage": "s3", "uri": "s3://b/v.mp4"}],
    )
    task_id = seeded["task_id"]

    r1 = await client.post(
        f"/api/v1/tasks/{task_id}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "step-key-1", "priority": 8},
    )
    assert r1.status_code == 200
    j1 = r1.json()
    assert j1["deduplicated"] is False
    assert j1["status"] == "DISPATCHED"
    assert j1["processing_task_id"]

    r2 = await client.post(
        f"/api/v1/tasks/{task_id}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "step-key-1", "priority": 8},
    )
    assert r2.status_code == 200
    j2 = r2.json()
    assert j2["deduplicated"] is True
    assert j2["processing_task_id"] == j1["processing_task_id"]


async def test_f03_rerun_source_task_creates_child_source_with_parent_link(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        payload={"clip": 1},
    )
    s1 = seeded["task_id"]

    rerun_resp = await client.post(
        f"/api/v1/tasks/{s1}/rerun",
        json={"idempotency_key": "src-rerun-1"},
    )
    assert rerun_resp.status_code == 200
    rerun = rerun_resp.json()
    s2 = rerun["task_id"]
    assert s2 != s1
    assert rerun["task_kind"] == "source"

    deliv = await client.get(f"/api/v1/tasks/{s1}/deliveries")
    assert deliv.status_code == 200
    assert s2 in deliv.json()["child_source_task_ids"]

    s2_detail = await client.get(f"/api/v1/tasks/{s2}")
    assert s2_detail.status_code == 200
    assert s2_detail.json()["parent_task_id"] == s1


async def test_f03_delivery_stats_and_backlog_aggregation(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        payload={"completed_source": True},
        dispatch=True,
    )
    await submit_task(
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        payload={"pending_source": True},
    )

    stats_resp = await client.get("/api/v1/deliveries/stats")
    assert stats_resp.status_code == 200
    stats = stats_resp.json()
    expected_counters = {
        "source_succeeded_count",
        "processing_succeeded_count",
        "processing_failed_count",
        "auto_retry_count",
        "manual_rerun_count",
        "kafka_published_count",
        "kafka_failed_count",
        "kafka_unknown_processing_count",
        "e2e_timeout_count",
    }
    assert expected_counters.issubset(stats.keys())
    assert stats["source_succeeded_count"] >= 1

    backlog_resp = await client.get("/api/v1/deliveries/backlog")
    assert backlog_resp.status_code == 200
    backlog = backlog_resp.json()
    assert backlog["source_ready"]["count"] >= 1
    assert backlog["processing_ready"]["count"] >= 1
    assert backlog["dispatch_pending"]["count"] >= 0


def test_f03_frontend_deliveries_api_module_uses_processing_task_id():
    content = read_frontend_file("src/api/deliveries.ts")
    stripped = strip_ts_comments(content)
    assert "apiClient" in stripped
    assert re.search(r"\bprocessing_task_id\s*[?:]", stripped), (
        "deliveries.ts must declare processing_task_id in a TypeScript interface/type field"
    )
    assert "target_task_id" not in stripped, (
        "Frontend deliveries module must use processing_task_id, not target_task_id"
    )
    for path_frag in (
        "/artifacts",
        "/deliveries",
        "/rerun",
        "/deliveries/stats",
        "/deliveries/backlog",
    ):
        assert path_frag in stripped, f"Missing endpoint fragment {path_frag!r} in deliveries.ts"


# ---------------------------------------------------------------------------
# F04: Dead Letter Queue API (`web/src/api/dlq.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f04_list_dlq_returns_dead_tasks_with_error_receipt(app_bundle):
    app, client, _, _ = app_bundle

    dead = await send_task_to_dlq(
        app,
        client,
        queue="q-dlq",
        error_code="ERR_BOOM",
        error_message="bad input",
    )

    resp = await client.get("/api/v1/dlq/q-dlq")
    assert resp.status_code == 200
    items = resp.json()
    assert len(items) == 1
    assert items[0]["task_id"] == dead["task_id"]
    assert items[0]["status"] == "DEAD"
    assert items[0]["receipt"]["error_code"] == "ERR_BOOM"
    assert items[0]["receipt"]["error_message"] == "bad input"


async def test_f04_retry_dlq_selected_task_ids(app_bundle):
    app, client, _, _ = app_bundle

    t1 = (await send_task_to_dlq(app, client, queue="q-dlq2"))["task_id"]
    t2 = (await send_task_to_dlq(app, client, queue="q-dlq2"))["task_id"]
    t3 = (await send_task_to_dlq(app, client, queue="q-dlq2"))["task_id"]

    retry_resp = await client.post(
        "/api/v1/dlq/q-dlq2/retry",
        json={"task_ids": [t1, t2]},
    )
    assert retry_resp.status_code == 200
    retried = retry_resp.json()
    assert len(retried) == 2
    assert {item["task_id"] for item in retried} == {t1, t2}
    assert all(item["status"] == "READY" for item in retried)

    remaining = await client.get("/api/v1/dlq/q-dlq2")
    assert remaining.status_code == 200
    assert [item["task_id"] for item in remaining.json()] == [t3]


async def test_f04_retry_dlq_top_n_by_limit(app_bundle):
    app, client, _, _ = app_bundle

    for _ in range(3):
        await send_task_to_dlq(app, client, queue="q-dlq3")

    retry_resp = await client.post("/api/v1/dlq/q-dlq3/retry", json={"limit": 2})
    assert retry_resp.status_code == 200
    retried = retry_resp.json()
    assert len(retried) == 2
    assert all(item["status"] == "READY" for item in retried)

    remaining = await client.get("/api/v1/dlq/q-dlq3")
    assert remaining.status_code == 200
    assert len(remaining.json()) == 1


async def test_f04_dlq_business_scope_isolation(app_bundle):
    app, client, _, _ = app_bundle

    _, sub_a = await seed_service(
        app,
        "dlq-sub-a",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q-dlq-iso"), Grant("pull", "biz-a", "q-dlq-iso")],
    )
    _, sub_b = await seed_service(
        app,
        "dlq-sub-b",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "q-dlq-iso"), Grant("pull", "biz-b", "q-dlq-iso")],
    )
    _, dlq_a = await seed_service(
        app,
        "dlq-ops-a",
        business="biz-a",
        grants=[Grant("dlq_read", "biz-a", "q-dlq-iso"), Grant("dlq_retry", "biz-a", "q-dlq-iso")],
    )

    t_a = (
        await send_task_to_dlq(
            app,
            client,
            queue="q-dlq-iso",
            submit_headers=sub_a,
            pull_headers=sub_a,
        )
    )["task_id"]
    t_b = (
        await send_task_to_dlq(
            app,
            client,
            queue="q-dlq-iso",
            submit_headers=sub_b,
            pull_headers=sub_b,
        )
    )["task_id"]

    visible = await client.get("/api/v1/dlq/q-dlq-iso", headers=dlq_a)
    assert visible.status_code == 200
    assert [item["task_id"] for item in visible.json()] == [t_a]

    cross_retry = await client.post(
        "/api/v1/dlq/q-dlq-iso/retry",
        headers=dlq_a,
        json={"task_ids": [t_b]},
    )
    assert cross_retry.status_code == 403


def test_f04_frontend_dlq_api_module_exports_and_endpoints():
    content = read_frontend_file("src/api/dlq.ts")
    assert "apiClient" in content
    assert "/api/v1/dlq/" in content
    assert "/retry" in content
    assert "task_ids" in content
    assert "limit" in content


# ---------------------------------------------------------------------------
# F05: Admin Workers API (`web/src/api/workers.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f05_admin_workers_lists_active_worker_with_sorted_queues(app_bundle):
    app, client, _, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "svc-w1",
        grants=[Grant("pull", queue="q-z"), Grant("pull", queue="q-a")],
    )
    await register_worker_heartbeat(client, queue="q-z", worker_id="w-01", headers=w_headers)
    await register_worker_heartbeat(client, queue="q-a", worker_id="w-01", headers=w_headers)

    resp = await client.get("/api/v1/admin/workers")
    assert resp.status_code == 200
    body = resp.json()
    assert body["online_count"] == 1
    assert body["online_window_seconds"] == 60
    assert len(body["workers"]) == 1
    w = body["workers"][0]
    assert w["service_name"] == "svc-w1"
    assert w["worker_id"] == "w-01"
    assert w["queues"] == ["q-a", "q-z"]
    assert w["last_seen_at"] > 0


async def test_f05_admin_workers_filters_by_service_name_and_queue(app_bundle):
    app, client, _, _ = app_bundle

    _, ha = await seed_service(app, "svc-alpha", grants=[Grant("pull", queue="q1")])
    _, hb = await seed_service(
        app, "svc-beta", grants=[Grant("pull", queue="q1"), Grant("pull", queue="q2")]
    )
    await register_worker_heartbeat(client, queue="q1", worker_id="wa", headers=ha)
    await register_worker_heartbeat(client, queue="q1", worker_id="wb", headers=hb)
    await register_worker_heartbeat(client, queue="q2", worker_id="wb", headers=hb)

    by_svc = await client.get("/api/v1/admin/workers", params={"service_name": "svc-beta"})
    assert by_svc.status_code == 200
    assert by_svc.json()["online_count"] == 1
    assert by_svc.json()["workers"][0]["service_name"] == "svc-beta"

    by_q = await client.get("/api/v1/admin/workers", params={"queue": "q1"})
    assert by_q.status_code == 200
    assert by_q.json()["online_count"] == 2

    combined = await client.get(
        "/api/v1/admin/workers", params={"service_name": "svc-alpha", "queue": "q2"}
    )
    assert combined.status_code == 200
    assert combined.json()["online_count"] == 0
    assert combined.json()["workers"] == []


async def test_f05_admin_workers_updates_heartbeat_via_task_heartbeat(app_bundle):
    _, client, _, _ = app_bundle

    sub = await submit_task(client, queue="q-hb", payload={"hb": True})
    pulled = await pull_tasks(client, queue="q-hb", worker_id="w-hb", batch_size=1)
    assert len(pulled) == 1

    before = (await client.get("/api/v1/admin/workers", params={"queue": "q-hb"})).json()
    assert before["online_count"] == 1
    first_seen = before["workers"][0]["last_seen_at"]

    await heartbeat_leased_task(
        client,
        sub["task_id"],
        queue="q-hb",
        worker_id="w-hb",
        lease_generation=pulled[0]["lease_generation"],
        extend_seconds=90,
    )

    after = (await client.get("/api/v1/admin/workers", params={"queue": "q-hb"})).json()
    assert after["online_count"] == 1
    assert after["workers"][0]["last_seen_at"] >= first_seen


async def test_f05_admin_workers_denies_non_admin_with_403(app_bundle):
    app, client, _, _ = app_bundle
    _, non_admin = await seed_service(app, "mon-non-admin", grants=[Grant("monitor")])

    resp = await client.get("/api/v1/admin/workers", headers=non_admin)
    assert resp.status_code == 403


def test_f05_frontend_workers_api_module_exports_and_types():
    content = read_frontend_file("src/api/workers.ts")
    assert "apiClient" in content
    for token in (
        "WorkerActivity",
        "WorkersResponse",
        "worker_id",
        "service_name",
        "queues",
        "last_seen_ip",
        "last_seen_at",
        "online_count",
        "online_window_seconds",
        "/api/v1/admin/workers",
    ):
        assert token in content, f"Missing {token!r} in src/api/workers.ts"


# ---------------------------------------------------------------------------
# F06: Overview Dashboard (`/`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f06_dashboard_backend_endpoints_power_kpis_and_charts(app_bundle):
    app, client, _, _ = app_bundle

    await _setup_source_pipeline(app, client, biz="biz-dash", task_type="dash.job")
    await submit_task(client, queue="q-dash-normal", payload={"k": 1})
    await seed_source_and_dispatch(
        app,
        client,
        task_type="dash.job",
        business_id="biz-dash",
        worker_id="w-dash",
        dispatch=True,
    )

    q_resp = await client.get("/api/v1/queues")
    s_resp = await client.get("/api/v1/deliveries/stats")
    b_resp = await client.get("/api/v1/deliveries/backlog")
    w_resp = await client.get("/api/v1/admin/workers")

    assert q_resp.status_code == 200
    assert s_resp.status_code == 200
    assert b_resp.status_code == 200
    assert w_resp.status_code == 200

    assert sum(q["ready_count"] for q in q_resp.json()) >= 2
    assert s_resp.json()["source_succeeded_count"] >= 1
    assert b_resp.json()["processing_ready"]["count"] >= 1
    assert w_resp.json()["online_count"] >= 1


def test_f06_dashboard_page_export_and_router_wiring():
    page = read_frontend_file("src/features/dashboard/DashboardPage.tsx")
    assert "export function DashboardPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "DashboardPage" in router
    assert_route_wired(router, "/", "DashboardPage")


def test_f06_dashboard_uses_poll_interval_and_gates_admin_workers():
    sources = "\n".join(read_feature_sources("dashboard").values())
    assert "pollInterval" in sources
    assert "refetchInterval" in sources
    assert "isAdmin" in sources
    assert re.search(r"\benabled\b", sources)


def test_f06_dashboard_renders_recharts_and_queue_links():
    sources = "\n".join(read_feature_sources("dashboard").values())
    assert "recharts" in sources
    assert "ResponsiveContainer" in sources
    assert "BarChart" in sources
    assert "/tasks" in sources or "/dlq" in sources


async def test_f06_dashboard_non_admin_monitor_can_fetch_all_non_admin_metrics(app_bundle):
    app, client, _, _ = app_bundle
    _, mon = await seed_service(
        app,
        "dash-mon",
        business="biz-dm",
        grants=[Grant("monitor", "biz-dm")],
    )

    assert (await client.get("/api/v1/queues", headers=mon)).status_code == 200
    assert (await client.get("/api/v1/deliveries/stats", headers=mon)).status_code == 200
    assert (await client.get("/api/v1/deliveries/backlog", headers=mon)).status_code == 200
    assert (await client.get("/api/v1/admin/workers", headers=mon)).status_code == 403


# ---------------------------------------------------------------------------
# F07: Tasks Center (`/tasks`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f07_tasks_backend_supports_all_filter_dimensions_and_time_window(app_bundle):
    app, client, _, _ = app_bundle

    await upsert_task_type(
        client,
        "biz-pay",
        "order.pay",
        queue="q-orders",
        delivery_enabled=False,
    )
    _, sub_pay = await seed_service(
        app,
        "pay-svc",
        business="biz-pay",
        grants=[Grant("submit", "biz-pay"), Grant("pull", "biz-pay", "q-orders")],
    )
    sub = await submit_task(
        client,
        headers=sub_pay,
        task_type="order.pay",
        payload={"order": 1001},
    )
    pulled = await pull_tasks(
        client, queue="q-orders", worker_id="w-pay", batch_size=1, headers=sub_pay
    )
    await ack_task(
        client,
        sub["task_id"],
        queue="q-orders",
        worker_id="w-pay",
        lease_generation=pulled[0]["lease_generation"],
        headers=sub_pay,
    )
    await app.state.flusher.drain_once()

    now = datetime.now(UTC)
    resp = await client.get(
        "/api/v1/tasks",
        params={
            "queue": "q-orders",
            "status": "SUCCEEDED",
            "worker_id": "w-pay",
            "business_id": "biz-pay",
            "task_type": "order.pay",
            "start_time": (now - timedelta(hours=1)).isoformat(),
            "end_time": (now + timedelta(minutes=5)).isoformat(),
        },
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert [item["task_id"] for item in items] == [sub["task_id"]]


def test_f07_tasks_page_export_and_router_wiring():
    page = read_frontend_file("src/features/tasks/TasksPage.tsx")
    assert "export function TasksPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "TasksPage" in router
    assert_route_wired(router, "/tasks", "TasksPage")


def test_f07_tasks_page_enforces_7d_range_limit_and_cursor_stack():
    sources = "\n".join(read_feature_sources("tasks").values())
    assert "cursor" in sources
    assert "next_cursor" in sources
    assert "7" in sources
    assert "start_time" in sources and "end_time" in sources


def test_f07_tasks_page_select_items_avoid_empty_string_sentinel():
    sources = "\n".join(read_feature_sources("tasks").values())
    assert "<SelectItem" in sources
    assert not re.search(r'<SelectItem[^>]*value\s*=\s*["\']\s*["\']', sources), (
        "Radix <SelectItem> must never use empty string value=''"
    )


async def test_f07_tasks_exact_task_id_lookup_finds_redis_and_db_tasks(app_bundle):
    app, client, _, _ = app_bundle

    sub = await submit_task(client, queue="q-jump", payload={"jump": True})
    immediate = await client.get(f"/api/v1/tasks/{sub['task_id']}")
    assert immediate.status_code == 200
    assert immediate.json()["source"] == "redis"

    await app.state.flusher.drain_once()
    persisted = await client.get(f"/api/v1/tasks/{sub['task_id']}")
    assert persisted.status_code == 200
    assert persisted.json()["task_id"] == sub["task_id"]


# ---------------------------------------------------------------------------
# F08: Submit Test Task Modal (`/tasks`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f08_submit_normal_task_with_queue_delay_and_priority(app_bundle):
    _, client, _, _ = app_bundle

    sub = await submit_task(
        client,
        queue="q-modal",
        payload={"msg": "hello"},
        priority=9,
        delay_seconds=30,
        max_retries=5,
        lease_seconds=120,
    )
    assert sub["status"] == "DELAYED"
    assert sub["task_kind"] == "normal"
    assert sub["queue"] == "q-modal"


async def test_f08_submit_source_task_with_task_type_and_recipient_services(app_bundle):
    app, client, _, _ = app_bundle

    await seed_service(app, "worker-opt")
    await upsert_task_type(
        client,
        "biz-m",
        "img.resize",
        queue="q-img",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "worker-opt",
                "step": "thumb",
                "queue": "q-thumb",
                "enabled": True,
            }
        ],
    )
    _, biz_m_sub = await seed_service(
        app,
        "img-caller",
        business="biz-m",
        grants=[Grant("submit", "biz-m")],
    )

    sub = await submit_task(
        client,
        headers=biz_m_sub,
        task_type="img.resize",
        payload={"img": "a.png"},
        recipient_services=["worker-opt"],
    )
    assert sub["task_kind"] == "source"
    assert sub["business_id"] == "biz-m"
    assert sub["task_type"] == "img.resize"


def test_f08_submit_modal_component_and_submit_permission_gating():
    sources = "\n".join(read_feature_sources("tasks").values())
    assert "JsonEditor" in sources
    assert "submit" in sources
    assert "hasPermission" in sources
    assert "delay_seconds" in sources
    assert "idempotency_key" in sources
    assert "recipient_services" in sources
    assert "task_type" in sources and "queue" in sources


async def test_f08_submit_forbidden_for_task_read_only_token(app_bundle):
    app, client, _, _ = app_bundle
    _, reader = await seed_service(
        app,
        "read-only-sub",
        business="biz-ro",
        grants=[Grant("task_read", "biz-ro", "q-ro")],
    )

    resp = await client.post(
        "/api/v1/tasks",
        headers=reader,
        json={"queue": "q-ro", "payload": {}},
    )
    assert resp.status_code == 403


async def test_f08_submit_rejects_both_queue_and_task_type(app_bundle):
    _, client, _, _ = app_bundle

    resp = await client.post(
        "/api/v1/tasks",
        json={"queue": "q-both", "task_type": "t.both", "payload": {}},
    )
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# F09: 4-Tab Task Detail Drawer (`/tasks`, `/dlq`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f09_drawer_backend_flow_overview_receipt_artifacts_deliveries_drilldown(app_bundle):
    app, client, _, _ = app_bundle
    nlp_headers = await _setup_source_pipeline(
        app,
        client,
        biz="biz-draw",
        task_type="doc.extract",
        src_queue="q-doc-src",
        proc_queue="q-doc-proc",
        recipient_service="svc-nlp",
        step="extract",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="doc.extract",
        business_id="biz-draw",
        payload={"doc": "f.pdf"},
        summary={"pages": 3},
        artifacts=[{"storage": "s3", "uri": "s3://docs/f.pdf"}],
    )
    s_id = seeded["task_id"]

    pulled_proc = await pull_tasks(
        client,
        queue="q-doc-proc",
        worker_id="w-nlp",
        batch_size=1,
        headers=nlp_headers,
    )
    assert len(pulled_proc) == 1
    p_id = pulled_proc[0]["task_id"]
    await ack_task(
        client,
        p_id,
        queue="q-doc-proc",
        worker_id="w-nlp",
        lease_generation=pulled_proc[0]["lease_generation"],
        processing_result={"entities": 12},
        headers=nlp_headers,
    )

    s_detail = await client.get(f"/api/v1/tasks/{s_id}")
    s_artifacts = await client.get(f"/api/v1/tasks/{s_id}/artifacts")
    s_deliveries = await client.get(f"/api/v1/tasks/{s_id}/deliveries")
    assert s_detail.status_code == 200
    assert s_artifacts.status_code == 200
    assert s_deliveries.status_code == 200

    proc_trace_id = s_deliveries.json()["deliveries"][0]["processing_task_id"]
    assert proc_trace_id == p_id

    p_detail = await client.get(f"/api/v1/tasks/{proc_trace_id}")
    assert p_detail.status_code == 200
    assert p_detail.json()["source_task_id"] == s_id
    assert p_detail.json()["processing_result"] == {"entities": 12}


async def test_f09_drawer_artifacts_and_deliveries_404_on_normal_task(app_bundle):
    _, client, _, _ = app_bundle

    sub = await submit_task(client, queue="q-norm-404", payload={"a": 1})
    task_id = sub["task_id"]

    art_resp = await client.get(f"/api/v1/tasks/{task_id}/artifacts")
    deliv_resp = await client.get(f"/api/v1/tasks/{task_id}/deliveries")
    assert art_resp.status_code == 404
    assert deliv_resp.status_code == 404


def test_f09_drawer_component_has_4_tabs_and_lazy_gates_source_queries():
    sources = "\n".join(read_feature_sources("tasks").values())
    assert "JsonViewer" in sources
    assert "processing_task_id" in sources
    assert re.search(r"task_kind\s*[!=]==?\s*['\"]source['\"]", sources), (
        "TaskDetailDrawer must gate source queries on task_kind === 'source' (or !== 'source')"
    )
    assert "task_retry" in sources
    assert "task_rerun" in sources
    assert "<Tabs" in sources or "TabsList" in sources


def test_f09_status_badge_supports_extended_delivery_statuses():
    content = read_frontend_file("src/components/common/StatusBadge.tsx")
    for status_name in ("DELAYED", "DISPATCHED", "KAFKA_PUBLISHED", "PENDING_DISPATCH", "UNKNOWN"):
        assert status_name in content, (
            f"StatusBadge.tsx missing extended status style for {status_name!r}"
        )


async def test_f09_step_rerun_from_deliveries_tab_creates_new_processing_task(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client, biz="biz-sr", task_type="sr.job")

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="sr.job",
        business_id="biz-sr",
        artifacts=[{"storage": "s3", "uri": "s3://sr/1"}],
    )
    s_id = seeded["task_id"]

    rerun = await client.post(
        f"/api/v1/tasks/{s_id}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "rerun-ui-1"},
    )
    assert rerun.status_code == 200

    deliv = await client.get(f"/api/v1/tasks/{s_id}/deliveries")
    assert deliv.status_code == 200
    items = deliv.json()["deliveries"]
    assert len(items) == 2
    kinds = {item["dispatch_kind"]: item for item in items}
    assert "normal" in kinds and "rerun" in kinds
    assert kinds["rerun"]["parent_dispatch_id"] == kinds["normal"]["dispatch_id"]


async def test_f09_retry_and_rerun_forbidden_for_task_read_only_token(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client, biz="biz-perm", task_type="perm.job")
    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="perm.job",
        business_id="biz-perm",
        artifacts=[{"storage": "s3", "uri": "s3://perm/1"}],
    )
    dead = await send_task_to_dlq(app, client, queue="q-perm-dead")

    _, ro = await seed_service(
        app,
        "ro-drawer",
        business="biz-perm",
        grants=[Grant("task_read", "biz-perm")],
    )

    assert (
        await client.post(f"/api/v1/tasks/{dead['task_id']}/retry", headers=ro, json={})
    ).status_code == 403
    assert (
        await client.post(f"/api/v1/tasks/{seeded['task_id']}/rerun", headers=ro, json={})
    ).status_code == 403
    assert (
        await client.post(
            f"/api/v1/tasks/{seeded['task_id']}/deliveries/worker-svc/encode/rerun",
            headers=ro,
            json={"idempotency_key": "denied-1"},
        )
    ).status_code == 403


# ---------------------------------------------------------------------------
# F10: Dead Letter Queue (`/dlq`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f10_dlq_page_flow_with_queue_badges_and_selective_retry(app_bundle):
    app, client, _, _ = app_bundle

    d1 = (
        await send_task_to_dlq(
            app, client, queue="q-dlq-ui", error_code="E1", error_message="first fail"
        )
    )["task_id"]
    await send_task_to_dlq(
        app, client, queue="q-dlq-ui", error_code="E2", error_message="second fail"
    )
    await send_task_to_dlq(app, client, queue="q-dlq-other", error_code="E3")

    queues = {q["queue"]: q for q in (await client.get("/api/v1/queues")).json()}
    assert queues["q-dlq-ui"]["dlq_count"] == 2
    assert queues["q-dlq-other"]["dlq_count"] == 1

    dlq_items = (await client.get("/api/v1/dlq/q-dlq-ui")).json()
    assert len(dlq_items) == 2

    retry = await client.post("/api/v1/dlq/q-dlq-ui/retry", json={"task_ids": [d1]})
    assert retry.status_code == 200
    assert len(retry.json()) == 1

    queues_after = {q["queue"]: q for q in (await client.get("/api/v1/queues")).json()}
    assert queues_after["q-dlq-ui"]["dlq_count"] == 1


def test_f10_dlq_page_export_and_router_wiring():
    page = read_frontend_file("src/features/dlq/DlqPage.tsx")
    assert "export function DlqPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "DlqPage" in router
    assert_route_wired(router, "/dlq", "DlqPage")


def test_f10_dlq_page_gates_batch_retry_on_dlq_retry_and_links_drawer():
    sources = "\n".join(read_feature_sources("dlq").values())
    assert "DataTable" in sources
    assert "TaskDetailDrawer" in sources
    assert "dlq_retry" in sources
    assert "hasPermission" in sources


async def test_f10_dlq_retry_top_n_recovers_all_when_limit_exceeds_count(app_bundle):
    app, client, _, _ = app_bundle

    for _ in range(3):
        await send_task_to_dlq(app, client, queue="q-dlq-top")

    resp = await client.post("/api/v1/dlq/q-dlq-top/retry", json={"limit": 100})
    assert resp.status_code == 200
    assert len(resp.json()) == 3
    assert all(item["status"] == "READY" for item in resp.json())
    assert (await client.get("/api/v1/dlq/q-dlq-top")).json() == []


async def test_f10_dlq_retry_denied_for_dlq_read_only_token(app_bundle):
    app, client, _, _ = app_bundle
    await send_task_to_dlq(app, client, queue="q-dlq-ro")

    _, ro = await seed_service(
        app,
        "dlq-ro",
        grants=[Grant("dlq_read", queue="q-dlq-ro")],
    )
    assert (await client.get("/api/v1/dlq/q-dlq-ro", headers=ro)).status_code == 200
    assert (
        await client.post("/api/v1/dlq/q-dlq-ro/retry", headers=ro, json={"limit": 10})
    ).status_code == 403


# ---------------------------------------------------------------------------
# F11: Queues Monitor (`/queues`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f11_queues_monitor_returns_all_authorized_queues_sorted(app_bundle):
    _, client, _, _ = app_bundle

    await submit_task(client, queue="q-m3", payload={})
    await submit_task(client, queue="q-m1", payload={})
    await submit_task(client, queue="q-m2", payload={})

    resp = await client.get("/api/v1/queues")
    assert resp.status_code == 200
    assert [q["queue"] for q in resp.json()] == ["q-m1", "q-m2", "q-m3"]


def test_f11_queues_page_export_and_router_wiring():
    page = read_frontend_file("src/features/queues/QueuesPage.tsx")
    assert "export function QueuesPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "QueuesPage" in router
    assert_route_wired(router, "/queues", "QueuesPage")


def test_f11_queues_page_supports_search_and_jump_links_to_tasks_and_dlq():
    sources = "\n".join(read_feature_sources("queues").values())
    assert "/tasks" in sources
    assert "/dlq" in sources
    assert "queue" in sources
    assert "search" in sources.lower()


async def test_f11_queues_monitor_reflects_dlq_and_running_counts_accurately(app_bundle):
    _, client, _, _ = app_bundle

    for idx in range(3):
        await submit_task(client, queue="q-water", payload={"i": idx})
    pulled = await pull_tasks(client, queue="q-water", worker_id="w-water", batch_size=2)
    await nack_task(
        client,
        pulled[0]["task_id"],
        queue="q-water",
        worker_id="w-water",
        lease_generation=pulled[0]["lease_generation"],
        retryable=False,
    )

    queues = {q["queue"]: q for q in (await client.get("/api/v1/queues")).json()}
    assert queues["q-water"] == {
        "queue": "q-water",
        "ready_count": 1,
        "running_count": 1,
        "dlq_count": 1,
        "worker_count": 1,
    }


async def test_f11_queues_monitor_scoped_grant_filters_unauthorized_queues(app_bundle):
    app, client, _, _ = app_bundle
    await submit_task(client, queue="q-vis", payload={})
    await submit_task(client, queue="q-hid", payload={})

    _, scoped = await seed_service(app, "mon-vis", grants=[Grant("monitor", queue="q-vis")])
    resp = await client.get("/api/v1/queues", headers=scoped)
    assert resp.status_code == 200
    assert [q["queue"] for q in resp.json()] == ["q-vis"]


# ---------------------------------------------------------------------------
# F12: Workers Monitor (`/workers`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f12_workers_monitor_lists_multiple_services_and_ips(app_bundle):
    app, client, _, _ = app_bundle

    _, sa = await seed_service(app, "svc-a", grants=[Grant("pull", queue="q-w1")])
    _, sb = await seed_service(
        app, "svc-b", grants=[Grant("pull", queue="q-w1"), Grant("pull", queue="q-w2")]
    )
    await register_worker_heartbeat(client, queue="q-w1", worker_id="wa-1", headers=sa)
    await register_worker_heartbeat(client, queue="q-w2", worker_id="wb-1", headers=sb)
    await register_worker_heartbeat(client, queue="q-w1", worker_id="wb-1", headers=sb)

    resp = await client.get("/api/v1/admin/workers")
    assert resp.status_code == 200
    body = resp.json()
    assert body["online_count"] == 2
    assert body["online_window_seconds"] > 0
    by_svc = {w["service_name"]: w for w in body["workers"]}
    assert by_svc["svc-a"]["queues"] == ["q-w1"]
    assert by_svc["svc-b"]["queues"] == ["q-w1", "q-w2"]
    assert all(w["last_seen_at"] > 0 for w in body["workers"])
    assert all("last_seen_ip" in w for w in body["workers"])


def test_f12_workers_page_export_and_router_wiring():
    page = read_frontend_file("src/features/workers/WorkersPage.tsx")
    assert "export function WorkersPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "WorkersPage" in router
    assert_route_wired(router, "/workers", "WorkersPage")


def test_f12_workers_page_supports_service_and_queue_filters_and_window_banner():
    sources = "\n".join(read_feature_sources("workers").values())
    assert "online_count" in sources
    assert "online_window_seconds" in sources
    assert "service_name" in sources
    assert "queue" in sources
    assert "TimeDisplay" in sources
    assert "isAdmin" in sources


async def test_f12_workers_monitor_filters_exact_service_and_queue(app_bundle):
    app, client, _, _ = app_bundle

    _, s1 = await seed_service(
        app, "svc-1", grants=[Grant("pull", queue="q-alpha"), Grant("pull", queue="q-beta")]
    )
    _, s2 = await seed_service(app, "svc-2", grants=[Grant("pull", queue="q-alpha")])
    await register_worker_heartbeat(client, queue="q-alpha", worker_id="w1", headers=s1)
    await register_worker_heartbeat(client, queue="q-beta", worker_id="w1", headers=s1)
    await register_worker_heartbeat(client, queue="q-alpha", worker_id="w2", headers=s2)

    resp = await client.get(
        "/api/v1/admin/workers", params={"service_name": "svc-1", "queue": "q-beta"}
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["online_count"] == 1
    assert body["workers"][0]["service_name"] == "svc-1"


async def test_f12_workers_monitor_rejects_non_admin_even_with_monitor_grant(app_bundle):
    app, client, _, _ = app_bundle
    _, non_admin = await seed_service(
        app,
        "ops-mon",
        grants=[Grant("monitor"), Grant("task_read")],
    )
    resp = await client.get("/api/v1/admin/workers", headers=non_admin)
    assert resp.status_code == 403
