import json
import re
import subprocess
import sys
import time

import pytest
from sqlalchemy import update

from app.core.access import Grant
from app.core.config import Settings
from app.models.tables import CronJob, TaskCompletion
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    DOCKERFILE_PATH,
    REPO_ROOT,
    WEB_DIR,
    WEB_SRC_DIR,
    ack_task,
    assert_route_wired,
    complete_normal_task,
    create_cron_job,
    create_subscription,
    flatten_i18n_keys,
    frontend_bundle_check,
    load_i18n_dict,
    nack_task,
    pull_tasks,
    read_feature_sources,
    read_frontend_file,
    register_worker_heartbeat,
    run_node_json,
    run_vite_build,
    seed_source_and_dispatch,
    send_task_to_dlq,
    strip_ts_comments,
    submit_task,
    upsert_task_type,
)

pytestmark = pytest.mark.tier3


# ---------------------------------------------------------------------------
# T3-01 .. T3-12: Monitoring & Cross-Domain State Flows
# ---------------------------------------------------------------------------


async def test_t3_01_f01_x_f02_queue_stats_track_submit_pull_ack_and_retry_transitions(
    app_bundle,
):
    """F1 x F2: Queue stats mirror task submit, delay, pull, ack, retry, and scoped RBAC."""
    app, client, _, _ = app_bundle

    r1 = await submit_task(client, queue="q-p01", priority=5, payload={"n": 1})
    await submit_task(client, queue="q-p01", priority=5, payload={"n": 2})
    delayed = await submit_task(
        client, queue="q-p01", priority=5, delay_seconds=60, payload={"n": 3}
    )
    assert delayed["status"] == "DELAYED"

    stats0 = await client.get("/api/v1/queues/q-p01/stats")
    assert stats0.status_code == 200
    assert stats0.json() == {
        "queue": "q-p01",
        "ready_count": 2,
        "running_count": 0,
        "dlq_count": 0,
        "worker_count": 0,
    }

    pulled = await pull_tasks(client, queue="q-p01", worker_id="w-p01", batch_size=1)
    assert len(pulled) == 1
    tid = pulled[0]["task_id"]

    stats1 = await client.get("/api/v1/queues/q-p01/stats")
    assert stats1.status_code == 200
    assert stats1.json() == {
        "queue": "q-p01",
        "ready_count": 1,
        "running_count": 1,
        "dlq_count": 0,
        "worker_count": 1,
    }

    await ack_task(
        client,
        tid,
        queue="q-p01",
        worker_id="w-p01",
        lease_generation=pulled[0]["lease_generation"],
        summary={"done": True},
    )
    await app.state.flusher.drain_once()

    stats2 = await client.get("/api/v1/queues/q-p01/stats")
    assert stats2.status_code == 200
    assert stats2.json()["ready_count"] == 1
    assert stats2.json()["running_count"] == 0

    retried = await client.post(f"/api/v1/tasks/{tid}/retry", json={})
    assert retried.status_code == 200
    assert retried.json()["status"] == "READY"

    detail = await client.get(f"/api/v1/tasks/{tid}")
    assert detail.status_code == 200
    assert detail.json()["status"] == "READY"

    stats3 = await client.get("/api/v1/queues/q-p01/stats")
    assert stats3.status_code == 200
    assert stats3.json()["ready_count"] == 2
    assert stats3.json()["running_count"] == 0

    await submit_task(client, queue="q-other", payload={"isolated": True})
    _, scoped_headers = await seed_service(
        app,
        "mon-p01",
        grants=[Grant("monitor", queue="q-p01"), Grant("task_read", queue="q-p01")],
    )
    scoped_list = await client.get("/api/v1/queues", headers=scoped_headers)
    assert scoped_list.status_code == 200
    assert [item["queue"] for item in scoped_list.json()] == ["q-p01"]

    forbidden_other = await client.get("/api/v1/queues/q-other/stats", headers=scoped_headers)
    assert forbidden_other.status_code == 403
    assert r1["task_id"]


async def test_t3_02_f01_x_f04_dlq_selective_retry_shifts_queue_dlq_and_ready_counts(
    app_bundle,
):
    """F1 x F4: Selective DLQ retry shifts dlq_count -> ready_count without cross-queue leak."""
    app, client, _, _ = app_bundle

    # Lower-priority bystander READY task that must remain untouched.
    await submit_task(client, queue="q-p02", priority=3, payload={"bystander": True})

    # Pass strictly higher priority AND batch_size=1 to keep bystander untouched.
    d1 = await send_task_to_dlq(app, client, queue="q-p02", priority=8, batch_size=1)
    d2 = await send_task_to_dlq(app, client, queue="q-p02", priority=8, batch_size=1)
    d3 = await send_task_to_dlq(app, client, queue="q-p02", priority=8, batch_size=1)
    await send_task_to_dlq(app, client, queue="q-p02-other", priority=8, batch_size=1)

    pre = await client.get("/api/v1/queues/q-p02/stats")
    assert pre.status_code == 200
    assert pre.json()["ready_count"] == 1
    assert pre.json()["dlq_count"] == 3

    retry_resp = await client.post(
        "/api/v1/dlq/q-p02/retry",
        json={"task_ids": [d1["task_id"], d2["task_id"]]},
    )
    assert retry_resp.status_code == 200
    assert len(retry_resp.json()) == 2
    assert all(item["status"] == "READY" for item in retry_resp.json())

    post = await client.get("/api/v1/queues/q-p02/stats")
    assert post.status_code == 200
    assert post.json()["ready_count"] == 3
    assert post.json()["dlq_count"] == 1

    remaining_dlq = await client.get("/api/v1/dlq/q-p02")
    assert remaining_dlq.status_code == 200
    assert [item["task_id"] for item in remaining_dlq.json()] == [d3["task_id"]]

    queues_resp = await client.get("/api/v1/queues")
    assert queues_resp.status_code == 200
    by_queue = {item["queue"]: item for item in queues_resp.json()}
    assert by_queue["q-p02-other"]["dlq_count"] == 1


async def test_t3_03_f01_x_f05_worker_heartbeats_and_leases_sync_queue_and_admin_workers(
    app_bundle,
):
    """F1 x F5: Worker pulls sync worker_count & running_count with /admin/workers RBAC."""
    app, client, _, _ = app_bundle

    _, svc_a = await seed_service(app, "svc-p03-a", grants=[Grant("pull", queue="q-p03")])
    _, svc_b = await seed_service(app, "svc-p03-b", grants=[Grant("pull", queue="q-p03")])
    _, mon_only = await seed_service(app, "mon-p03", grants=[Grant("monitor")])

    await submit_task(client, queue="q-p03", payload={"work": 1})

    pulled_a = await register_worker_heartbeat(
        client, queue="q-p03", worker_id="wa-1", headers=svc_a
    )
    pulled_b = await register_worker_heartbeat(
        client, queue="q-p03", worker_id="wb-1", headers=svc_b
    )
    assert len(pulled_a) == 1
    assert pulled_b == []

    stats = await client.get("/api/v1/queues/q-p03/stats")
    assert stats.status_code == 200
    assert stats.json()["worker_count"] == 2
    assert stats.json()["running_count"] == 1
    assert stats.json()["ready_count"] == 0

    workers_admin = await client.get("/api/v1/admin/workers", params={"queue": "q-p03"})
    assert workers_admin.status_code == 200
    body = workers_admin.json()
    assert body["online_count"] == 2
    assert {(w["service_name"], w["worker_id"]) for w in body["workers"]} == {
        ("svc-p03-a", "wa-1"),
        ("svc-p03-b", "wb-1"),
    }

    mon_stats = await client.get("/api/v1/queues/q-p03/stats", headers=mon_only)
    assert mon_stats.status_code == 200
    mon_workers = await client.get("/api/v1/admin/workers", headers=mon_only)
    assert mon_workers.status_code == 403


async def test_t3_04_f02_x_f03_source_completion_and_source_rerun_preserve_lineage_in_tasks_and_deliveries(
    app_bundle,
):
    """F2 x F3: Source completion & source rerun link processing_task_id & child_source_task_ids."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-p04")
    await upsert_task_type(
        client,
        "biz-p04",
        "doc.parse",
        queue="q-p04-src",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-p04",
        task_type="doc.parse",
        recipient_service="svc-p04",
        step="extract",
        queue="q-p04-proc",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="doc.parse",
        business_id="biz-p04",
        summary={"p": 1},
        artifacts=[{"storage": "s3", "uri": "s3://p04/doc.json"}],
    )
    s1 = seeded["task_id"]

    deliv_resp = await client.get(f"/api/v1/tasks/{s1}/deliveries")
    assert deliv_resp.status_code == 200
    deliv_data = deliv_resp.json()
    assert len(deliv_data["deliveries"]) == 1
    proc_id = deliv_data["deliveries"][0]["processing_task_id"]
    assert proc_id

    proc_detail = await client.get(f"/api/v1/tasks/{proc_id}")
    assert proc_detail.status_code == 200
    assert proc_detail.json()["task_kind"] == "processing"
    assert proc_detail.json()["source_task_id"] == s1

    rerun_resp = await client.post(
        f"/api/v1/tasks/{s1}/rerun",
        json={"idempotency_key": "r-1"},
    )
    assert rerun_resp.status_code == 200
    s2 = rerun_resp.json()["task_id"]
    assert s2 != s1

    s2_detail = await client.get(f"/api/v1/tasks/{s2}")
    assert s2_detail.status_code == 200
    assert s2_detail.json()["parent_task_id"] == s1
    assert s2_detail.json()["task_kind"] == "source"

    await app.state.flusher.drain_once()
    deliv_after = await client.get(f"/api/v1/tasks/{s1}/deliveries")
    assert deliv_after.status_code == 200
    assert s2 in deliv_after.json()["child_source_task_ids"]

    listed = await client.get("/api/v1/tasks", params={"business_id": "biz-p04"})
    assert listed.status_code == 200
    ids = {item["task_id"] for item in listed.json()["items"]}
    assert {s1, proc_id, s2}.issubset(ids)


async def test_t3_05_f03_x_f06_dashboard_metrics_correlate_queue_stats_delivery_stats_and_backlog(
    app_bundle,
):
    """F3 x F6: Dashboard KPIs & charts match delivery stats, backlog buckets, and queue stats."""
    app, client, _, _ = app_bundle

    _, svc_headers = await seed_service(app, "svc-p05")
    await upsert_task_type(
        client,
        "biz-p05",
        "evt.p05",
        queue="q-p05-src",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-p05",
        task_type="evt.p05",
        recipient_service="svc-p05",
        step="handle",
        queue="q-p05-proc",
    )

    # 1) Completed source + completed processing task
    await seed_source_and_dispatch(
        app,
        client,
        task_type="evt.p05",
        business_id="biz-p05",
        dispatch=True,
        priority=8,
        batch_size=1,
    )
    pulled = await pull_tasks(
        client, queue="q-p05-proc", worker_id="wp-1", batch_size=1, headers=svc_headers
    )
    assert len(pulled) == 1
    await ack_task(
        client,
        pulled[0]["task_id"],
        queue="q-p05-proc",
        worker_id="wp-1",
        lease_generation=pulled[0]["lease_generation"],
        processing_result={"ok": True},
        headers=svc_headers,
    )

    # 2) Completed source with pending dispatch (dispatch=False)
    await seed_source_and_dispatch(
        app,
        client,
        task_type="evt.p05",
        business_id="biz-p05",
        dispatch=False,
        priority=8,
        batch_size=1,
    )

    # 3) Unpulled READY source task
    await submit_task(client, task_type="evt.p05", business_id="biz-p05", priority=5, payload={"a": 1})
    await app.state.flusher.drain_once()

    stats = await client.get("/api/v1/deliveries/stats", params={"business_id": "biz-p05"})
    assert stats.status_code == 200
    assert stats.json()["source_succeeded_count"] == 2
    assert stats.json()["processing_succeeded_count"] == 1

    backlog = await client.get("/api/v1/deliveries/backlog", params={"business_id": "biz-p05"})
    assert backlog.status_code == 200
    bdata = backlog.json()
    assert bdata["source_ready"]["count"] == 1
    assert bdata["dispatch_pending"]["count"] == 1
    assert bdata["processing_ready"]["count"] == 0

    queues = await client.get("/api/v1/queues")
    assert queues.status_code == 200
    src_q = next(q for q in queues.json() if q["queue"] == "q-p05-src")
    assert src_q["ready_count"] == 1

    dash_sources = read_feature_sources("dashboard")
    combined = "\n".join(strip_ts_comments(src) for src in dash_sources.values())
    for sym in ("fetchQueues", "fetchDeliveryStats", "fetchDeliveryBacklog", "fetchWorkers", "isAdmin"):
        assert sym in combined, f"DashboardPage missing {sym}"


async def test_t3_06_f02_x_f07_tasks_center_multidim_filter_cursor_and_retry_status_shift(
    app_bundle,
):
    """F2 x F7: Tasks Center multi-dim filtering, cursor pagination, and retry status transitions."""
    app, client, _, _ = app_bundle

    await upsert_task_type(
        client,
        "biz-p06",
        "order.sync",
        queue="q-p06",
        delivery_enabled=False,
    )

    for i in range(3):
        await complete_normal_task(
            app,
            client,
            queue="q-p06",
            worker_id="w-ok",
            priority=8,
            batch_size=1,
            payload={"idx": i},
        )
    dead = await send_task_to_dlq(
        app,
        client,
        queue="q-p06",
        worker_id="w-dead",
        priority=8,
        batch_size=1,
        error_code="ERR_DEAD",
        error_message="failed once",
    )
    dead_id = dead["task_id"]

    page1 = await client.get(
        "/api/v1/tasks",
        params={"queue": "q-p06", "status": "SUCCEEDED", "worker_id": "w-ok", "limit": 2},
    )
    assert page1.status_code == 200
    p1 = page1.json()
    assert len(p1["items"]) == 2
    assert p1["next_cursor"] is not None

    page2 = await client.get(
        "/api/v1/tasks",
        params={
            "queue": "q-p06",
            "status": "SUCCEEDED",
            "worker_id": "w-ok",
            "limit": 2,
            "cursor": p1["next_cursor"],
        },
    )
    assert page2.status_code == 200
    p2 = page2.json()
    assert len(p2["items"]) == 1
    assert p2["next_cursor"] is None
    assert len({item["task_id"] for item in [*p1["items"], *p2["items"]]}) == 3

    dead_list = await client.get("/api/v1/tasks", params={"queue": "q-p06", "status": "DEAD"})
    assert dead_list.status_code == 200
    assert [item["task_id"] for item in dead_list.json()["items"]] == [dead_id]

    retried = await client.post(f"/api/v1/tasks/{dead_id}/retry", json={})
    assert retried.status_code == 200
    assert retried.json()["status"] == "READY"

    dead_after = await client.get("/api/v1/tasks", params={"queue": "q-p06", "status": "DEAD"})
    assert dead_after.status_code == 200
    assert dead_after.json()["items"] == []

    ready_after = await client.get("/api/v1/tasks", params={"queue": "q-p06", "status": "READY"})
    assert ready_after.status_code == 200
    assert [item["task_id"] for item in ready_after.json()["items"]] == [dead_id]

    tasks_page = strip_ts_comments(read_frontend_file("src/features/tasks/TasksPage.tsx"))
    for token in ("TasksSearch", "cursorStack", "MAX_QUERY_SPAN_MS"):
        assert token in tasks_page


async def test_t3_07_f07_x_f08_submit_modal_payloads_surface_immediately_in_tasks_center(
    app_bundle,
):
    """F7 x F8: Submit modal idempotency/delay/permissions flow directly into Tasks Center."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-opt")
    await upsert_task_type(
        client,
        "biz-p07",
        "report.gen",
        queue="q-p07-src",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-opt",
                "step": "deliver",
                "queue": "q-p07-opt",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )
    _, caller_headers = await seed_service(
        app,
        "caller-p07",
        business="biz-p07",
        grants=[
            Grant("submit", "biz-p07"),
            Grant("task_read", "biz-p07"),
        ],
    )
    _, reader_headers = await seed_service(
        app,
        "reader-p07",
        business="biz-p07",
        grants=[Grant("task_read", "biz-p07")],
    )

    forbidden_submit = await client.post(
        "/api/v1/tasks",
        json={"queue": "q-p07-src", "payload": {}},
        headers=reader_headers,
    )
    assert forbidden_submit.status_code == 403

    sub1 = await submit_task(
        client,
        headers=caller_headers,
        task_type="report.gen",
        business_id="biz-p07",
        recipient_services=["svc-opt"],
        idempotency_key="sub-k1",
        delay_seconds=15,
        payload={"report": "q4"},
    )
    sub2 = await submit_task(
        client,
        headers=caller_headers,
        task_type="report.gen",
        business_id="biz-p07",
        recipient_services=["svc-opt"],
        idempotency_key="sub-k1",
        delay_seconds=15,
        payload={"report": "q4"},
    )
    assert sub1["deduplicated"] is False
    assert sub2["deduplicated"] is True
    assert sub2["task_id"] == sub1["task_id"]

    immediate = await client.get(f"/api/v1/tasks/{sub1['task_id']}", headers=caller_headers)
    assert immediate.status_code == 200
    assert immediate.json()["source"] == "redis"
    assert immediate.json()["status"] == "DELAYED"

    await app.state.flusher.drain_once()
    listed = await client.get(
        "/api/v1/tasks",
        params={"business_id": "biz-p07", "task_type": "report.gen"},
        headers=caller_headers,
    )
    assert listed.status_code == 200
    assert any(item["task_id"] == sub1["task_id"] for item in listed.json()["items"])

    submit_src = strip_ts_comments(read_frontend_file("src/features/tasks/SubmitTaskDialog.tsx"))
    tasks_src = strip_ts_comments(read_frontend_file("src/features/tasks/TasksPage.tsx"))
    assert "mode === 'queue'" in submit_src and "req.task_type" in submit_src
    assert "hasPermission(identity, 'submit')" in tasks_src


async def test_t3_08_f03_x_f09_drawer_step_rerun_idempotency_and_processing_drilldown(
    app_bundle,
):
    """F3 x F9: Drawer step rerun idempotency, processing_task_id drilldown, and stats."""
    app, client, _, _ = app_bundle

    _, svc_headers = await seed_service(app, "svc-p08")
    await upsert_task_type(
        client,
        "biz-p08",
        "mix.job",
        queue="q-p08-src",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-p08",
        task_type="mix.job",
        recipient_service="svc-p08",
        step="mix",
        queue="q-p08-proc",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="mix.job",
        business_id="biz-p08",
        artifacts=[{"storage": "s3", "uri": "s3://p08/1"}],
    )
    s_id = seeded["task_id"]

    pulled = await pull_tasks(
        client, queue="q-p08-proc", worker_id="wp-08", batch_size=1, headers=svc_headers
    )
    assert len(pulled) == 1
    p1 = pulled[0]["task_id"]
    await nack_task(
        client,
        p1,
        queue="q-p08-proc",
        worker_id="wp-08",
        lease_generation=pulled[0]["lease_generation"],
        error_code="MIX_ERR",
        error_message="bad frame",
        retryable=False,
        headers=svc_headers,
    )
    await app.state.flusher.drain_once()

    deliv1 = await client.get(f"/api/v1/tasks/{s_id}/deliveries")
    assert deliv1.status_code == 200
    d_item = deliv1.json()["deliveries"][0]
    assert d_item["processing_status"] == "DEAD"
    assert d_item["processing_task_id"] == p1

    drilldown = await client.get(f"/api/v1/tasks/{p1}")
    assert drilldown.status_code == 200
    assert drilldown.json()["status"] == "DEAD"
    assert drilldown.json()["receipt"]["error_code"] == "MIX_ERR"

    r1 = await client.post(
        f"/api/v1/tasks/{s_id}/deliveries/svc-p08/mix/rerun",
        json={"idempotency_key": "dr-1"},
    )
    r2 = await client.post(
        f"/api/v1/tasks/{s_id}/deliveries/svc-p08/mix/rerun",
        json={"idempotency_key": "dr-1"},
    )
    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r1.json()["deduplicated"] is False
    assert r2.json()["deduplicated"] is True
    p2 = r1.json()["processing_task_id"]
    assert p2 != p1
    assert r2.json()["processing_task_id"] == p2

    deliv2 = await client.get(f"/api/v1/tasks/{s_id}/deliveries")
    assert deliv2.status_code == 200
    items = deliv2.json()["deliveries"]
    assert [it["dispatch_kind"] for it in items] == ["normal", "rerun"]
    assert items[1]["parent_dispatch_id"] == items[0]["dispatch_id"]

    stats = await client.get("/api/v1/deliveries/stats", params={"business_id": "biz-p08"})
    assert stats.status_code == 200
    assert stats.json()["manual_rerun_count"] == 1

    drawer_src = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))
    for token in ("processing_task_id", "rerunDeliveryStep", "isSourceTask"):
        assert token in drawer_src


async def test_t3_09_f04_x_f10_dlq_page_queue_badges_batch_retry_and_rbac(app_bundle):
    """F4 x F10: DLQ badges track batch retries & enforce dlq_read vs dlq_retry RBAC."""
    app, client, _, _ = app_bundle

    a1 = await send_task_to_dlq(app, client, queue="q-p09-a", priority=8, batch_size=1)
    await send_task_to_dlq(app, client, queue="q-p09-a", priority=8, batch_size=1)
    await send_task_to_dlq(app, client, queue="q-p09-b", priority=8, batch_size=1)

    _, dlq_ro = await seed_service(
        app,
        "dlq-ro",
        grants=[Grant("dlq_read", queue="q-p09-a"), Grant("monitor", queue="q-p09-a")],
    )
    _, dlq_rw = await seed_service(
        app,
        "dlq-rw",
        grants=[
            Grant("dlq_read", queue="q-p09-a"),
            Grant("dlq_retry", queue="q-p09-a"),
            Grant("monitor", queue="q-p09-a"),
        ],
    )

    q_ro = await client.get("/api/v1/queues", headers=dlq_ro)
    assert q_ro.status_code == 200
    assert q_ro.json()[0]["queue"] == "q-p09-a"
    assert q_ro.json()[0]["dlq_count"] == 2

    dlq_a_ro = await client.get("/api/v1/dlq/q-p09-a", headers=dlq_ro)
    assert dlq_a_ro.status_code == 200
    assert len(dlq_a_ro.json()) == 2
    assert (await client.get("/api/v1/dlq/q-p09-b", headers=dlq_ro)).status_code == 403
    assert (
        await client.post("/api/v1/dlq/q-p09-a/retry", json={"limit": 10}, headers=dlq_ro)
    ).status_code == 403

    r_sel = await client.post(
        "/api/v1/dlq/q-p09-a/retry",
        json={"task_ids": [a1["task_id"]]},
        headers=dlq_rw,
    )
    assert r_sel.status_code == 200
    assert len(r_sel.json()) == 1

    q_mid = await client.get("/api/v1/queues", headers=dlq_rw)
    assert q_mid.status_code == 200
    assert q_mid.json()[0]["dlq_count"] == 1
    assert len((await client.get("/api/v1/dlq/q-p09-a", headers=dlq_rw)).json()) == 1

    r_top = await client.post(
        "/api/v1/dlq/q-p09-a/retry",
        json={"limit": 10},
        headers=dlq_rw,
    )
    assert r_top.status_code == 200
    assert len(r_top.json()) == 1

    q_end = await client.get("/api/v1/queues", headers=dlq_rw)
    assert q_end.status_code == 200
    assert q_end.json()[0]["dlq_count"] == 0
    assert (await client.get("/api/v1/dlq/q-p09-a", headers=dlq_rw)).json() == []

    dlq_src = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))
    for token in ("fetchQueues", "dlq_count", "retryDlqTasks", "dlq_retry"):
        assert token in dlq_src


async def test_t3_10_f09_x_f10_dlq_drawer_inspection_and_single_task_payload_retry(
    app_bundle,
):
    """F9 x F10: DLQ row opens Drawer receipt & retries single task with payload/priority override."""
    app, client, _, _ = app_bundle

    dead = await send_task_to_dlq(
        app,
        client,
        queue="q-p10",
        payload={"bad": True},
        error_code="BAD_INPUT",
        error_message="missing x",
    )
    tid = dead["task_id"]

    dlq_rows = await client.get("/api/v1/dlq/q-p10")
    assert dlq_rows.status_code == 200
    assert len(dlq_rows.json()) == 1
    assert dlq_rows.json()[0]["receipt"]["error_code"] == "BAD_INPUT"
    assert dlq_rows.json()[0]["receipt"]["error_message"] == "missing x"

    assert (await client.get(f"/api/v1/tasks/{tid}/artifacts")).status_code == 404
    assert (await client.get(f"/api/v1/tasks/{tid}/deliveries")).status_code == 404

    retry = await client.post(
        f"/api/v1/tasks/{tid}/retry",
        json={"payload": {"bad": False}, "priority": 9},
    )
    assert retry.status_code == 200
    assert retry.json()["status"] == "READY"

    assert (await client.get("/api/v1/dlq/q-p10")).json() == []
    detail = await client.get(f"/api/v1/tasks/{tid}")
    assert detail.status_code == 200
    assert detail.json()["status"] == "READY"
    assert detail.json()["payload"] == {"bad": False}
    assert detail.json()["priority"] == 9

    dlq_src = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))
    assert "TaskDetailDrawer" in dlq_src


async def test_t3_11_f06_x_f11_dashboard_and_queues_monitor_metric_parity_and_jump_links(
    app_bundle,
):
    """F6 x F11: Dashboard and Queues Monitor share sorted /queues data and jump links."""
    app, client, _, _ = app_bundle

    await submit_task(client, queue="q-p11-busy", priority=5, payload={"a": 1})
    await submit_task(client, queue="q-p11-busy", priority=5, payload={"a": 2})
    await submit_task(client, queue="q-p11-busy", priority=5, payload={"a": 3})
    pulled = await pull_tasks(client, queue="q-p11-busy", worker_id="w-11", batch_size=1)
    assert len(pulled) == 1
    await send_task_to_dlq(app, client, queue="q-p11-busy", priority=8, batch_size=1)

    await send_task_to_dlq(app, client, queue="q-p11-dlq", priority=8, batch_size=1)
    await send_task_to_dlq(app, client, queue="q-p11-dlq", priority=8, batch_size=1)
    await create_cron_job(client, name="cj-p11", queue="q-p11-empty")

    queues_resp = await client.get("/api/v1/queues")
    assert queues_resp.status_code == 200
    items = queues_resp.json()
    assert [it["queue"] for it in items] == sorted(it["queue"] for it in items)
    assert sum(it["ready_count"] for it in items) == 2
    assert sum(it["running_count"] for it in items) == 1
    assert sum(it["dlq_count"] for it in items) == 3

    _, mon_headers = await seed_service(
        app,
        "mon-p11",
        grants=[Grant("monitor", queue="q-p11-busy")],
    )
    scoped_q = await client.get("/api/v1/queues", headers=mon_headers)
    assert scoped_q.status_code == 200
    assert [it["queue"] for it in scoped_q.json()] == ["q-p11-busy"]

    q_src = strip_ts_comments(read_frontend_file("src/features/queues/QueuesPage.tsx"))
    d_src = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))
    assert "fetchQueues" in q_src and "fetchQueues" in d_src
    assert 'to="/tasks"' in q_src and 'to="/dlq"' in q_src


async def test_t3_12_f05_x_f06_x_f12_workers_admin_gating_isolates_dashboard_non_admin_monitors(
    app_bundle,
):
    """F5 x F6 x F12: Admin-only workers endpoint & UI gating never cause 403 for non-admin monitors."""
    app, client, _, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "w-svc-12",
        grants=[Grant("pull", queue="q-p12-a"), Grant("pull", queue="q-p12-b")],
    )
    await register_worker_heartbeat(client, queue="q-p12-a", worker_id="w12", headers=w_headers)
    await register_worker_heartbeat(client, queue="q-p12-b", worker_id="w12", headers=w_headers)

    _, ops_headers = await seed_service(
        app,
        "ops-p12",
        grants=[Grant("monitor"), Grant("task_read"), Grant("dlq_read")],
    )
    me = await client.get("/api/v1/auth/me", headers=ops_headers)
    assert me.status_code == 200
    assert me.json()["administrator"] is False

    assert (await client.get("/api/v1/queues", headers=ops_headers)).status_code == 200
    assert (await client.get("/api/v1/deliveries/stats", headers=ops_headers)).status_code == 200
    assert (await client.get("/api/v1/deliveries/backlog", headers=ops_headers)).status_code == 200
    assert (await client.get("/api/v1/admin/workers", headers=ops_headers)).status_code == 403

    admin_workers = await client.get("/api/v1/admin/workers")
    assert admin_workers.status_code == 200
    assert admin_workers.json()["online_count"] == 1

    dash_src = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))
    workers_src = strip_ts_comments(read_frontend_file("src/features/workers/WorkersPage.tsx"))
    sidebar_src = strip_ts_comments(read_frontend_file("src/components/layout/AppSidebar.tsx"))
    assert "enabled: canMonitor && admin" in dash_src
    assert "enabled: admin" in workers_src
    assert re.search(r"to:\s*'/workers'[^}]*adminOnly:\s*true", sidebar_src)


# ---------------------------------------------------------------------------
# T3-13 .. T3-19: Management Domain & Cross-Domain Lifecycle
# ---------------------------------------------------------------------------


async def test_t3_13_f13_x_f16_cron_patch_null_omission_and_cronstrue_cron_parser_sync(
    app_bundle,
):
    """F13 x F16: TS updateCronJob null-omission & cron-parser/cronstrue sync with backend."""
    _, client, _, _ = app_bundle

    created = await create_cron_job(
        client,
        name="cj-p13",
        queue="q-p13",
        cron_expr="0 2 * * *",
    )
    job_id = created["id"]

    null_patch = await client.patch(f"/api/v1/cron-jobs/{job_id}", json={"priority": None})
    assert null_patch.status_code == 422

    node_out = run_node_json(
        f"""
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const {{ CronExpressionParser }} = require('cron-parser');
        const cronstrue = require('cronstrue/i18n');

        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/cron-jobs.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          }},
        }}).outputText;

        let captured = null;
        const mockApiClient = {{
          get: async () => ({{ data: [] }}),
          post: async () => ({{ data: {{}} }}),
          delete: async () => ({{ data: undefined }}),
          patch: async (url, body) => {{
            captured = {{ url, body: JSON.parse(JSON.stringify(body)) }};
            return {{ data: {{ id: {job_id} }} }};
          }},
        }};
        const mod = {{ exports: {{}} }};
        const customRequire = (id) =>
          id === './client' || id === '@/api/client' || id.endsWith('/client')
            ? {{ apiClient: mockApiClient, default: mockApiClient }}
            : require(id);
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {{
          await mod.exports.updateCronJob({job_id}, {{
            cron_expr: '30 4 * * *',
            priority: undefined,
            payload: null,
          }});
          const interval = CronExpressionParser.parse('30 4 * * *', {{ tz: 'UTC' }});
          const next5 = interval.take(5).map((d) => d.toDate().toISOString());
          const zh = cronstrue.toString('30 4 * * *', {{ locale: 'zh_CN', use24HourTimeFormat: true }});
          const en = cronstrue.toString('30 4 * * *', {{ locale: 'en', use24HourTimeFormat: true }});
          console.log(JSON.stringify({{ captured, next5, zh, en }}));
        }})();
        """
    )
    assert node_out["captured"]["url"] == f"/api/v1/cron-jobs/{job_id}"
    assert node_out["captured"]["body"] == {"cron_expr": "30 4 * * *"}

    patched = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        json=node_out["captured"]["body"],
    )
    assert patched.status_code == 200
    pdata = patched.json()
    assert pdata["version"] == 1
    assert pdata["cron_expr"] == "30 4 * * *"

    assert len(node_out["next5"]) == 5
    assert all(iso.endswith("T04:30:00.000Z") for iso in node_out["next5"])
    assert node_out["zh"] and node_out["en"] and node_out["zh"] != node_out["en"]


async def test_t3_14_f13_x_f02_cron_scheduler_triggers_due_job_into_tasks_and_respects_pause(
    app_bundle,
):
    """F13 x F2: Due cron job triggers into /tasks + queue stats; paused job does not trigger."""
    app, client, _, _ = app_bundle

    _, exec_headers = await seed_service(
        app,
        "cron-exec",
        business="biz-cron",
        grants=[
            Grant("cron_read", "biz-cron", "q-cron-fire"),
            Grant("cron_manage", "biz-cron", "q-cron-fire"),
            Grant("submit", "biz-cron", "q-cron-fire"),
        ],
    )
    job = await create_cron_job(
        client,
        name="cj-fire",
        queue="q-cron-fire",
        cron_expr="* * * * *",
        payload={"from": "cron"},
        business_id="biz-cron",
        headers=exec_headers,
    )
    job_id = job["id"]

    now_ms = int(time.time() * 1000)
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(CronJob).where(CronJob.id == job_id).values(next_run_at=now_ms - 1000)
        )

    triggered = await app.state.scheduler.scan_cron_once()
    assert triggered == 1
    await app.state.flusher.drain_once()

    tasks_resp = await client.get("/api/v1/tasks", params={"queue": "q-cron-fire"})
    assert tasks_resp.status_code == 200
    items = tasks_resp.json()["items"]
    assert len(items) == 1
    assert items[0]["status"] == "READY"
    assert items[0]["payload"] == {"from": "cron"}
    assert items[0]["business_id"] == "biz-cron"

    q_stats = await client.get("/api/v1/queues/q-cron-fire/stats")
    assert q_stats.status_code == 200
    assert q_stats.json()["ready_count"] == 1

    fetched = await client.get(f"/api/v1/cron-jobs/{job_id}")
    assert fetched.status_code == 200
    assert fetched.json()["version"] == 1
    assert fetched.json()["next_run_at"] > now_ms

    paused = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        json={"enabled": False},
        headers=exec_headers,
    )
    assert paused.status_code == 200
    assert paused.json()["enabled"] is False

    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(CronJob).where(CronJob.id == job_id).values(next_run_at=now_ms - 500)
        )
    triggered_paused = await app.state.scheduler.scan_cron_once()
    assert triggered_paused == 0


async def test_t3_15_f14_x_f17_task_types_dual_mode_validation_and_409_delete_conflict(
    app_bundle,
):
    """F14 x F17: Task Types API validation (HTTP/Kafka rules, 409 delete) matches UI dual editor."""
    app, client, _, _ = app_bundle

    await seed_service(app, "tt-svc")

    bad_http = await client.put(
        "/api/v1/admin/task-types/biz-p15/doc.v1",
        json={
            "queue": "q-p15-src",
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "tt-svc",
                    "step": "s0",
                    "queue": "q-p15-bad",
                    "delivery_mode": "http",
                    "enabled": True,
                }
            ],
            "shared_grants": [],
        },
    )
    assert bad_http.status_code == 400

    bad_kafka = await client.put(
        "/api/v1/admin/task-types/biz-p15/doc.v1",
        json={
            "queue": "q-p15-src",
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "tt-svc",
                    "step": "emit",
                    "queue": "q-p15-k",
                    "delivery_mode": "kafka",
                    "kafka_topic": "docs.v1",
                    "kafka_handoff_confirmed": False,
                    "enabled": True,
                }
            ],
            "shared_grants": [],
        },
    )
    assert bad_kafka.status_code == 400

    saved = await upsert_task_type(
        client,
        "biz-p15",
        "doc.v1",
        queue="q-p15-src",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "tt-svc",
                "step": "emit",
                "queue": "q-p15-k",
                "delivery_mode": "kafka",
                "kafka_topic": "docs.v1",
                "kafka_handoff_confirmed": True,
                "enabled": True,
            }
        ],
        shared_grants=[
            {
                "recipient_service": "tt-svc",
                "step": "opt",
                "queue": "q-p15-opt",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
        artifact_retention_seconds=3600,
    )
    assert saved["artifact_retention_seconds"] == 3600

    listed = await client.get("/api/v1/admin/task-types", params={"business_id": "biz-p15"})
    assert listed.status_code == 200
    assert len(listed.json()) == 1

    await create_subscription(
        client,
        business_id="biz-p15",
        task_type="doc.v1",
        recipient_service="tt-svc",
        step="s1",
        queue="q-p15-sub",
    )
    conflict_del = await client.delete("/api/v1/admin/task-types/biz-p15/doc.v1")
    assert conflict_del.status_code == 409

    tt_combined = "\n".join(
        strip_ts_comments(src) for src in read_feature_sources("task-types").values()
    )
    for token in ("default_services", "shared_grants", "kafka_handoff_confirmed", "JsonEditor", "409"):
        assert token in tt_combined


async def test_t3_16_f14_x_f15_task_type_and_subscription_route_isolation_and_delivery_snapshot(
    app_bundle,
):
    """F14 x F15: Queue collision guards (409) & delivery snapshot combines default + sub + shared."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-h1")
    await seed_service(app, "svc-h2")
    await seed_service(app, "svc-k")

    await upsert_task_type(
        client,
        "biz-p16",
        "order.ev",
        queue="q-p16-src",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "svc-k",
                "step": "pub",
                "queue": "q-p16-k",
                "delivery_mode": "kafka",
                "kafka_topic": "orders.ev",
                "kafka_handoff_confirmed": True,
                "enabled": True,
            }
        ],
        shared_grants=[
            {
                "recipient_service": "svc-h2",
                "step": "enrich",
                "queue": "q-p16-enrich",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )

    c_src = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-p16",
            "task_type": "order.ev",
            "recipient_service": "svc-h1",
            "step": "s1",
            "queue": "q-p16-src",
        },
    )
    assert c_src.status_code == 409

    c_shared = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-p16",
            "task_type": "order.ev",
            "recipient_service": "svc-h1",
            "step": "s1",
            "queue": "q-p16-enrich",
        },
    )
    assert c_shared.status_code == 409

    await create_subscription(
        client,
        business_id="biz-p16",
        task_type="order.ev",
        recipient_service="svc-h1",
        step="s1",
        queue="q-p16-sub",
    )

    c_tt = await client.put(
        "/api/v1/admin/task-types/biz-p16/other.ev",
        json={
            "queue": "q-p16-sub",
            "delivery_enabled": False,
            "default_services": [],
            "shared_grants": [],
        },
    )
    assert c_tt.status_code == 409

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="order.ev",
        business_id="biz-p16",
        recipient_services=["svc-h2"],
        dispatch=False,
    )
    deliv = await client.get(f"/api/v1/tasks/{seeded['task_id']}/deliveries")
    assert deliv.status_code == 200
    recipients = {(d["recipient_service"], d["delivery_mode"]) for d in deliv.json()["deliveries"]}
    assert recipients == {
        ("svc-k", "kafka"),
        ("svc-h1", "http"),
        ("svc-h2", "http"),
    }


async def test_t3_17_f15_x_f18_subscriptions_toggle_stops_future_dispatch_without_dropping_inflight(
    app_bundle,
):
    """F15 x F18: Disabling subscription blocks future snapshots without dropping in-flight rows."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-p17")
    await upsert_task_type(
        client,
        "biz-p17",
        "idx.job",
        queue="q-p17-src",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-p17",
        task_type="idx.job",
        recipient_service="svc-p17",
        step="idx",
        queue="q-p17-dest",
    )

    s1 = await seed_source_and_dispatch(
        app,
        client,
        task_type="idx.job",
        business_id="biz-p17",
        dispatch=False,
    )
    off_resp = await client.patch(
        "/api/v1/admin/subscriptions/biz-p17/idx.job/svc-p17/idx",
        json={"enabled": False},
    )
    assert off_resp.status_code == 200
    assert off_resp.json()["enabled"] is False

    dispatched = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched == 1

    s2 = await seed_source_and_dispatch(
        app,
        client,
        task_type="idx.job",
        business_id="biz-p17",
        dispatch=True,
    )

    on_resp = await client.patch(
        "/api/v1/admin/subscriptions/biz-p17/idx.job/svc-p17/idx",
        json={"enabled": True},
    )
    assert on_resp.status_code == 200
    assert on_resp.json()["enabled"] is True

    s3 = await seed_source_and_dispatch(
        app,
        client,
        task_type="idx.job",
        business_id="biz-p17",
        dispatch=True,
    )

    d1 = (await client.get(f"/api/v1/tasks/{s1['task_id']}/deliveries")).json()["deliveries"]
    d2 = (await client.get(f"/api/v1/tasks/{s2['task_id']}/deliveries")).json()["deliveries"]
    d3 = (await client.get(f"/api/v1/tasks/{s3['task_id']}/deliveries")).json()["deliveries"]
    assert len(d1) == 1 and d1[0]["status"] == "DISPATCHED"
    assert d2 == []
    assert len(d3) == 1 and d3[0]["status"] == "DISPATCHED"

    sub_src = "\n".join(
        strip_ts_comments(src) for src in read_feature_sources("subscriptions").values()
    )
    for token in ("Switch", "isAdmin", "subscriptions.notice", "CreateSubscriptionDialog"):
        assert token in sub_src


async def test_t3_18_f03_x_f14_artifact_retention_expiration_returns_410_on_step_rerun(
    app_bundle,
):
    """F3 x F14: TaskType artifact_retention_seconds governs /artifacts expiry & 410 step rerun."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-p18")
    await upsert_task_type(
        client,
        "biz-p18",
        "vid.thumb",
        queue="q-p18-src",
        delivery_enabled=True,
        artifact_retention_seconds=60,
    )
    await create_subscription(
        client,
        business_id="biz-p18",
        task_type="vid.thumb",
        recipient_service="svc-p18",
        step="thumb",
        queue="q-p18-proc",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="vid.thumb",
        business_id="biz-p18",
        artifacts=[{"storage": "s3", "uri": "s3://v/f.png"}],
    )
    s_id = seeded["task_id"]

    art1 = await client.get(f"/api/v1/tasks/{s_id}/artifacts")
    assert art1.status_code == 200
    assert art1.json()["artifact_expires_at_ms"] is not None
    assert art1.json()["artifact_expired"] is False

    now_ms = int(time.time() * 1000)
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskCompletion)
            .where(TaskCompletion.source_task_id == s_id)
            .values(artifact_expires_at_ms=now_ms - 5000)
        )

    art2 = await client.get(f"/api/v1/tasks/{s_id}/artifacts")
    assert art2.status_code == 200
    assert art2.json()["artifact_expired"] is True

    rerun = await client.post(
        f"/api/v1/tasks/{s_id}/deliveries/svc-p18/thumb/rerun",
        json={"idempotency_key": "exp-k1"},
    )
    assert rerun.status_code == 410
    assert rerun.json()["detail"]["code"] == "ARTIFACT_EXPIRED"

    drawer_src = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))
    assert "410" in drawer_src
    assert "ARTIFACT_EXPIRED" in drawer_src
    assert "artifact_expired" in drawer_src


async def test_t3_19_f08_x_f17_shared_grants_in_task_types_govern_submit_modal_recipient_services(
    app_bundle,
):
    """F8 x F17: shared_grants in Task Types govern Submit Modal recipient_services auth."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-a")
    await seed_service(app, "svc-b")
    await upsert_task_type(
        client,
        "biz-p19",
        "img.pipe",
        queue="q-p19-src",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-a",
                "step": "step-a",
                "queue": "q-p19-a",
                "delivery_mode": "http",
                "enabled": True,
            },
            {
                "recipient_service": "svc-b",
                "step": "step-b",
                "queue": "q-p19-b",
                "delivery_mode": "http",
                "enabled": False,
            },
        ],
    )
    _, caller_headers = await seed_service(
        app,
        "caller-p19",
        business="biz-p19",
        grants=[Grant("submit", "biz-p19")],
    )

    ok_a = await submit_task(
        client,
        headers=caller_headers,
        task_type="img.pipe",
        business_id="biz-p19",
        recipient_services=["svc-a"],
        payload={"img": 1},
    )
    assert ok_a["task_kind"] == "source"

    bad_b = await client.post(
        "/api/v1/tasks",
        json={
            "task_type": "img.pipe",
            "business_id": "biz-p19",
            "recipient_services": ["svc-b"],
            "payload": {"img": 2},
        },
        headers=caller_headers,
    )
    assert bad_b.status_code == 403

    bad_ghost = await client.post(
        "/api/v1/tasks",
        json={
            "task_type": "img.pipe",
            "business_id": "biz-p19",
            "recipient_services": ["svc-ghost"],
            "payload": {"img": 3},
        },
        headers=caller_headers,
    )
    assert bad_ghost.status_code == 403

    await upsert_task_type(
        client,
        "biz-p19",
        "img.pipe",
        queue="q-p19-src",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-a",
                "step": "step-a",
                "queue": "q-p19-a",
                "delivery_mode": "http",
                "enabled": True,
            },
            {
                "recipient_service": "svc-b",
                "step": "step-b",
                "queue": "q-p19-b",
                "delivery_mode": "http",
                "enabled": True,
            },
        ],
    )
    ok_b = await submit_task(
        client,
        headers=caller_headers,
        task_type="img.pipe",
        business_id="biz-p19",
        recipient_services=["svc-b"],
        payload={"img": 4},
    )
    assert ok_b["task_kind"] == "source"

    submit_src = strip_ts_comments(read_frontend_file("src/features/tasks/SubmitTaskDialog.tsx"))
    assert "req.recipient_services" in submit_src


# ---------------------------------------------------------------------------
# T3-20 .. T3-22: i18n & Route Integration (M3-pending gates at end of tests)
# ---------------------------------------------------------------------------


def test_t3_20_f09_x_f19_drawer_extended_statuses_and_bilingual_i18n_parity():
    """F9 x F19: StatusBadge extended statuses + Node i18next + Drawer canonical i18n parity."""
    badge_src = strip_ts_comments(read_frontend_file("src/components/common/StatusBadge.tsx"))
    extended = ("DELAYED", "DISPATCHED", "KAFKA_PUBLISHED", "PENDING_DISPATCH", "UNKNOWN")
    for status_name in extended:
        assert re.search(rf"\b{status_name}\s*:", badge_src), (
            f"StatusBadge.tsx missing style mapping for {status_name}"
        )

    # Verify live i18next translation capability on existing + extended keys
    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    zh_flat = flatten_i18n_keys(zh)
    en_flat = flatten_i18n_keys(en)
    assert set(zh_flat.keys()) == set(en_flat.keys())

    # M3-pending assertions: extended status.* & tasks.* Drawer keys in canonical dictionaries
    for status_name in extended:
        key = f"status.{status_name}"
        assert key in zh_flat and zh_flat[key].strip(), f"Missing {key} in zh-CN.json"
        assert key in en_flat and en_flat[key].strip(), f"Missing {key} in en-US.json"

    drawer_src = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))
    drawer_keys = sorted(
        {m.group(2) for m in re.finditer(r"\bt\(\s*(['\"])(tasks\.[a-zA-Z0-9_.-]+)\1", drawer_src)}
    )
    assert drawer_keys
    missing_zh = [k for k in drawer_keys if k not in zh_flat]
    missing_en = [k for k in drawer_keys if k not in en_flat]
    assert not missing_zh, f"TaskDetailDrawer keys missing in zh-CN.json: {missing_zh}"
    assert not missing_en, f"TaskDetailDrawer keys missing in en-US.json: {missing_en}"

    node_res = run_node_json(
        """
        const i18next = require('i18next');
        const zh = require('./src/i18n/zh-CN.json');
        const en = require('./src/i18n/en-US.json');
        (async () => {
          const inst = i18next.createInstance();
          await inst.init({
            lng: 'zh-CN',
            resources: { 'zh-CN': { translation: zh }, 'en-US': { translation: en } },
          });
          console.log(JSON.stringify({
            zhKafka: inst.t('status.KAFKA_PUBLISHED', { lng: 'zh-CN' }),
            enKafka: inst.t('status.KAFKA_PUBLISHED', { lng: 'en-US' }),
            zhPending: inst.t('status.PENDING_DISPATCH', { lng: 'zh-CN' }),
            enPending: inst.t('status.PENDING_DISPATCH', { lng: 'en-US' }),
          }));
        })();
        """
    )
    assert node_res["zhKafka"] != "status.KAFKA_PUBLISHED"
    assert node_res["enKafka"] != "status.KAFKA_PUBLISHED"
    assert node_res["zhPending"] != "status.PENDING_DISPATCH"
    assert node_res["enPending"] != "status.PENDING_DISPATCH"


def test_t3_21_f16_x_f19_cron_preview_cronstrue_locale_matches_i18n_dictionaries():
    """F16 x F19: cronUtils cron-parser/cronstrue locale mapping & canonical cronJobs i18n."""
    node_out = run_node_json(
        """
        const { CronExpressionParser } = require('cron-parser');
        const cronstrue = require('cronstrue/i18n');
        const expr = '*/15 9-17 * * 1-5';
        const interval = CronExpressionParser.parse(expr, { tz: 'UTC' });
        const next5 = interval.take(5).map((d) => d.toDate().toISOString());
        const zh = cronstrue.toString(expr, { locale: 'zh_CN', use24HourTimeFormat: true });
        const en = cronstrue.toString(expr, { locale: 'en', use24HourTimeFormat: true });
        console.log(JSON.stringify({ next5, zh, en }));
        """
    )
    assert len(node_out["next5"]) == 5
    assert node_out["zh"] != node_out["en"]

    cron_utils = strip_ts_comments(read_frontend_file("src/features/cron-jobs/cronUtils.ts"))
    assert "locale === 'zh-CN' ? 'zh_CN' : 'en'" in cron_utils

    # M3-pending assertions: canonical zh-CN.json & en-US.json contain cronJobs namespace
    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    assert "cronJobs" in zh and isinstance(zh["cronJobs"], dict), "Missing cronJobs in zh-CN.json"
    assert "cronJobs" in en and isinstance(en["cronJobs"], dict), "Missing cronJobs in en-US.json"
    zh_cron = flatten_i18n_keys(zh["cronJobs"], "cronJobs")
    en_cron = flatten_i18n_keys(en["cronJobs"], "cronJobs")
    assert set(zh_cron.keys()) == set(en_cron.keys())

    cron_sources = "\n".join(
        strip_ts_comments(src) for src in read_feature_sources("cron-jobs").values()
    )
    cron_keys = sorted(
        {m.group(2) for m in re.finditer(r"\bt\(\s*(['\"])(cronJobs\.[a-zA-Z0-9_.-]+)\1", cron_sources)}
    )
    assert cron_keys
    assert not [k for k in cron_keys if k not in zh_cron]
    assert not [k for k in cron_keys if k not in en_cron]


async def test_t3_22_f19_x_f20_vite_built_bundle_serves_all_8_spa_routes_with_wired_router(
    tmp_path, bundle_factory
):
    """F19 x F20: Vite production bundle serves all 8 SPA routes via FastAPI & checks wired router."""
    out_dir = tmp_path / "dist_t3_22"
    build = run_vite_build(out_dir)
    assert build.returncode == 0, f"Vite build failed:\n{build.stdout}\n{build.stderr}"
    bundle = frontend_bundle_check(out_dir)

    routes = (
        "/",
        "/tasks",
        "/dlq",
        "/queues",
        "/workers",
        "/cron-jobs",
        "/admin/task-types",
        "/admin/subscriptions",
    )
    async with bundle_factory(web_dist_dir=out_dir) as (_, client, _, _):
        for route in routes:
            resp = await client.get(route)
            assert resp.status_code == 200
            assert "text/html" in resp.headers.get("content-type", "")
            assert resp.text == bundle["index_html"]

        for asset in [*bundle["js_assets"], *bundle["css_assets"]]:
            aresp = await client.get(asset)
            assert aresp.status_code == 200
            assert len(aresp.content) > 0

        me = await client.get("/api/v1/auth/me")
        assert me.status_code == 200
        missing_api = await client.get("/api/v1/not-exist")
        assert missing_api.status_code == 404
        assert missing_api.json() == {"detail": "Not Found"}

    # M3-pending assertions: router.tsx wires all 8 routes to real feature components
    router_src = read_frontend_file("src/routes/router.tsx")
    route_map = (
        ("/", "DashboardPage"),
        ("/tasks", "TasksPage"),
        ("/dlq", "DlqPage"),
        ("/queues", "QueuesPage"),
        ("/workers", "WorkersPage"),
        ("/cron-jobs", "CronJobsPage"),
        ("/admin/task-types", "TaskTypesPage"),
        ("/admin/subscriptions", "SubscriptionsPage"),
    )
    for route_path, comp_name in route_map:
        assert_route_wired(router_src, route_path, comp_name)


# ---------------------------------------------------------------------------
# T3-23 .. T3-28: Serving/Container, Kafka, Queues->Tasks, Workers->Queues, Subs<->TaskTypes
# ---------------------------------------------------------------------------


async def test_t3_23_f20_x_f21_dockerfile_container_layout_matches_fastapi_web_dist_serving(
    tmp_path, bundle_factory
):
    """F20 x F21: Dockerfile /app/web/dist layout aligns with Settings.web_dist_dir & live serving."""
    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")
    for token in (
        "FROM node:22-alpine AS web-builder",
        "WORKDIR /app",
        "COPY --from=web-builder /web/dist /app/web/dist",
        "HEALTHCHECK",
        "app.main:app",
    ):
        assert token in dockerfile

    assert Settings(_env_file=None).web_dist_dir == "web/dist"

    app_dist = tmp_path / "app" / "web" / "dist"
    build = run_vite_build(app_dist)
    assert build.returncode == 0, f"Vite build failed:\n{build.stdout}\n{build.stderr}"
    bundle = frontend_bundle_check(app_dist)

    async with bundle_factory(web_dist_dir=app_dist) as (_, client, _, _):
        assert (await client.get("/health")).json() == {"status": "ok"}
        root = await client.get("/")
        assert root.status_code == 200
        assert "text/html" in root.headers.get("content-type", "")
        asset = await client.get(bundle["js_assets"][0])
        assert asset.status_code == 200
        unknown_api = await client.get("/api/v1/unknown")
        assert unknown_api.status_code == 404
        assert unknown_api.json() == {"detail": "Not Found"}


async def test_t3_24_f20_x_f22_static_serving_suite_and_live_metrics_head_traversal_isolation(
    tmp_path, bundle_factory
):
    """F20 x F22: tests/test_web_static_serving.py passes & SPA fallback isolates /metrics, HEAD, /api."""
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(test_file), "-q"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert proc.returncode == 0, f"Static serving test failed:\n{proc.stdout}\n{proc.stderr}"

    dist_dir = tmp_path / "dist_t3_24"
    build = run_vite_build(dist_dir)
    assert build.returncode == 0, f"Vite build failed:\n{build.stdout}\n{build.stderr}"

    async with bundle_factory(web_dist_dir=dist_dir) as (app, client, _, _):
        _, no_metrics = await seed_service(app, "no-metrics", grants=[Grant("monitor")])
        _, with_metrics = await seed_service(app, "with-metrics", grants=[Grant("metrics")])

        assert (await client.get("/metrics", headers=no_metrics)).status_code == 403
        m_ok = await client.get("/metrics", headers=with_metrics)
        assert m_ok.status_code == 200
        assert "coffee_scheduler_" in m_ok.text

        head_spa = await client.head("/tasks")
        assert head_spa.status_code == 200
        assert head_spa.content == b""

        api_root = await client.get("/api")
        assert api_root.status_code == 404
        assert api_root.json() == {"detail": "Not Found"}

        traversal = await client.get("/%2e%2e/pyproject.toml")
        assert traversal.status_code == 404
        assert traversal.json() == {"detail": "Not Found"}


async def test_t3_25_f03_x_f14_kafka_delivery_rule_updates_delivery_stats_and_drawer_trace(
    app_bundle,
):
    """F3 x F14: Confirmed Kafka rule publishes to Kafka & populates /deliveries and /deliveries/stats."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-k25")
    await upsert_task_type(
        client,
        "biz-p25",
        "evt.order",
        queue="q-p25-src",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "svc-k25",
                "step": "emit",
                "queue": "q-k25",
                "delivery_mode": "kafka",
                "kafka_topic": "orders.v1",
                "kafka_handoff_confirmed": True,
                "enabled": True,
            }
        ],
    )
    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="evt.order",
        business_id="biz-p25",
        dispatch=False,
    )
    published = await app.state.kafka_publisher.publish_pending_once()
    assert published == 1

    deliv = await client.get(f"/api/v1/tasks/{seeded['task_id']}/deliveries")
    assert deliv.status_code == 200
    d_item = deliv.json()["deliveries"][0]
    assert d_item["delivery_mode"] == "kafka"
    assert d_item["status"] == "KAFKA_PUBLISHED"
    assert d_item["kafka_topic"] == "orders.v1"
    assert d_item["kafka_delivery_id"]
    assert d_item["processing_status"] == "UNKNOWN"

    stats = await client.get("/api/v1/deliveries/stats", params={"business_id": "biz-p25"})
    assert stats.status_code == 200
    assert stats.json()["kafka_published_count"] == 1
    assert stats.json()["kafka_unknown_processing_count"] == 1


async def test_t3_26_f07_x_f11_queues_monitor_jump_to_tasks_center_preserves_scoped_rbac(
    app_bundle,
):
    """F7 x F11: Queues Monitor -> Tasks Center jump preserves queue & business RBAC isolation."""
    app, client, _, _ = app_bundle

    _, sub_a = await seed_service(
        app,
        "sub-p26-a",
        business="biz-p26",
        grants=[Grant("submit", "biz-p26", "q-p26-1"), Grant("submit", "biz-p26", "q-p26-2")],
    )
    _, sub_b = await seed_service(
        app,
        "sub-p26-b",
        business="biz-other",
        grants=[Grant("submit", "biz-other", "q-p26-1")],
    )
    _, ops = await seed_service(
        app,
        "ops-p26",
        business="biz-p26",
        grants=[Grant("monitor", "biz-p26", "q-p26-1"), Grant("task_read", "biz-p26", "q-p26-1")],
    )

    t_a1 = await submit_task(client, headers=sub_a, queue="q-p26-1", payload={"b": "p26"})
    await submit_task(client, headers=sub_a, queue="q-p26-2", payload={"b": "p26"})
    await submit_task(client, headers=sub_b, queue="q-p26-1", payload={"b": "other"})
    await app.state.flusher.drain_once()

    queues_resp = await client.get("/api/v1/queues", headers=ops)
    assert queues_resp.status_code == 200
    assert queues_resp.json() == [
        {
            "queue": "q-p26-1",
            "ready_count": 1,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        }
    ]

    jump_tasks = await client.get("/api/v1/tasks", params={"queue": "q-p26-1"}, headers=ops)
    assert jump_tasks.status_code == 200
    assert [it["task_id"] for it in jump_tasks.json()["items"]] == [t_a1["task_id"]]

    unauth_jump = await client.get("/api/v1/tasks", params={"queue": "q-p26-2"}, headers=ops)
    assert unauth_jump.status_code == 403

    q_src = strip_ts_comments(read_frontend_file("src/features/queues/QueuesPage.tsx"))
    t_src = strip_ts_comments(read_frontend_file("src/features/tasks/TasksPage.tsx"))
    assert "search={{ queue: row.original.queue }}" in q_src
    assert "search.queue" in t_src


async def test_t3_27_f01_x_f12_workers_monitor_queue_filter_correlates_with_queue_stats(
    app_bundle,
):
    """F1 x F12: Workers Monitor queue filter matches /queues/{q}/stats worker_count."""
    app, client, _, _ = app_bundle

    _, s1 = await seed_service(
        app,
        "w-p27-s1",
        grants=[Grant("pull", queue="q-p27-a"), Grant("pull", queue="q-p27-b")],
    )
    _, s2 = await seed_service(app, "w-p27-s2", grants=[Grant("pull", queue="q-p27-a")])

    await register_worker_heartbeat(client, queue="q-p27-a", worker_id="w1", headers=s1)
    await register_worker_heartbeat(client, queue="q-p27-b", worker_id="w1", headers=s1)
    await register_worker_heartbeat(client, queue="q-p27-a", worker_id="w2", headers=s2)

    q_a = (await client.get("/api/v1/queues/q-p27-a/stats")).json()
    q_b = (await client.get("/api/v1/queues/q-p27-b/stats")).json()
    w_a = (await client.get("/api/v1/admin/workers", params={"queue": "q-p27-a"})).json()
    w_b = (await client.get("/api/v1/admin/workers", params={"queue": "q-p27-b"})).json()

    assert q_a["worker_count"] == 2 and w_a["online_count"] == 2
    assert q_b["worker_count"] == 1 and w_b["online_count"] == 1

    w_src = strip_ts_comments(read_frontend_file("src/features/workers/WorkersPage.tsx"))
    assert "fetchWorkers" in w_src and "fetchQueues" in w_src


async def test_t3_28_f17_x_f18_subscriptions_create_and_toggle_govern_task_type_409_and_400_lifecycle(
    app_bundle,
):
    """F17 x F18: Task Type delivery_enabled gates subscriptions (400); disabled sub still guards 409."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-p28")
    await upsert_task_type(
        client,
        "biz-p28",
        "doc.p28",
        queue="q-p28-src",
        delivery_enabled=False,
    )

    blocked_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-p28",
            "task_type": "doc.p28",
            "recipient_service": "svc-p28",
            "step": "s1",
            "queue": "q-p28-dest",
        },
    )
    assert blocked_sub.status_code == 400

    await upsert_task_type(
        client,
        "biz-p28",
        "doc.p28",
        queue="q-p28-src",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-p28",
        task_type="doc.p28",
        recipient_service="svc-p28",
        step="s1",
        queue="q-p28-dest",
    )

    del1 = await client.delete("/api/v1/admin/task-types/biz-p28/doc.p28")
    assert del1.status_code == 409

    toggled = await client.patch(
        "/api/v1/admin/subscriptions/biz-p28/doc.p28/svc-p28/s1",
        json={"enabled": False},
    )
    assert toggled.status_code == 200
    assert toggled.json()["enabled"] is False

    del2 = await client.delete("/api/v1/admin/task-types/biz-p28/doc.p28")
    assert del2.status_code == 409

    tt_src = strip_ts_comments(read_frontend_file("src/features/task-types/TaskTypesPage.tsx"))
    sub_dlg = strip_ts_comments(
        read_frontend_file("src/features/subscriptions/CreateSubscriptionDialog.tsx")
    )
    assert "409" in tt_src and "deleteConflictDetail" in tt_src
    assert "extractApiDetail" in sub_dlg and "formError" in sub_dlg

    # Silence unused WEB_DIR/WEB_SRC_DIR lint if needed — verify canonical dir refs exist
    assert (WEB_SRC_DIR / "i18n").is_dir() and WEB_DIR.is_dir()
    assert json.loads((WEB_DIR / "package.json").read_text(encoding="utf-8"))["scripts"]["build"] == "vite build"
