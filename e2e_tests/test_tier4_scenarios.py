import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx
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
    WEB_DIST_DIR,
    WEB_SRC_DIR,
    ack_task,
    assert_route_wired,
    complete_normal_task,
    create_cron_job,
    create_subscription,
    flatten_i18n_keys,
    frontend_bundle_check,
    heartbeat_leased_task,
    load_i18n_dict,
    nack_task,
    pull_tasks,
    read_frontend_file,
    register_worker_heartbeat,
    run_frontend_typecheck,
    run_node_json,
    run_vite_build,
    seed_source_and_dispatch,
    send_task_to_dlq,
    strip_ts_comments,
    submit_task,
    upsert_task_type,
)

pytestmark = pytest.mark.tier4

EXPECTED_ROUTES = (
    ("/", "DashboardPage"),
    ("/tasks", "TasksPage"),
    ("/dlq", "DlqPage"),
    ("/queues", "QueuesPage"),
    ("/workers", "WorkersPage"),
    ("/cron-jobs", "CronJobsPage"),
    ("/admin/task-types", "TaskTypesPage"),
    ("/admin/subscriptions", "SubscriptionsPage"),
)

FEATURE_NAMESPACES = (
    "dashboard",
    "tasks",
    "dlq",
    "queues",
    "workers",
    "cronJobs",
    "taskTypes",
    "subscriptions",
)

EXTENDED_STATUSES = (
    "DELAYED",
    "DISPATCHED",
    "KAFKA_PUBLISHED",
    "PENDING_DISPATCH",
    "UNKNOWN",
)


# ---------------------------------------------------------------------------
# Scenario 1: Admin full-stack monitoring & troubleshooting flow
# ---------------------------------------------------------------------------


async def test_scenario_01_admin_fullstack_monitoring_and_troubleshooting_flow(app_bundle):
    """Scenario 1: Submit source task -> complete -> dispatch -> inspect 4-tab drawer -> drill down."""
    app, client, _, _ = app_bundle

    me = await client.get("/api/v1/auth/me")
    assert me.status_code == 200
    assert me.json()["administrator"] is True

    _, src_headers = await seed_service(
        app,
        "svc-src1",
        business="biz-e2e1",
        grants=[
            Grant("submit", "biz-e2e1", "q-src-e2e1"),
            Grant("pull", "biz-e2e1", "q-src-e2e1"),
        ],
    )
    _, notify_headers = await seed_service(
        app,
        "svc-notify",
        business="biz-e2e1",
        grants=[Grant("pull", "biz-e2e1", "q-proc-e2e1")],
    )
    await upsert_task_type(
        client,
        "biz-e2e1",
        "order.export",
        queue="q-src-e2e1",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-notify",
                "step": "send-email",
                "queue": "q-proc-e2e1",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )

    # Initial dashboard calls
    assert (await client.get("/api/v1/queues")).status_code == 200
    init_stats = await client.get("/api/v1/deliveries/stats")
    assert init_stats.status_code == 200
    assert init_stats.json()["source_succeeded_count"] == 0
    assert (await client.get("/api/v1/deliveries/backlog")).status_code == 200
    assert (await client.get("/api/v1/admin/workers")).status_code == 200

    # Mutually exclusive queue vs task_type validation
    both_bad = await client.post(
        "/api/v1/tasks",
        json={"queue": "q-src-e2e1", "task_type": "order.export", "payload": {}},
        headers=src_headers,
    )
    assert both_bad.status_code == 422

    # Submit source task (task_type mode)
    sub = await submit_task(
        client,
        headers=src_headers,
        task_type="order.export",
        business_id="biz-e2e1",
        business_request_id="req-e2e1-1",
        payload={"order_id": 42},
        recipient_services=["svc-notify"],
    )
    assert sub["task_kind"] == "source"
    assert sub["status"] == "READY"
    source_id = sub["task_id"]

    # Source worker pulls, heartbeats, and acks with summary + artifacts
    pulled_src = await pull_tasks(
        client, queue="q-src-e2e1", worker_id="w-src-1", batch_size=1, headers=src_headers
    )
    assert len(pulled_src) == 1
    gen = pulled_src[0]["lease_generation"]
    await heartbeat_leased_task(
        client,
        source_id,
        queue="q-src-e2e1",
        worker_id="w-src-1",
        lease_generation=gen,
        headers=src_headers,
    )
    ack_src = await ack_task(
        client,
        source_id,
        queue="q-src-e2e1",
        worker_id="w-src-1",
        lease_generation=gen,
        summary={"rows": 100},
        artifacts=[{"storage": "s3", "uri": "s3://exports/42.csv", "meta": {"bytes": 2048}}],
        duration_ms=350,
        headers=src_headers,
    )
    assert ack_src["status"] == "SUCCEEDED"
    assert ack_src["completion_id"]
    assert ack_src["dispatch_count"] == 1

    dispatched = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched == 1
    await app.state.flusher.drain_once()

    # Tasks Center filter
    tasks_list = await client.get(
        "/api/v1/tasks",
        params={"business_id": "biz-e2e1", "task_type": "order.export", "status": "SUCCEEDED"},
    )
    assert tasks_list.status_code == 200
    assert [t["task_id"] for t in tasks_list.json()["items"]] == [source_id]

    # 4-Tab TaskDetailDrawer endpoints
    detail = await client.get(f"/api/v1/tasks/{source_id}")
    assert detail.status_code == 200
    djson = detail.json()
    assert djson["task_kind"] == "source"
    assert djson["completion_id"] == ack_src["completion_id"]
    assert djson["business_request_id"] == "req-e2e1-1"
    assert djson["receipt"]["summary"] == {"rows": 100}
    assert djson["receipt"]["duration_ms"] == 350

    artifacts = await client.get(f"/api/v1/tasks/{source_id}/artifacts")
    assert artifacts.status_code == 200
    ajson = artifacts.json()
    assert len(ajson["artifacts"]) == 1
    assert ajson["artifacts"][0]["uri"] == "s3://exports/42.csv"
    assert ajson["artifact_expired"] is False
    assert ajson["artifact_deleted"] is False

    deliveries = await client.get(f"/api/v1/tasks/{source_id}/deliveries")
    assert deliveries.status_code == 200
    deliv_items = deliveries.json()["deliveries"]
    assert len(deliv_items) == 1
    d0 = deliv_items[0]
    assert d0["status"] == "DISPATCHED"
    assert d0["processing_status"] == "READY"
    proc_id = d0["processing_task_id"]
    assert proc_id

    # Drill down into processing_task_id
    proc_detail = await client.get(f"/api/v1/tasks/{proc_id}")
    assert proc_detail.status_code == 200
    pjson = proc_detail.json()
    assert pjson["task_kind"] == "processing"
    assert pjson["source_task_id"] == source_id
    assert pjson["recipient_service"] == "svc-notify"
    assert pjson["step"] == "send-email"

    # Dashboard backlog before processing worker pulls
    backlog_mid = (await client.get("/api/v1/deliveries/backlog")).json()
    assert backlog_mid["processing_ready"]["count"] == 1
    assert backlog_mid["source_ready"]["count"] == 0
    assert backlog_mid["dispatch_pending"]["count"] == 0

    # Downstream processing worker pulls and acks
    pulled_proc = await pull_tasks(
        client, queue="q-proc-e2e1", worker_id="w-notify-1", batch_size=1, headers=notify_headers
    )
    assert len(pulled_proc) == 1
    assert pulled_proc[0]["task_id"] == proc_id
    await ack_task(
        client,
        proc_id,
        queue="q-proc-e2e1",
        worker_id="w-notify-1",
        lease_generation=pulled_proc[0]["lease_generation"],
        processing_result={"sent": True},
        headers=notify_headers,
    )
    await app.state.flusher.drain_once()

    stats_end = (await client.get("/api/v1/deliveries/stats")).json()
    assert stats_end["source_succeeded_count"] == 1
    assert stats_end["processing_succeeded_count"] == 1
    assert stats_end["processing_failed_count"] == 0

    backlog_end = (await client.get("/api/v1/deliveries/backlog")).json()
    assert backlog_end["source_ready"]["count"] == 0
    assert backlog_end["dispatch_pending"]["count"] == 0
    assert backlog_end["processing_ready"]["count"] == 0

    workers_end = (await client.get("/api/v1/admin/workers")).json()
    assert workers_end["online_count"] == 2

    queues_end = {q["queue"]: q for q in (await client.get("/api/v1/queues")).json()}
    for qname in ("q-src-e2e1", "q-proc-e2e1"):
        assert queues_end[qname]["ready_count"] == 0
        assert queues_end[qname]["running_count"] == 0
        assert queues_end[qname]["dlq_count"] == 0
        assert queues_end[qname]["worker_count"] == 1

    dash_src = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))
    drawer_src = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))
    assert "enabled: canMonitor && admin" in dash_src
    assert "processing_task_id" in drawer_src
    assert "isSourceTask" in drawer_src


# ---------------------------------------------------------------------------
# Scenario 2: DLQ triage & selective batch recovery
# ---------------------------------------------------------------------------


async def test_scenario_02_dlq_triage_and_selective_batch_recovery(app_bundle):
    """Scenario 2: Fail tasks -> DLQ inspect error receipt -> Retry Selected -> Retry Top N."""
    app, client, _, _ = app_bundle

    bystander = await submit_task(client, queue="q-dlq-e2e", priority=5, payload={"bystander": 1})
    await submit_task(client, queue="q-healthy-e2e", priority=5, payload={"healthy": 1})

    failures = [
        ("ERR_TIMEOUT", "upstream timed out"),
        ("ERR_SCHEMA", "bad payload"),
        ("ERR_AUTH", "token rejected"),
    ]
    dead_ids: list[str] = []
    for code, msg in failures:
        res = await send_task_to_dlq(
            app,
            client,
            queue="q-dlq-e2e",
            priority=8,
            batch_size=1,
            error_code=code,
            error_message=msg,
        )
        dead_ids.append(res["task_id"])

    qstats0 = (await client.get("/api/v1/queues/q-dlq-e2e/stats")).json()
    assert qstats0["dlq_count"] == 3
    assert qstats0["ready_count"] == 1
    assert qstats0["running_count"] == 0

    dlq_list0 = (await client.get("/api/v1/dlq/q-dlq-e2e")).json()
    assert len(dlq_list0) == 3

    for tid, (expected_code, expected_msg) in zip(dead_ids[:2], failures[:2], strict=True):
        detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
        assert detail["status"] == "DEAD"
        assert detail["receipt"]["error_code"] == expected_code
        assert detail["receipt"]["error_message"] == expected_msg

    # Retry Selected (2 of 3)
    sel_retry = await client.post(
        "/api/v1/dlq/q-dlq-e2e/retry",
        json={"task_ids": dead_ids[:2]},
    )
    assert sel_retry.status_code == 200
    assert len(sel_retry.json()) == 2
    assert all(item["status"] == "READY" for item in sel_retry.json())

    dlq_list1 = (await client.get("/api/v1/dlq/q-dlq-e2e")).json()
    assert [item["task_id"] for item in dlq_list1] == [dead_ids[2]]

    qstats1 = (await client.get("/api/v1/queues/q-dlq-e2e/stats")).json()
    assert qstats1["dlq_count"] == 1
    assert qstats1["ready_count"] == 3

    # Pull and complete the 2 retried high-priority tasks (bystander priority=5 stays READY)
    pulled = await pull_tasks(client, queue="q-dlq-e2e", worker_id="w-recover", batch_size=2)
    assert {p["task_id"] for p in pulled} == set(dead_ids[:2])
    for item in pulled:
        await ack_task(
            client,
            item["task_id"],
            queue="q-dlq-e2e",
            worker_id="w-recover",
            lease_generation=item["lease_generation"],
            summary={"recovered": True},
        )
    await app.state.flusher.drain_once()

    for tid in dead_ids[:2]:
        detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
        assert detail["status"] == "SUCCEEDED"
        assert detail["retry_count"] == 0

    # Retry Top N for remaining task #3
    top_retry = await client.post("/api/v1/dlq/q-dlq-e2e/retry", json={"limit": 5})
    assert top_retry.status_code == 200
    assert len(top_retry.json()) == 1
    assert top_retry.json()[0]["task_id"] == dead_ids[2]
    assert top_retry.json()[0]["status"] == "READY"

    assert (await client.get("/api/v1/dlq/q-dlq-e2e")).json() == []
    qstats_end = (await client.get("/api/v1/queues/q-dlq-e2e/stats")).json()
    assert qstats_end["dlq_count"] == 0
    assert qstats_end["ready_count"] == 2
    assert (await client.get(f"/api/v1/tasks/{bystander['task_id']}")).json()["status"] == "READY"


# ---------------------------------------------------------------------------
# Scenario 3: Scoped operator RBAC isolation across monitoring & management
# ---------------------------------------------------------------------------


async def test_scenario_03_scoped_operator_rbac_isolation_across_domains(app_bundle):
    """Scenario 3: Scoped ops vs cron manager vs worker vs admin RBAC isolation."""
    app, client, _, _ = app_bundle

    _, ops_a = await seed_service(
        app,
        "ops-a",
        business="biz-a",
        grants=[
            Grant("monitor", "biz-a", "q-a"),
            Grant("task_read", "biz-a", "q-a"),
            Grant("dlq_read", "biz-a", "q-a"),
        ],
    )
    _, cron_a = await seed_service(
        app,
        "cron-a",
        business="biz-a",
        grants=[
            Grant("cron_read", "biz-a", "q-a"),
            Grant("cron_manage", "biz-a", "q-a"),
            Grant("submit", "biz-a", "q-a"),
        ],
    )
    _, worker_b = await seed_service(
        app,
        "worker-b",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "q-b"), Grant("pull", "biz-b", "q-b")],
    )

    _, sub_a = await seed_service(
        app,
        "sub-a-3",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q-a")],
    )

    await submit_task(client, headers=sub_a, queue="q-a", business_id="biz-a", payload={"k": "a1"})
    dead_a = await send_task_to_dlq(
        app,
        client,
        queue="q-a",
        priority=8,
        batch_size=1,
        submit_headers=sub_a,
        business_id="biz-a",
    )

    task_b = await submit_task(
        client, headers=worker_b, queue="q-b", business_id="biz-b", payload={"k": "b1"}
    )
    await send_task_to_dlq(
        app,
        client,
        queue="q-b",
        priority=8,
        batch_size=1,
        submit_headers=worker_b,
        business_id="biz-b",
    )
    await register_worker_heartbeat(client, queue="q-b", worker_id="wb-live", headers=worker_b)
    await app.state.flusher.drain_once()

    await create_cron_job(
        client, name="cron-a-job", queue="q-a", business_id="biz-a", headers=cron_a
    )
    cron_b = await create_cron_job(client, name="cron-b-job", queue="q-b", business_id="biz-b")

    # /api/v1/auth/me checks
    assert (await client.get("/api/v1/auth/me")).json()["administrator"] is True
    me_ops = (await client.get("/api/v1/auth/me", headers=ops_a)).json()
    assert me_ops["administrator"] is False
    assert {g["operation"] for g in me_ops["grants"]} == {"monitor", "task_read", "dlq_read"}

    # ops-a isolation
    q_ops = await client.get("/api/v1/queues", headers=ops_a)
    assert q_ops.status_code == 200
    assert q_ops.json() == [
        {
            "queue": "q-a",
            "ready_count": 1,
            "running_count": 0,
            "dlq_count": 1,
            "worker_count": 0,
        }
    ]
    assert (await client.get("/api/v1/queues/q-b/stats", headers=ops_a)).status_code == 403

    t_ops = await client.get("/api/v1/tasks", headers=ops_a)
    assert t_ops.status_code == 200
    assert all(it["queue"] == "q-a" and it["business_id"] == "biz-a" for it in t_ops.json()["items"])
    assert (await client.get(f"/api/v1/tasks/{task_b['task_id']}", headers=ops_a)).status_code == 403
    assert (
        await client.post("/api/v1/tasks", json={"queue": "q-a", "payload": {}}, headers=ops_a)
    ).status_code == 403
    assert (
        await client.post(f"/api/v1/tasks/{dead_a['task_id']}/retry", json={}, headers=ops_a)
    ).status_code == 403

    dlq_ops = await client.get("/api/v1/dlq/q-a", headers=ops_a)
    assert dlq_ops.status_code == 200 and len(dlq_ops.json()) == 1
    assert (await client.get("/api/v1/dlq/q-b", headers=ops_a)).status_code == 403
    assert (
        await client.post("/api/v1/dlq/q-a/retry", json={"limit": 5}, headers=ops_a)
    ).status_code == 403
    assert (await client.get("/api/v1/admin/workers", headers=ops_a)).status_code == 403
    assert (await client.get("/api/v1/cron-jobs", headers=ops_a)).status_code == 403
    assert (await client.get("/api/v1/admin/task-types", headers=ops_a)).status_code == 403
    assert (await client.get("/api/v1/admin/subscriptions", headers=ops_a)).status_code == 403

    # cron-a isolation
    c_list = await client.get("/api/v1/cron-jobs", headers=cron_a)
    assert c_list.status_code == 200
    assert [c["name"] for c in c_list.json()] == ["cron-a-job"]
    c_create_ok = await client.post(
        "/api/v1/cron-jobs",
        json={"name": "cron-a-2", "queue": "q-a", "cron_expr": "0 * * * *", "business_id": "biz-a"},
        headers=cron_a,
    )
    assert c_create_ok.status_code == 201
    c_create_bad = await client.post(
        "/api/v1/cron-jobs",
        json={"name": "cron-b-bad", "queue": "q-b", "cron_expr": "0 * * * *", "business_id": "biz-b"},
        headers=cron_a,
    )
    assert c_create_bad.status_code == 403
    assert (
        await client.patch(
            f"/api/v1/cron-jobs/{cron_b['id']}", json={"enabled": False}, headers=cron_a
        )
    ).status_code == 403
    assert (await client.get("/api/v1/admin/workers", headers=cron_a)).status_code == 403

    # admin full visibility
    admin_q = {q["queue"] for q in (await client.get("/api/v1/queues")).json()}
    assert {"q-a", "q-b"}.issubset(admin_q)
    admin_c = {c["name"] for c in (await client.get("/api/v1/cron-jobs")).json()}
    assert {"cron-a-job", "cron-b-job"}.issubset(admin_c)
    admin_w = (await client.get("/api/v1/admin/workers")).json()
    assert admin_w["online_count"] >= 1
    assert any(w["worker_id"] == "wb-live" for w in admin_w["workers"])


# ---------------------------------------------------------------------------
# Scenario 4: Dynamic task type + Kafka/HTTP subscription & 409 protection
# ---------------------------------------------------------------------------


async def test_scenario_04_dynamic_task_type_kafka_http_subscriptions_and_409_protection(
    app_bundle,
):
    """Scenario 4: Dynamic task type + Kafka/HTTP subscriptions + toggle stop + 409 delete guard."""
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-billing")
    await seed_service(app, "svc-audit")
    await seed_service(app, "kafka-ledger")

    bad_http = await client.put(
        "/api/v1/admin/task-types/biz-o/inv.bad",
        json={
            "queue": "q-inv-bad",
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "svc-billing",
                    "step": "bad",
                    "queue": "q-bad-http",
                    "delivery_mode": "http",
                    "enabled": True,
                }
            ],
            "shared_grants": [],
        },
    )
    assert bad_http.status_code == 400

    await upsert_task_type(
        client,
        "biz-o",
        "invoice.parse",
        queue="q-inv-src",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "kafka-ledger",
                "step": "ledger",
                "queue": "q-inv-k",
                "delivery_mode": "kafka",
                "kafka_topic": "inv.parsed",
                "kafka_handoff_confirmed": True,
                "enabled": True,
            }
        ],
        shared_grants=[
            {
                "recipient_service": "svc-audit",
                "step": "audit",
                "queue": "q-inv-audit",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )

    await create_subscription(
        client,
        business_id="biz-o",
        task_type="invoice.parse",
        recipient_service="svc-billing",
        step="bill",
        queue="q-inv-bill",
    )

    # 409 delete protection while subscription exists
    assert (await client.delete("/api/v1/admin/task-types/biz-o/invoice.parse")).status_code == 409

    # Subscription validation conflicts
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-o",
                "task_type": "invoice.parse",
                "recipient_service": "svc-billing",
                "step": "bill",
                "queue": "q-other",
            },
        )
    ).status_code == 409
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-o",
                "task_type": "invoice.parse",
                "recipient_service": "svc-audit",
                "step": "audit2",
                "queue": "q-inv-bill",
            },
        )
    ).status_code == 409
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-o",
                "task_type": "invoice.parse",
                "recipient_service": "ghost-svc",
                "step": "g",
                "queue": "q-inv-ghost",
            },
        )
    ).status_code == 400

    src1 = await seed_source_and_dispatch(
        app,
        client,
        task_type="invoice.parse",
        business_id="biz-o",
        recipient_services=["svc-audit"],
        dispatch=False,
    )
    dispatched1 = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched1 == 2
    published1 = await app.state.kafka_publisher.publish_pending_once()
    assert published1 == 1
    assert any(
        msg["topic"] == "inv.parsed" and msg["value"]["source_task_id"] == src1["task_id"]
        for msg in app.state.kafka_publisher.producer.messages
    )

    d1 = (await client.get(f"/api/v1/tasks/{src1['task_id']}/deliveries")).json()["deliveries"]
    by_svc1 = {item["recipient_service"]: item for item in d1}
    assert set(by_svc1.keys()) == {"kafka-ledger", "svc-billing", "svc-audit"}
    assert by_svc1["kafka-ledger"]["status"] == "KAFKA_PUBLISHED"
    assert by_svc1["kafka-ledger"]["kafka_topic"] == "inv.parsed"
    assert by_svc1["svc-billing"]["status"] == "DISPATCHED"
    assert by_svc1["svc-billing"]["processing_status"] == "READY"
    assert by_svc1["svc-audit"]["status"] == "DISPATCHED"
    assert by_svc1["svc-audit"]["processing_status"] == "READY"

    # Disable persistent subscription
    toggled = await client.patch(
        "/api/v1/admin/subscriptions/biz-o/invoice.parse/svc-billing/bill",
        json={"enabled": False},
    )
    assert toggled.status_code == 200
    assert toggled.json()["enabled"] is False

    src2 = await seed_source_and_dispatch(
        app,
        client,
        task_type="invoice.parse",
        business_id="biz-o",
        dispatch=False,
    )
    await app.state.delivery_dispatcher.dispatch_once()
    await app.state.kafka_publisher.publish_pending_once()
    d2 = (await client.get(f"/api/v1/tasks/{src2['task_id']}/deliveries")).json()["deliveries"]
    assert len(d2) == 1
    assert d2[0]["recipient_service"] == "kafka-ledger"
    assert d2[0]["status"] == "KAFKA_PUBLISHED"

    # Clean task type without subscriptions can be deleted
    await upsert_task_type(
        client,
        "biz-o",
        "invoice.tmp",
        queue="q-inv-tmp",
        delivery_enabled=False,
    )
    del_ok = await client.delete("/api/v1/admin/task-types/biz-o/invoice.tmp")
    assert del_ok.status_code == 200
    assert del_ok.json()["deleted"] is True


# ---------------------------------------------------------------------------
# Scenario 5: Cron lifecycle with live preview, timezone, PATCH & trigger
# ---------------------------------------------------------------------------


async def test_scenario_05_cron_lifecycle_live_preview_timezone_patch_and_trigger(app_bundle):
    """Scenario 5: Node cron-parser/cronstrue preview + PATCH null rejection + pause/resume/trigger."""
    app, client, _, _ = app_bundle

    preview = run_node_json(
        """
        const { CronExpressionParser } = require('cron-parser');
        const cronstrue = require('cronstrue/i18n');

        const interval = CronExpressionParser.parse('0 2 * * *', {
          tz: 'UTC',
          currentDate: new Date('2026-12-01T00:00:00Z'),
        });
        const next5Utc = interval.take(5).map((d) => d.toDate().toISOString());

        // Verify 6-field croniter [min hour dom mon dow sec] -> [sec min hour dom mon dow]
        const parts = '*/5 * * * * 30'.split(/\\s+/);
        const normalized6 = `${parts[5]} ${parts[0]} ${parts[1]} ${parts[2]} ${parts[3]} ${parts[4]}`;
        const interval6 = CronExpressionParser.parse(normalized6, {
          tz: 'UTC',
          currentDate: new Date('2026-12-01T00:00:00Z'),
        });
        const next6Utc = interval6.take(2).map((d) => d.toDate().toISOString());

        const zh = cronstrue.toString('0 2 * * *', { locale: 'zh_CN', use24HourTimeFormat: true });
        const en = cronstrue.toString('0 2 * * *', { locale: 'en', use24HourTimeFormat: true });
        console.log(JSON.stringify({ next5Utc, next6Utc, zh, en }));
        """
    )
    assert len(preview["next5Utc"]) == 5
    assert all(ts.endswith("T02:00:00.000Z") for ts in preview["next5Utc"])
    assert preview["next6Utc"] == ["2026-12-01T00:00:30.000Z", "2026-12-01T00:05:30.000Z"]
    assert preview["zh"] and preview["en"] and preview["zh"] != preview["en"]

    created = await create_cron_job(
        client,
        name="nightly-rollup",
        queue="q-cron-e2e",
        cron_expr="*/5 * * * *",
        payload={"mode": "rollup"},
        priority=7,
        enabled=True,
    )
    job_id = created["id"]
    assert created["version"] == 0
    assert created["next_run_at"] > 0

    assert (
        await client.patch(f"/api/v1/cron-jobs/{job_id}", json={"priority": None})
    ).status_code == 422

    paused = await client.patch(f"/api/v1/cron-jobs/{job_id}", json={"enabled": False})
    assert paused.status_code == 200
    assert paused.json()["enabled"] is False
    assert paused.json()["version"] == 1

    now_ms = int(time.time() * 1000)
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(CronJob).where(CronJob.id == job_id).values(next_run_at=now_ms - 5000)
        )
    assert await app.state.scheduler.scan_cron_once() == 0

    resumed = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        json={"enabled": True, "cron_expr": "0 2 * * *"},
    )
    assert resumed.status_code == 200
    assert resumed.json()["enabled"] is True
    assert resumed.json()["version"] == 2
    assert resumed.json()["next_run_at"] > now_ms

    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(CronJob).where(CronJob.id == job_id).values(next_run_at=now_ms - 5000)
        )
    assert await app.state.scheduler.scan_cron_once() == 1
    await app.state.flusher.drain_once()

    tasks_resp = (await client.get("/api/v1/tasks", params={"queue": "q-cron-e2e"})).json()
    assert len(tasks_resp["items"]) == 1
    assert tasks_resp["items"][0]["status"] == "READY"
    assert tasks_resp["items"][0]["payload"] == {"mode": "rollup"}
    assert tasks_resp["items"][0]["priority"] == 7

    refreshed = (await client.get(f"/api/v1/cron-jobs/{job_id}")).json()
    assert refreshed["version"] == 3
    assert refreshed["next_run_at"] > int(time.time() * 1000)

    assert (await client.delete(f"/api/v1/cron-jobs/{job_id}")).status_code == 204
    assert (await client.get(f"/api/v1/cron-jobs/{job_id}")).status_code == 404


# ---------------------------------------------------------------------------
# Scenario 6: Step rerun idempotency dedup & artifact expiration (410)
# ---------------------------------------------------------------------------


async def test_scenario_06_step_rerun_idempotency_dedup_and_artifact_410_handling(app_bundle):
    """Scenario 6: Step rerun dedup, artifact expiry (410), deleted (410), and source rerun recovery."""
    app, client, _, _ = app_bundle

    _, thumb_headers = await seed_service(app, "svc-thumb")
    await upsert_task_type(
        client,
        "biz-rr",
        "video.clip",
        queue="q-vid-src",
        delivery_enabled=True,
        artifact_retention_seconds=3600,
    )
    await create_subscription(
        client,
        business_id="biz-rr",
        task_type="video.clip",
        recipient_service="svc-thumb",
        step="thumb",
        queue="q-vid-thumb",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.clip",
        business_id="biz-rr",
        artifacts=[{"storage": "s3", "uri": "s3://v/1.mp4", "meta": {"dur": 10}}],
    )
    src_id = seeded["task_id"]

    pulled1 = await pull_tasks(
        client, queue="q-vid-thumb", worker_id="w-thumb", batch_size=1, headers=thumb_headers
    )
    assert len(pulled1) == 1
    orig_proc_id = pulled1[0]["task_id"]
    await nack_task(
        client,
        orig_proc_id,
        queue="q-vid-thumb",
        worker_id="w-thumb",
        lease_generation=pulled1[0]["lease_generation"],
        error_code="FFMPEG_FAIL",
        error_message="codec crash",
        retryable=False,
        headers=thumb_headers,
    )
    await app.state.flusher.drain_once()

    deliv0 = (await client.get(f"/api/v1/tasks/{src_id}/deliveries")).json()["deliveries"]
    assert deliv0[0]["processing_status"] == "DEAD"
    assert deliv0[0]["processing_task_id"] == orig_proc_id

    rr1 = await client.post(
        f"/api/v1/tasks/{src_id}/deliveries/svc-thumb/thumb/rerun",
        json={"idempotency_key": "step-key-1", "priority": 8},
    )
    assert rr1.status_code == 200
    rr1_data = rr1.json()
    assert rr1_data["deduplicated"] is False
    assert rr1_data["status"] == "DISPATCHED"
    new_proc_id = rr1_data["processing_task_id"]
    assert new_proc_id != orig_proc_id

    rr2 = await client.post(
        f"/api/v1/tasks/{src_id}/deliveries/svc-thumb/thumb/rerun",
        json={"idempotency_key": "step-key-1", "priority": 8},
    )
    assert rr2.status_code == 200
    assert rr2.json()["deduplicated"] is True
    assert rr2.json()["dispatch_id"] == rr1_data["dispatch_id"]
    assert rr2.json()["processing_task_id"] == new_proc_id

    pulled2 = await pull_tasks(
        client, queue="q-vid-thumb", worker_id="w-thumb", batch_size=1, headers=thumb_headers
    )
    assert len(pulled2) == 1 and pulled2[0]["task_id"] == new_proc_id
    await ack_task(
        client,
        new_proc_id,
        queue="q-vid-thumb",
        worker_id="w-thumb",
        lease_generation=pulled2[0]["lease_generation"],
        processing_result={"thumb": "ok"},
        headers=thumb_headers,
    )
    await app.state.flusher.drain_once()

    proc2_detail = (await client.get(f"/api/v1/tasks/{new_proc_id}")).json()
    assert proc2_detail["rerun_of_task_id"] == orig_proc_id
    assert proc2_detail["status"] == "SUCCEEDED"

    deliv1 = (await client.get(f"/api/v1/tasks/{src_id}/deliveries")).json()["deliveries"]
    assert [(d["dispatch_kind"], d["processing_status"]) for d in deliv1] == [
        ("normal", "DEAD"),
        ("rerun", "SUCCEEDED"),
    ]

    # Expire artifacts -> 410 ARTIFACT_EXPIRED for new keys, 200 dedup for existing key
    now_ms = int(time.time() * 1000)
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskCompletion)
            .where(TaskCompletion.source_task_id == src_id)
            .values(artifact_expires_at_ms=now_ms - 1000)
        )

    art_exp = (await client.get(f"/api/v1/tasks/{src_id}/artifacts")).json()
    assert art_exp["artifact_expired"] is True

    rr_exp = await client.post(
        f"/api/v1/tasks/{src_id}/deliveries/svc-thumb/thumb/rerun",
        json={"idempotency_key": "step-key-2"},
    )
    assert rr_exp.status_code == 410
    assert rr_exp.json()["detail"]["code"] == "ARTIFACT_EXPIRED"

    rr_old_dedup = await client.post(
        f"/api/v1/tasks/{src_id}/deliveries/svc-thumb/thumb/rerun",
        json={"idempotency_key": "step-key-1"},
    )
    assert rr_old_dedup.status_code == 200
    assert rr_old_dedup.json()["deduplicated"] is True

    # Deleted artifacts -> 410 ARTIFACT_DELETED
    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskCompletion)
            .where(TaskCompletion.source_task_id == src_id)
            .values(artifact_expires_at_ms=now_ms + 60_000, artifact_deleted=True)
        )
    rr_del = await client.post(
        f"/api/v1/tasks/{src_id}/deliveries/svc-thumb/thumb/rerun",
        json={"idempotency_key": "step-key-3"},
    )
    assert rr_del.status_code == 410
    assert rr_del.json()["detail"]["code"] == "ARTIFACT_DELETED"

    # Source rerun recovery
    src_rr1 = await client.post(
        f"/api/v1/tasks/{src_id}/rerun",
        json={"idempotency_key": "src-rerun-1"},
    )
    assert src_rr1.status_code == 200
    assert src_rr1.json()["task_kind"] == "source"
    assert src_rr1.json()["status"] == "READY"
    assert src_rr1.json()["deduplicated"] is False
    new_src_id = src_rr1.json()["task_id"]

    src_rr2 = await client.post(
        f"/api/v1/tasks/{src_id}/rerun",
        json={"idempotency_key": "src-rerun-1"},
    )
    assert src_rr2.status_code == 200
    assert src_rr2.json()["deduplicated"] is True
    assert src_rr2.json()["task_id"] == new_src_id

    deliv_final = (await client.get(f"/api/v1/tasks/{src_id}/deliveries")).json()
    assert new_src_id in deliv_final["child_source_task_ids"]


# ---------------------------------------------------------------------------
# Scenario 7: Single-container FastAPI static serving + SPA + /api 404 + /metrics
# ---------------------------------------------------------------------------


async def test_scenario_07_single_container_static_serving_spa_api_404_health_metrics(
    tmp_path, bundle_factory
):
    """Scenario 7: Vite build -> FastAPI SPA routes, /assets, /api/* 404, traversal, /health, /metrics."""
    out_dir = tmp_path / "dist_s7"
    build = run_vite_build(out_dir)
    assert build.returncode == 0, f"Vite build failed:\n{build.stdout}\n{build.stderr}"
    bundle = frontend_bundle_check(out_dir)

    outside_file = tmp_path / "host_secret.txt"
    outside_file.write_text("SECRET_OUTSIDE_DIST", encoding="utf-8")
    symlink_path = out_dir / "leak_link.txt"
    os.symlink(outside_file, symlink_path)

    async with bundle_factory(web_dist_dir=out_dir) as (app, client, _, _):
        _, no_metrics = await seed_service(app, "s7-no-metrics", grants=[Grant("task_read")])
        _, with_metrics = await seed_service(app, "s7-metrics", grants=[Grant("metrics")])

        spa_routes = (
            "/",
            "/login",
            "/tasks",
            "/dlq",
            "/queues",
            "/workers",
            "/cron-jobs",
            "/admin/task-types",
            "/admin/subscriptions",
        )
        for route in spa_routes:
            get_r = await client.get(route)
            assert get_r.status_code == 200
            assert "text/html" in get_r.headers.get("content-type", "")
            assert get_r.text == bundle["index_html"]

            head_r = await client.head(route)
            assert head_r.status_code == 200
            assert head_r.content == b""

        for asset in [*bundle["js_assets"], *bundle["css_assets"]]:
            ar = await client.get(asset)
            assert ar.status_code == 200
            assert len(ar.content) > 0

        for api_path in ("/api", "/api/v1/does-not-exist"):
            r = await client.get(api_path)
            assert r.status_code == 404
            assert r.json() == {"detail": "Not Found"}
        head_api = await client.head("/api/v1/does-not-exist")
        assert head_api.status_code == 404

        for trav in ("/%2e%2e/host_secret.txt", "/assets/%2e%2e/index.html", "/leak_link.txt"):
            tr = await client.get(trav)
            assert tr.status_code == 404
            assert tr.json() == {"detail": "Not Found"}
            assert "SECRET_OUTSIDE_DIST" not in tr.text

        assert (await client.get("/health")).json() == {"status": "ok"}
        assert (await client.get("/docs")).status_code == 200
        assert (await client.get("/openapi.json")).status_code == 200

        await complete_normal_task(app, client, queue="q-metrics-e2e")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as anon_client:
            assert (await anon_client.get("/metrics")).status_code == 401
        assert (await client.get("/metrics", headers=no_metrics)).status_code == 403
        m_ok = await client.get("/metrics", headers=with_metrics)
        assert m_ok.status_code == 200
        for metric_name in (
            "coffee_scheduler_tasks_submitted_total",
            "coffee_scheduler_queue_ready_size",
            "coffee_scheduler_queue_dlq_size",
        ):
            assert metric_name in m_ok.text


# ---------------------------------------------------------------------------
# Scenario 8: Bilingual operator workflow across all 8 routes + cronstrue (M3 gate)
# ---------------------------------------------------------------------------


def test_scenario_08_bilingual_operator_workflow_across_8_routes_and_cronstrue():
    """Scenario 8: Live cronstrue + M3 router.tsx wiring + canonical zh-CN/en-US i18next switch."""
    # Live non-M3 cronstrue bilingual check runs first
    cron_bilingual = run_node_json(
        """
        const cronstrue = require('cronstrue/i18n');
        console.log(JSON.stringify({
          zh: cronstrue.toString('0 2 * * *', { locale: 'zh_CN', use24HourTimeFormat: true }),
          en: cronstrue.toString('0 2 * * *', { locale: 'en', use24HourTimeFormat: true }),
        }));
        """
    )
    assert cron_bilingual["zh"] and cron_bilingual["en"]
    assert cron_bilingual["zh"] != cron_bilingual["en"]

    # M3 gate 1: all 8 routes wired in router.tsx
    router_src = read_frontend_file("src/routes/router.tsx")
    for route_path, component_name in EXPECTED_ROUTES:
        assert_route_wired(router_src, route_path, component_name)

    # M3 gate 2: canonical zh-CN.json & en-US.json parity, namespaces, statuses, no staging leftovers
    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    zh_flat = flatten_i18n_keys(zh)
    en_flat = flatten_i18n_keys(en)
    assert set(zh_flat.keys()) == set(en_flat.keys())

    for ns in FEATURE_NAMESPACES:
        assert ns in zh and isinstance(zh[ns], dict), f"Missing {ns!r} in zh-CN.json"
        assert ns in en and isinstance(en[ns], dict), f"Missing {ns!r} in en-US.json"
    for status_name in EXTENDED_STATUSES:
        assert f"status.{status_name}" in zh_flat
        assert f"status.{status_name}" in en_flat

    leftovers = [
        p.name
        for p in (WEB_SRC_DIR / "i18n").glob("*.json")
        if p.name.startswith(("monitoring.", "management."))
    ]
    assert not leftovers, f"Leftover i18n staging files: {leftovers}"

    sample_keys = [
        "nav.dashboard",
        "nav.subscriptions",
        *[f"{ns}.{next(iter(flatten_i18n_keys(zh[ns]).keys()))}" for ns in FEATURE_NAMESPACES],
        *[f"status.{st}" for st in EXTENDED_STATUSES],
    ]
    node_i18n = run_node_json(
        f"""
        const i18next = require('i18next');
        const zh = require('./src/i18n/zh-CN.json');
        const en = require('./src/i18n/en-US.json');
        (async () => {{
          const inst = i18next.createInstance();
          await inst.init({{
            lng: 'zh-CN',
            resources: {{ 'zh-CN': {{ translation: zh }}, 'en-US': {{ translation: en }} }},
          }});
          const keys = {json.dumps(sample_keys)};
          const res = {{}};
          for (const k of keys) {{
            res[k] = {{
              zh: inst.t(k, {{ lng: 'zh-CN' }}),
              en: inst.t(k, {{ lng: 'en-US' }}),
            }};
          }}
          console.log(JSON.stringify(res));
        }})();
        """
    )
    for k in sample_keys:
        assert node_i18n[k]["zh"] and node_i18n[k]["zh"] != k
        assert node_i18n[k]["en"] and node_i18n[k]["en"] != k


# ---------------------------------------------------------------------------
# Scenario 9: Multi-worker service & queue backlog correlation
# ---------------------------------------------------------------------------


async def test_scenario_09_multi_worker_service_and_queue_backlog_correlation(app_bundle):
    """Scenario 9: Multi-service worker heartbeats, /admin/workers filters, /queues & /backlog sync."""
    app, client, _, _ = app_bundle

    _, h_ingest = await seed_service(app, "svc-ingest", grants=[Grant("pull", queue="q-ingest")])
    _, h_ocr = await seed_service(
        app, "svc-ocr", grants=[Grant("pull", queue="q-ocr-a"), Grant("pull", queue="q-ocr-b")]
    )
    _, h_export = await seed_service(app, "svc-export", grants=[Grant("pull", queue="q-export")])
    _, h_mon = await seed_service(app, "mon-ops-9", grants=[Grant("monitor")])

    await upsert_task_type(
        client,
        "biz-w",
        "doc.batch",
        queue="q-ocr-a",
        delivery_enabled=True,
    )
    await create_subscription(
        client,
        business_id="biz-w",
        task_type="doc.batch",
        recipient_service="svc-export",
        step="export",
        queue="q-export",
    )

    # Register idle worker heartbeats before submitting tasks so they stay READY
    await register_worker_heartbeat(client, queue="q-ingest", worker_id="w-ing-2", headers=h_ingest)
    await register_worker_heartbeat(client, queue="q-ocr-b", worker_id="w-ocr-1", headers=h_ocr)
    await register_worker_heartbeat(client, queue="q-export", worker_id="w-exp-1", headers=h_export)

    for i in range(3):
        await submit_task(client, queue="q-ingest", priority=5, payload={"i": i})
    for i in range(2):
        await submit_task(client, queue="q-ocr-a", priority=5, payload={"o": i})
    await submit_task(client, queue="q-ocr-b", priority=5, payload={"b": 1})

    p_ing = await pull_tasks(client, queue="q-ingest", worker_id="w-ing-1", batch_size=1, headers=h_ingest)
    assert len(p_ing) == 1
    await heartbeat_leased_task(
        client,
        p_ing[0]["task_id"],
        queue="q-ingest",
        worker_id="w-ing-1",
        lease_generation=p_ing[0]["lease_generation"],
        headers=h_ingest,
    )

    p_ocr = await pull_tasks(client, queue="q-ocr-a", worker_id="w-ocr-1", batch_size=1, headers=h_ocr)
    assert len(p_ocr) == 1

    workers_all = (await client.get("/api/v1/admin/workers")).json()
    assert workers_all["online_count"] == 4
    assert workers_all["online_window_seconds"] > 0
    ocr_worker = next(w for w in workers_all["workers"] if w["service_name"] == "svc-ocr")
    assert ocr_worker["queues"] == ["q-ocr-a", "q-ocr-b"]

    assert (
        await client.get("/api/v1/admin/workers", params={"service_name": "svc-ingest"})
    ).json()["online_count"] == 2
    assert (
        await client.get("/api/v1/admin/workers", params={"queue": "q-ocr-b"})
    ).json()["online_count"] == 1
    assert (
        await client.get(
            "/api/v1/admin/workers",
            params={"service_name": "svc-ocr", "queue": "q-ocr-a"},
        )
    ).json()["online_count"] == 1

    queues_by_name = {q["queue"]: q for q in (await client.get("/api/v1/queues")).json()}
    assert queues_by_name["q-ingest"] == {
        "queue": "q-ingest",
        "ready_count": 2,
        "running_count": 1,
        "dlq_count": 0,
        "worker_count": 2,
    }
    assert queues_by_name["q-ocr-a"] == {
        "queue": "q-ocr-a",
        "ready_count": 1,
        "running_count": 1,
        "dlq_count": 0,
        "worker_count": 1,
    }
    assert queues_by_name["q-ocr-b"] == {
        "queue": "q-ocr-b",
        "ready_count": 1,
        "running_count": 0,
        "dlq_count": 0,
        "worker_count": 1,
    }
    assert queues_by_name["q-export"] == {
        "queue": "q-export",
        "ready_count": 0,
        "running_count": 0,
        "dlq_count": 0,
        "worker_count": 1,
    }

    # Add unpulled source task + completed source task with dispatch=False
    await submit_task(
        client, task_type="doc.batch", business_id="biz-w", priority=5, payload={"src": "ready"}
    )
    await seed_source_and_dispatch(
        app,
        client,
        task_type="doc.batch",
        business_id="biz-w",
        priority=8,
        batch_size=1,
        dispatch=False,
    )
    await app.state.flusher.drain_once()

    backlog = (await client.get("/api/v1/deliveries/backlog")).json()
    assert backlog["source_ready"]["count"] >= 1
    assert backlog["dispatch_pending"]["count"] >= 1
    assert backlog["source_ready"]["oldest_wait_ms"] >= 0

    assert (await client.get("/api/v1/queues", headers=h_mon)).status_code == 200
    assert (await client.get("/api/v1/deliveries/backlog", headers=h_mon)).status_code == 200
    assert (await client.get("/api/v1/admin/workers", headers=h_mon)).status_code == 403


# ---------------------------------------------------------------------------
# Scenario 10: Cursor pagination & 7-day range query under high-volume ingestion
# ---------------------------------------------------------------------------


async def test_scenario_10_cursor_pagination_7d_range_query_and_filter_reset(app_bundle):
    """Scenario 10: High-volume 65-task ingestion, cursor pagination, combined filters & 7d bounds."""
    app, client, _, _ = app_bundle

    _, sub1 = await seed_service(
        app,
        "sub-hv-1",
        business="biz-hv-1",
        grants=[Grant("submit", "biz-hv-1", "q-hv-a"), Grant("submit", "biz-hv-1", "q-hv-b")],
    )
    _, sub2 = await seed_service(
        app,
        "sub-hv-2",
        business="biz-hv-2",
        grants=[Grant("submit", "biz-hv-2", "q-hv-a")],
    )

    sample_id = ""
    for i in range(30):
        res = await submit_task(
            client, headers=sub1, queue="q-hv-a", business_id="biz-hv-1", priority=5, payload={"i": i}
        )
        if i == 0:
            sample_id = res["task_id"]
    for i in range(5):
        await complete_normal_task(
            app,
            client,
            queue="q-hv-a",
            worker_id="w-hv",
            priority=8,
            batch_size=1,
            submit_headers=sub1,
            business_id="biz-hv-1",
            payload={"done": i},
        )
    for i in range(20):
        await submit_task(
            client, headers=sub2, queue="q-hv-a", business_id="biz-hv-2", priority=5, payload={"j": i}
        )
    for i in range(10):
        await submit_task(
            client, headers=sub1, queue="q-hv-b", business_id="biz-hv-1", priority=5, payload={"k": i}
        )
    await app.state.flusher.drain_once()

    # Cursor pagination with limit=20 -> 20, 20, 15
    collected: list[dict] = []
    cursor: str | None = None
    page_sizes: list[int] = []
    while True:
        params: dict[str, object] = {"queue": "q-hv-a", "limit": 20}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get("/api/v1/tasks", params=params)
        assert resp.status_code == 200
        body = resp.json()
        page_sizes.append(len(body["items"]))
        collected.extend(body["items"])
        cursor = body["next_cursor"]
        if cursor is None:
            break

    assert page_sizes == [20, 20, 15]
    assert len({item["task_id"] for item in collected}) == 55
    ordering_keys = [(item["created_at"], item["task_id"]) for item in collected]
    assert ordering_keys == sorted(ordering_keys, reverse=True)

    # UI default limit=50 -> 50, 5
    p50_1 = (await client.get("/api/v1/tasks", params={"queue": "q-hv-a", "limit": 50})).json()
    assert len(p50_1["items"]) == 50 and p50_1["next_cursor"] is not None
    p50_2 = (
        await client.get(
            "/api/v1/tasks",
            params={"queue": "q-hv-a", "limit": 50, "cursor": p50_1["next_cursor"]},
        )
    ).json()
    assert len(p50_2["items"]) == 5 and p50_2["next_cursor"] is None

    # Combined filters
    filtered = await client.get(
        "/api/v1/tasks",
        params={"queue": "q-hv-a", "status": "READY", "business_id": "biz-hv-1", "limit": 100},
    )
    assert filtered.status_code == 200
    assert len(filtered.json()["items"]) == 30

    # Filter reset
    reset_all = await client.get("/api/v1/tasks", params={"limit": 100})
    assert reset_all.status_code == 200
    assert len(reset_all.json()["items"]) == 65

    # Direct task_id jump
    jump = await client.get(f"/api/v1/tasks/{sample_id}")
    assert jump.status_code == 200
    assert jump.json()["task_id"] == sample_id

    # 7-day range boundary validation
    now = datetime.now(UTC)
    ok_7d = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": (now - timedelta(days=7) + timedelta(seconds=1)).isoformat(),
            "end_time": now.isoformat(),
        },
    )
    assert ok_7d.status_code == 200

    over_7d = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": (now - timedelta(days=7, seconds=1)).isoformat(),
            "end_time": now.isoformat(),
        },
    )
    assert over_7d.status_code == 400
    assert "7 days" in over_7d.json()["detail"]

    inverted = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": now.isoformat(),
            "end_time": (now - timedelta(hours=1)).isoformat(),
        },
    )
    assert inverted.status_code == 400

    bad_cursor = await client.get("/api/v1/tasks", params={"cursor": "invalid-cursor-token"})
    assert bad_cursor.status_code == 400


# ---------------------------------------------------------------------------
# Scenario 11: Full production readiness pre-flight (build/serve first, M3 gate last)
# ---------------------------------------------------------------------------


async def test_scenario_11_full_production_readiness_preflight(tmp_path, bundle_factory):
    """Scenario 11: tsc -> vite build -> static serving -> pytest/ruff -> Dockerfile -> M3 gates."""
    for proc in run_frontend_typecheck():
        assert proc.returncode == 0, f"tsc failed:\n{proc.stdout}\n{proc.stderr}"

    out_dir = tmp_path / "preflight_dist"
    build = run_vite_build(out_dir)
    assert build.returncode == 0, f"vite build failed:\n{build.stdout}\n{build.stderr}"
    bundle = frontend_bundle_check(out_dir)

    async with bundle_factory(web_dist_dir=out_dir) as (_, client, _, _):
        for route in ("/", "/tasks", "/cron-jobs", "/admin/task-types", "/admin/subscriptions"):
            r = await client.get(route)
            assert r.status_code == 200
            assert "text/html" in r.headers.get("content-type", "")
        for asset in [*bundle["js_assets"], *bundle["css_assets"]]:
            ar = await client.get(asset)
            assert ar.status_code == 200 and len(ar.content) > 0
        assert (await client.get("/health")).json() == {"status": "ok"}
        missing = await client.get("/api/v1/missing")
        assert missing.status_code == 404 and missing.json() == {"detail": "Not Found"}

    assert Settings(_env_file=None).web_dist_dir == "web/dist"
    repo_bundle = frontend_bundle_check(WEB_DIST_DIR)
    assert repo_bundle["js_assets"]

    static_test = REPO_ROOT / "tests" / "test_web_static_serving.py"
    pytest_proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(static_test), "-q"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert pytest_proc.returncode == 0, (
        f"test_web_static_serving.py failed:\n{pytest_proc.stdout}\n{pytest_proc.stderr}"
    )

    ruff_proc = subprocess.run(
        [str(REPO_ROOT / ".venv" / "bin" / "ruff"), "check", "app/", str(static_test)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    assert ruff_proc.returncode == 0, f"ruff failed:\n{ruff_proc.stdout}\n{ruff_proc.stderr}"

    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")
    for token in (
        "FROM node:22-alpine AS web-builder",
        "npm ci || npm install",
        "npm run build",
        "COPY --from=web-builder /web/dist /app/web/dist",
        "FROM python:3.12-slim",
        "USER scheduler",
        "HEALTHCHECK",
        "app.main:app",
    ):
        assert token in dockerfile
    pkg = json.loads((WEB_DIR / "package.json").read_text(encoding="utf-8"))
    assert pkg["scripts"]["build"] == "vite build"

    # M3-pending integration pre-flight gate
    router_src = read_frontend_file("src/routes/router.tsx")
    for route_path, component_name in EXPECTED_ROUTES:
        assert_route_wired(router_src, route_path, component_name)

    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    assert set(flatten_i18n_keys(zh).keys()) == set(flatten_i18n_keys(en).keys())
    for ns in FEATURE_NAMESPACES:
        assert ns in zh and ns in en, f"Missing namespace {ns!r}"
    leftovers = [
        p.name
        for p in (WEB_SRC_DIR / "i18n").glob("*.json")
        if p.name.startswith(("monitoring.", "management."))
    ]
    assert not leftovers, f"Leftover staging i18n files: {leftovers}"


# ---------------------------------------------------------------------------
# Scenario 12 (Bonus): Delayed task -> lease timeout reap -> 413 receipt guard
# ---------------------------------------------------------------------------


async def test_scenario_12_delayed_task_lease_timeout_reap_and_receipt_limit_recovery(
    app_bundle,
):
    """Scenario 12: DELAYED promotion -> worker crash reap -> 413 oversized receipt -> compact ack."""
    app, client, _, _ = app_bundle

    run_at_ms = int(time.time() * 1000) + 250
    sub = await submit_task(
        client,
        queue="q-reap-e2e",
        run_at_ms=run_at_ms,
        lease_seconds=1,
        max_retries=2,
        payload={"step": "reap"},
    )
    tid = sub["task_id"]
    assert sub["status"] == "DELAYED"

    q0 = (await client.get("/api/v1/queues/q-reap-e2e/stats")).json()
    assert q0["ready_count"] == 0 and q0["running_count"] == 0 and q0["dlq_count"] == 0

    await asyncio.sleep(0.3)
    moved = await app.state.scheduler.pump_once()
    assert moved >= 1
    assert (await client.get("/api/v1/queues/q-reap-e2e/stats")).json()["ready_count"] == 1

    pulled1 = await pull_tasks(client, queue="q-reap-e2e", worker_id="w-crash", batch_size=1)
    assert len(pulled1) == 1
    assert (await client.get("/api/v1/queues/q-reap-e2e/stats")).json()["running_count"] == 1

    # Simulate worker crash exceeding lease_seconds=1
    await asyncio.sleep(1.15)
    reaped = await app.state.scheduler.reap_once()
    assert reaped == 1

    # With retry_base_delay_ms=10, promote retry back to READY
    await asyncio.sleep(0.05)
    await app.state.scheduler.pump_once()

    pulled2 = await pull_tasks(client, queue="q-reap-e2e", worker_id="w-ok", batch_size=1)
    assert len(pulled2) == 1
    assert pulled2[0]["task_id"] == tid
    assert pulled2[0]["lease_generation"] == 2
    assert pulled2[0]["retry_count"] == 1

    # 413 oversized receipt guard (max_receipt_bytes=16384)
    too_big = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        json={
            "queue": "q-reap-e2e",
            "worker_id": "w-ok",
            "lease_generation": 2,
            "summary": {"blob": "x" * 20000},
        },
    )
    assert too_big.status_code == 413

    # Retry ack with compact summary + artifact reference
    ack = await ack_task(
        client,
        tid,
        queue="q-reap-e2e",
        worker_id="w-ok",
        lease_generation=2,
        summary={"ok": True},
        artifacts=[{"storage": "s3", "uri": "s3://reap/large.json"}],
    )
    assert ack["status"] == "SUCCEEDED"
    await app.state.flusher.drain_once()

    detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail["status"] == "SUCCEEDED"
    assert detail["worker_id"] == "w-ok"
    assert detail["retry_count"] == 1
    assert detail["lease_generation"] == 2
