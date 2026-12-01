import asyncio
import base64
import re
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy import update

from app.core.access import Grant
from app.core.config import Settings
from app.models.tables import DeliveryDispatch, TaskCompletion
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    ack_task,
    complete_normal_task,
    create_cron_job,
    create_subscription,
    nack_task,
    pull_tasks,
    read_frontend_file,
    register_worker_heartbeat,
    run_node_json,
    seed_source_and_dispatch,
    send_task_to_dlq,
    strip_ts_comments,
    submit_task,
    upsert_task_type,
)

pytestmark = pytest.mark.tier2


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
    e2e_timeout_seconds: int | None = None,
) -> dict[str, str]:
    _, recipient_headers = await seed_service(app, recipient_service)
    await upsert_task_type(
        client,
        biz,
        task_type,
        queue=src_queue,
        delivery_enabled=True,
        e2e_timeout_seconds=e2e_timeout_seconds,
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


# ---------------------------------------------------------------------------
# F01: Queue Stats API (`web/src/api/queues.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f01_tier2_empty_and_unknown_queue_stats_return_zeros(app_bundle):
    _, client, _, _ = app_bundle

    queues_resp = await client.get("/api/v1/queues")
    assert queues_resp.status_code == 200
    assert queues_resp.json() == []

    stats_resp = await client.get("/api/v1/queues/nonexistent-q/stats")
    assert stats_resp.status_code == 200
    assert stats_resp.json() == {
        "queue": "nonexistent-q",
        "ready_count": 0,
        "running_count": 0,
        "dlq_count": 0,
        "worker_count": 0,
    }


async def test_f01_tier2_delayed_and_succeeded_tasks_excluded_from_queue_watermarks(app_bundle):
    app, client, _, _ = app_bundle

    await complete_normal_task(app, client, queue="q-watermark", priority=8, batch_size=1)
    delayed = await submit_task(
        client,
        queue="q-watermark",
        payload={"kind": "delayed"},
        delay_seconds=60,
        priority=1,
    )
    assert delayed["status"] == "DELAYED"
    await app.state.flusher.drain_once()

    stats_resp = await client.get("/api/v1/queues/q-watermark/stats")
    assert stats_resp.status_code == 200
    assert stats_resp.json() == {
        "queue": "q-watermark",
        "ready_count": 0,
        "running_count": 0,
        "dlq_count": 0,
        "worker_count": 1,
    }

    listed = await client.get("/api/v1/queues")
    assert listed.status_code == 200
    assert [item["queue"] for item in listed.json()] == ["q-watermark"]
    assert listed.json()[0]["ready_count"] == 0


async def test_f01_tier2_grant_only_queue_listed_even_without_tasks_or_configs(app_bundle):
    app, client, _, _ = app_bundle

    _, mon_headers = await seed_service(
        app,
        "mon-grant-only",
        business="biz-g",
        grants=[Grant("monitor", business_id="biz-g", queue="q-grant-only")],
    )

    resp = await client.get("/api/v1/queues", headers=mon_headers)
    assert resp.status_code == 200
    assert resp.json() == [
        {
            "queue": "q-grant-only",
            "ready_count": 0,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        }
    ]


async def test_f01_tier2_worker_count_respects_business_scope_isolation(app_bundle):
    app, client, _, _ = app_bundle

    _, w_a = await seed_service(
        app,
        "worker-a",
        business="biz-a",
        grants=[Grant("pull", "biz-a", "q-w")],
    )
    _, w_b = await seed_service(
        app,
        "worker-b",
        business="biz-b",
        grants=[Grant("pull", "biz-b", "q-w")],
    )
    _, mon_b = await seed_service(
        app,
        "mon-b",
        business="biz-b",
        grants=[Grant("monitor", "biz-b", "q-w")],
    )

    await register_worker_heartbeat(client, queue="q-w", worker_id="wa-1", headers=w_a)
    await register_worker_heartbeat(client, queue="q-w", worker_id="wb-1", headers=w_b)

    scoped = await client.get("/api/v1/queues/q-w/stats", headers=mon_b)
    assert scoped.status_code == 200
    assert scoped.json()["worker_count"] == 1

    admin = await client.get("/api/v1/queues/q-w/stats")
    assert admin.status_code == 200
    assert admin.json()["worker_count"] == 2


def test_f01_tier2_frontend_queues_api_encodes_special_queue_names():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/queues.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url) => {
            calls.push(url);
            return { data: { queue: 'x', ready_count: 0, running_count: 0, dlq_count: 0, worker_count: 0 } };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.fetchQueueStats('q/special name?1');
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"] == ["/api/v1/queues/q%2Fspecial%20name%3F1/stats"]


# ---------------------------------------------------------------------------
# F02: Tasks CRUD & Retry API (`web/src/api/tasks.ts`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f02_tier2_list_tasks_limit_boundaries(app_bundle):
    app, client, _, _ = app_bundle

    for i in range(3):
        await submit_task(client, queue="q-lim", payload={"seq": i})
    await app.state.flusher.drain_once()

    assert (await client.get("/api/v1/tasks", params={"limit": 0})).status_code == 422
    assert (await client.get("/api/v1/tasks", params={"limit": 101})).status_code == 422

    r1 = await client.get("/api/v1/tasks", params={"limit": 1})
    assert r1.status_code == 200
    assert len(r1.json()["items"]) == 1
    assert r1.json()["next_cursor"] is not None

    r100 = await client.get("/api/v1/tasks", params={"limit": 100})
    assert r100.status_code == 200
    assert len(r100.json()["items"]) == 3
    assert r100.json()["next_cursor"] is None


async def test_f02_tier2_list_tasks_time_window_7d_and_inversion_boundaries(app_bundle):
    _, client, _, _ = app_bundle

    end_dt = datetime.now(UTC).replace(microsecond=0)
    same_resp = await client.get(
        "/api/v1/tasks",
        params={"start_time": end_dt.isoformat(), "end_time": end_dt.isoformat()},
    )
    assert same_resp.status_code == 200

    exact_7d = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": (end_dt - timedelta(days=7)).isoformat(),
            "end_time": end_dt.isoformat(),
        },
    )
    assert exact_7d.status_code == 200

    over_7d = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": (end_dt - timedelta(days=7, seconds=1)).isoformat(),
            "end_time": end_dt.isoformat(),
        },
    )
    assert over_7d.status_code == 400
    assert "7 days" in over_7d.json()["detail"]

    inverted = await client.get(
        "/api/v1/tasks",
        params={
            "start_time": end_dt.isoformat(),
            "end_time": (end_dt - timedelta(minutes=1)).isoformat(),
        },
    )
    assert inverted.status_code == 400
    assert "precede" in inverted.json()["detail"]


async def test_f02_tier2_list_tasks_invalid_cursor_and_empty_results(app_bundle):
    _, client, _, _ = app_bundle

    bad1 = await client.get("/api/v1/tasks", params={"cursor": "not-base64!!!"})
    assert bad1.status_code == 400
    assert bad1.json()["detail"] == "Invalid cursor"

    bad_b64 = base64.urlsafe_b64encode(b"no-pipe-separator").decode("ascii")
    bad2 = await client.get("/api/v1/tasks", params={"cursor": bad_b64})
    assert bad2.status_code == 400
    assert bad2.json()["detail"] == "Invalid cursor"

    empty = await client.get("/api/v1/tasks", params={"queue": "no-such-q"})
    assert empty.status_code == 200
    assert empty.json() == {"items": [], "next_cursor": None}


async def test_f02_tier2_get_task_404_and_cross_scope_403(app_bundle):
    app, client, _, _ = app_bundle

    missing = await client.get("/api/v1/tasks/00000000-0000-7000-8000-000000000000")
    assert missing.status_code == 404

    _, sub_a = await seed_service(
        app,
        "sub-scope-a",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q-a")],
    )
    _, wrong_biz = await seed_service(
        app,
        "reader-biz-b",
        business="biz-b",
        grants=[Grant("task_read", "biz-b", "q-a")],
    )
    _, wrong_q = await seed_service(
        app,
        "reader-q-b",
        business="biz-a",
        grants=[Grant("task_read", "biz-a", "q-b")],
    )

    sub = await submit_task(client, headers=sub_a, queue="q-a", payload={"x": 1})
    await app.state.flusher.drain_once()

    assert (await client.get(f"/api/v1/tasks/{sub['task_id']}", headers=wrong_biz)).status_code == 403
    assert (await client.get(f"/api/v1/tasks/{sub['task_id']}", headers=wrong_q)).status_code == 403


async def test_f02_tier2_retry_invalid_states_and_non_normal_succeeded_409(app_bundle):
    app, client, _, _ = app_bundle

    ready = await submit_task(client, queue="q-r-state", priority=1)
    delayed = await submit_task(client, queue="q-r-state", delay_seconds=60, priority=1)
    running_sub = await submit_task(client, queue="q-r-state-run", priority=5)
    pulled_run = await pull_tasks(client, queue="q-r-state-run", worker_id="w-run", batch_size=1)
    assert len(pulled_run) == 1

    rec_headers = await _setup_source_pipeline(
        app,
        client,
        biz="biz-r",
        task_type="t.ret",
        src_queue="q-r-src",
        proc_queue="q-r-proc",
        recipient_service="rec-r",
        step="s1",
    )
    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="t.ret",
        business_id="biz-r",
        priority=8,
        batch_size=1,
    )
    src_id = seeded["task_id"]
    deliv = await client.get(f"/api/v1/tasks/{src_id}/deliveries")
    proc_id = deliv.json()["deliveries"][0]["processing_task_id"]
    proc_pulled = await pull_tasks(
        client,
        queue="q-r-proc",
        worker_id="w-proc",
        batch_size=1,
        headers=rec_headers,
    )
    assert proc_pulled[0]["task_id"] == proc_id
    await ack_task(
        client,
        proc_id,
        queue="q-r-proc",
        worker_id="w-proc",
        lease_generation=proc_pulled[0]["lease_generation"],
        headers=rec_headers,
    )

    dead = await send_task_to_dlq(app, client, queue="q-r-dead", priority=8, batch_size=1)
    await app.state.flusher.drain_once()

    for tid in (ready["task_id"], delayed["task_id"], running_sub["task_id"], src_id, proc_id):
        resp = await client.post(f"/api/v1/tasks/{tid}/retry", json={})
        assert resp.status_code == 409, f"Expected 409 retrying {tid}, got {resp.status_code}"
        assert "Cannot retry task in status" in resp.json()["detail"]

    bad_prio = await client.post(f"/api/v1/tasks/{dead['task_id']}/retry", json={"priority": 10})
    assert bad_prio.status_code == 422

    delayed_retry = await client.post(
        f"/api/v1/tasks/{dead['task_id']}/retry",
        json={"delay_seconds": 30},
    )
    assert delayed_retry.status_code == 200
    assert delayed_retry.json()["status"] == "DELAYED"


def test_f02_tier2_frontend_tasks_api_strips_empty_params_and_encodes_id():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/tasks.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const requests = [];
        const mockApiClient = {
          get: async (url, cfg) => {
            requests.push({ method: 'GET', url, cfg });
            return { data: { items: [], next_cursor: null } };
          },
          post: async (url, body) => {
            requests.push({ method: 'POST', url, body });
            return { data: {} };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.fetchTasks({ queue: '', status: undefined, worker_id: 'w1', limit: 50 });
          await mod.exports.fetchTaskDetail('id/with spaces');
          await mod.exports.retryTask('id/1');
          console.log(JSON.stringify({ requests }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    reqs = res["requests"]
    assert reqs[0] == {
        "method": "GET",
        "url": "/api/v1/tasks",
        "cfg": {"params": {"worker_id": "w1", "limit": 50}},
    }
    assert reqs[1]["url"] == "/api/v1/tasks/id%2Fwith%20spaces"
    assert reqs[2] == {"method": "POST", "url": "/api/v1/tasks/id%2F1/retry", "body": {}}


# ---------------------------------------------------------------------------
# F03: Deliveries, Artifacts & Stats API (`web/src/api/deliveries.ts`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f03_tier2_artifacts_and_deliveries_404_on_missing_processing_and_pending_source(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    pending_src = await submit_task(
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        payload={"pending": True},
        priority=1,
    )
    completed_src = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        priority=8,
        batch_size=1,
    )
    deliv = await client.get(f"/api/v1/tasks/{completed_src['task_id']}/deliveries")
    proc_id = deliv.json()["deliveries"][0]["processing_task_id"]

    missing_id = "00000000-0000-7000-8000-000000000099"
    assert (await client.get(f"/api/v1/tasks/{missing_id}/artifacts")).status_code == 404
    assert (await client.get(f"/api/v1/tasks/{missing_id}/deliveries")).status_code == 404

    assert (await client.get(f"/api/v1/tasks/{proc_id}/artifacts")).status_code == 404
    assert (await client.get(f"/api/v1/tasks/{proc_id}/deliveries")).status_code == 404

    assert (await client.get(f"/api/v1/tasks/{pending_src['task_id']}/artifacts")).status_code == 404
    pending_deliv = await client.get(f"/api/v1/tasks/{pending_src['task_id']}/deliveries")
    assert pending_deliv.status_code == 200
    assert pending_deliv.json()["completion"] is None
    assert pending_deliv.json()["deliveries"] == []


async def test_f03_tier2_step_rerun_idempotency_key_and_priority_validation(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        artifacts=[{"storage": "s3", "uri": "s3://b/v.mp4"}],
        priority=8,
        batch_size=1,
    )
    tid = seeded["task_id"]
    url = f"/api/v1/tasks/{tid}/deliveries/worker-svc/encode/rerun"

    for invalid_body in (
        {"idempotency_key": ""},
        {"idempotency_key": "k" * 129},
        {"idempotency_key": "valid", "priority": -1},
        {"idempotency_key": "valid", "priority": 10},
    ):
        assert (await client.post(url, json=invalid_body)).status_code == 422

    ok_min = await client.post(url, json={"idempotency_key": "a", "priority": 0})
    assert ok_min.status_code == 200
    ok_max = await client.post(url, json={"idempotency_key": "b" * 128, "priority": 9})
    assert ok_max.status_code == 200


async def test_f03_tier2_step_rerun_409_uncompleted_404_unknown_step_and_410_artifact_gone(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await _setup_source_pipeline(app, client)

    uncompleted = await submit_task(
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        priority=1,
    )
    r_uncomp = await client.post(
        f"/api/v1/tasks/{uncompleted['task_id']}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "uncomp-1"},
    )
    assert r_uncomp.status_code == 409

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="video.transcode",
        business_id="biz-vid",
        artifacts=[{"storage": "s3", "uri": "s3://b/v.mp4"}],
        priority=8,
        batch_size=1,
    )
    tid = seeded["task_id"]

    r_unknown = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/worker-svc/missing-step/rerun",
        json={"idempotency_key": "unk-1"},
    )
    assert r_unknown.status_code == 404

    pre_rerun = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "pre-exp-key"},
    )
    assert pre_rerun.status_code == 200

    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskCompletion)
            .where(TaskCompletion.source_task_id == tid)
            .values(artifact_expires_at_ms=1)
        )

    art_exp = await client.get(f"/api/v1/tasks/{tid}/artifacts")
    assert art_exp.status_code == 200
    assert art_exp.json()["artifact_expired"] is True

    deliv_exp = await client.get(f"/api/v1/tasks/{tid}/deliveries")
    assert deliv_exp.status_code == 200
    assert deliv_exp.json()["completion"]["artifact_expired"] is True

    r_exp = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "new-after-exp"},
    )
    assert r_exp.status_code == 410
    assert r_exp.json()["detail"]["code"] == "ARTIFACT_EXPIRED"

    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(TaskCompletion)
            .where(TaskCompletion.source_task_id == tid)
            .values(artifact_deleted=True)
        )

    art_del = await client.get(f"/api/v1/tasks/{tid}/artifacts")
    assert art_del.status_code == 200
    assert art_del.json()["artifact_deleted"] is True

    r_del = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "new-after-del"},
    )
    assert r_del.status_code == 410
    assert r_del.json()["detail"]["code"] == "ARTIFACT_DELETED"

    r_dedup = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/worker-svc/encode/rerun",
        json={"idempotency_key": "pre-exp-key"},
    )
    assert r_dedup.status_code == 200
    assert r_dedup.json()["deduplicated"] is True
    assert r_dedup.json()["processing_task_id"] == pre_rerun.json()["processing_task_id"]


async def test_f03_tier2_kafka_delivery_trace_and_pending_dispatch_state(app_bundle):
    app, client, _, _ = app_bundle

    await seed_service(app, "http-rec")
    await upsert_task_type(
        client,
        "biz-mix",
        "mix.event",
        queue="q-mix-src",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "kafka-sink",
                "step": "emit",
                "queue": "q-mix-kafka",
                "delivery_mode": "kafka",
                "kafka_topic": "mix.events",
                "kafka_handoff_confirmed": True,
                "enabled": True,
            }
        ],
    )
    await create_subscription(
        client,
        business_id="biz-mix",
        task_type="mix.event",
        recipient_service="http-rec",
        step="process",
        queue="q-mix-http",
    )

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="mix.event",
        business_id="biz-mix",
        dispatch=False,
        priority=8,
        batch_size=1,
    )
    tid = seeded["task_id"]

    before = (await client.get(f"/api/v1/tasks/{tid}/deliveries")).json()["deliveries"]
    http_before = next(d for d in before if d["delivery_mode"] == "http")
    assert http_before["processing_status"] == "PENDING_DISPATCH"
    assert http_before["processing_task_id"] is None

    app.state.kafka_publisher.producer.fail_next = True
    failed_pub = await app.state.kafka_publisher.publish_pending_once()
    assert failed_pub == 0

    after_fail_deliv = (await client.get(f"/api/v1/tasks/{tid}/deliveries")).json()["deliveries"]
    kafka_fail = next(d for d in after_fail_deliv if d["delivery_mode"] == "kafka")
    assert kafka_fail["status"] == "PENDING"
    assert kafka_fail["last_error"] is not None

    stats_fail = (await client.get("/api/v1/deliveries/stats")).json()
    assert stats_fail["kafka_failed_count"] >= 1

    ok_pub = await app.state.kafka_publisher.publish_pending_once()
    assert ok_pub == 1

    after_ok_deliv = (await client.get(f"/api/v1/tasks/{tid}/deliveries")).json()["deliveries"]
    kafka_ok = next(d for d in after_ok_deliv if d["delivery_mode"] == "kafka")
    assert kafka_ok["status"] == "KAFKA_PUBLISHED"
    assert kafka_ok["processing_status"] == "UNKNOWN"
    assert kafka_ok["processing_task_id"] is None

    stats_ok = (await client.get("/api/v1/deliveries/stats")).json()
    assert stats_ok["kafka_published_count"] >= 1
    assert stats_ok["kafka_unknown_processing_count"] >= 1


async def test_f03_tier2_delivery_stats_and_backlog_scope_isolation_and_empty_zeros(app_bundle):
    app, client, _, _ = app_bundle

    empty_stats = await client.get("/api/v1/deliveries/stats")
    assert empty_stats.status_code == 200
    stats_body = empty_stats.json()
    for field in (
        "source_succeeded_count",
        "processing_succeeded_count",
        "processing_failed_count",
        "auto_retry_count",
        "manual_rerun_count",
        "kafka_published_count",
        "kafka_failed_count",
        "kafka_unknown_processing_count",
        "e2e_timeout_count",
    ):
        assert stats_body[field] == 0

    empty_backlog = await client.get("/api/v1/deliveries/backlog")
    assert empty_backlog.status_code == 200
    assert empty_backlog.json() == {
        "source_ready": {"count": 0, "oldest_wait_ms": 0},
        "dispatch_pending": {"count": 0, "oldest_wait_ms": 0},
        "processing_ready": {"count": 0, "oldest_wait_ms": 0},
    }

    _, reader = await seed_service(
        app,
        "read-only-d",
        business="biz-a",
        grants=[Grant("task_read", "biz-a", "q-a")],
    )
    assert (await client.get("/api/v1/deliveries/stats", headers=reader)).status_code == 403
    assert (await client.get("/api/v1/deliveries/backlog", headers=reader)).status_code == 403

    _, mon_a = await seed_service(
        app,
        "mon-a-d",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "q-a")],
    )
    assert (
        await client.get(
            "/api/v1/deliveries/stats",
            params={"business_id": "biz-b"},
            headers=mon_a,
        )
    ).status_code == 403
    assert (
        await client.get(
            "/api/v1/deliveries/backlog",
            params={"queue": "q-other"},
            headers=mon_a,
        )
    ).status_code == 403


def test_f03_tier2_frontend_deliveries_api_encodes_segments_and_strips_empty_params():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/deliveries.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url, cfg) => {
            calls.push({ method: 'GET', url, cfg });
            return { data: {} };
          },
          post: async (url, body) => {
            calls.push({ method: 'POST', url, body });
            return { data: {} };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.rerunDeliveryStep('t/1', 'svc/a', 'step:1', { idempotency_key: 'k' });
          await mod.exports.fetchDeliveryStats({
            business_id: '',
            queue: 'q1',
            recipient_service: undefined,
          });
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"][0]["url"] == "/api/v1/tasks/t%2F1/deliveries/svc%2Fa/step%3A1/rerun"
    assert res["calls"][1] == {
        "method": "GET",
        "url": "/api/v1/deliveries/stats",
        "cfg": {"params": {"queue": "q1"}},
    }


# ---------------------------------------------------------------------------
# F04: Dead Letter Queue API (`web/src/api/dlq.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f04_tier2_list_dlq_limit_boundaries_and_empty_queue(app_bundle):
    app, client, _, _ = app_bundle

    for _ in range(3):
        await send_task_to_dlq(app, client, queue="q-dlq-lim", priority=8, batch_size=1)

    assert (await client.get("/api/v1/dlq/q-dlq-lim", params={"limit": 0})).status_code == 422
    assert (await client.get("/api/v1/dlq/q-dlq-lim", params={"limit": 501})).status_code == 422

    r1 = await client.get("/api/v1/dlq/q-dlq-lim", params={"limit": 1})
    assert r1.status_code == 200
    assert len(r1.json()) == 1

    r500 = await client.get("/api/v1/dlq/q-dlq-lim", params={"limit": 500})
    assert r500.status_code == 200
    assert len(r500.json()) == 3

    empty = await client.get("/api/v1/dlq/q-empty")
    assert empty.status_code == 200
    assert empty.json() == []


async def test_f04_tier2_retry_dlq_batch_limit_and_task_ids_size_boundaries(app_bundle):
    app, client, _, _ = app_bundle

    dead = await send_task_to_dlq(app, client, queue="q-dlq-b", priority=8, batch_size=1)
    tid = dead["task_id"]

    assert (await client.post("/api/v1/dlq/q-dlq-b/retry", json={"limit": 0})).status_code == 422
    assert (await client.post("/api/v1/dlq/q-dlq-b/retry", json={"limit": 501})).status_code == 422
    assert (
        await client.post("/api/v1/dlq/q-dlq-b/retry", json={"task_ids": ["x"] * 501})
    ).status_code == 422

    empty_ids = await client.post("/api/v1/dlq/q-dlq-b/retry", json={"task_ids": []})
    assert empty_ids.status_code == 200
    assert empty_ids.json() == []

    dup_retry = await client.post("/api/v1/dlq/q-dlq-b/retry", json={"task_ids": [tid, tid]})
    assert dup_retry.status_code == 200
    assert len(dup_retry.json()) == 1
    assert dup_retry.json()[0]["task_id"] == tid


async def test_f04_tier2_retry_dlq_rejects_non_dead_409_and_wrong_queue_403(app_bundle):
    app, client, _, _ = app_bundle

    ready = await submit_task(client, queue="q-d1", payload={"ok": True})
    other_dead = await send_task_to_dlq(app, client, queue="q-d2", priority=8, batch_size=1)
    await app.state.flusher.drain_once()

    r_non_dead = await client.post(
        "/api/v1/dlq/q-d1/retry",
        json={"task_ids": [ready["task_id"]]},
    )
    assert r_non_dead.status_code == 409

    r_wrong_q = await client.post(
        "/api/v1/dlq/q-d1/retry",
        json={"task_ids": [other_dead["task_id"]]},
    )
    assert r_wrong_q.status_code == 403


async def test_f04_tier2_dlq_read_without_task_read_and_empty_error_receipt(app_bundle):
    app, client, _, _ = app_bundle

    dead = await send_task_to_dlq(
        app,
        client,
        queue="q-dlq-err",
        error_code="",
        error_message="",
        priority=8,
        batch_size=1,
    )
    _, dlq_reader_only = await seed_service(
        app,
        "dlq-read-only",
        grants=[Grant("dlq_read", queue="q-dlq-err")],
    )

    dlq_resp = await client.get("/api/v1/dlq/q-dlq-err", headers=dlq_reader_only)
    assert dlq_resp.status_code == 200
    items = dlq_resp.json()
    assert len(items) == 1
    assert items[0]["task_id"] == dead["task_id"]
    assert items[0]["receipt"]["error_code"] == ""
    assert items[0]["receipt"]["error_message"] == ""

    assert (
        await client.get(f"/api/v1/tasks/{dead['task_id']}", headers=dlq_reader_only)
    ).status_code == 403
    assert (
        await client.post("/api/v1/dlq/q-dlq-err/retry", json={"limit": 1}, headers=dlq_reader_only)
    ).status_code == 403


def test_f04_tier2_frontend_dlq_api_default_limit_and_queue_encoding():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/dlq.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url, cfg) => {
            calls.push({ method: 'GET', url, cfg });
            return { data: [] };
          },
          post: async (url, body) => {
            calls.push({ method: 'POST', url, body });
            return { data: [] };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.fetchDlqTasks('q/dlq #1');
          await mod.exports.retryDlqTasks('q/dlq #1', { limit: 500 });
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"][0] == {
        "method": "GET",
        "url": "/api/v1/dlq/q%2Fdlq%20%231",
        "cfg": {"params": {"limit": 100}},
    }
    assert res["calls"][1] == {
        "method": "POST",
        "url": "/api/v1/dlq/q%2Fdlq%20%231/retry",
        "body": {"limit": 500},
    }


# ---------------------------------------------------------------------------
# F05: Admin Workers API (`web/src/api/workers.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f05_tier2_workers_empty_and_custom_heartbeat_ttl_boundary(bundle_factory):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, worker_heartbeat_ttl_seconds=0)

    min_cfg = Settings(_env_file=None, worker_heartbeat_ttl_seconds=1)
    assert min_cfg.worker_heartbeat_ttl_seconds == 1

    async with bundle_factory(worker_heartbeat_ttl_seconds=45) as (_, client, _, _):
        resp = await client.get("/api/v1/admin/workers")
        assert resp.status_code == 200
        assert resp.json() == {"online_count": 0, "online_window_seconds": 45, "workers": []}


async def test_f05_tier2_workers_exact_match_excludes_prefix_and_unknown_filters(app_bundle):
    app, client, _, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "svc-alpha",
        grants=[Grant("pull", queue="q-alpha")],
    )
    await register_worker_heartbeat(client, queue="q-alpha", worker_id="w1", headers=w_headers)

    for params in (
        {"service_name": "svc"},
        {"service_name": "SVC-ALPHA"},
        {"queue": "q-al"},
    ):
        resp = await client.get("/api/v1/admin/workers", params=params)
        assert resp.status_code == 200
        assert resp.json()["online_count"] == 0
        assert resp.json()["workers"] == []


async def test_f05_tier2_workers_queue_filter_scopes_reported_queues_and_dedups_multi_queue(
    app_bundle,
):
    app, client, _, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "svc-multi-q",
        grants=[Grant("pull", queue="q-z"), Grant("pull", queue="q-a")],
    )
    await register_worker_heartbeat(client, queue="q-z", worker_id="w-multi", headers=w_headers)
    await register_worker_heartbeat(client, queue="q-a", worker_id="w-multi", headers=w_headers)

    unfiltered = (await client.get("/api/v1/admin/workers")).json()
    assert unfiltered["online_count"] == 1
    assert unfiltered["workers"][0]["queues"] == ["q-a", "q-z"]

    filtered = (await client.get("/api/v1/admin/workers", params={"queue": "q-a"})).json()
    assert filtered["online_count"] == 1
    assert filtered["workers"][0]["queues"] == ["q-a"]


async def test_f05_tier2_workers_expired_redis_heartbeat_excluded(app_bundle):
    app, client, fake_redis, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "svc-exp",
        grants=[Grant("pull", queue="q-exp")],
    )
    await register_worker_heartbeat(client, queue="q-exp", worker_id="w-exp", headers=w_headers)

    before = (await client.get("/api/v1/admin/workers")).json()
    assert before["online_count"] == 1

    keys = []
    pattern = app.state.redis_mgr.worker_pattern("q-exp")
    async for k in fake_redis.scan_iter(match=pattern):
        keys.append(k)
    assert keys, f"Expected worker heartbeat Redis key matching {pattern!r}"
    await fake_redis.delete(*keys)

    after = (await client.get("/api/v1/admin/workers")).json()
    assert after["online_count"] == 0
    assert after["workers"] == []


def test_f05_tier2_frontend_workers_api_trims_and_omits_whitespace_filters():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/workers.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url, cfg) => {
            calls.push({ url, cfg });
            return { data: { online_count: 0, online_window_seconds: 60, workers: [] } };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.fetchWorkers({ service_name: '  svc-1  ', queue: '   ' });
          await mod.exports.fetchWorkers({ service_name: '', queue: ' q-1 ' });
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"][0] == {
        "url": "/api/v1/admin/workers",
        "cfg": {"params": {"service_name": "svc-1"}},
    }
    assert res["calls"][1] == {
        "url": "/api/v1/admin/workers",
        "cfg": {"params": {"queue": "q-1"}},
    }


# ---------------------------------------------------------------------------
# F06: Overview Dashboard (`/`) (`DashboardPage.tsx`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f06_tier2_dashboard_empty_state_all_endpoints_zero(app_bundle):
    _, client, _, _ = app_bundle

    q = await client.get("/api/v1/queues")
    s = await client.get("/api/v1/deliveries/stats")
    b = await client.get("/api/v1/deliveries/backlog")
    w = await client.get("/api/v1/admin/workers")

    assert q.status_code == 200 and q.json() == []
    assert s.status_code == 200
    assert all(v == 0 for k, v in s.json().items() if k.endswith("_count"))
    assert b.status_code == 200
    assert b.json() == {
        "source_ready": {"count": 0, "oldest_wait_ms": 0},
        "dispatch_pending": {"count": 0, "oldest_wait_ms": 0},
        "processing_ready": {"count": 0, "oldest_wait_ms": 0},
    }
    assert w.status_code == 200 and w.json()["online_count"] == 0


async def test_f06_tier2_dashboard_stats_auto_retry_failure_and_timeout_counters(app_bundle):
    app, client, _, _ = app_bundle

    rec_headers = await _setup_source_pipeline(
        app,
        client,
        biz="biz-dash",
        task_type="dash.metrics",
        src_queue="q-dash-src",
        proc_queue="q-dash-proc",
        recipient_service="dash-rec",
        step="run",
        e2e_timeout_seconds=5,
    )
    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="dash.metrics",
        business_id="biz-dash",
        artifacts=[{"storage": "s3", "uri": "s3://b/x"}],
        priority=8,
        batch_size=1,
    )
    tid = seeded["task_id"]

    # First pull -> retryable=True nack (auto_retry_count += 1)
    p1 = await pull_tasks(
        client,
        queue="q-dash-proc",
        worker_id="w-d",
        batch_size=1,
        headers=rec_headers,
    )
    assert len(p1) == 1
    await nack_task(
        client,
        p1[0]["task_id"],
        queue="q-dash-proc",
        worker_id="w-d",
        lease_generation=p1[0]["lease_generation"],
        retryable=True,
        headers=rec_headers,
    )

    # Wait past retry_base_delay_ms=10 and pump delayed task back to READY
    await asyncio.sleep(0.03)
    await app.state.scheduler.pump_once()

    # Re-pull -> retryable=False nack (processing_failed_count += 1)
    p2 = await pull_tasks(
        client,
        queue="q-dash-proc",
        worker_id="w-d",
        batch_size=1,
        headers=rec_headers,
    )
    assert len(p2) == 1
    await nack_task(
        client,
        p2[0]["task_id"],
        queue="q-dash-proc",
        worker_id="w-d",
        lease_generation=p2[0]["lease_generation"],
        retryable=False,
        headers=rec_headers,
    )

    # Manual step rerun (manual_rerun_count += 1)
    rerun_resp = await client.post(
        f"/api/v1/tasks/{tid}/deliveries/dash-rec/run/rerun",
        json={"idempotency_key": "dash-rerun-1"},
    )
    assert rerun_resp.status_code == 200

    stats = (await client.get("/api/v1/deliveries/stats")).json()
    assert stats["source_succeeded_count"] >= 1
    assert stats["auto_retry_count"] >= 1
    assert stats["processing_failed_count"] >= 1
    assert stats["manual_rerun_count"] >= 1
    assert stats["e2e_timeout_count"] == 0

    async with app.state.session_factory.begin() as session:
        await session.execute(
            update(DeliveryDispatch)
            .where(DeliveryDispatch.source_task_id == tid)
            .values(completed_at_ms=1)
        )

    stats_after = (await client.get("/api/v1/deliveries/stats")).json()
    assert stats_after["e2e_timeout_count"] == 2


def test_f06_tier2_dashboard_non_admin_gating_and_no_permission_fallback():
    stripped = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))

    assert re.search(r"enabled:\s*canMonitor\s*&&\s*admin\b", stripped)
    assert "if (!canMonitor)" in stripped
    assert "dashboard.noPermissionTitle" in stripped
    assert "dashboard.kpi.scopedWorkersBadge" in stripped
    assert "totals.workers" in stripped


def test_f06_tier2_dashboard_queue_ranking_comparator_and_wait_duration_bounds():
    stripped = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))

    assert "dlq_count * 1000" in stripped
    assert "b.dlq_count - a.dlq_count" in stripped
    assert "b.ready_count - a.ready_count" in stripped
    assert "a.queue.localeCompare(b.queue)" in stripped

    assert "!Number.isFinite(ms) || ms <= 0" in stripped
    assert "return '0 ms'" in stripped
    for unit_suffix in (" ms`", " s`", " m`", " h`"):
        assert unit_suffix in stripped


def test_f06_tier2_ui_store_poll_interval_default_and_allowed_values():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/stores/uiStore.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        let capturedState = null;
        const mockZustand = {
          create: () => (initializer) => {
            const set = (partial) => {
              const patch = typeof partial === 'function' ? partial(capturedState) : partial;
              capturedState = { ...capturedState, ...patch };
            };
            capturedState = initializer(set, () => capturedState, {});
            return { getState: () => capturedState };
          },
        };
        const mockMiddleware = {
          persist: (fn) => fn,
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === 'zustand') return mockZustand;
          if (id === 'zustand/middleware') return mockMiddleware;
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        const initial = mod.exports.useUiStore.getState();
        const defaultPoll = initial.pollInterval;
        const defaultLocale = initial.locale;
        const defaultTimezone = initial.timezone;
        initial.setPollInterval(5000);
        const afterSet = mod.exports.useUiStore.getState();
        console.log(JSON.stringify({
          defaultPoll,
          locale: defaultLocale,
          timezone: defaultTimezone,
          updatedPoll: afterSet.pollInterval,
          resolvedDark: mod.exports.resolveEffectiveTheme('dark'),
          resolvedSystemNoWindow: mod.exports.resolveEffectiveTheme('system'),
        }));
        """
    )
    assert res["defaultPoll"] == 0
    assert res["locale"] == "zh-CN"
    assert res["timezone"] == "local"
    assert res["updatedPoll"] == 5000
    assert res["resolvedDark"] == "dark"
    assert res["resolvedSystemNoWindow"] == "light"

    header = strip_ts_comments(read_frontend_file("src/components/layout/AppHeader.tsx"))
    for val in ("0", "5000", "10000", "30000"):
        assert f'<SelectItem value="{val}">' in header
    assert '<SelectItem value="">' not in header

    dash = strip_ts_comments(read_frontend_file("src/features/dashboard/DashboardPage.tsx"))
    assert "pollInterval > 0 ? pollInterval : false" in dash


# ---------------------------------------------------------------------------
# F07: Tasks Center (`/tasks`) (`TasksPage.tsx`, `taskUtils.ts`) — 6 tests
# ---------------------------------------------------------------------------


def test_f07_tier2_task_utils_7d_constants_and_datetime_parsing_boundaries():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/features/tasks/taskUtils.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const dayjs = require('dayjs');
        const utc = require('dayjs/plugin/utc');
        dayjs.extend(utc);

        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === 'dayjs') return dayjs;
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        console.log(JSON.stringify({
          maxSpan: mod.exports.MAX_QUERY_SPAN_MS,
          preset7d: mod.exports.PRESET_SPAN_MS['7d'],
          emptyParse: mod.exports.parseDatetimeInputToIso('', 'utc'),
          invalidParse: mod.exports.parseDatetimeInputToIso('not-a-date', 'utc'),
          utcParse: mod.exports.parseDatetimeInputToIso('2026-12-01T10:00', 'utc'),
          offsetParse: mod.exports.parseDatetimeInputToIso('2026-12-01T10:00+08:00', 'utc'),
          fmtUndef: mod.exports.formatDatetimeLocalInput(undefined, 'utc'),
          fmtValid: mod.exports.formatDatetimeLocalInput('2026-12-01T10:00:00.000Z', 'utc'),
        }));
        """
    )
    assert res["maxSpan"] == 7 * 24 * 60 * 60 * 1000
    assert res["preset7d"] == 7 * 24 * 60 * 60 * 1000 - 1000
    assert res["preset7d"] < res["maxSpan"]
    assert res["emptyParse"] is None
    assert res["invalidParse"] is None
    assert res["utcParse"] == "2026-12-01T10:00:00.000Z"
    assert res["offsetParse"] == "2026-12-01T02:00:00.000Z"
    assert res["fmtUndef"] == ""
    assert res["fmtValid"] == "2026-12-01T10:00"


def test_f07_tier2_task_utils_extract_api_detail_and_grant_helpers():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/features/tasks/taskUtils.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);

        const mkAxiosErr = (status, detail, msg = 'Request failed') => ({
          isAxiosError: true,
          message: msg,
          response: { status, data: { detail } },
        });

        const identScoped = {
          service_name: 's1',
          business_id: 'b1',
          administrator: false,
          grants: [
            { operation: 'task_read', business_id: 'b1', queue: 'q-z' },
            { operation: 'task_read', business_id: 'b1', queue: 'q-a' },
            { operation: 'task_read', business_id: 'b1', queue: 'q-a' },
            { operation: 'task_read', business_id: 'b1', queue: '*' },
            { operation: 'submit', business_id: 'b1', queue: 'q-sub' },
          ],
        };
        const identNoWild = {
          ...identScoped,
          grants: [{ operation: 'task_read', business_id: 'b1', queue: 'q-only' }],
        };

        console.log(JSON.stringify({
          strDetail: mod.exports.extractApiDetail(mkAxiosErr(400, 'Invalid cursor'), 'fb'),
          objDetail: mod.exports.extractApiDetail(
            mkAxiosErr(410, { code: 'ARTIFACT_EXPIRED', message: 'Expired!' }),
            'fb',
          ),
          arrDetail: mod.exports.extractApiDetail(
            mkAxiosErr(422, [{ loc: ['query', 'limit'], msg: 'Input <= 100' }]),
            'fb',
          ),
          plainErr: mod.exports.extractApiDetail(new Error('network down'), 'fb'),
          unknownErr: mod.exports.extractApiDetail({}, 'fb'),
          grantQueues: mod.exports.getGrantQueues(identScoped, ['task_read']),
          hasWildTrue: mod.exports.hasWildcardQueueGrant(identScoped, 'task_read'),
          hasWildFalse: mod.exports.hasWildcardQueueGrant(identNoWild, 'task_read'),
          hasWildAdmin: mod.exports.hasWildcardQueueGrant({ ...identNoWild, administrator: true }, 'task_read'),
        }));
        """
    )
    assert res["strDetail"] == {"status": 400, "message": "Invalid cursor"}
    assert res["objDetail"] == {"status": 410, "code": "ARTIFACT_EXPIRED", "message": "Expired!"}
    assert res["arrDetail"] == {"status": 422, "message": "query.limit: Input <= 100"}
    assert res["plainErr"] == {"message": "network down"}
    assert res["unknownErr"] == {"message": "fb"}
    assert res["grantQueues"] == ["q-a", "q-z"]
    assert res["hasWildTrue"] is True
    assert res["hasWildFalse"] is False
    assert res["hasWildAdmin"] is True


async def test_f07_tier2_multipage_cursor_pagination_stability_across_5_tasks(app_bundle):
    app, client, _, _ = app_bundle

    expected_ids = set()
    for i in range(5):
        sub = await submit_task(client, queue="q-cur", payload={"i": i})
        expected_ids.add(sub["task_id"])
    await app.state.flusher.drain_once()

    collected: list[dict] = []
    page_sizes: list[int] = []
    cursor: str | None = None
    while True:
        params: dict[str, object] = {"queue": "q-cur", "limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get("/api/v1/tasks", params=params)
        assert resp.status_code == 200
        data = resp.json()
        page_sizes.append(len(data["items"]))
        collected.extend(data["items"])
        cursor = data["next_cursor"]
        if cursor is None:
            break

    assert page_sizes == [2, 2, 1]
    assert len(collected) == 5
    collected_ids = [item["task_id"] for item in collected]
    assert len(set(collected_ids)) == 5
    assert set(collected_ids) == expected_ids


def test_f07_tier2_tasks_page_custom_range_validation_and_query_gating():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TasksPage.tsx"))

    assert "if (!search.start_time || !search.end_time)" in stripped
    assert "if (!start.isValid() || !end.isValid())" in stripped
    assert "if (diff < 0)" in stripped
    assert "if (diff > MAX_QUERY_SPAN_MS)" in stripped
    assert "enabled: canRead && customRangeValidation.valid" in stripped


def test_f07_tier2_tasks_page_cursor_reset_on_filter_change_and_preserve_on_task_id():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TasksPage.tsx"))

    m = re.search(r"const listFilterKey = JSON\.stringify\(\{([\s\S]*?)\}\)", stripped)
    assert m, "Expected listFilterKey definition in TasksPage.tsx"
    assert "task_id" not in m.group(1)

    assert "setCursorStack([])" in stripped
    assert "setCursorIndex(0)" in stripped
    assert "[listFilterKey]" in stripped
    assert "const trimmed = taskIdJump.trim()" in stripped
    assert "if (!trimmed) return" in stripped


def _run_router_validate_search_in_node(js_checks: str) -> dict:
    return run_node_json(
        f"""
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');

        const src = fs.readFileSync(path.join(process.cwd(), 'src/routes/router.tsx'), 'utf8');
        const compiled = ts.transpileModule(src, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            jsx: ts.JsxEmit.ReactJSX,
            esModuleInterop: true,
          }},
        }}).outputText;

        const routesByPath = {{}};
        const componentStubProxy = new Proxy({{}}, {{ get: () => () => null }});
        const customRequire = (id) => {{
          if (id === '@tanstack/react-router') {{
            return {{
              Outlet: () => null,
              createRootRoute: (opts) => ({{ ...opts, addChildren: (children) => ({{ children }}) }}),
              createRoute: (opts) => {{
                if (opts && opts.path) {{
                  routesByPath[opts.path] = opts;
                }}
                return {{ ...opts, addChildren: (children) => ({{ ...opts, children }}) }};
              }},
              createRouter: (opts) => opts,
            }};
          }}
          if (id.startsWith('@/')) {{
            return componentStubProxy;
          }}
          return require(id);
        }};

        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        const toNullableObj = (obj) =>
          Object.fromEntries(
            Object.entries(obj).map(([k, v]) => [k, v === undefined ? null : v])
          );

        {js_checks}
        """
    )


def test_f07_tier2_router_tasks_search_rejects_invalid_range_and_non_strings():
    res = _run_router_validate_search_in_node(
        """
        const validate = routesByPath['/tasks'].validateSearch;
        const stringFields = [
          'task_id',
          'queue',
          'status',
          'worker_id',
          'business_id',
          'task_type',
          'start_time',
          'end_time',
        ];
        const validRanges = ['1h', '6h', '24h', '3d', '7d', 'custom'];
        const invalidRanges = ['2h', '14d', '30d', '', '   ', '24H', 'all', 24, true, null, ['24h'], { v: '24h' }];
        const badFieldValues = ['', '   ', 123, 0, false, null, ['x'], { x: 1 }];

        const validAll = toNullableObj(validate({
          task_id: '  t-123  ',
          queue: 'q-main',
          status: 'DEAD',
          worker_id: ' w-1 ',
          business_id: 'biz-1',
          task_type: 'video.encode',
          range: '24h',
          start_time: '2026-01-01T00:00:00Z',
          end_time: '2026-01-02T00:00:00Z',
        }));

        const validRangeResults = validRanges.map((r) => validate({ range: r }).range ?? null);
        const invalidRangeResults = invalidRanges.map((r) => validate({ range: r }).range ?? null);

        const badFieldResults = {};
        for (const field of stringFields) {
          badFieldResults[field] = badFieldValues.map((val) => validate({ [field]: val })[field] ?? null);
        }

        const mixed = toNullableObj(validate({
          queue: 'q-keep',
          range: '99d',
          status: 500,
          worker_id: '  ',
        }));

        console.log(JSON.stringify({
          validAll,
          validRangeResults,
          invalidRangeResults,
          badFieldResults,
          mixed,
        }));
        """
    )

    assert res["validAll"] == {
        "task_id": "t-123",
        "queue": "q-main",
        "status": "DEAD",
        "worker_id": "w-1",
        "business_id": "biz-1",
        "task_type": "video.encode",
        "range": "24h",
        "start_time": "2026-01-01T00:00:00Z",
        "end_time": "2026-01-02T00:00:00Z",
    }
    assert res["validRangeResults"] == ["1h", "6h", "24h", "3d", "7d", "custom"]
    assert all(val is None for val in res["invalidRangeResults"])
    for field, results in res["badFieldResults"].items():
        assert all(val is None for val in results), f"Expected {field} to reject bad values: {results}"
    assert res["mixed"]["queue"] == "q-keep"
    assert res["mixed"]["range"] is None
    assert res["mixed"]["status"] is None
    assert res["mixed"]["worker_id"] is None


# ---------------------------------------------------------------------------
# F08: Submit Test Task Modal (`/tasks`) (`SubmitTaskDialog.tsx`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f08_tier2_submit_mutual_exclusion_and_recipients_without_task_type_422(app_bundle):
    _, client, _, _ = app_bundle

    for bad_body in (
        {"payload": {}},
        {"queue": "q1", "task_type": "t1", "payload": {}},
        {"queue": "q1", "recipient_services": ["s1"], "payload": {}},
        {"queue": "q1", "payload": {}, "extra_unknown": 1},
    ):
        resp = await client.post("/api/v1/tasks", json=bad_body)
        assert resp.status_code == 422, f"Expected 422 for {bad_body}, got {resp.status_code}"


async def test_f08_tier2_submit_numeric_bounds_priority_delay_retries_lease(app_bundle):
    _, client, _, _ = app_bundle

    for valid_body in (
        {"queue": "q-num", "priority": 0},
        {"queue": "q-num", "priority": 9},
        {"queue": "q-num", "delay_seconds": 0},
        {"queue": "q-num", "run_at_ms": 0},
        {"queue": "q-num", "max_retries": 0},
        {"queue": "q-num", "max_retries": 20},
        {"queue": "q-num", "lease_seconds": 1},
        {"queue": "q-num", "lease_seconds": 86400},
    ):
        resp = await client.post("/api/v1/tasks", json={"payload": {}, **valid_body})
        assert resp.status_code == 200, f"Expected 200 for {valid_body}, got {resp.text}"

    for invalid_body in (
        {"queue": "q-num", "priority": -1},
        {"queue": "q-num", "priority": 10},
        {"queue": "q-num", "delay_seconds": -1},
        {"queue": "q-num", "run_at_ms": -1},
        {"queue": "q-num", "max_retries": -1},
        {"queue": "q-num", "max_retries": 21},
        {"queue": "q-num", "lease_seconds": 0},
        {"queue": "q-num", "lease_seconds": 86401},
    ):
        resp = await client.post("/api/v1/tasks", json={"payload": {}, **invalid_body})
        assert resp.status_code == 422, f"Expected 422 for {invalid_body}, got {resp.status_code}"


async def test_f08_tier2_submit_string_length_and_payload_type_boundaries(app_bundle):
    _, client, _, _ = app_bundle

    ok_max = await client.post(
        "/api/v1/tasks",
        json={
            "queue": "q" * 64,
            "business_id": "b" * 64,
            "business_request_id": "r" * 128,
            "idempotency_key": "i" * 128,
            "payload": {},
        },
    )
    assert ok_max.status_code == 200

    for invalid_body in (
        {"queue": "", "payload": {}},
        {"queue": "q" * 65, "payload": {}},
        {"task_type": "", "payload": {}},
        {"task_type": "t" * 65, "payload": {}},
        {"queue": "q-str", "business_id": "", "payload": {}},
        {"queue": "q-str", "business_id": "b" * 65, "payload": {}},
        {"queue": "q-str", "business_request_id": "r" * 129, "payload": {}},
        {"queue": "q-str", "idempotency_key": "i" * 129, "payload": {}},
        {"queue": "q-str", "payload": []},
    ):
        resp = await client.post("/api/v1/tasks", json=invalid_body)
        assert resp.status_code == 422, f"Expected 422 for {invalid_body}, got {resp.status_code}"


async def test_f08_tier2_submit_forbidden_on_processing_queue_and_ungranted_recipient(app_bundle):
    app, client, _, _ = app_bundle

    await seed_service(app, "svc-ok")
    await seed_service(app, "svc-bad")
    await upsert_task_type(
        client,
        "biz-forb",
        "forb.type",
        queue="q-src-forb",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-ok",
                "step": "s1",
                "queue": "q-proc-shared",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )
    await create_subscription(
        client,
        business_id="biz-forb",
        task_type="forb.type",
        recipient_service="svc-ok",
        step="s2",
        queue="q-sub-only",
    )

    assert (
        await client.post("/api/v1/tasks", json={"queue": "q-proc-shared", "payload": {}})
    ).status_code == 403
    assert (
        await client.post("/api/v1/tasks", json={"queue": "q-sub-only", "payload": {}})
    ).status_code == 403
    assert (
        await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "forb.type",
                "business_id": "biz-forb",
                "recipient_services": ["svc-bad"],
                "payload": {},
            },
        )
    ).status_code == 403


async def test_f08_tier2_task_utils_parse_json_object_and_idempotency_queue_isolation(app_bundle):
    _, client, _, _ = app_bundle

    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/features/tasks/taskUtils.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);

        console.log(JSON.stringify({
          emptyTrue: mod.exports.parseJsonObject('', true),
          emptyFalse: mod.exports.parseJsonObject('', false),
          arr: mod.exports.parseJsonObject('[]', true),
          num: mod.exports.parseJsonObject('123', true),
          bad: mod.exports.parseJsonObject('{bad', true),
          obj: mod.exports.parseJsonObject('{"a": 1}', true),
        }));
        """
    )
    assert res["emptyTrue"] == {}
    assert res["emptyFalse"] is None
    assert res["arr"] is None
    assert res["num"] is None
    assert res["bad"] is None
    assert res["obj"] == {"a": 1}

    t1 = await submit_task(client, queue="q-i1", idempotency_key="shared-idem")
    t2 = await submit_task(client, queue="q-i2", idempotency_key="shared-idem")
    assert t1["deduplicated"] is False
    assert t2["deduplicated"] is False
    assert t1["task_id"] != t2["task_id"]


def test_f08_tier2_submit_dialog_enforces_all_client_bounds_and_mode_exclusivity():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/SubmitTaskDialog.tsx"))

    assert "if (mode === 'queue')" in stripped
    assert "req.queue = trimmedQueue" in stripped
    assert "req.task_type = trimmedTaskType" in stripped
    assert "parsedPriority < 0 || parsedPriority > 9" in stripped
    assert "parsedDelay < 0" in stripped
    assert "n < 0" in stripped
    assert "parsedMaxRetries < 0 || parsedMaxRetries > 20" in stripped
    assert "parsedLeaseSeconds < 1 ||" in stripped
    assert "parsedLeaseSeconds > 86400" in stripped
    assert "trimmedQueue.length > 64" in stripped
    assert "trimmedTaskType.length > 64" in stripped
    assert "trimmedBiz.length > 64" in stripped
    assert "trimmedBizReqId.length > 128" in stripped
    assert "trimmedIdempotency.length > 128" in stripped


# ---------------------------------------------------------------------------
# F09: 4-Tab Task Detail Drawer (`/tasks`, `/dlq`) (`TaskDetailDrawer.tsx`) — 6 tests
# ---------------------------------------------------------------------------


def test_f09_tier2_drawer_lazy_query_gating_and_404_handling():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))

    assert (
        "enabled: open && Boolean(effectiveTaskId) && isSourceTask && activeTab === 'artifacts'"
        in stripped
    )
    assert (
        "enabled: open && Boolean(effectiveTaskId) && isSourceTask && activeTab === 'deliveries'"
        in stripped
    )
    assert "isHttpStatus(artifactsQuery.error, 404)" in stripped
    assert "artifactsNotCompleted" in stripped
    assert "artifactsNotSource" in stripped
    assert "deliveriesNotSource" in stripped


async def test_f09_tier2_drawer_retry_button_gating_and_source_rerun_boundaries(app_bundle):
    app, client, _, _ = app_bundle

    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))
    assert "detail!.status === 'DEAD'" in stripped
    assert "detail!.status === 'SUCCEEDED' && detail!.task_kind === 'normal'" in stripped
    assert "canTaskRetry" in stripped

    normal = await complete_normal_task(app, client, queue="q-norm-rr", priority=8, batch_size=1)
    r_normal = await client.post(f"/api/v1/tasks/{normal['task_id']}/rerun", json={})
    assert r_normal.status_code == 404

    await _setup_source_pipeline(
        app,
        client,
        biz="biz-sr",
        task_type="sr.type",
        src_queue="q-sr-src",
        proc_queue="q-sr-proc",
        recipient_service="sr-rec",
        step="s1",
    )
    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="sr.type",
        business_id="biz-sr",
        priority=8,
        batch_size=1,
    )
    src_id = seeded["task_id"]

    for bad_body in (
        {"idempotency_key": "k" * 129},
        {"priority": 10},
        {"delay_seconds": -1},
    ):
        assert (await client.post(f"/api/v1/tasks/{src_id}/rerun", json=bad_body)).status_code == 422

    delayed = await client.post(
        f"/api/v1/tasks/{src_id}/rerun",
        json={"delay_seconds": 60, "priority": 7},
    )
    assert delayed.status_code == 200
    child_id = delayed.json()["task_id"]
    assert delayed.json()["status"] == "DELAYED"

    child_detail = await client.get(f"/api/v1/tasks/{child_id}")
    assert child_detail.status_code == 200
    assert child_detail.json()["parent_task_id"] == src_id


def test_f09_tier2_drawer_step_rerun_410_guidance_and_idempotency_validation():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))

    assert "if (!trimmedKey || trimmedKey.length > 128)" in stripped
    assert "tasks.drawer.idempotencyKeyRequired" in stripped
    assert "parsed.status === 410" in stripped
    assert "parsed.code === 'ARTIFACT_EXPIRED'" in stripped
    assert "parsed.code === 'ARTIFACT_DELETED'" in stripped
    assert "artifactGoneGuidance" in stripped
    assert "stepRerunError.isArtifactGone" in stripped


def test_f09_tier2_status_badge_normalization_and_unknown_fallback():
    stripped = strip_ts_comments(read_frontend_file("src/components/common/StatusBadge.tsx"))

    assert "status.toUpperCase()" in stripped
    for st in (
        "PENDING",
        "READY",
        "DELAYED",
        "RUNNING",
        "SUCCEEDED",
        "DELIVERED",
        "DISPATCHED",
        "KAFKA_PUBLISHED",
        "PENDING_DISPATCH",
        "DEAD",
        "FAILED",
        "RETRY",
        "SKIPPED",
        "UNKNOWN",
    ):
        assert f"{st}:" in stripped
    assert "'border-border bg-secondary text-secondary-foreground'" in stripped


def test_f09_tier2_receipt_field_readers_and_time_display_zero_vs_null():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');

        const utilsSrc = fs.readFileSync(path.join(process.cwd(), 'src/features/tasks/taskUtils.ts'), 'utf8');
        const timeSrc = fs.readFileSync(path.join(process.cwd(), 'src/lib/time.ts'), 'utf8');

        const transpile = (src) => ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const utilsMod = { exports: {} };
        new Function('exports', 'require', 'module', transpile(utilsSrc))(utilsMod.exports, require, utilsMod);

        const timeMod = { exports: {} };
        new Function('exports', 'require', 'module', transpile(timeSrc))(timeMod.exports, require, timeMod);

        console.log(JSON.stringify({
          strEmpty: utilsMod.exports.readStringField({ a: '' }, 'a'),
          strSpace: utilsMod.exports.readStringField({ a: '   ' }, 'a'),
          strNum: utilsMod.exports.readStringField({ a: 123 }, 'a'),
          strOk: utilsMod.exports.readStringField({ a: 'ok' }, 'a'),
          numZero: utilsMod.exports.readNumberField({ n: 0 }, 'n'),
          numNaN: utilsMod.exports.readNumberField({ n: NaN }, 'n'),
          numInf: utilsMod.exports.readNumberField({ n: Infinity }, 'n'),
          boolFalse: utilsMod.exports.readBooleanField({ b: false }, 'b'),
          boolStr: utilsMod.exports.readBooleanField({ b: 'false' }, 'b'),
          timeNull: timeMod.exports.formatTime(null, 'utc'),
          timeUndef: timeMod.exports.formatTime(undefined, 'utc'),
          timeEmpty: timeMod.exports.formatTime('', 'utc'),
          timeZero: timeMod.exports.formatTime(0, 'utc'),
        }));
        """
    )
    assert res["strEmpty"] is None
    assert res["strSpace"] is None
    assert res["strNum"] is None
    assert res["strOk"] == "ok"
    assert res["numZero"] == 0
    assert res["numNaN"] is None
    assert res["numInf"] is None
    assert res["boolFalse"] is False
    assert res["boolStr"] is None
    assert res["timeNull"] == "-"
    assert res["timeUndef"] == "-"
    assert res["timeEmpty"] == "-"
    assert res["timeZero"] == "1970-01-01 00:00:00 UTC"


def test_f09_tier2_drawer_navigation_history_stack_and_null_target_guard():
    stripped = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))

    assert "if (!trimmed || trimmed === effectiveTaskId) return" in stripped
    assert "setHistoryStack((prev) => [...prev, effectiveTaskId])" in stripped
    assert "setActiveTab('overview')" in stripped
    assert "if (historyStack.length === 0) return" in stripped
    assert "if (!targetId) return <span className=\"text-muted-foreground\">-</span>" in stripped


# ---------------------------------------------------------------------------
# F10: Dead Letter Queue (`/dlq`) (`DlqPage.tsx`) — 5 tests
# ---------------------------------------------------------------------------


def test_f10_tier2_dlq_top_n_client_validation_1_to_500():
    stripped = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))

    assert "!Number.isInteger(parsed) || parsed < 1 || parsed > 500" in stripped
    assert "setTopNError(t('dlq.actions.invalidLimit'))" in stripped
    assert 'id="dlq-top-n"' in stripped
    assert "min={1}" in stripped
    assert "max={500}" in stripped


def test_f10_tier2_dlq_selection_pruning_queue_switch_reset_and_empty_guard():
    stripped = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))

    assert "disabled={selectedIds.length === 0 || retryMutation.isPending}" in stripped
    assert "disabled={dlqItems.length === 0 || retryMutation.isPending}" in stripped
    assert "const validIds = new Set(items.map((item) => item.task_id))" in stripped
    assert "setRowSelection((prev) =>" in stripped
    assert "setRowSelection({})" in stripped


def test_f10_tier2_dlq_fallback_queue_tabs_without_monitor_and_permission_gating():
    stripped = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))

    assert "if (!canRead)" in stripped
    assert "dlq.noPermissionTitle" in stripped
    assert "getGrantQueues(identity, ['dlq_read'])" in stripped
    assert "(!canMonitor || hasWildcardDlqRead)" in stripped
    assert "disabled={!canRetry}" in stripped
    assert "{canRetry && selectedQueue && (" in stripped


def test_f10_tier2_dlq_missing_or_empty_receipt_fields_handled_safely():
    stripped = strip_ts_comments(read_frontend_file("src/features/dlq/DlqPage.tsx"))

    assert "readStringField(row.original.receipt, 'error_code')" in stripped
    assert "readStringField(row.original.receipt, 'error_message')" in stripped
    assert "const msg = readStringField(row.original.receipt, 'error_message')" in stripped


async def test_f10_tier2_dlq_batch_retry_partial_409_tolerance_and_count_refresh(app_bundle):
    app, client, _, _ = app_bundle

    t1 = (await send_task_to_dlq(app, client, queue="q-dlq-part", priority=8, batch_size=1))[
        "task_id"
    ]
    t2 = (await send_task_to_dlq(app, client, queue="q-dlq-part", priority=8, batch_size=1))[
        "task_id"
    ]

    assert (await client.get("/api/v1/queues/q-dlq-part/stats")).json()["dlq_count"] == 2

    r1 = await client.post("/api/v1/dlq/q-dlq-part/retry", json={"task_ids": [t1]})
    assert r1.status_code == 200
    assert [x["task_id"] for x in r1.json()] == [t1]
    assert (await client.get("/api/v1/queues/q-dlq-part/stats")).json()["dlq_count"] == 1

    # Re-retrying already-retried t1 yields 409
    r_dup = await client.post("/api/v1/dlq/q-dlq-part/retry", json={"task_ids": [t1]})
    assert r_dup.status_code == 409

    r2 = await client.post("/api/v1/dlq/q-dlq-part/retry", json={"limit": 10})
    assert r2.status_code == 200
    assert [x["task_id"] for x in r2.json()] == [t2]
    assert (await client.get("/api/v1/queues/q-dlq-part/stats")).json()["dlq_count"] == 0

    r_empty = await client.post("/api/v1/dlq/q-dlq-part/retry", json={"limit": 10})
    assert r_empty.status_code == 200
    assert r_empty.json() == []


# ---------------------------------------------------------------------------
# F11: Queues Monitor (`/queues`) (`QueuesPage.tsx`) — 5 tests
# ---------------------------------------------------------------------------


def test_f11_tier2_queues_page_case_insensitive_search_and_empty_state():
    stripped = strip_ts_comments(read_frontend_file("src/features/queues/QueuesPage.tsx"))

    assert "searchText.trim().toLowerCase()" in stripped
    assert "item.queue.toLowerCase().includes(query)" in stripped
    assert "setSearchText('')" in stripped
    assert "queues.clearSearch" in stripped
    assert "emptyText={t('queues.empty')}" in stripped


def test_f11_tier2_queues_page_monitor_gating_and_error_retry_banner():
    stripped = strip_ts_comments(read_frontend_file("src/features/queues/QueuesPage.tsx"))

    assert "enabled: canMonitor" in stripped
    assert "if (!canMonitor)" in stripped
    assert "queues.noPermissionTitle" in stripped
    assert "queuesQuery.isError" in stripped
    assert "queues.errorBanner" in stripped
    assert "queuesQuery.refetch()" in stripped


async def test_f11_tier2_queues_multi_grant_scoped_monitor_isolation(app_bundle):
    app, client, _, _ = app_bundle

    _, sub_a = await seed_service(
        app,
        "s-q1a",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q1"), Grant("submit", "biz-a", "q3")],
    )
    _, sub_b = await seed_service(
        app,
        "s-q1b",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "q1"), Grant("submit", "biz-b", "q2")],
    )
    _, sub_c = await seed_service(
        app,
        "s-q2c",
        business="biz-c",
        grants=[Grant("submit", "biz-c", "q2")],
    )
    _, multi_mon = await seed_service(
        app,
        "multi-mon",
        grants=[Grant("monitor", "biz-a", "q1"), Grant("monitor", "biz-b", "q2")],
    )

    await submit_task(client, headers=sub_a, queue="q1")
    await submit_task(client, headers=sub_b, queue="q1")
    await submit_task(client, headers=sub_b, queue="q2")
    await submit_task(client, headers=sub_c, queue="q2")
    await submit_task(client, headers=sub_a, queue="q3")

    listed = await client.get("/api/v1/queues", headers=multi_mon)
    assert listed.status_code == 200
    rows = listed.json()
    assert [(r["queue"], r["ready_count"]) for r in rows] == [("q1", 1), ("q2", 1)]

    assert (await client.get("/api/v1/queues/q3/stats", headers=multi_mon)).status_code == 403


async def test_f11_tier2_queues_discovery_aggregates_cron_and_task_type_queues_with_zero_tasks(
    app_bundle,
):
    _, client, _, _ = app_bundle

    await create_cron_job(client, name="cron-only-q", queue="q-cron-only")
    await upsert_task_type(
        client,
        "biz-tt-only",
        "tt.only",
        queue="q-tt-only",
        delivery_enabled=False,
    )

    resp = await client.get("/api/v1/queues")
    assert resp.status_code == 200
    assert resp.json() == [
        {
            "queue": "q-cron-only",
            "ready_count": 0,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        },
        {
            "queue": "q-tt-only",
            "ready_count": 0,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        },
    ]


def test_f11_tier2_queues_jump_links_preserve_queue_query_param():
    queues_src = strip_ts_comments(read_frontend_file("src/features/queues/QueuesPage.tsx"))

    assert '<Link to="/tasks" search={{ queue: row.original.queue }}>' in queues_src
    assert '<Link to="/dlq" search={{ queue: row.original.queue }}>' in queues_src

    res = _run_router_validate_search_in_node(
        """
        const tasksValidate = routesByPath['/tasks'].validateSearch;
        const dlqValidate = routesByPath['/dlq'].validateSearch;

        const validInputs = ['q-main', 'emails.high_priority:1', '  q-trimmed  '];
        const invalidInputs = ['', '   ', 123, false, null, ['q-main'], { queue: 'q-main' }];

        console.log(JSON.stringify({
          tasksValid: validInputs.map((q) => tasksValidate({ queue: q }).queue ?? null),
          dlqValid: validInputs.map((q) => dlqValidate({ queue: q }).queue ?? null),
          tasksInvalid: invalidInputs.map((q) => tasksValidate({ queue: q }).queue ?? null),
          dlqInvalid: invalidInputs.map((q) => dlqValidate({ queue: q }).queue ?? null),
          tasksEmpty: toNullableObj(tasksValidate({})).queue,
          dlqEmpty: toNullableObj(dlqValidate({})).queue,
        }));
        """
    )

    expected_valid = ["q-main", "emails.high_priority:1", "q-trimmed"]
    assert res["tasksValid"] == expected_valid
    assert res["dlqValid"] == expected_valid
    assert all(val is None for val in res["tasksInvalid"])
    assert all(val is None for val in res["dlqInvalid"])
    assert res["tasksEmpty"] is None
    assert res["dlqEmpty"] is None


# ---------------------------------------------------------------------------
# F12: Workers Monitor (`/workers`) (`WorkersPage.tsx`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f12_tier2_workers_denies_all_non_admin_grants_combined(app_bundle):
    app, client, _, _ = app_bundle

    all_ops = (
        "monitor",
        "pull",
        "task_read",
        "task_retry",
        "task_rerun",
        "dlq_read",
        "dlq_retry",
        "cron_read",
        "cron_manage",
        "metrics",
    )
    _, non_admin = await seed_service(
        app,
        "super-non-admin",
        grants=[Grant(op) for op in all_ops],
        administrator=False,
    )

    resp = await client.get("/api/v1/admin/workers", headers=non_admin)
    assert resp.status_code == 403


def test_f12_tier2_workers_page_strict_admin_gating_and_no_empty_select_value():
    stripped = strip_ts_comments(read_frontend_file("src/features/workers/WorkersPage.tsx"))

    assert stripped.count("enabled: admin") >= 2
    assert "if (!admin)" in stripped
    assert "workers.noPermissionTitle" in stripped
    assert "const ALL_QUEUES_VALUE = '__all__'" in stripped
    assert '<SelectItem value="">' not in stripped


def test_f12_tier2_workers_page_preserves_seen_queues_across_empty_filter_results():
    stripped = strip_ts_comments(read_frontend_file("src/features/workers/WorkersPage.tsx"))

    assert "seenWorkerQueues" in stripped
    assert "if (!workers || workers.length === 0) return" in stripped
    assert "const set = new Set<string>(seenWorkerQueues)" in stripped
    assert "if (queueFilter !== ALL_QUEUES_VALUE)" in stripped
    assert "set.add(queueFilter)" in stripped


def test_f12_tier2_workers_page_trims_service_filter_and_handles_null_ip():
    stripped = strip_ts_comments(read_frontend_file("src/features/workers/WorkersPage.tsx"))

    assert "setDebouncedService(serviceInput.trim())" in stripped
    assert "e.key === 'Enter'" in stripped
    assert "handleClearFilters" in stripped
    assert "setQueueFilter(ALL_QUEUES_VALUE)" in stripped
    assert "row.original.last_seen_ip || '-'" in stripped


async def test_f12_tier2_workers_same_worker_multi_queue_heartbeat_updates_max_last_seen(
    app_bundle,
):
    app, client, _, _ = app_bundle

    _, w_headers = await seed_service(
        app,
        "svc-m",
        grants=[Grant("pull", queue="q-1"), Grant("pull", queue="q-2")],
    )
    await register_worker_heartbeat(client, queue="q-1", worker_id="w-m", headers=w_headers)
    first_resp = (await client.get("/api/v1/admin/workers")).json()
    first_seen = first_resp["workers"][0]["last_seen_at"]

    await register_worker_heartbeat(client, queue="q-2", worker_id="w-m", headers=w_headers)
    second_resp = (await client.get("/api/v1/admin/workers")).json()
    assert second_resp["online_count"] == 1
    assert second_resp["workers"][0]["queues"] == ["q-1", "q-2"]
    assert second_resp["workers"][0]["last_seen_at"] >= first_seen
