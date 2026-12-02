import asyncio

from app.core.access import Grant
from tests.conftest import seed_service


async def test_autonomous_feed_emit_and_parallel_etl_qa_fanout(app_bundle):
    app, client, _, _ = app_bundle

    # Register event_type without any collection queue
    assert (
        await client.put(
            "/api/v1/admin/event-types/feeds/feed.raw",
            json={"enabled": True},
        )
    ).status_code == 200

    _, collector_headers = await seed_service(
        app,
        "feed-collector",
        business="feeds",
        grants=[Grant("event_emit", "feeds", "", "feed.raw"), Grant("task_read", "feeds")],
    )
    _, etl_headers = await seed_service(app, "etl-svc", business="feeds")
    _, qa_headers = await seed_service(app, "qa-svc", business="feeds")

    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "feeds",
                "event_type": "feed.raw",
                "recipient_service": "etl-svc",
                "step": "clean",
                "queue": "feed.etl",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "feeds",
                "event_type": "feed.raw",
                "recipient_service": "qa-svc",
                "step": "inspect",
                "queue": "feed.qa",
            },
        )
    ).status_code == 201

    # Autonomous single emit
    ev_resp = await client.post(
        "/api/v1/events",
        headers=collector_headers,
        json={
            "event_type": "feed.raw",
            "idempotency_key": "item-100",
            "summary": {"item_id": "100", "platform": "app"},
            "artifacts": [{"storage": "oss", "uri": "oss://raw/100.json"}],
        },
    )
    assert ev_resp.status_code == 200
    ev_data = ev_resp.json()
    assert ev_data["dispatch_count"] == 2
    assert ev_data["depth"] == 0
    assert ev_data["deduplicated"] is False
    ev_id = ev_data["event_id"]

    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    # Both ETL and QA pull the same raw event independently
    etl_t = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=etl_headers,
            json={"queue": "feed.etl", "worker_id": "etl-1"},
        )
    ).json()["tasks"][0]
    qa_t = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=qa_headers,
            json={"queue": "feed.qa", "worker_id": "qa-1"},
        )
    ).json()["tasks"][0]

    assert etl_t["trigger_event_id"] == ev_id
    assert qa_t["trigger_event_id"] == ev_id
    assert etl_t["trace_id"] == qa_t["trace_id"] == ev_data["trace_id"]
    assert etl_t["depth"] == qa_t["depth"] == 1
    assert etl_t["artifacts"][0]["uri"] == "oss://raw/100.json"
    assert qa_t["artifacts"][0]["uri"] == "oss://raw/100.json"

    # Single-step rerun on autonomous event works identically
    rerun_resp = await client.post(
        f"/api/v1/events/{ev_id}/deliveries/etl-svc/clean/rerun",
        json={"idempotency_key": "rerun-auto-1"},
    )
    assert rerun_resp.status_code == 200
    assert rerun_resp.json()["event_id"] == ev_id
    assert rerun_resp.json()["deduplicated"] is False


async def test_event_idempotency_and_conflict_detection(app_bundle):
    app, client, _, _ = app_bundle

    assert (
        await client.put("/api/v1/admin/event-types/feeds/feed.raw", json={"enabled": True})
    ).status_code == 200
    _, headers = await seed_service(
        app,
        "feed-col",
        business="feeds",
        grants=[Grant("event_emit", "feeds", "", "feed.raw")],
    )

    body = {
        "event_type": "feed.raw",
        "idempotency_key": "dup-key-1",
        "summary": {"v": 1},
    }
    r1 = await client.post("/api/v1/events", headers=headers, json=body)
    assert r1.status_code == 200
    assert r1.json()["deduplicated"] is False

    r2 = await client.post("/api/v1/events", headers=headers, json=body)
    assert r2.status_code == 200
    assert r2.json()["deduplicated"] is True
    assert r2.json()["event_id"] == r1.json()["event_id"]

    # Content mismatch for same idempotency_key -> 409
    r_conflict = await client.post(
        "/api/v1/events",
        headers=headers,
        json={"event_type": "feed.raw", "idempotency_key": "dup-key-1", "summary": {"v": 2}},
    )
    assert r_conflict.status_code == 409

    # Intra-batch content mismatch -> 409
    r_batch_conflict = await client.post(
        "/api/v1/events/batch",
        headers=headers,
        json={
            "events": [
                {"event_type": "feed.raw", "idempotency_key": "intra-1", "summary": {"v": 1}},
                {"event_type": "feed.raw", "idempotency_key": "intra-1", "summary": {"v": 2}},
            ]
        },
    )
    assert r_batch_conflict.status_code == 409


async def test_multihop_dag_trace_and_max_event_depth_cycle_protection(app_bundle):
    app, client, _, _ = app_bundle
    app.state.settings.max_event_depth = 2

    for et in ("feed.raw", "feed.cleaned", "feed.final"):
        assert (
            await client.put(f"/api/v1/admin/event-types/dag/{et}", json={"enabled": True})
        ).status_code == 200

    _, col_headers = await seed_service(
        app,
        "dag-col",
        business="dag",
        grants=[Grant("event_emit", "dag", "", "feed.raw"), Grant("task_read", "dag")],
    )
    _, etl_headers = await seed_service(
        app,
        "dag-etl",
        business="dag",
        grants=[Grant("event_emit", "dag", "", "feed.cleaned")],
    )
    _, qa_headers = await seed_service(
        app,
        "dag-qa",
        business="dag",
        grants=[Grant("event_emit", "dag", "", "feed.final")],
    )
    await seed_service(app, "dag-feat", business="dag")

    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "dag",
                "event_type": "feed.raw",
                "recipient_service": "dag-etl",
                "step": "clean",
                "queue": "dag.etl",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "dag",
                "event_type": "feed.cleaned",
                "recipient_service": "dag-qa",
                "step": "qa",
                "queue": "dag.qa",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "dag",
                "event_type": "feed.cleaned",
                "recipient_service": "dag-feat",
                "step": "feature",
                "queue": "dag.feat",
            },
        )
    ).status_code == 201

    # Hop 0: autonomous feed.raw (depth=0)
    e0 = (
        await client.post(
            "/api/v1/events",
            headers=col_headers,
            json={"event_type": "feed.raw", "summary": {"raw": 1}},
        )
    ).json()
    trace_id = e0["trace_id"]
    assert await app.state.delivery_dispatcher.dispatch_once() == 1

    # Hop 1: ETL pulls task (depth=1) and ACKs with emit_event(feed.cleaned)
    etl_t = (
        await client.post(
            "/api/v1/tasks/pull", headers=etl_headers, json={"queue": "dag.etl", "worker_id": "e1"}
        )
    ).json()["tasks"][0]
    assert etl_t["depth"] == 1
    ack_etl = await client.post(
        f"/api/v1/tasks/{etl_t['task_id']}/ack",
        headers=etl_headers,
        json={
            "queue": "dag.etl",
            "worker_id": "e1",
            "lease_generation": etl_t["lease_generation"],
            "emit_event": {
                "event_type": "feed.cleaned",
                "summary": {"cleaned": True},
            },
        },
    )
    assert ack_etl.status_code == 200
    assert ack_etl.json()["trace_id"] == trace_id
    assert ack_etl.json()["dispatch_count"] == 2
    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    # Hop 2: QA pulls task (depth=2 == max_event_depth) -> trying to emit_event returns 422!
    qa_t = (
        await client.post(
            "/api/v1/tasks/pull", headers=qa_headers, json={"queue": "dag.qa", "worker_id": "q1"}
        )
    ).json()["tasks"][0]
    assert qa_t["depth"] == 2
    blocked_ack = await client.post(
        f"/api/v1/tasks/{qa_t['task_id']}/ack",
        headers=qa_headers,
        json={
            "queue": "dag.qa",
            "worker_id": "q1",
            "lease_generation": qa_t["lease_generation"],
            "emit_event": {"event_type": "feed.final", "summary": {}},
        },
    )
    assert blocked_ack.status_code == 422

    # Terminal ACK without emit_event succeeds at depth=2
    ok_ack = await client.post(
        f"/api/v1/tasks/{qa_t['task_id']}/ack",
        headers=qa_headers,
        json={
            "queue": "dag.qa",
            "worker_id": "q1",
            "lease_generation": qa_t["lease_generation"],
            "receipt": {"qa_pass": True},
        },
    )
    assert ok_ack.status_code == 200

    # Verify GET /api/v1/traces/{trace_id} shows full multi-hop lineage
    trace_resp = await client.get(f"/api/v1/traces/{trace_id}", headers=col_headers)
    assert trace_resp.status_code == 200
    trace_data = trace_resp.json()
    assert trace_data["trace_id"] == trace_id
    assert [e["event_type"] for e in trace_data["events"]] == ["feed.raw", "feed.cleaned"]
    assert len(trace_data["tasks"]) == 3
    assert len(trace_data["dispatches"]) == 3


async def test_concurrent_batch_emit_and_ack(app_bundle):
    app, client, _, _ = app_bundle

    assert (
        await client.put("/api/v1/admin/event-types/conc/batch.ev", json={"enabled": True})
    ).status_code == 200
    _, headers = await seed_service(
        app,
        "conc-svc",
        business="conc",
        grants=[
            Grant("event_emit", "conc", "", "batch.ev"),
            Grant("submit", "conc", "conc_q"),
            Grant("pull", "conc", "conc_q"),
        ],
    )

    batch_payload = {
        "events": [
            {"event_type": "batch.ev", "summary": {"i": i}} for i in range(10)
        ]
    }
    emit_resps = await asyncio.gather(
        *(client.post("/api/v1/events/batch", headers=headers, json=batch_payload) for _ in range(4))
    )
    assert all(r.status_code == 200 for r in emit_resps)

    # Concurrent standalone tasks ACK emitting events
    sub_resps = await asyncio.gather(
        *(
            client.post("/api/v1/tasks", headers=headers, json={"queue": "conc_q", "payload": {"i": i}})
            for i in range(5)
        )
    )
    assert all(r.status_code == 200 for r in sub_resps)
    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=headers,
            json={"queue": "conc_q", "worker_id": "w-conc", "batch_size": 10},
        )
    ).json()["tasks"]
    assert len(pulled) == 5

    ack_resps = await asyncio.gather(
        *(
            client.post(
                f"/api/v1/tasks/{t['task_id']}/ack",
                headers=headers,
                json={
                    "queue": "conc_q",
                    "worker_id": "w-conc",
                    "lease_generation": t["lease_generation"],
                    "emit_event": {"event_type": "batch.ev", "summary": {"from": t["task_id"]}},
                },
            )
            for t in pulled
        )
    )
    assert all(r.status_code == 200 and r.json()["event_id"] is not None for r in ack_resps)
