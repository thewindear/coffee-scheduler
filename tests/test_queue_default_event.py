import httpx
from coffee_scheduler_worker import SchedulerClient, TaskResult, Worker

from app.core.access import Grant
from tests.conftest import seed_service


async def _setup_event_and_subs(client):
    assert (
        await client.put(
            "/api/v1/admin/event-types/amz/crawl.done",
            json={"enabled": True},
        )
    ).status_code == 200
    assert (
        await client.put(
            "/api/v1/admin/event-types/amz/crawl.override",
            json={"enabled": True},
        )
    ).status_code == 200


async def test_queue_binding_admin_validations_and_relations(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_event_and_subs(client)

    _, crawler_headers = await seed_service(
        app,
        "crawler-svc",
        business="amz",
        grants=[Grant("pull", "amz", "amz.crawl")],
    )
    _, downstream_headers = await seed_service(app, "etl-svc", business="amz")
    _, kafka_headers = await seed_service(app, "bi-svc", business="amz")
    assert crawler_headers and downstream_headers and kafka_headers

    # Missing business_id -> 400
    resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "amz.bad", "default_event_type": "crawl.done"},
    )
    assert resp.status_code == 400

    # Non-existent event_type -> 404
    resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "amz.bad", "business_id": "amz", "default_event_type": "missing.evt"},
    )
    assert resp.status_code == 404

    # Open both queue and kafka subscriptions on crawl.done
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "amz",
                "event_type": "crawl.done",
                "recipient_service": "etl-svc",
                "step": "parse",
                "delivery_mode": "queue",
                "queue": "amz.etl",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "amz",
                "event_type": "crawl.done",
                "recipient_service": "bi-svc",
                "step": "stream",
                "delivery_mode": "kafka",
            },
        )
    ).status_code == 201

    # Direct self-loop when creating queue bound to crawl.done -> 409
    self_loop_resp = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "amz.etl",
            "business_id": "amz",
            "default_event_type": "crawl.done",
        },
    )
    assert self_loop_resp.status_code == 409

    # Valid queue binding returns delivery_modes and missing_event_emit_services warning
    create_resp = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "amz.crawl",
            "business_id": "amz",
            "default_event_type": "crawl.done",
        },
    )
    assert create_resp.status_code == 201
    data = create_resp.json()
    assert data["default_event_type"] == "crawl.done"
    assert data["default_event_delivery_modes"] == ["kafka", "queue"]
    assert data["missing_event_emit_services"] == ["crawler-svc"]

    # Direct self-loop from subscription side -> 409
    sub_loop_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "crawl.done",
            "recipient_service": "etl-svc",
            "step": "loopback",
            "delivery_mode": "queue",
            "queue": "amz.crawl",
        },
    )
    assert sub_loop_resp.status_code == 409

    # EventTypes API returns bound_queues & delivery_modes
    et_resp = await client.get("/api/v1/admin/event-types/amz/crawl.done")
    assert et_resp.status_code == 200
    et_data = et_resp.json()
    assert et_data["bound_queues"] == ["amz.crawl"]
    assert et_data["delivery_modes"] == ["kafka", "queue"]

    # Clearing business_id without clearing default_event_type -> 400
    clear_biz_resp = await client.patch(
        "/api/v1/admin/queues/amz.crawl",
        json={"business_id": None},
    )
    assert clear_biz_resp.status_code == 400

    # Delete event_type while bound to queue (even with no subscriptions) -> 409
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.crawl2",
                "business_id": "amz",
                "default_event_type": "crawl.override",
            },
        )
    ).status_code == 201
    del_et_resp = await client.delete("/api/v1/admin/event-types/amz/crawl.override")
    assert del_et_resp.status_code == 409

    # Unbind then delete succeeds
    assert (
        await client.patch(
            "/api/v1/admin/queues/amz.crawl2",
            json={"default_event_type": None},
        )
    ).status_code == 200
    assert (await client.delete("/api/v1/admin/event-types/amz/crawl.override")).status_code == 200


async def test_ack_auto_emit_override_suppress_rbac_disabled_and_replay(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_event_and_subs(client)

    _, submitter_headers = await seed_service(
        app, "submitter-svc", business="amz", grants=[Grant("submit", "amz")]
    )
    _, pull_only_headers = await seed_service(
        app,
        "pull-only-svc",
        business="amz",
        grants=[Grant("pull", "amz", "amz.crawl")],
    )
    _, crawler_headers = await seed_service(
        app,
        "crawler-svc",
        business="amz",
        grants=[
            Grant("pull", "amz", "amz.crawl"),
            Grant("event_emit", "amz", "", "crawl.done"),
            Grant("event_emit", "amz", "", "crawl.override"),
        ],
    )
    _, etl_headers = await seed_service(app, "etl-svc", business="amz")
    _, bi_headers = await seed_service(app, "bi-svc", business="amz")
    assert etl_headers and bi_headers

    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "amz",
                "event_type": "crawl.done",
                "recipient_service": "etl-svc",
                "step": "parse",
                "delivery_mode": "queue",
                "queue": "amz.etl",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "amz",
                "event_type": "crawl.done",
                "recipient_service": "bi-svc",
                "step": "stream",
                "delivery_mode": "kafka",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.crawl",
                "business_id": "amz",
                "default_event_type": "crawl.done",
            },
        )
    ).status_code == 201

    # 1. Strict RBAC: pull-only service gets 403 on auto-emit ACK
    sub_1 = await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "u1"}},
    )
    assert sub_1.status_code == 200
    task_1 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=pull_only_headers,
            json={"queue": "amz.crawl", "worker_id": "w-bad", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_403 = await client.post(
        f"/api/v1/tasks/{task_1['task_id']}/ack",
        headers=pull_only_headers,
        json={
            "queue": "amz.crawl",
            "worker_id": "w-bad",
            "lease_generation": task_1["lease_generation"],
            "summary": {"ok": True},
        },
    )
    assert ack_403.status_code == 403

    # 2. Normal auto-emit ACK with receipt fallback & business_request_id
    sub_2 = await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "u2"}},
    )
    assert sub_2.status_code == 200
    task_2 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w-1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_payload_2 = {
        "queue": "amz.crawl",
        "worker_id": "w-1",
        "lease_generation": task_2["lease_generation"],
        "receipt": {"count": 42},
        "artifacts": [{"storage": "oss", "uri": "oss://crawl/u2.json"}],
        "business_request_id": "req-u2",
    }
    ack_2 = await client.post(
        f"/api/v1/tasks/{task_2['task_id']}/ack",
        headers=crawler_headers,
        json=ack_payload_2,
    )
    assert ack_2.status_code == 200
    ack_2_data = ack_2.json()
    assert ack_2_data["event_id"] is not None
    assert ack_2_data["dispatch_count"] == 2

    ev_2 = (
        await client.get(f"/api/v1/events/{ack_2_data['event_id']}")
    ).json()
    assert ev_2["event_type"] == "crawl.done"
    assert ev_2["summary"] == {"count": 42}
    assert ev_2["business_request_id"] == "req-u2"
    assert len(ev_2["artifacts"]) == 1

    # Unbind queue default event, then replay ACK 2 -> must succeed with replayed=True (no 409)
    assert (
        await client.patch(
            "/api/v1/admin/queues/amz.crawl",
            json={"default_event_type": None},
        )
    ).status_code == 200
    replay_2 = await client.post(
        f"/api/v1/tasks/{task_2['task_id']}/ack",
        headers=crawler_headers,
        json=ack_payload_2,
    )
    assert replay_2.status_code == 200
    assert replay_2.json()["replayed"] is True
    assert replay_2.json()["event_id"] == ack_2_data["event_id"]

    # Re-bind queue default event
    assert (
        await client.patch(
            "/api/v1/admin/queues/amz.crawl",
            json={"default_event_type": "crawl.done"},
        )
    ).status_code == 200

    # 3. Explicit emit_event overrides default_event_type
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "u3"}},
    )
    task_3 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w-1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_3 = await client.post(
        f"/api/v1/tasks/{task_3['task_id']}/ack",
        headers=crawler_headers,
        json={
            "queue": "amz.crawl",
            "worker_id": "w-1",
            "lease_generation": task_3["lease_generation"],
            "emit_event": {"event_type": "crawl.override", "summary": {"override": True}},
        },
    )
    assert ack_3.status_code == 200
    ev_3 = (
        await client.get(f"/api/v1/events/{ack_3.json()['event_id']}")
    ).json()
    assert ev_3["event_type"] == "crawl.override"

    # 4. suppress_default_event=True skips auto-emit
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "u4"}},
    )
    task_4 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w-1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_4 = await client.post(
        f"/api/v1/tasks/{task_4['task_id']}/ack",
        headers=crawler_headers,
        json={
            "queue": "amz.crawl",
            "worker_id": "w-1",
            "lease_generation": task_4["lease_generation"],
            "summary": {"empty": True},
            "suppress_default_event": True,
        },
    )
    assert ack_4.status_code == 200
    assert ack_4.json()["event_id"] is None
    assert ack_4.json()["dispatch_count"] == 0

    # 5. Disabled EventType gracefully skips auto-emit and replays cleanly
    assert (
        await client.put(
            "/api/v1/admin/event-types/amz/crawl.done",
            json={"enabled": False},
        )
    ).status_code == 200
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "u5"}},
    )
    task_5 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w-1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_payload_5 = {
        "queue": "amz.crawl",
        "worker_id": "w-1",
        "lease_generation": task_5["lease_generation"],
        "summary": {"rows": 5},
    }
    ack_5 = await client.post(
        f"/api/v1/tasks/{task_5['task_id']}/ack",
        headers=crawler_headers,
        json=ack_payload_5,
    )
    assert ack_5.status_code == 200
    assert ack_5.json()["event_id"] is None
    assert ack_5.json()["dispatch_count"] == 0

    replay_5 = await client.post(
        f"/api/v1/tasks/{task_5['task_id']}/ack",
        headers=crawler_headers,
        json=ack_payload_5,
    )
    assert replay_5.status_code == 200
    assert replay_5.json()["replayed"] is True
    assert replay_5.json()["event_id"] is None


async def test_sdk_task_result_with_worker(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_event_and_subs(client)

    _, submitter_headers = await seed_service(
        app, "submitter-svc", business="amz", grants=[Grant("submit", "amz")]
    )
    _, crawler_headers = await seed_service(
        app,
        "crawler-svc",
        business="amz",
        grants=[
            Grant("pull", "amz", "amz.crawl"),
            Grant("event_emit", "amz", "", "crawl.done"),
        ],
    )
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.crawl",
                "business_id": "amz",
                "default_event_type": "crawl.done",
            },
        )
    ).status_code == 201

    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"mode": "emit"}},
    )
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"mode": "skip"}},
    )

    transport = httpx.ASGITransport(app=app)
    token = crawler_headers["Authorization"].split(" ", 1)[1]
    async with SchedulerClient("http://test", token, transport=transport) as sdk_client:
        worker = Worker(sdk_client, "amz.crawl", "sdk-w-1")

        async def handle(task):
            if task.payload["mode"] == "skip":
                return TaskResult(
                    summary={"empty": True},
                    suppress_default_event=True,
                )
            return TaskResult(
                summary={"items": 7},
                artifacts=[{"storage": "oss", "uri": "oss://amz/7.json"}],
                extra={"source": "sdk"},
                business_request_id="req-sdk-1",
            )

        tasks = await sdk_client.pull("amz.crawl", "sdk-w-1", batch_size=2)
        assert len(tasks) == 2
        res1 = await worker.execute(tasks[0], handle)
        res2 = await worker.execute(tasks[1], handle)
        assert res1 is not None and res1.event_id is not None
        assert res2 is not None and res2.event_id is None

        ev_detail = (
            await client.get(f"/api/v1/events/{res1.event_id}")
        ).json()
        assert ev_detail["event_type"] == "crawl.done"
        assert ev_detail["summary"] == {"items": 7}
        assert ev_detail["business_request_id"] == "req-sdk-1"
        assert ev_detail["extra"] == {"source": "sdk"}


async def test_auto_emit_depth_limit_and_metadata_cache_invalidation(app_bundle):
    from app.core.delivery_config import get_queue_binding
    from app.core.metadata_cache import MetadataCache

    app, client, _, _ = app_bundle
    await _setup_event_and_subs(client)

    _, submitter_headers = await seed_service(
        app, "submitter-svc", business="amz", grants=[Grant("submit", "amz")]
    )
    _, crawler_headers = await seed_service(
        app,
        "crawler-svc",
        business="amz",
        grants=[
            Grant("pull", "amz", "amz.crawl"),
            Grant("event_emit", "amz", "", "crawl.done"),
        ],
    )
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.crawl",
                "business_id": "amz",
                "default_event_type": "crawl.done",
            },
        )
    ).status_code == 201

    # MetadataCache queue_bindings hit & invalidation
    cache = MetadataCache(ttl_seconds=60)
    calls = 0

    async def loader():
        nonlocal calls
        calls += 1
        return ("amz", "crawl.done")

    assert await cache.get_queue_binding("amz.crawl", loader) == ("amz", "crawl.done")
    assert await cache.get_queue_binding("amz.crawl", loader) == ("amz", "crawl.done")
    assert calls == 1
    cache.apply_invalidation({"scope": "queue_binding", "queue": "amz.crawl"})
    assert await cache.get_queue_binding("amz.crawl", loader) == ("amz", "crawl.done")
    assert calls == 2

    # get_queue_binding MySQL fallback
    assert (
        await get_queue_binding(None, "amz.crawl", session_factory=app.state.session_factory)
    ) == ("amz", "crawl.done")

    # max_event_depth 422 rejection on auto-emit
    app.state.settings.max_event_depth = 0
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "depth"}},
    )
    task = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w-depth", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_422 = await client.post(
        f"/api/v1/tasks/{task['task_id']}/ack",
        headers=crawler_headers,
        json={
            "queue": "amz.crawl",
            "worker_id": "w-depth",
            "lease_generation": task["lease_generation"],
            "summary": {"ok": True},
        },
    )
    assert ack_422.status_code == 422


async def test_list_admin_queues_missing_event_emit_services(app_bundle):
    app, client, _, _ = app_bundle
    await _setup_event_and_subs(client)

    await seed_service(
        app,
        "crawler-missing",
        business="amz",
        grants=[Grant("pull", "amz", "amz.crawl")],
    )
    await seed_service(
        app,
        "crawler-ok",
        business="amz",
        grants=[
            Grant("pull", "amz", "amz.crawl"),
            Grant("event_emit", "amz", event_type="crawl.done"),
        ],
    )

    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.crawl",
                "business_id": "amz",
                "default_event_type": "crawl.done",
            },
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "amz.plain",
                "business_id": "amz",
            },
        )
    ).status_code == 201

    list_resp = await client.get("/api/v1/admin/queues")
    assert list_resp.status_code == 200
    by_queue = {item["queue"]: item for item in list_resp.json()}
    assert by_queue["amz.crawl"]["missing_event_emit_services"] == ["crawler-missing"]
    assert by_queue["amz.plain"]["missing_event_emit_services"] == []

    # Grant event_emit to crawler-missing -> list now returns empty missing_event_emit_services
    grant_resp = await client.post(
        "/api/v1/admin/services/crawler-missing/grants",
        json={
            "operation": "event_emit",
            "business_id": "amz",
            "event_type": "crawl.done",
        },
    )
    assert grant_resp.status_code == 201

    list_after = await client.get("/api/v1/admin/queues")
    assert list_after.status_code == 200
    by_queue_after = {item["queue"]: item for item in list_after.json()}
    assert by_queue_after["amz.crawl"]["missing_event_emit_services"] == []
