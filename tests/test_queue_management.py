from app.core.access import Grant
from app.models.tables import CronJob
from tests.conftest import seed_service


async def test_admin_queues_requires_admin(app_bundle):
    app, client, _, _ = app_bundle

    _, monitor_headers = await seed_service(
        app,
        "monitor-only",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "q-1")],
    )

    assert (await client.get("/api/v1/admin/queues", headers={"Authorization": ""})).status_code == 401
    assert (await client.get("/api/v1/admin/queues", headers=monitor_headers)).status_code == 403
    assert (
        await client.post("/api/v1/admin/queues", headers=monitor_headers, json={"queue": "q-1"})
    ).status_code == 403
    assert (await client.get("/api/v1/admin/queues/q-1", headers=monitor_headers)).status_code == 403
    assert (
        await client.patch(
            "/api/v1/admin/queues/q-1", headers=monitor_headers, json={"paused": True}
        )
    ).status_code == 403
    assert (
        await client.delete("/api/v1/admin/queues/q-1", headers=monitor_headers)
    ).status_code == 403


async def test_queue_hybrid_discovery_crud_and_filters(app_bundle):
    _, client, _, _ = app_bundle

    # Unmanaged active queue created implicitly via submit
    assert (
        await client.post("/api/v1/tasks", json={"queue": "q-implicit", "payload": {"k": 1}})
    ).status_code == 200

    list_before = await client.get("/api/v1/admin/queues")
    assert list_before.status_code == 200
    assert len(list_before.json()) == 1
    assert list_before.json()[0]["queue"] == "q-implicit"
    assert list_before.json()[0]["registered"] is False
    assert list_before.json()[0]["ready_count"] == 1

    # Register the unmanaged queue + create a second registered queue
    reg_resp = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "q-implicit",
            "business_id": "biz-a",
            "description": "Adopted implicit queue",
        },
    )
    assert reg_resp.status_code == 201
    assert reg_resp.json()["registered"] is True
    assert reg_resp.json()["ready_count"] == 1

    # Duplicate -> 409, invalid names -> 422
    assert (
        await client.post("/api/v1/admin/queues", json={"queue": "q-implicit"})
    ).status_code == 409
    assert (await client.post("/api/v1/admin/queues", json={"queue": "bad/name"})).status_code == 422
    assert (await client.post("/api/v1/admin/queues", json={"queue": ".."})).status_code == 422

    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "q-paused",
                "business_id": "biz-b",
                "default_max_retries": 7,
                "default_lease_seconds": 120,
                "paused": True,
            },
        )
    ).status_code == 201

    # Filters
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"paused": True})).json()
    ] == ["q-paused"]
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"business_id": "biz-a"})).json()
    ] == ["q-implicit"]
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"search": "imp"})).json()
    ] == ["q-implicit"]
    assert (
        await client.get("/api/v1/admin/queues", params={"registered": False})
    ).json() == []

    # Monitor endpoint /api/v1/queues also includes registered queues
    assert {q["queue"] for q in (await client.get("/api/v1/queues")).json()} == {
        "q-implicit",
        "q-paused",
    }

    # GET & PATCH (including explicit null clearing)
    assert (await client.get("/api/v1/admin/queues/missing")).status_code == 404
    patched = await client.patch(
        "/api/v1/admin/queues/q-paused",
        json={"business_id": None, "description": "Updated", "paused": False},
    )
    assert patched.status_code == 200
    assert patched.json()["business_id"] is None
    assert patched.json()["description"] == "Updated"
    assert patched.json()["paused"] is False
    assert patched.json()["default_max_retries"] == 7


async def test_queue_default_params_precedence(app_bundle):
    app, client, _, _ = app_bundle
    dispatcher = app.state.dispatcher

    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={
                "queue": "q-defaults",
                "default_max_retries": 9,
                "default_lease_seconds": 180,
            },
        )
    ).status_code == 201

    # 1. Submit without max_retries / lease_seconds -> uses queue defaults
    sub1 = await client.post("/api/v1/tasks", json={"queue": "q-defaults", "payload": {"n": 1}})
    assert sub1.status_code == 200
    tid1 = sub1.json()["task_id"]

    # 2. Submit with explicit values -> overrides queue defaults
    sub2 = await client.post(
        "/api/v1/tasks",
        json={"queue": "q-defaults", "payload": {"n": 2}, "max_retries": 1, "lease_seconds": 15},
    )
    assert sub2.status_code == 200
    tid2 = sub2.json()["task_id"]

    # Clear queue defaults -> falls back to global Settings
    assert (
        await client.patch(
            "/api/v1/admin/queues/q-defaults",
            json={"default_max_retries": None, "default_lease_seconds": None},
        )
    ).status_code == 200
    sub3 = await client.post("/api/v1/tasks", json={"queue": "q-defaults", "payload": {"n": 3}})
    assert sub3.status_code == 200
    tid3 = sub3.json()["task_id"]

    pull_resp = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "q-defaults", "worker_id": "w-1", "batch_size": 10},
    )
    assert pull_resp.status_code == 200
    pulled = {t["task_id"]: t for t in pull_resp.json()["tasks"]}
    assert pulled[tid1]["max_retries"] == 9
    assert pulled[tid2]["max_retries"] == 1
    assert pulled[tid3]["max_retries"] == dispatcher.settings.default_max_retries


async def test_queue_pause_and_resume_runtime(app_bundle):
    _, client, _, _ = app_bundle

    assert (
        await client.post("/api/v1/admin/queues", json={"queue": "q-flow", "paused": True})
    ).status_code == 201

    # Submit succeeds while paused
    sub = await client.post("/api/v1/tasks", json={"queue": "q-flow", "payload": {"job": 1}})
    assert sub.status_code == 200
    tid = sub.json()["task_id"]

    # Pull returns empty while paused, but worker heartbeat is recorded
    pull_paused = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "q-flow", "worker_id": "w-paused", "batch_size": 10},
    )
    assert pull_paused.status_code == 200
    assert pull_paused.json()["tasks"] == []

    workers = await client.get("/api/v1/admin/workers", params={"queue": "q-flow"})
    assert workers.status_code == 200
    assert workers.json()["online_count"] == 1

    # Resume -> pull claims the task
    assert (
        await client.patch("/api/v1/admin/queues/q-flow", json={"paused": False})
    ).status_code == 200
    pull_resumed = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "q-flow", "worker_id": "w-paused", "batch_size": 10},
    )
    assert [t["task_id"] for t in pull_resumed.json()["tasks"]] == [tid]


async def test_queue_safe_delete_checks_and_cleanup(app_bundle):
    app, client, _, _ = app_bundle

    # 1. Blocked by ready task
    assert (await client.post("/api/v1/admin/queues", json={"queue": "q-busy"})).status_code == 201
    assert (
        await client.post("/api/v1/tasks", json={"queue": "q-busy", "payload": {}})
    ).status_code == 200
    del_ready = await client.delete("/api/v1/admin/queues/q-busy")
    assert del_ready.status_code == 409
    assert "ready_tasks" in del_ready.json()["detail"]

    # Pull & ack -> now idle -> delete succeeds
    pulled = (
        await client.post(
            "/api/v1/tasks/pull", json={"queue": "q-busy", "worker_id": "w-1", "batch_size": 1}
        )
    ).json()["tasks"][0]
    # Blocked by running task while leased
    del_running = await client.delete("/api/v1/admin/queues/q-busy")
    assert del_running.status_code == 409
    assert "running_tasks" in del_running.json()["detail"]

    assert (
        await client.post(
            f"/api/v1/tasks/{pulled['task_id']}/ack",
            json={
                "queue": "q-busy",
                "worker_id": "w-1",
                "lease_generation": pulled["lease_generation"],
            },
        )
    ).status_code == 200

    assert (await client.delete("/api/v1/admin/queues/q-busy")).status_code == 204
    assert (await client.get("/api/v1/admin/queues/q-busy")).status_code == 404
    assert not await app.state.redis.exists(app.state.redis_mgr.queue_config_key("q-busy"))

    # 2. Blocked by event_subscriptions and cron_jobs
    assert (await client.post("/api/v1/admin/queues", json={"queue": "q-sub-ref"})).status_code == 201
    assert (
        await client.put(
            "/api/v1/admin/event-types/biz-a/doc.parse",
            json={"enabled": True},
        )
    ).status_code == 200
    assert (
        await client.post(
            "/api/v1/admin/services", json={"service_name": "ref-sub-svc", "business_id": "biz-a"}
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-a",
                "event_type": "doc.parse",
                "recipient_service": "ref-sub-svc",
                "step": "store",
                "queue": "q-sub-ref",
            },
        )
    ).status_code == 201
    del_sub_ref = await client.delete("/api/v1/admin/queues/q-sub-ref")
    assert del_sub_ref.status_code == 409
    assert "event_subscriptions" in del_sub_ref.json()["detail"]

    assert (await client.post("/api/v1/admin/queues", json={"queue": "q-cron-ref"})).status_code == 201
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            json={
                "name": "ref-cron",
                "business_id": "biz-a",
                "queue": "q-cron-ref",
                "cron_expr": "*/5 * * * *",
                "payload": {},
            },
        )
    ).status_code == 201
    del_cron_ref = await client.delete("/api/v1/admin/queues/q-cron-ref")
    assert del_cron_ref.status_code == 409
    assert "cron_jobs" in del_cron_ref.json()["detail"]


async def test_queue_type_classification_and_filtering(app_bundle):
    app, client, _, _ = app_bundle

    # Seed event type and two subscription target queues
    assert (
        await client.put(
            "/api/v1/admin/event-types/biz-a/doc.ready",
            json={"enabled": True},
        )
    ).status_code == 200
    assert (
        await client.post(
            "/api/v1/admin/services",
            json={"service_name": "shared-consumer", "business_id": "biz-a"},
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-a",
                "event_type": "doc.ready",
                "recipient_service": "shared-consumer",
                "step": "notify",
                "delivery_mode": "queue",
                "queue": "evt.shared.q",
            },
        )
    ).status_code == 201

    # Seed persistent subscription target queue (evt.sub.q)
    assert (
        await client.post(
            "/api/v1/admin/services",
            json={"service_name": "sub-consumer", "business_id": "biz-a"},
        )
    ).status_code == 201
    sub_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-a",
            "event_type": "doc.ready",
            "recipient_service": "sub-consumer",
            "step": "store",
            "queue": "evt.sub.q",
        },
    )
    assert sub_resp.status_code == 201

    # 1. Task queue bound with default_event_type -> still "task"
    create_task_resp = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "task.crawl.q",
            "business_id": "biz-a",
            "default_event_type": "doc.ready",
        },
    )
    assert create_task_resp.status_code == 201
    assert create_task_resp.json()["queue_type"] == "task"

    # 2. Unmanaged active task queue -> "task"
    assert (
        await client.post("/api/v1/tasks", json={"queue": "task.unmanaged.q", "payload": {}})
    ).status_code == 200

    # 3. evt.sub.q is auto-registered when opening the subscription -> "event"
    get_evt_resp = await client.get("/api/v1/admin/queues/evt.sub.q")
    assert get_evt_resp.status_code == 200
    assert get_evt_resp.json()["registered"] is True
    assert get_evt_resp.json()["queue_type"] == "event"
    dup_evt_resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "evt.sub.q", "business_id": "biz-a", "description": "Event sub queue"},
    )
    assert dup_evt_resp.status_code == 409

    # PATCH keeps accurate queue_type
    patch_evt = await client.patch(
        "/api/v1/admin/queues/evt.sub.q",
        json={"description": "Updated event sub queue"},
    )
    assert patch_evt.status_code == 200
    assert patch_evt.json()["queue_type"] == "event"

    patch_task = await client.patch(
        "/api/v1/admin/queues/task.crawl.q",
        json={"description": "Updated task queue"},
    )
    assert patch_task.status_code == 200
    assert patch_task.json()["queue_type"] == "task"

    # GET single queue endpoints
    assert (await client.get("/api/v1/admin/queues/evt.sub.q")).json()["queue_type"] == "event"
    assert (await client.get("/api/v1/admin/queues/task.crawl.q")).json()["queue_type"] == "task"
    assert (await client.get("/api/v1/queues/evt.shared.q/stats")).json()["queue_type"] == "event"
    assert (await client.get("/api/v1/queues/evt.sub.q/stats")).json()["queue_type"] == "event"
    assert (await client.get("/api/v1/queues/task.crawl.q/stats")).json()["queue_type"] == "task"

    # Admin list & filter
    all_admin = {q["queue"]: q["queue_type"] for q in (await client.get("/api/v1/admin/queues")).json()}
    assert all_admin == {
        "evt.shared.q": "event",
        "evt.sub.q": "event",
        "task.crawl.q": "task",
        "task.unmanaged.q": "task",
    }
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"queue_type": "event"})).json()
    ] == ["evt.shared.q", "evt.sub.q"]
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"queue_type": "task"})).json()
    ] == ["task.crawl.q", "task.unmanaged.q"]

    # Monitor service list, stats & filter
    _, monitor_headers = await seed_service(
        app,
        "monitor-svc",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "")],
    )
    all_monitor = {
        q["queue"]: q["queue_type"]
        for q in (await client.get("/api/v1/queues", headers=monitor_headers)).json()
    }
    assert all_monitor == {
        "evt.shared.q": "event",
        "evt.sub.q": "event",
        "task.crawl.q": "task",
        "task.unmanaged.q": "task",
    }
    assert [
        q["queue"]
        for q in (
            await client.get(
                "/api/v1/queues", params={"queue_type": "event"}, headers=monitor_headers
            )
        ).json()
    ] == ["evt.shared.q", "evt.sub.q"]
    assert [
        q["queue"]
        for q in (
            await client.get(
                "/api/v1/queues", params={"queue_type": "task"}, headers=monitor_headers
            )
        ).json()
    ] == ["task.crawl.q", "task.unmanaged.q"]
    assert (
        await client.get("/api/v1/queues/evt.shared.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "event"

    # Disabling subscription keeps queue_type="event" while subscription_queues entry exists
    assert (
        await client.patch(
            "/api/v1/admin/subscriptions/biz-a/doc.ready/sub-consumer/store",
            json={"enabled": False},
        )
    ).status_code == 200
    assert (await client.get("/api/v1/admin/queues/evt.sub.q")).json()["queue_type"] == "event"
    assert (
        await client.get("/api/v1/queues/evt.sub.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "event"

    # Invalid queue_type query parameter -> 422
    assert (
        await client.get("/api/v1/admin/queues", params={"queue_type": "invalid"})
    ).status_code == 422
    assert (
        await client.get("/api/v1/queues", params={"queue_type": "invalid"}, headers=monitor_headers)
    ).status_code == 422


async def test_cron_queue_type_classification_priority_and_filtering(app_bundle):
    app, client, _, _ = app_bundle

    # Seed a plain task queue
    create_task_resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "task.normal.q", "business_id": "biz-a"},
    )
    assert create_task_resp.status_code == 201
    assert create_task_resp.json()["queue_type"] == "task"

    # Seed an enabled cron target queue (registered after cron job creation)
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            json={
                "name": "cron-enabled-job",
                "business_id": "biz-a",
                "queue": "cron.report.q",
                "cron_expr": "0 * * * *",
                "payload": {},
                "enabled": True,
            },
        )
    ).status_code == 201
    create_cron_resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "cron.report.q", "business_id": "biz-a"},
    )
    assert create_cron_resp.status_code == 201
    assert create_cron_resp.json()["queue_type"] == "cron"

    # Seed a disabled cron target queue (enabled=False must still classify as "cron")
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            json={
                "name": "cron-paused-job",
                "business_id": "biz-a",
                "queue": "cron.paused.q",
                "cron_expr": "0 0 * * *",
                "payload": {},
                "enabled": False,
            },
        )
    ).status_code == 201
    create_paused_cron_resp = await client.post(
        "/api/v1/admin/queues",
        json={"queue": "cron.paused.q", "business_id": "biz-a"},
    )
    assert create_paused_cron_resp.status_code == 201
    assert create_paused_cron_resp.json()["queue_type"] == "cron"

    # Seed an event subscription target queue that ALSO has a CronJob row (event > cron)
    assert (
        await client.put(
            "/api/v1/admin/event-types/biz-a/order.done",
            json={"enabled": True},
        )
    ).status_code == 200
    assert (
        await client.post(
            "/api/v1/admin/services",
            json={"service_name": "both-consumer", "business_id": "biz-a"},
        )
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-a",
                "event_type": "order.done",
                "recipient_service": "both-consumer",
                "step": "sync",
                "queue": "evt.both.q",
            },
        )
    ).status_code == 201
    async with app.state.session_factory.begin() as session:
        session.add(
            CronJob(
                name="cron-overlap-evt-job",
                business_id="biz-a",
                queue="evt.both.q",
                cron_expr="*/15 * * * *",
                payload={},
                enabled=True,
                next_run_at=0,
            )
        )

    # PATCH preserves accurate queue_type for cron and event-overlap queues
    patch_cron = await client.patch(
        "/api/v1/admin/queues/cron.report.q",
        json={"description": "Report cron queue"},
    )
    assert patch_cron.status_code == 200
    assert patch_cron.json()["queue_type"] == "cron"

    patch_both = await client.patch(
        "/api/v1/admin/queues/evt.both.q",
        json={"description": "Event takes precedence over cron"},
    )
    assert patch_both.status_code == 200
    assert patch_both.json()["queue_type"] == "event"

    # Single-queue GET endpoints (admin)
    assert (await client.get("/api/v1/admin/queues/cron.report.q")).json()["queue_type"] == "cron"
    assert (await client.get("/api/v1/admin/queues/cron.paused.q")).json()["queue_type"] == "cron"
    assert (await client.get("/api/v1/admin/queues/evt.both.q")).json()["queue_type"] == "event"
    assert (await client.get("/api/v1/admin/queues/task.normal.q")).json()["queue_type"] == "task"

    # Admin list & filtering
    all_admin = {q["queue"]: q["queue_type"] for q in (await client.get("/api/v1/admin/queues")).json()}
    assert all_admin == {
        "cron.paused.q": "cron",
        "cron.report.q": "cron",
        "evt.both.q": "event",
        "task.normal.q": "task",
    }
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"queue_type": "cron"})).json()
    ] == ["cron.paused.q", "cron.report.q"]
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"queue_type": "event"})).json()
    ] == ["evt.both.q"]
    assert [
        q["queue"]
        for q in (await client.get("/api/v1/admin/queues", params={"queue_type": "task"})).json()
    ] == ["task.normal.q"]

    # Monitor service list, single stats & filtering
    _, monitor_headers = await seed_service(
        app,
        "cron-monitor-svc",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "")],
    )
    all_monitor = {
        q["queue"]: q["queue_type"]
        for q in (await client.get("/api/v1/queues", headers=monitor_headers)).json()
    }
    assert all_monitor == {
        "cron.paused.q": "cron",
        "cron.report.q": "cron",
        "evt.both.q": "event",
        "task.normal.q": "task",
    }
    assert [
        q["queue"]
        for q in (
            await client.get(
                "/api/v1/queues", params={"queue_type": "cron"}, headers=monitor_headers
            )
        ).json()
    ] == ["cron.paused.q", "cron.report.q"]
    assert [
        q["queue"]
        for q in (
            await client.get(
                "/api/v1/queues", params={"queue_type": "event"}, headers=monitor_headers
            )
        ).json()
    ] == ["evt.both.q"]
    assert [
        q["queue"]
        for q in (
            await client.get(
                "/api/v1/queues", params={"queue_type": "task"}, headers=monitor_headers
            )
        ).json()
    ] == ["task.normal.q"]
    assert (
        await client.get("/api/v1/queues/cron.report.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "cron"
    assert (
        await client.get("/api/v1/queues/cron.paused.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "cron"
    assert (
        await client.get("/api/v1/queues/evt.both.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "event"
    assert (
        await client.get("/api/v1/queues/task.normal.q/stats", headers=monitor_headers)
    ).json()["queue_type"] == "task"

    # Invalid queue_type query parameter -> 422
    assert (
        await client.get("/api/v1/admin/queues", params={"queue_type": "invalid"})
    ).status_code == 422
    assert (
        await client.get("/api/v1/queues", params={"queue_type": "invalid"}, headers=monitor_headers)
    ).status_code == 422
