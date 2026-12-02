from app.core.access import Grant
from tests.conftest import seed_service


async def test_auth_me_admin_scoped_and_unauthorized(app_bundle):
    app, client, _, _ = app_bundle

    # Admin token (default client header)
    admin_resp = await client.get("/api/v1/auth/me")
    assert admin_resp.status_code == 200
    admin_data = admin_resp.json()
    assert isinstance(admin_data.pop("credential_id"), str)
    assert admin_data == {
        "service_name": "test-admin",
        "business_id": None,
        "administrator": True,
        "grants": [],
    }

    # Scoped business service token
    _, biz_headers = await seed_service(
        app,
        "biz-viewer",
        business="biz-a",
        grants=[
            Grant("task_read", "biz-a", "crawl", "doc.fetch"),
            Grant("monitor", "biz-a", "crawl"),
        ],
    )
    biz_resp = await client.get("/api/v1/auth/me", headers=biz_headers)
    assert biz_resp.status_code == 200
    biz_data = biz_resp.json()
    assert len(biz_data.pop("credential_id")) == 32
    assert biz_data == {
        "service_name": "biz-viewer",
        "business_id": "biz-a",
        "administrator": False,
        "grants": [
            {
                "operation": "monitor",
                "business_id": "biz-a",
                "queue": "crawl",
                "task_type": "",
            },
            {
                "operation": "task_read",
                "business_id": "biz-a",
                "queue": "crawl",
                "task_type": "doc.fetch",
            },
        ],
    }

    # Missing or invalid token
    no_auth = await client.get("/api/v1/auth/me", headers={"Authorization": ""})
    assert no_auth.status_code == 401
    bad_auth = await client.get("/api/v1/auth/me", headers={"Authorization": "Bearer invalid-tok"})
    assert bad_auth.status_code == 401


async def test_list_queues_aggregation_and_scoping(app_bundle):
    app, client, _, _ = app_bundle

    _, submit_a = await seed_service(
        app,
        "submit-a",
        business="biz-a",
        grants=[Grant("submit", "biz-a", "q-active")],
    )
    _, submit_b = await seed_service(
        app,
        "submit-b",
        business="biz-b",
        grants=[Grant("submit", "biz-b", "q-active")],
    )
    _, monitor_a = await seed_service(
        app,
        "monitor-a",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "q-active")],
    )
    _, no_monitor = await seed_service(
        app,
        "no-monitor",
        business="biz-a",
        grants=[Grant("task_read", "biz-a", "q-active")],
    )

    # 1. Active queue in Redis from two different businesses
    assert (
        await client.post("/api/v1/tasks", headers=submit_a, json={"queue": "q-active", "payload": {}})
    ).status_code == 200
    assert (
        await client.post("/api/v1/tasks", headers=submit_b, json={"queue": "q-active", "payload": {}})
    ).status_code == 200

    # 2. Configured queue in MySQL task_type_configs + result_subscriptions (no tasks yet)
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-a/doc.parse",
            json={"queue": "q-configured", "delivery_enabled": True},
        )
    ).status_code == 200
    await seed_service(app, "sub-svc")
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-a",
                "task_type": "doc.parse",
                "recipient_service": "sub-svc",
                "step": "store",
                "queue": "q-sub",
            },
        )
    ).status_code == 201

    # 3. Configured queue in MySQL cron_jobs (no tasks yet)
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            json={
                "name": "nightly-sync",
                "queue": "q-cron",
                "cron_expr": "0 2 * * *",
                "payload": {},
            },
        )
    ).status_code == 201

    # Admin sees all discovered queues sorted alphabetically
    admin_queues = await client.get("/api/v1/queues")
    assert admin_queues.status_code == 200
    data = admin_queues.json()
    assert [item["queue"] for item in data] == ["q-active", "q-configured", "q-cron", "q-sub"]
    assert data[0]["ready_count"] == 2

    # Scoped monitor only sees its authorized queue and its business's count
    scoped_queues = await client.get("/api/v1/queues", headers=monitor_a)
    assert scoped_queues.status_code == 200
    assert scoped_queues.json() == [
        {
            "queue": "q-active",
            "ready_count": 1,
            "running_count": 0,
            "dlq_count": 0,
            "worker_count": 0,
        }
    ]

    # Service without monitor grant gets 403
    denied = await client.get("/api/v1/queues", headers=no_monitor)
    assert denied.status_code == 403


async def test_list_tasks_business_and_task_type_filters(app_bundle):
    app, client, _, _ = app_bundle

    # Configure two task types across two businesses
    for biz, ttype, queue in (
        ("biz-1", "type.alpha", "q-1"),
        ("biz-1", "type.beta", "q-1"),
        ("biz-2", "type.alpha", "q-2"),
    ):
        resp = await client.put(
            f"/api/v1/admin/task-types/{biz}/{ttype}",
            json={"queue": queue, "delivery_enabled": False},
        )
        assert resp.status_code == 200

    _, sub1 = await seed_service(
        app,
        "sub-1",
        business="biz-1",
        grants=[Grant("submit", "biz-1"), Grant("task_read", "biz-1")],
    )
    _, sub2 = await seed_service(
        app,
        "sub-2",
        business="biz-2",
        grants=[Grant("submit", "biz-2")],
    )

    t1 = (
        await client.post("/api/v1/tasks", headers=sub1, json={"task_type": "type.alpha", "payload": {}})
    ).json()["task_id"]
    t2 = (
        await client.post("/api/v1/tasks", headers=sub1, json={"task_type": "type.beta", "payload": {}})
    ).json()["task_id"]
    t3 = (
        await client.post("/api/v1/tasks", headers=sub2, json={"task_type": "type.alpha", "payload": {}})
    ).json()["task_id"]

    await app.state.flusher.drain_once()

    # Admin filters by business_id
    r_biz1 = await client.get("/api/v1/tasks", params={"business_id": "biz-1"})
    assert r_biz1.status_code == 200
    assert {item["task_id"] for item in r_biz1.json()["items"]} == {t1, t2}

    # Admin filters by task_type
    r_alpha = await client.get("/api/v1/tasks", params={"task_type": "type.alpha"})
    assert r_alpha.status_code == 200
    assert {item["task_id"] for item in r_alpha.json()["items"]} == {t1, t3}

    # Admin filters by both business_id and task_type
    r_both = await client.get(
        "/api/v1/tasks", params={"business_id": "biz-1", "task_type": "type.beta"}
    )
    assert r_both.status_code == 200
    assert [item["task_id"] for item in r_both.json()["items"]] == [t2]

    # Scoped service cannot bypass isolation by passing another business_id
    r_cross = await client.get(
        "/api/v1/tasks", headers=sub1, params={"business_id": "biz-2"}
    )
    assert r_cross.status_code == 200
    assert r_cross.json()["items"] == []


async def test_admin_subscriptions_crud_and_errors(app_bundle):
    app, client, _, _ = app_bundle

    _, non_admin = await seed_service(app, "normal-svc", business="biz-s")
    await seed_service(app, "worker-archive")

    # Non-admin receives 403 on all subscription endpoints
    assert (await client.get("/api/v1/admin/subscriptions", headers=non_admin)).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            headers=non_admin,
            json={
                "business_id": "biz-s",
                "task_type": "doc.inspect",
                "recipient_service": "worker-archive",
                "step": "archive",
                "queue": "proc.archive",
            },
        )
    ).status_code == 403
    assert (
        await client.patch(
            "/api/v1/admin/subscriptions/biz-s/doc.inspect/worker-archive/archive",
            headers=non_admin,
            json={"enabled": False},
        )
    ).status_code == 403

    # Task type with delivery disabled -> 400
    await client.put(
        "/api/v1/admin/task-types/biz-s/doc.disabled",
        json={"queue": "collect.disabled", "delivery_enabled": False},
    )
    bad_tt = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-s",
            "task_type": "doc.disabled",
            "recipient_service": "worker-archive",
            "step": "archive",
            "queue": "proc.archive",
        },
    )
    assert bad_tt.status_code == 400

    # Valid task type with delivery enabled
    await client.put(
        "/api/v1/admin/task-types/biz-s/doc.inspect",
        json={"queue": "collect.inspect", "delivery_enabled": True},
    )

    # Missing recipient service -> 400
    missing_svc = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-s",
            "task_type": "doc.inspect",
            "recipient_service": "unknown-svc",
            "step": "archive",
            "queue": "proc.archive",
        },
    )
    assert missing_svc.status_code == 400

    # Create subscription -> 201
    created = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-s",
            "task_type": "doc.inspect",
            "recipient_service": "worker-archive",
            "step": "archive",
            "queue": "proc.archive",
        },
    )
    assert created.status_code == 201
    assert created.json() == {
        "business_id": "biz-s",
        "task_type": "doc.inspect",
        "recipient_service": "worker-archive",
        "step": "archive",
        "queue": "proc.archive",
        "enabled": True,
    }

    # Conflicting queue for same subscription -> 409
    conflict = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-s",
            "task_type": "doc.inspect",
            "recipient_service": "worker-archive",
            "step": "archive",
            "queue": "proc.other",
        },
    )
    assert conflict.status_code == 409

    # List & filter
    listed = await client.get(
        "/api/v1/admin/subscriptions",
        params={"business_id": "biz-s", "task_type": "doc.inspect"},
    )
    assert listed.status_code == 200
    assert len(listed.json()) == 1
    assert listed.json()[0]["enabled"] is True

    # Disable & re-enable
    disabled = await client.patch(
        "/api/v1/admin/subscriptions/biz-s/doc.inspect/worker-archive/archive",
        json={"enabled": False},
    )
    assert disabled.status_code == 200
    assert disabled.json()["enabled"] is False

    enabled = await client.patch(
        "/api/v1/admin/subscriptions/biz-s/doc.inspect/worker-archive/archive",
        json={"enabled": True},
    )
    assert enabled.status_code == 200
    assert enabled.json()["enabled"] is True

    # Non-existent subscription -> 404
    not_found = await client.patch(
        "/api/v1/admin/subscriptions/biz-s/doc.inspect/worker-archive/missing-step",
        json={"enabled": False},
    )
    assert not_found.status_code == 404
