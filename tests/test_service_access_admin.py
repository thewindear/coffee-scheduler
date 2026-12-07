from app.core.access import Grant
from tests.conftest import seed_service


async def test_service_access_admin_requires_admin(app_bundle):
    app, client, _, _ = app_bundle

    _, scoped_headers = await seed_service(
        app,
        "scoped-user",
        business="biz-a",
        grants=[Grant("monitor", "biz-a", "q-1")],
    )

    # Unauthenticated requests -> 401
    assert (await client.get("/api/v1/admin/services", headers={"Authorization": ""})).status_code == 401

    # Non-admin requests -> 403 across endpoints
    assert (await client.get("/api/v1/admin/services", headers=scoped_headers)).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/services",
            headers=scoped_headers,
            json={"service_name": "new-svc"},
        )
    ).status_code == 403
    assert (
        await client.get("/api/v1/admin/services/scoped-user", headers=scoped_headers)
    ).status_code == 403
    assert (
        await client.patch(
            "/api/v1/admin/services/scoped-user",
            headers=scoped_headers,
            json={"business_id": "biz-b"},
        )
    ).status_code == 403
    assert (
        await client.delete("/api/v1/admin/services/scoped-user", headers=scoped_headers)
    ).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/services/scoped-user/credentials",
            headers=scoped_headers,
        )
    ).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/services/scoped-user/grants",
            headers=scoped_headers,
            json={"operation": "submit", "business_id": "biz-a", "queue": "q-1"},
        )
    ).status_code == 403


async def test_service_crud_filters_and_update(app_bundle):
    _, client, _, _ = app_bundle

    # Create service
    create_resp = await client.post(
        "/api/v1/admin/services",
        json={"service_name": "crawler-svc", "business_id": "biz-crawl", "administrator": False},
    )
    assert create_resp.status_code == 201
    assert create_resp.json() == {
        "service_name": "crawler-svc",
        "business_id": "biz-crawl",
        "administrator": False,
        "credentials": [],
        "grants": [],
        "kafka_config": None,
    }

    # Duplicate -> 409
    dup_resp = await client.post(
        "/api/v1/admin/services",
        json={"service_name": "crawler-svc"},
    )
    assert dup_resp.status_code == 409

    # Whitespace name -> 422
    bad_name = await client.post(
        "/api/v1/admin/services",
        json={"service_name": " bad-svc "},
    )
    assert bad_name.status_code == 422

    # List & filter
    list_all = await client.get("/api/v1/admin/services")
    assert list_all.status_code == 200
    assert {item["service_name"] for item in list_all.json()} >= {"test-admin", "crawler-svc"}

    list_biz = await client.get("/api/v1/admin/services", params={"business_id": "biz-crawl"})
    assert [item["service_name"] for item in list_biz.json()] == ["crawler-svc"]

    list_admin = await client.get("/api/v1/admin/services", params={"administrator": True})
    assert [item["service_name"] for item in list_admin.json()] == ["test-admin"]

    list_search = await client.get("/api/v1/admin/services", params={"search": "crawl"})
    assert [item["service_name"] for item in list_search.json()] == ["crawler-svc"]

    # Detail & 404
    detail_resp = await client.get("/api/v1/admin/services/crawler-svc")
    assert detail_resp.status_code == 200
    assert detail_resp.json()["business_id"] == "biz-crawl"
    assert (await client.get("/api/v1/admin/services/missing-svc")).status_code == 404

    # PATCH: promote to admin without touching business_id
    promote_resp = await client.patch(
        "/api/v1/admin/services/crawler-svc",
        json={"administrator": True},
    )
    assert promote_resp.status_code == 200
    assert promote_resp.json()["administrator"] is True
    assert promote_resp.json()["business_id"] == "biz-crawl"

    # PATCH: explicit null clears business_id, demote works when >= 2 admins exist
    clear_resp = await client.patch(
        "/api/v1/admin/services/crawler-svc",
        json={"business_id": None, "administrator": False},
    )
    assert clear_resp.status_code == 200
    assert clear_resp.json()["business_id"] is None
    assert clear_resp.json()["administrator"] is False

    # Issue a credential + grant, then delete service -> cascades cleanly
    cred_resp = await client.post("/api/v1/admin/services/crawler-svc/credentials")
    assert cred_resp.status_code == 201
    grant_resp = await client.post(
        "/api/v1/admin/services/crawler-svc/grants",
        json={"operation": "monitor", "business_id": "biz-crawl", "queue": "q-1"},
    )
    assert grant_resp.status_code == 201

    del_resp = await client.delete("/api/v1/admin/services/crawler-svc")
    assert del_resp.status_code == 204
    assert (await client.get("/api/v1/admin/services/crawler-svc")).status_code == 404


async def test_service_self_lockout_and_last_admin_protection(app_bundle):
    app, client, _, _ = app_bundle

    # Cannot demote or delete self (even when only 1 admin exists)
    assert (
        await client.patch("/api/v1/admin/services/test-admin", json={"administrator": False})
    ).status_code == 400
    assert (await client.delete("/api/v1/admin/services/test-admin")).status_code == 400

    # Seed a second admin
    _, admin2_headers = await seed_service(app, "admin-two", administrator=True)

    # Second admin can demote test-admin when >= 2 admins exist
    assert (
        await client.patch(
            "/api/v1/admin/services/test-admin",
            headers=admin2_headers,
            json={"administrator": False},
        )
    ).status_code == 200

    # Now admin-two is the last admin -> cannot demote self (400), and cannot delete self (400)
    assert (
        await client.patch(
            "/api/v1/admin/services/admin-two",
            headers=admin2_headers,
            json={"administrator": False},
        )
    ).status_code == 400

    # Re-promote test-admin via admin-two, then test-admin can delete admin-two
    assert (
        await client.patch(
            "/api/v1/admin/services/test-admin",
            headers=admin2_headers,
            json={"administrator": True},
        )
    ).status_code == 200
    assert (await client.delete("/api/v1/admin/services/admin-two")).status_code == 204


async def test_service_delete_reference_checks(app_bundle):
    app, client, _, _ = app_bundle

    # 1. Referenced by event_subscriptions + subscription_queues
    assert (
        await client.put(
            "/api/v1/admin/event-types/biz-a/doc.parse",
            json={"enabled": True},
        )
    ).status_code == 200
    assert (
        await client.post("/api/v1/admin/services", json={"service_name": "sub-svc", "business_id": "biz-a"})
    ).status_code == 201
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-a",
                "event_type": "doc.parse",
                "recipient_service": "sub-svc",
                "step": "store",
                "queue": "q-sub",
            },
        )
    ).status_code == 201

    del_sub = await client.delete("/api/v1/admin/services/sub-svc")
    assert del_sub.status_code == 409
    assert "event_subscriptions" in del_sub.json()["detail"]
    assert "subscription_queues" in del_sub.json()["detail"]

    # 2. Referenced by cron_jobs.owner_service
    _, cron_owner_headers = await seed_service(
        app,
        "cron-owner",
        business="biz-a",
        grants=[Grant("cron_manage", "biz-a", "q-cron"), Grant("submit", "biz-a", "q-cron")],
    )
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            headers=cron_owner_headers,
            json={
                "name": "svc-owned-cron",
                "business_id": "biz-a",
                "queue": "q-cron",
                "cron_expr": "*/5 * * * *",
                "payload": {},
            },
        )
    ).status_code == 201

    del_cron = await client.delete("/api/v1/admin/services/cron-owner")
    assert del_cron.status_code == 409
    assert "cron_jobs" in del_cron.json()["detail"]


async def test_service_credentials_issue_rotate_revoke_and_session_guard(app_bundle):
    _, client, _, _ = app_bundle

    assert (
        await client.post("/api/v1/admin/services", json={"service_name": "worker-svc", "business_id": "biz-w"})
    ).status_code == 201

    # Issue first credential
    cred1 = await client.post("/api/v1/admin/services/worker-svc/credentials")
    assert cred1.status_code == 201
    c1 = cred1.json()
    assert len(c1["credential_id"]) == 32
    assert c1["revoked"] is False
    tok1_headers = {"Authorization": f"Bearer {c1['token']}"}

    # Rotate: issue second credential while first still works
    cred2 = await client.post("/api/v1/admin/services/worker-svc/credentials")
    assert cred2.status_code == 201
    c2 = cred2.json()
    tok2_headers = {"Authorization": f"Bearer {c2['token']}"}

    me1 = await client.get("/api/v1/auth/me", headers=tok1_headers)
    assert me1.status_code == 200
    assert me1.json()["credential_id"] == c1["credential_id"]

    me2 = await client.get("/api/v1/auth/me", headers=tok2_headers)
    assert me2.status_code == 200
    assert me2.json()["credential_id"] == c2["credential_id"]

    # List credentials never leaks token/digest
    list_creds = await client.get("/api/v1/admin/services/worker-svc/credentials")
    assert list_creds.status_code == 200
    assert len(list_creds.json()) == 2
    for item in list_creds.json():
        assert set(item.keys()) == {"credential_id", "revoked"}

    # Revoke first credential -> token1 fails with 401, token2 continues to work
    rev1 = await client.post(f"/api/v1/admin/services/worker-svc/credentials/{c1['credential_id']}/revoke")
    assert rev1.status_code == 200
    assert rev1.json() == {"credential_id": c1["credential_id"], "revoked": True}
    assert (await client.get("/api/v1/auth/me", headers=tok1_headers)).status_code == 401
    assert (await client.get("/api/v1/auth/me", headers=tok2_headers)).status_code == 200

    # Admin cannot revoke its own active session credential
    admin_me = (await client.get("/api/v1/auth/me")).json()
    self_rev = await client.post(
        f"/api/v1/admin/services/test-admin/credentials/{admin_me['credential_id']}/revoke"
    )
    assert self_rev.status_code == 400

    # Wrong service or unknown credential -> 404
    assert (
        await client.post(f"/api/v1/admin/services/test-admin/credentials/{c2['credential_id']}/revoke")
    ).status_code == 404
    assert (
        await client.post("/api/v1/admin/services/worker-svc/credentials/missing/revoke")
    ).status_code == 404


async def test_service_grants_validation_and_effect(app_bundle):
    _, client, _, _ = app_bundle

    assert (
        await client.post("/api/v1/admin/services", json={"service_name": "ops-svc", "business_id": "biz-ops"})
    ).status_code == 201
    tok = (await client.post("/api/v1/admin/services/ops-svc/credentials")).json()["token"]
    ops_headers = {"Authorization": f"Bearer {tok}"}

    # Initially cannot monitor
    assert (await client.get("/api/v1/queues", headers=ops_headers)).status_code == 403

    # Invalid scope combinations -> 400
    assert (
        await client.post(
            "/api/v1/admin/services/ops-svc/grants",
            json={"operation": "metrics", "business_id": "biz-ops"},
        )
    ).status_code == 400
    assert (
        await client.post(
            "/api/v1/admin/services/ops-svc/grants",
            json={"operation": "monitor", "business_id": "biz-ops", "queue": "q-1", "event_type": "t1"},
        )
    ).status_code == 400
    assert (
        await client.post(
            "/api/v1/admin/services/ops-svc/grants",
            json={"operation": "unknown_op"},
        )
    ).status_code == 400

    # Add monitor grant (idempotent) -> /api/v1/queues succeeds
    grant_payload = {"operation": "monitor", "business_id": "biz-ops", "queue": "q-1"}
    assert (
        await client.post("/api/v1/admin/services/ops-svc/grants", json=grant_payload)
    ).status_code == 201
    assert (
        await client.post("/api/v1/admin/services/ops-svc/grants", json=grant_payload)
    ).status_code == 201
    queues_resp = await client.get("/api/v1/queues", headers=ops_headers)
    assert queues_resp.status_code == 200
    assert [q["queue"] for q in queues_resp.json()] == ["q-1"]

    # Revoke grant (idempotent) -> /api/v1/queues returns 403 again
    assert (
        await client.post("/api/v1/admin/services/ops-svc/grants/revoke", json=grant_payload)
    ).status_code == 204
    assert (
        await client.post("/api/v1/admin/services/ops-svc/grants/revoke", json=grant_payload)
    ).status_code == 204
    assert (await client.get("/api/v1/queues", headers=ops_headers)).status_code == 403
