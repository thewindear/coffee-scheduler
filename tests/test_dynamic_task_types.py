from sqlalchemy import delete

from app.admin import execute, parser
from app.core.access import Grant
from app.core.subscriptions import open_subscription
from app.models.tables import EventSubscription
from tests.conftest import seed_service


async def test_dynamic_event_type_admin_api_end_to_end_without_restart(app_bundle):
    app, client, _, _ = app_bundle

    _, admin_headers = await seed_service(app, "ops-admin", administrator=True)
    _, producer_headers = await seed_service(
        app,
        "biz-app",
        business="biz-dyn",
        grants=[
            Grant("event_emit", "biz-dyn", event_type="video.crawl"),
            Grant("task_read", "biz-dyn"),
        ],
    )
    _, etl_headers = await seed_service(app, "etl-svc")

    # Non-admin service cannot read, write, or delete event type configs
    for method, path, kwargs in (
        ("GET", "/api/v1/admin/event-types", {}),
        ("GET", "/api/v1/admin/event-types/biz-dyn/video.crawl", {}),
        (
            "PUT",
            "/api/v1/admin/event-types/biz-dyn/video.crawl",
            {"json": {"enabled": True}},
        ),
        ("DELETE", "/api/v1/admin/event-types/biz-dyn/video.crawl", {}),
    ):
        resp = await client.request(method, path, headers=producer_headers, **kwargs)
        assert resp.status_code == 403

    # Dynamically create event_type via Admin HTTP API without binding any queue
    put_resp = await client.put(
        "/api/v1/admin/event-types/biz-dyn/video.crawl",
        headers=admin_headers,
        json={
            "enabled": True,
            "artifact_retention_seconds": 1800,
            "e2e_timeout_seconds": 120,
        },
    )
    assert put_resp.status_code == 200
    body = put_resp.json()
    assert body["business_id"] == "biz-dyn"
    assert body["event_type"] == "video.crawl"
    assert body["enabled"] is True
    assert body["artifact_retention_seconds"] == 1800

    list_resp = await client.get(
        "/api/v1/admin/event-types?business_id=biz-dyn", headers=admin_headers
    )
    assert list_resp.status_code == 200
    assert [item["event_type"] for item in list_resp.json()] == ["video.crawl"]

    get_resp = await client.get(
        "/api/v1/admin/event-types/biz-dyn/video.crawl", headers=admin_headers
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["e2e_timeout_seconds"] == 120

    # Open downstream subscription and immediately emit event -> dispatch -> downstream pull
    async with app.state.session_factory.begin() as session:
        await open_subscription(
            session, "biz-dyn", "video.crawl", "etl-svc", "extract", "proc.video.etl"
        )

    emit_resp = await client.post(
        "/api/v1/events",
        headers=producer_headers,
        json={
            "event_type": "video.crawl",
            "summary": {"url": "https://example.com/v1"},
            "artifacts": [{"storage": "oss", "uri": "oss://bucket/v1.mp4"}],
        },
    )
    assert emit_resp.status_code == 200
    emit_data = emit_resp.json()
    assert emit_data["dispatch_count"] == 1
    ev_id = emit_data["event_id"]

    assert await app.state.delivery_dispatcher.dispatch_once() == 1

    etl_pull = await client.post(
        "/api/v1/tasks/pull",
        headers=etl_headers,
        json={"queue": "proc.video.etl", "worker_id": "etl-1", "batch_size": 1},
    )
    etl_tasks = etl_pull.json()["tasks"]
    assert len(etl_tasks) == 1
    assert etl_tasks[0]["trigger_event_id"] == ev_id
    assert etl_tasks[0]["artifacts"][0]["uri"] == "oss://bucket/v1.mp4"

    # Dynamically disable event_type and verify immediate effect on new emissions
    upd_resp = await client.put(
        "/api/v1/admin/event-types/biz-dyn/video.crawl",
        headers=admin_headers,
        json={"enabled": False},
    )
    assert upd_resp.status_code == 200
    assert upd_resp.json()["enabled"] is False

    emit_disabled = await client.post(
        "/api/v1/events",
        headers=producer_headers,
        json={"event_type": "video.crawl", "summary": {"url": "https://example.com/v2"}},
    )
    assert emit_disabled.status_code == 403


async def test_dynamic_event_type_validation_conflicts_and_delete_protection(app_bundle):
    app, client, _, _ = app_bundle

    _, admin_headers = await seed_service(app, "ops-admin", administrator=True)
    await seed_service(app, "etl-svc")

    # Reject removed inline routing fields (extra="forbid" -> 422)
    bad_default = await client.put(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
        json={
            "default_services": [
                {
                    "recipient_service": "etl-svc",
                    "step": "etl",
                    "queue": "proc.orders",
                }
            ],
        },
    )
    assert bad_default.status_code == 422

    bad_shared = await client.put(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
        json={
            "shared_grants": [
                {
                    "recipient_service": "etl-svc",
                    "step": "etl",
                    "queue": "proc.orders",
                }
            ],
        },
    )
    assert bad_shared.status_code == 422

    # Create valid config and bind a subscription on queue proc.orders
    ok = await client.put(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
        json={"enabled": True},
    )
    assert ok.status_code == 200
    assert "default_services" not in ok.json()
    assert "shared_grants" not in ok.json()
    async with app.state.session_factory.begin() as session:
        await open_subscription(
            session, "biz-val", "order.sync", "etl-svc", "etl", "proc.orders"
        )

    # Reject deleting an event_type that still has EventSubscription rows
    del_blocked = await client.delete(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert del_blocked.status_code == 409

    # Remove subscription and verify delete succeeds
    async with app.state.session_factory.begin() as session:
        await session.execute(
            delete(EventSubscription).where(
                EventSubscription.business_id == "biz-val",
                EventSubscription.event_type == "order.sync",
            )
        )
    del_ok = await client.delete(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert del_ok.status_code == 200
    assert del_ok.json()["deleted"] is True

    after_get = await client.get(
        "/api/v1/admin/event-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert after_get.status_code == 404


async def test_admin_cli_event_type_commands(app_bundle):
    app, _, _, _ = app_bundle

    async with app.state.session_factory.begin() as session:
        created = await execute(
            session,
            parser().parse_args(
                [
                    "upsert-event-type",
                    "biz-cli",
                    "doc.parse",
                    "--artifact-retention-seconds",
                    "7200",
                ]
            ),
        )
        assert created["business_id"] == "biz-cli"
        assert created["enabled"] is True
        assert created["artifact_retention_seconds"] == 7200
        assert "default_services" not in created
        assert "shared_grants" not in created

        listed = await execute(
            session,
            parser().parse_args(["list-event-types", "--business", "biz-cli"]),
        )
        assert len(listed) == 1
        assert listed[0]["event_type"] == "doc.parse"

        deleted = await execute(
            session,
            parser().parse_args(["delete-event-type", "biz-cli", "doc.parse"]),
        )
        assert deleted == {"deleted": True, "business_id": "biz-cli", "event_type": "doc.parse"}

        empty = await execute(
            session,
            parser().parse_args(["list-event-types", "--business", "biz-cli"]),
        )
        assert empty == []
