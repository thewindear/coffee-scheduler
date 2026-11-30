import json

from sqlalchemy import delete

from app.admin import execute, parser
from app.core.access import Grant
from app.core.subscriptions import open_subscription
from app.models.tables import ResultSubscription
from tests.conftest import seed_service


async def test_dynamic_task_type_admin_api_end_to_end_without_restart(app_bundle):
    app, client, _, _ = app_bundle

    _, admin_headers = await seed_service(app, "ops-admin", administrator=True)
    _, submit_headers = await seed_service(
        app,
        "biz-app",
        business="biz-dyn",
        grants=[
            Grant("submit", "biz-dyn", task_type="video.crawl"),
            Grant("task_read", "biz-dyn"),
        ],
    )
    _, collector_headers = await seed_service(
        app,
        "collector-svc",
        business="biz-dyn",
        grants=[Grant("pull", "biz-dyn", "collect.video")],
    )
    _, etl_headers = await seed_service(app, "etl-svc")

    # Non-admin service cannot read, write, or delete task type configs
    for method, path, kwargs in (
        ("GET", "/api/v1/admin/task-types", {}),
        ("GET", "/api/v1/admin/task-types/biz-dyn/video.crawl", {}),
        (
            "PUT",
            "/api/v1/admin/task-types/biz-dyn/video.crawl",
            {"json": {"queue": "collect.video"}},
        ),
        ("DELETE", "/api/v1/admin/task-types/biz-dyn/video.crawl", {}),
    ):
        resp = await client.request(method, path, headers=submit_headers, **kwargs)
        assert resp.status_code == 403

    # Dynamically create task_type via Admin HTTP API without restarting
    put_resp = await client.put(
        "/api/v1/admin/task-types/biz-dyn/video.crawl",
        headers=admin_headers,
        json={
            "queue": "collect.video",
            "delivery_enabled": True,
            "artifact_retention_seconds": 1800,
            "e2e_timeout_seconds": 120,
        },
    )
    assert put_resp.status_code == 200
    body = put_resp.json()
    assert body["business_id"] == "biz-dyn"
    assert body["task_type"] == "video.crawl"
    assert body["queue"] == "collect.video"
    assert body["delivery_enabled"] is True
    assert body["artifact_retention_seconds"] == 1800

    # List & get reflect the newly created config
    list_resp = await client.get(
        "/api/v1/admin/task-types?business_id=biz-dyn", headers=admin_headers
    )
    assert list_resp.status_code == 200
    assert [item["task_type"] for item in list_resp.json()] == ["video.crawl"]

    get_resp = await client.get(
        "/api/v1/admin/task-types/biz-dyn/video.crawl", headers=admin_headers
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["e2e_timeout_seconds"] == 120

    # Open downstream subscription and immediately submit -> pull -> ack -> downstream pull
    async with app.state.session_factory.begin() as session:
        await open_subscription(
            session, "biz-dyn", "video.crawl", "etl-svc", "extract", "proc.video.etl"
        )

    sub_resp = await client.post(
        "/api/v1/tasks",
        headers=submit_headers,
        json={"task_type": "video.crawl", "payload": {"url": "https://example.com/v1"}},
    )
    assert sub_resp.status_code == 200
    sub_data = sub_resp.json()
    assert sub_data["queue"] == "collect.video"
    assert sub_data["task_kind"] == "source"
    src_tid = sub_data["task_id"]

    pull_resp = await client.post(
        "/api/v1/tasks/pull",
        headers=collector_headers,
        json={"queue": "collect.video", "worker_id": "cw-1", "batch_size": 1},
    )
    pulled = pull_resp.json()["tasks"][0]
    assert pulled["task_id"] == src_tid

    ack_resp = await client.post(
        f"/api/v1/tasks/{src_tid}/ack",
        headers=collector_headers,
        json={
            "queue": "collect.video",
            "worker_id": "cw-1",
            "lease_generation": pulled["lease_generation"],
            "artifacts": [{"storage": "oss", "uri": "oss://bucket/v1.mp4"}],
        },
    )
    assert ack_resp.status_code == 200
    assert ack_resp.json()["dispatch_count"] == 1

    assert await app.state.delivery_dispatcher.dispatch_once() == 1

    etl_pull = await client.post(
        "/api/v1/tasks/pull",
        headers=etl_headers,
        json={"queue": "proc.video.etl", "worker_id": "etl-1", "batch_size": 1},
    )
    etl_tasks = etl_pull.json()["tasks"]
    assert len(etl_tasks) == 1
    assert etl_tasks[0]["source_task_id"] == src_tid
    assert etl_tasks[0]["artifacts"][0]["uri"] == "oss://bucket/v1.mp4"

    # Dynamically disable delivery_enabled and verify immediate effect on new submissions
    upd_resp = await client.put(
        "/api/v1/admin/task-types/biz-dyn/video.crawl",
        headers=admin_headers,
        json={"queue": "collect.video", "delivery_enabled": False},
    )
    assert upd_resp.status_code == 200
    assert upd_resp.json()["delivery_enabled"] is False

    sub_disabled = await client.post(
        "/api/v1/tasks",
        headers=submit_headers,
        json={"task_type": "video.crawl", "payload": {"url": "https://example.com/v2"}},
    )
    assert sub_disabled.status_code == 200
    assert sub_disabled.json()["task_kind"] == "normal"


async def test_dynamic_task_type_validation_conflicts_and_delete_protection(app_bundle):
    app, client, _, _ = app_bundle

    _, admin_headers = await seed_service(app, "ops-admin", administrator=True)
    await seed_service(app, "etl-svc")

    # Reject HTTP rule inside default_services
    bad_http = await client.put(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
        json={
            "queue": "collect.orders",
            "default_services": [
                {
                    "recipient_service": "etl-svc",
                    "step": "etl",
                    "queue": "proc.orders",
                    "delivery_mode": "http",
                }
            ],
        },
    )
    assert bad_http.status_code == 400

    # Reject unconfirmed Kafka rule
    bad_kafka = await client.put(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
        json={
            "queue": "collect.orders",
            "default_services": [
                {
                    "recipient_service": "etl-svc",
                    "step": "etl",
                    "queue": "proc.orders",
                    "delivery_mode": "kafka",
                    "kafka_topic": "orders.topic",
                    "kafka_handoff_confirmed": False,
                }
            ],
        },
    )
    assert bad_kafka.status_code == 400

    # Create valid config and bind a subscription on queue proc.orders
    ok = await client.put(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
        json={"queue": "collect.orders", "delivery_enabled": True},
    )
    assert ok.status_code == 200
    async with app.state.session_factory.begin() as session:
        await open_subscription(
            session, "biz-val", "order.sync", "etl-svc", "etl", "proc.orders"
        )

    # Reject another task_type trying to reuse the subscription queue as its source queue
    conflict_q = await client.put(
        "/api/v1/admin/task-types/biz-val/order.conflict",
        headers=admin_headers,
        json={"queue": "proc.orders"},
    )
    assert conflict_q.status_code == 409

    # Reject deleting a task_type that still has ResultSubscription rows
    del_blocked = await client.delete(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert del_blocked.status_code == 409

    # Remove subscription and verify delete succeeds
    async with app.state.session_factory.begin() as session:
        await session.execute(
            delete(ResultSubscription).where(
                ResultSubscription.business_id == "biz-val",
                ResultSubscription.task_type == "order.sync",
            )
        )
    del_ok = await client.delete(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert del_ok.status_code == 200
    assert del_ok.json()["deleted"] is True

    after_get = await client.get(
        "/api/v1/admin/task-types/biz-val/order.sync",
        headers=admin_headers,
    )
    assert after_get.status_code == 404


async def test_admin_cli_task_type_commands(app_bundle):
    app, _, _, _ = app_bundle

    async with app.state.session_factory.begin() as session:
        created = await execute(
            session,
            parser().parse_args(
                [
                    "upsert-task-type",
                    "biz-cli",
                    "doc.parse",
                    "collect.docs",
                    "--artifact-retention-seconds",
                    "7200",
                    "--shared-grants-json",
                    json.dumps(
                        [
                            {
                                "recipient_service": "archive",
                                "step": "archive",
                                "queue": "proc.archive",
                            }
                        ]
                    ),
                ]
            ),
        )
        assert created["business_id"] == "biz-cli"
        assert created["queue"] == "collect.docs"
        assert created["delivery_enabled"] is True
        assert created["artifact_retention_seconds"] == 7200
        assert len(created["shared_grants"]) == 1

        listed = await execute(
            session,
            parser().parse_args(["list-task-types", "--business", "biz-cli"]),
        )
        assert len(listed) == 1
        assert listed[0]["task_type"] == "doc.parse"

        deleted = await execute(
            session,
            parser().parse_args(["delete-task-type", "biz-cli", "doc.parse"]),
        )
        assert deleted == {"deleted": True, "business_id": "biz-cli", "task_type": "doc.parse"}

        empty = await execute(
            session,
            parser().parse_args(["list-task-types", "--business", "biz-cli"]),
        )
        assert empty == []
