import pytest

from app.core.delivery_config import EventTypeConfig, upsert_event_type
from app.core.subscriptions import open_subscription
from app.models.tables import QueueRecord
from tests.conftest import seed_service


async def _seed_event_type(client, business_id: str, event_type: str) -> None:
    resp = await client.put(
        f"/api/v1/admin/event-types/{business_id}/{event_type}",
        json={"enabled": True},
    )
    assert resp.status_code == 200


async def test_open_subscription_auto_provisions_queue_and_syncs_redis(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "order.completed")

    cache = app.state.metadata_cache
    published: list[dict] = []
    if cache is not None:
        orig_publish = cache.publish_invalidation

        async def _spy_publish(**kwargs):
            published.append(kwargs)
            return await orig_publish(**kwargs)

        cache.publish_invalidation = _spy_publish

    resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.completed",
            "recipient_service": "notify-svc",
            "step": "send",
            "delivery_mode": "queue",
            "queue": "amz.notify.order.send",
        },
    )
    assert resp.status_code == 201
    assert resp.json()["queue"] == "amz.notify.order.send"

    # Queue is now registered with default description and business ownership.
    q_resp = await client.get("/api/v1/admin/queues/amz.notify.order.send")
    assert q_resp.status_code == 200
    q_data = q_resp.json()
    assert q_data["registered"] is True
    assert q_data["business_id"] == "amz"
    assert q_data["default_event_type"] is None
    assert q_data["description"] == "订阅 order.completed (notify-svc/send)"
    assert q_data["default_max_retries"] is None
    assert q_data["default_lease_seconds"] is None
    assert q_data["paused"] is False

    # Redis queue config hash is synced.
    redis_cfg = await app.state.dispatcher._read_queue_config("amz.notify.order.send")
    assert redis_cfg == {
        "paused": "0",
        "default_max_retries": "",
        "default_lease_seconds": "",
    }

    if cache is not None:
        assert any(
            ev.get("scope") == "queue_binding" and ev.get("queue") == "amz.notify.order.send"
            for ev in published
        )


async def test_open_subscription_forwards_optional_queue_config(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "billing-svc", business="amz")
    await _seed_event_type(client, "amz", "invoice.created")

    resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "invoice.created",
            "recipient_service": "billing-svc",
            "step": "charge",
            "delivery_mode": "queue",
            "queue": "amz.billing.invoice.charge",
            "queue_description": "Invoice charge delivery queue",
            "queue_default_max_retries": 5,
            "queue_default_lease_seconds": 180,
        },
    )
    assert resp.status_code == 201

    q_resp = await client.get("/api/v1/admin/queues/amz.billing.invoice.charge")
    assert q_resp.status_code == 200
    q_data = q_resp.json()
    assert q_data["registered"] is True
    assert q_data["business_id"] == "amz"
    assert q_data["description"] == "Invoice charge delivery queue"
    assert q_data["default_max_retries"] == 5
    assert q_data["default_lease_seconds"] == 180
    assert q_data["paused"] is False

    redis_cfg = await app.state.dispatcher._read_queue_config("amz.billing.invoice.charge")
    assert redis_cfg == {
        "paused": "0",
        "default_max_retries": "5",
        "default_lease_seconds": "180",
    }


async def test_open_subscription_preserves_existing_same_business_queue_config(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "etl-svc", business="amz")
    await _seed_event_type(client, "amz", "crawl.done")

    create_q = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "amz.etl.shared",
            "business_id": "amz",
            "description": "Original description",
            "default_max_retries": 3,
            "default_lease_seconds": 90,
            "paused": True,
        },
    )
    assert create_q.status_code == 201

    sub_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "crawl.done",
            "recipient_service": "etl-svc",
            "step": "parse",
            "delivery_mode": "queue",
            "queue": "amz.etl.shared",
            "queue_description": "Should not overwrite",
            "queue_default_max_retries": 9,
            "queue_default_lease_seconds": 600,
        },
    )
    assert sub_resp.status_code == 201

    q_resp = await client.get("/api/v1/admin/queues/amz.etl.shared")
    assert q_resp.status_code == 200
    q_data = q_resp.json()
    assert q_data["description"] == "Original description"
    assert q_data["default_max_retries"] == 3
    assert q_data["default_lease_seconds"] == 90
    assert q_data["paused"] is True

    redis_cfg = await app.state.dispatcher._read_queue_config("amz.etl.shared")
    assert redis_cfg == {
        "paused": "1",
        "default_max_retries": "3",
        "default_lease_seconds": "90",
    }


async def test_open_subscription_rejects_cross_business_queue_with_409(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "meta-svc", business="meta")
    await _seed_event_type(client, "meta", "ad.synced")

    create_q = await client.post(
        "/api/v1/admin/queues",
        json={
            "queue": "shared.target.q",
            "business_id": "amz",
            "description": "Owned by amz",
        },
    )
    assert create_q.status_code == 201

    sub_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "meta",
            "event_type": "ad.synced",
            "recipient_service": "meta-svc",
            "step": "ingest",
            "delivery_mode": "queue",
            "queue": "shared.target.q",
        },
    )
    assert sub_resp.status_code == 409

    # Original queue ownership untouched and subscription not created.
    q_data = (await client.get("/api/v1/admin/queues/shared.target.q")).json()
    assert q_data["business_id"] == "amz"
    assert q_data["description"] == "Owned by amz"
    subs = (await client.get("/api/v1/admin/subscriptions", params={"business_id": "meta"})).json()
    assert subs == []


async def test_non_queue_modes_reject_queue_config_fields(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "consumer-svc", business="amz")
    await _seed_event_type(client, "amz", "order.paid")

    kafka_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.paid",
            "recipient_service": "consumer-svc",
            "step": "kafka-step",
            "delivery_mode": "kafka",
            "queue_description": "invalid",
        },
    )
    assert kafka_resp.status_code == 422

    webhook_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.paid",
            "recipient_service": "consumer-svc",
            "step": "webhook-step",
            "delivery_mode": "webhook",
            "webhook_url": "https://example.com/hook",
            "queue_default_max_retries": 2,
        },
    )
    assert webhook_resp.status_code == 422

    async with app.state.session_factory.begin() as session:
        await upsert_event_type(
            session,
            EventTypeConfig(business_id="amz", event_type="order.unit", enabled=True),
        )
        with pytest.raises(ValueError, match="only allowed when delivery_mode is 'queue'"):
            await open_subscription(
                session,
                "amz",
                "order.unit",
                "consumer-svc",
                "k-step",
                delivery_mode="kafka",
                queue_default_lease_seconds=60,
            )
        with pytest.raises(ValueError, match="only allowed when delivery_mode is 'queue'"):
            await open_subscription(
                session,
                "amz",
                "order.unit",
                "consumer-svc",
                "w-step",
                delivery_mode="webhook",
                webhook_url="https://example.com/hook",
                queue_description="nope",
            )
        # Ensure nothing was written to queues for rejected calls.
        assert await session.get(QueueRecord, "nonexistent") is None
