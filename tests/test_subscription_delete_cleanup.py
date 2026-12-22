import uuid
from datetime import UTC, datetime

from sqlalchemy import select

from app.models.tables import (
    CronJob,
    DeliveryDispatch,
    EventRecord,
    EventSubscription,
    QueueRecord,
    ServiceGrant,
    SubscriptionQueue,
    TaskRecord,
)
from tests.conftest import seed_service


async def _seed_event_type(client, business_id: str, event_type: str) -> None:
    resp = await client.put(
        f"/api/v1/admin/event-types/{business_id}/{event_type}",
        json={"enabled": True},
    )
    assert resp.status_code == 200


async def _create_queue_sub(
    client,
    *,
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    queue: str,
) -> None:
    resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": business_id,
            "event_type": event_type,
            "recipient_service": recipient_service,
            "step": step,
            "delivery_mode": "queue",
            "queue": queue,
        },
    )
    assert resp.status_code == 201


def _spy_cache(app) -> list[dict]:
    published: list[dict] = []
    cache = app.state.metadata_cache
    if cache is not None:
        orig_publish = cache.publish_invalidation

        async def _spy_publish(**kwargs):
            published.append(kwargs)
            return await orig_publish(**kwargs)

        cache.publish_invalidation = _spy_publish
    return published


async def test_delete_single_queue_subscription_unbinds_orphan_and_preserves_history(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "order.completed")
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="order.completed",
        recipient_service="notify-svc",
        step="send",
        queue="amz.notify.order.send",
    )

    event_id = f"evt-{uuid.uuid4().hex[:8]}"
    task_id = f"tsk-{uuid.uuid4().hex[:8]}"
    dispatch_id = f"dsp-{uuid.uuid4().hex[:8]}"
    now = datetime.now(UTC).replace(tzinfo=None)
    now_ms = int(now.timestamp() * 1000)
    async with app.state.session_factory.begin() as session:
        session.add(
            EventRecord(
                event_id=event_id,
                business_id="amz",
                event_type="order.completed",
                trace_id=event_id,
                producer_id="worker-1",
                idempotency_key=f"idem-{event_id}",
                emitted_at_ms=now_ms,
                receipt_hash="a" * 64,
                summary={"order_id": 1},
                artifacts=[],
                extra={},
                recipient_snapshot=[],
                created_at=now,
            )
        )
        session.add(
            TaskRecord(
                task_id=task_id,
                business_id="amz",
                queue="amz.notify.order.send",
                idempotency_key=f"idem-{task_id}",
                payload={"order_id": 1},
                status="SUCCEEDED",
                max_retries=3,
                retry_count=0,
                lease_seconds=30,
                scheduled_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        session.add(
            DeliveryDispatch(
                dispatch_id=dispatch_id,
                event_id=event_id,
                trace_id=event_id,
                business_id="amz",
                recipient_service="notify-svc",
                step="send",
                target_queue="amz.notify.order.send",
                delivery_mode="queue",
                target_task_id=task_id,
                status="DISPATCHED",
                emitted_at_ms=now_ms,
                created_at=now,
                updated_at=now,
            )
        )

    published = _spy_cache(app)

    del_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.completed/notify-svc/send"
    )
    assert del_resp.status_code == 200
    assert del_resp.json() == {
        "deleted": True,
        "queue_unbound": True,
        "queue_deleted": False,
        "queue": "amz.notify.order.send",
    }

    async with app.state.session_factory() as session:
        assert (
            await session.get(
                EventSubscription, ("amz", "order.completed", "notify-svc", "send")
            )
            is None
        )
        assert await session.get(SubscriptionQueue, "amz.notify.order.send") is None
        grant = await session.get(
            ServiceGrant,
            {
                "service_name": "notify-svc",
                "operation": "pull",
                "business_id": "amz",
                "queue": "amz.notify.order.send",
                "event_type": "",
            },
        )
        assert grant is None
        assert await session.get(QueueRecord, "amz.notify.order.send") is not None
        assert await session.get(EventRecord, event_id) is not None
        assert (
            await session.scalar(
                select(TaskRecord).where(TaskRecord.task_id == task_id)
            )
            is not None
        )
        dispatches = (
            await session.scalars(
                select(DeliveryDispatch).where(DeliveryDispatch.event_id == event_id)
            )
        ).all()
        assert len(dispatches) == 1

    if app.state.metadata_cache is not None:
        assert any(
            ev.get("scope") == "subscription"
            and ev.get("business_id") == "amz"
            and ev.get("event_type") == "order.completed"
            for ev in published
        )
        assert any(
            ev.get("scope") == "subscription_queue"
            and ev.get("queue") == "amz.notify.order.send"
            for ev in published
        )
        assert any(
            ev.get("scope") == "service" and ev.get("service_name") == "notify-svc"
            for ev in published
        )

    # Deleting the queue itself is no longer deadlocked by the removed subscription.
    q_del = await client.delete("/api/v1/admin/queues/amz.notify.order.send")
    assert q_del.status_code == 204


async def test_delete_shared_queue_subscription_preserves_binding_and_grant(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "order.completed")
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="order.completed",
        recipient_service="notify-svc",
        step="send-a",
        queue="amz.notify.shared",
    )
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="order.completed",
        recipient_service="notify-svc",
        step="send-b",
        queue="amz.notify.shared",
    )

    del_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.completed/notify-svc/send-a",
        params={"cleanup_queue": True},
    )
    assert del_resp.status_code == 200
    assert del_resp.json() == {
        "deleted": True,
        "queue_unbound": False,
        "queue_deleted": False,
        "queue": "amz.notify.shared",
    }

    async with app.state.session_factory() as session:
        assert (
            await session.get(
                EventSubscription, ("amz", "order.completed", "notify-svc", "send-a")
            )
            is None
        )
        assert (
            await session.get(
                EventSubscription, ("amz", "order.completed", "notify-svc", "send-b")
            )
            is not None
        )
        assert await session.get(SubscriptionQueue, "amz.notify.shared") is not None
        assert await session.get(QueueRecord, "amz.notify.shared") is not None
        grant = await session.get(
            ServiceGrant,
            {
                "service_name": "notify-svc",
                "operation": "pull",
                "business_id": "amz",
                "queue": "amz.notify.shared",
                "event_type": "",
            },
        )
        assert grant is not None


async def test_delete_subscription_cleanup_queue_deletes_empty_queue(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "invoice.created")
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="invoice.created",
        recipient_service="notify-svc",
        step="send",
        queue="amz.notify.invoice.send",
    )

    published = _spy_cache(app)

    del_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/invoice.created/notify-svc/send",
        params={"cleanup_queue": True},
    )
    assert del_resp.status_code == 200
    assert del_resp.json() == {
        "deleted": True,
        "queue_unbound": True,
        "queue_deleted": True,
        "queue": "amz.notify.invoice.send",
    }

    async with app.state.session_factory() as session:
        assert (
            await session.get(
                EventSubscription, ("amz", "invoice.created", "notify-svc", "send")
            )
            is None
        )
        assert await session.get(SubscriptionQueue, "amz.notify.invoice.send") is None
        assert await session.get(QueueRecord, "amz.notify.invoice.send") is None
        grant = await session.get(
            ServiceGrant,
            {
                "service_name": "notify-svc",
                "operation": "pull",
                "business_id": "amz",
                "queue": "amz.notify.invoice.send",
                "event_type": "",
            },
        )
        assert grant is None

    redis_cfg = await app.state.dispatcher._read_queue_config("amz.notify.invoice.send")
    assert not redis_cfg

    if app.state.metadata_cache is not None:
        assert any(
            ev.get("scope") == "queue_binding"
            and ev.get("queue") == "amz.notify.invoice.send"
            for ev in published
        )


async def test_delete_subscription_cleanup_queue_conflict_rolls_back_on_ready_task(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "order.paid")
    queue = "amz.notify.order.paid"
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="order.paid",
        recipient_service="notify-svc",
        step="send",
        queue=queue,
    )

    from app.core.access import Identity
    from app.schemas.tasks import TaskSubmitRequest

    admin_identity = Identity(
        service_name="test-admin",
        business_id=None,
        administrator=True,
        grants=(),
    )
    await app.state.dispatcher.submit_task(
        TaskSubmitRequest(queue=queue, payload={"ok": True}),
        identity=admin_identity,
        route=(queue, None),
    )

    del_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.paid/notify-svc/send",
        params={"cleanup_queue": True},
    )
    assert del_resp.status_code == 409
    assert "ready_tasks" in del_resp.json()["detail"]

    async with app.state.session_factory() as session:
        assert (
            await session.get(
                EventSubscription, ("amz", "order.paid", "notify-svc", "send")
            )
            is not None
        )
        assert await session.get(SubscriptionQueue, queue) is not None
        assert await session.get(QueueRecord, queue) is not None
        grant = await session.get(
            ServiceGrant,
            {
                "service_name": "notify-svc",
                "operation": "pull",
                "business_id": "amz",
                "queue": queue,
                "event_type": "",
            },
        )
        assert grant is not None


async def test_delete_subscription_cleanup_queue_conflict_rolls_back_on_cron_job(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "notify-svc", business="amz")
    await _seed_event_type(client, "amz", "report.ready")
    queue = "amz.notify.report.ready"
    await _create_queue_sub(
        client,
        business_id="amz",
        event_type="report.ready",
        recipient_service="notify-svc",
        step="send",
        queue=queue,
    )

    now = datetime.now(UTC).replace(tzinfo=None)
    async with app.state.session_factory.begin() as session:
        session.add(
            CronJob(
                name="cron-blocker",
                business_id="amz",
                queue=queue,
                cron_expr="*/5 * * * *",
                payload={},
                enabled=True,
                next_run_at=now,
                created_at=now,
                updated_at=now,
            )
        )

    del_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/report.ready/notify-svc/send",
        params={"cleanup_queue": True},
    )
    assert del_resp.status_code == 409
    assert "cron_jobs" in del_resp.json()["detail"]

    async with app.state.session_factory() as session:
        assert (
            await session.get(
                EventSubscription, ("amz", "report.ready", "notify-svc", "send")
            )
            is not None
        )
        assert await session.get(SubscriptionQueue, queue) is not None
        assert await session.get(QueueRecord, queue) is not None


async def test_delete_kafka_and_webhook_subscriptions_and_errors(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "hook-svc", business="amz")
    _, non_admin_headers = await seed_service(app, "viewer-svc", business="amz")
    await _seed_event_type(client, "amz", "order.shipped")

    kafka_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.shipped",
            "recipient_service": "hook-svc",
            "step": "stream",
            "delivery_mode": "kafka",
        },
    )
    assert kafka_resp.status_code == 201

    webhook_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.shipped",
            "recipient_service": "hook-svc",
            "step": "push",
            "delivery_mode": "webhook",
            "webhook_url": "https://example.com/hook",
        },
    )
    assert webhook_resp.status_code == 201

    published = _spy_cache(app)

    # Non-admin denied.
    forbid_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.shipped/hook-svc/stream",
        headers=non_admin_headers,
    )
    assert forbid_resp.status_code == 403

    # Delete kafka.
    del_kafka = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.shipped/hook-svc/stream"
    )
    assert del_kafka.status_code == 200
    assert del_kafka.json() == {
        "deleted": True,
        "queue_unbound": False,
        "queue_deleted": False,
        "queue": None,
    }

    # Delete webhook.
    del_hook = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.shipped/hook-svc/push"
    )
    assert del_hook.status_code == 200
    assert del_hook.json() == {
        "deleted": True,
        "queue_unbound": False,
        "queue_deleted": False,
        "queue": None,
    }

    if app.state.metadata_cache is not None:
        assert any(
            ev.get("scope") == "subscription"
            and ev.get("business_id") == "amz"
            and ev.get("event_type") == "order.shipped"
            for ev in published
        )

    # Deleting again returns 404.
    missing_resp = await client.delete(
        "/api/v1/admin/subscriptions/amz/order.shipped/hook-svc/push"
    )
    assert missing_resp.status_code == 404
