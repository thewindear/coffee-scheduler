import hashlib
import hmac

import fakeredis.aioredis
import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.main import create_app
from app.models.tables import DeliveryDispatch
from app.services.webhook_publisher import (
    InMemoryWebhookPublisher,
    WebhookDeliveryResult,
    validate_webhook_url,
)
from tests.conftest import seed_service


@pytest.fixture
async def webhook_bundle(tmp_path):
    fernet_key = Fernet.generate_key().decode("utf-8")
    settings = Settings(
        _env_file=None,
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'webhook.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        webhook_enabled=True,
        webhook_retry_base_delay_ms=100,
        webhook_default_max_retries=2,
        webhook_secret_encryption_key=fernet_key,
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    publisher = InMemoryWebhookPublisher(allow_private_networks=False)
    app = create_app(
        settings=settings,
        redis_client=fake_redis,
        db_engine=engine,
        webhook_publisher=publisher,
    )
    async with app.router.lifespan_context(app):
        _, headers = await seed_service(app, "test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=headers
        ) as client:
            yield app, client, publisher, settings
    await fake_redis.aclose()
    await engine.dispose()


def test_ssrf_url_validation():
    for blocked in (
        "http://127.0.0.1:8080/hook",
        "https://10.0.0.1/hook",
        "http://169.254.169.254/latest/meta-data",
        "http://localhost:9000/hook",
        "ftp://example.com/hook",
        "https://user:pass@example.com/hook",
    ):
        with pytest.raises(ValueError):
            validate_webhook_url(blocked, allow_private_networks=False, resolve_dns=False)

    assert (
        validate_webhook_url(
            "http://127.0.0.1:8080/hook", allow_private_networks=True, resolve_dns=False
        )
        == "http://127.0.0.1:8080/hook"
    )
    assert (
        validate_webhook_url(
            "https://hooks.example.com/events", allow_private_networks=False, resolve_dns=False
        )
        == "https://hooks.example.com/events"
    )


async def test_webhook_subscription_secret_redaction_and_ssrf_guard(webhook_bundle):
    app, client, _, _ = webhook_bundle
    assert (
        await client.put("/api/v1/admin/event-types/amz/order.paid", json={"enabled": True})
    ).status_code == 200
    await seed_service(app, "notify-svc", business="amz")

    # SSRF URL rejected with 422
    bad_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.paid",
            "recipient_service": "notify-svc",
            "step": "hook",
            "delivery_mode": "webhook",
            "webhook_url": "http://169.254.169.254/latest/meta-data",
        },
    )
    assert bad_resp.status_code == 422

    # Valid webhook subscription hides secret plaintext
    ok_resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "amz",
            "event_type": "order.paid",
            "recipient_service": "notify-svc",
            "step": "hook",
            "delivery_mode": "webhook",
            "webhook_url": "https://hooks.example.com/order",
            "webhook_secret": "super-secret-key",
            "webhook_headers": {"X-Custom": "v1"},
            "webhook_timeout_seconds": 5,
            "webhook_max_retries": 2,
        },
    )
    assert ok_resp.status_code == 201
    body = ok_resp.json()
    assert body["delivery_mode"] == "webhook"
    assert body["webhook_url"] == "https://hooks.example.com/order"
    assert body["has_webhook_secret"] is True
    assert "webhook_secret" not in body
    assert "super-secret-key" not in ok_resp.text


async def test_webhook_mixed_fanout_hmac_retry_fail_and_rerun(webhook_bundle):
    app, client, publisher, _ = webhook_bundle
    assert (
        await client.put("/api/v1/admin/event-types/amz/crawl.done", json={"enabled": True})
    ).status_code == 200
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
            Grant("task_rerun", "amz", "", "crawl.done"),
            Grant("task_read", "amz"),
        ],
    )
    await seed_service(app, "etl-svc", business="amz")
    await seed_service(app, "bi-svc", business="amz")
    await seed_service(app, "hook-svc", business="amz")

    # Configure queue + kafka + webhook subscriptions on crawl.done
    for payload in (
        {
            "business_id": "amz",
            "event_type": "crawl.done",
            "recipient_service": "etl-svc",
            "step": "parse",
            "delivery_mode": "queue",
            "queue": "amz.etl",
        },
        {
            "business_id": "amz",
            "event_type": "crawl.done",
            "recipient_service": "bi-svc",
            "step": "stream",
            "delivery_mode": "kafka",
        },
        {
            "business_id": "amz",
            "event_type": "crawl.done",
            "recipient_service": "hook-svc",
            "step": "push",
            "delivery_mode": "webhook",
            "webhook_url": "https://hooks.example.com/crawl",
            "webhook_secret": "hmac-secret-123",
            "webhook_headers": {"X-Env": "prod", "X-Coffee-Signature": "spoofed"},
            "webhook_max_retries": 1,
        },
    ):
        assert (await client.post("/api/v1/admin/subscriptions", json=payload)).status_code == 201

    # Bind queue default event and verify EventTypes reports all 3 delivery modes
    assert (
        await client.post(
            "/api/v1/admin/queues",
            json={"queue": "amz.crawl", "business_id": "amz", "default_event_type": "crawl.done"},
        )
    ).status_code == 201
    et_data = (await client.get("/api/v1/admin/event-types/amz/crawl.done")).json()
    assert et_data["delivery_modes"] == ["kafka", "queue", "webhook"]

    # Submit + pull + ACK task -> fans out to all 3 modes
    await client.post(
        "/api/v1/tasks",
        headers=submitter_headers,
        json={"queue": "amz.crawl", "business_id": "amz", "payload": {"url": "https://a.com"}},
    )
    task = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=crawler_headers,
            json={"queue": "amz.crawl", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    ack_data = (
        await client.post(
            f"/api/v1/tasks/{task['task_id']}/ack",
            headers=crawler_headers,
            json={
                "queue": "amz.crawl",
                "worker_id": "w1",
                "lease_generation": task["lease_generation"],
                "summary": {"count": 9},
            },
        )
    ).json()
    assert ack_data["dispatch_count"] == 3
    event_id = ack_data["event_id"]

    # Attempt 1: 503 retryable -> stays PENDING with next_retry_at_ms
    publisher.scripted_results = [
        WebhookDeliveryResult(ok=False, retryable=True, http_status=503, duration_ms=12, error="HTTP 503"),
        WebhookDeliveryResult(ok=True, retryable=False, http_status=200, duration_ms=8),
    ]
    dd = app.state.delivery_dispatcher
    assert await dd.deliver_webhooks_once() == 1
    async with app.state.session_factory() as session:
        disp = (
            await session.scalars(
                select(DeliveryDispatch).where(
                    DeliveryDispatch.event_id == event_id,
                    DeliveryDispatch.delivery_mode == "webhook",
                )
            )
        ).one()
        assert disp.status == "PENDING"
        assert disp.webhook_attempts == 1
        assert disp.webhook_http_status == 503
        assert disp.webhook_next_retry_at_ms is not None
        # Force retry window due immediately
        disp_id = disp.dispatch_id

    async with app.state.session_factory.begin() as session:
        row = await session.get(DeliveryDispatch, disp_id)
        row.webhook_next_retry_at_ms = 0

    # Attempt 2: 200 -> WEBHOOK_SUCCEEDED + verify HMAC signature
    assert await dd.deliver_webhooks_once() == 1
    async with app.state.session_factory() as session:
        disp = await session.get(DeliveryDispatch, disp_id)
        assert disp.status == "WEBHOOK_SUCCEEDED"
        assert disp.webhook_attempts == 2
        assert disp.webhook_http_status == 200

    assert len(publisher.calls) == 2
    call = publisher.calls[1]
    assert call.headers["X-Env"] == "prod"
    ts = call.headers["X-Coffee-Timestamp"]
    expected_sig = (
        "sha256="
        + hmac.new(
            b"hmac-secret-123",
            f"{ts}.".encode("utf-8") + call.raw_body,
            hashlib.sha256,
        ).hexdigest()
    )
    assert call.headers["X-Coffee-Signature"] == expected_sig
    assert call.payload["summary"] == {"count": 9}

    # Test non-retryable 400 -> immediate WEBHOOK_FAILED, then rerun succeeds
    ev2 = (
        await client.post(
            "/api/v1/events",
            headers=crawler_headers,
            json={"event_type": "crawl.done", "summary": {"count": 1}},
        )
    ).json()
    ev2_id = ev2["event_id"]
    publisher.scripted_results = [
        WebhookDeliveryResult(ok=False, retryable=False, http_status=400, duration_ms=5, error="HTTP 400"),
        WebhookDeliveryResult(ok=True, retryable=False, http_status=204, duration_ms=4),
    ]
    assert await dd.deliver_webhooks_once() == 1
    async with app.state.session_factory() as session:
        disp2 = (
            await session.scalars(
                select(DeliveryDispatch).where(
                    DeliveryDispatch.event_id == ev2_id,
                    DeliveryDispatch.delivery_mode == "webhook",
                )
            )
        ).one()
        assert disp2.status == "WEBHOOK_FAILED"
        assert disp2.webhook_attempts == 1
        assert disp2.webhook_http_status == 400

    rerun_resp = await client.post(
        f"/api/v1/events/{ev2_id}/deliveries/hook-svc/push/rerun",
        headers=crawler_headers,
        json={"idempotency_key": "rerun-hook-1"},
    )
    assert rerun_resp.status_code == 200
    rerun_id = rerun_resp.json()["dispatch_id"]
    assert await dd.deliver_webhooks_once() == 1
    async with app.state.session_factory() as session:
        rerun_disp = await session.get(DeliveryDispatch, rerun_id)
        assert rerun_disp.status == "WEBHOOK_SUCCEEDED"
        assert rerun_disp.dispatch_kind == "rerun"
        assert rerun_disp.webhook_http_status == 204
