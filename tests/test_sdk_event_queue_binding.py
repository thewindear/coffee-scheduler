import asyncio
import logging

import fakeredis.aioredis
import httpx
import pytest
from coffee_scheduler_worker import (
    QueueSubscriptionItem,
    QueueSubscriptionsResponse,
    SchedulerClient,
    Task,
    TaskRouter,
    WorkerApp,
)
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.main import create_app
from tests.conftest import seed_service


def _client_for(app, headers: dict[str, str]) -> SchedulerClient:
    token = headers["Authorization"].removeprefix("Bearer ")
    return SchedulerClient(
        "http://test",
        token,
        transport=httpx.ASGITransport(app=app),
    )


@pytest.fixture
async def queue_sub_env(tmp_path):
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'sdk_queue_subs.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        max_receipt_bytes=16384,
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    app = create_app(
        settings=settings,
        redis_client=fake_redis,
        db_engine=engine,
    )
    async with app.router.lifespan_context(app):
        _, admin_headers = await seed_service(app, "test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=admin_headers
        ) as admin_http:
            yield app, admin_http

    await fake_redis.aclose()
    await engine.dispose()


async def _create_event_type(admin_http: httpx.AsyncClient, business_id: str, event_type: str) -> None:
    resp = await admin_http.put(
        f"/api/v1/admin/event-types/{business_id}/{event_type}",
        json={"enabled": True},
    )
    assert resp.status_code == 200, resp.text


async def _create_queue_sub(
    admin_http: httpx.AsyncClient,
    *,
    business_id: str,
    event_type: str,
    recipient_service: str,
    step: str,
    queue: str,
    enabled: bool = True,
) -> None:
    resp = await admin_http.post(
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
    assert resp.status_code in (200, 201), resp.text
    if not enabled:
        patch_resp = await admin_http.patch(
            f"/api/v1/admin/subscriptions/{business_id}/{event_type}/{recipient_service}/{step}",
            json={"enabled": False},
        )
        assert patch_resp.status_code == 200, patch_resp.text


async def test_sdk_queue_subscriptions_filtering_disabled_and_304(queue_sub_env):
    app, admin_http = queue_sub_env
    _, etl_headers = await seed_service(app, "etl-service", business="meta")
    await seed_service(app, "other-service", business="meta")

    await _create_event_type(admin_http, "meta", "media.asset.download.completed")
    await _create_event_type(admin_http, "meta", "media.asset.archived")
    await _create_event_type(admin_http, "shop", "order.paid")

    # Queue subscription (enabled)
    await _create_queue_sub(
        admin_http,
        business_id="meta",
        event_type="media.asset.download.completed",
        recipient_service="etl-service",
        step="notify",
        queue="meta.etl-service.media_download.notify",
        enabled=True,
    )
    # Queue subscription (disabled -> must still be returned for draining)
    await _create_queue_sub(
        admin_http,
        business_id="meta",
        event_type="media.asset.archived",
        recipient_service="etl-service",
        step="cleanup",
        queue="meta.etl-service.media_archived.cleanup",
        enabled=False,
    )
    # Another business queue subscription for the same service
    await _create_queue_sub(
        admin_http,
        business_id="shop",
        event_type="order.paid",
        recipient_service="etl-service",
        step="sync",
        queue="shop.etl-service.order_paid.sync",
        enabled=True,
    )
    # Another service's subscription (must be isolated)
    await _create_queue_sub(
        admin_http,
        business_id="meta",
        event_type="media.asset.download.completed",
        recipient_service="other-service",
        step="audit",
        queue="meta.other-service.media_download.audit",
        enabled=True,
    )
    # Webhook subscription for etl-service (must be excluded)
    wh_resp = await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "meta",
            "event_type": "media.asset.download.completed",
            "recipient_service": "etl-service",
            "step": "webhook_step",
            "delivery_mode": "webhook",
            "webhook_url": "https://example.com/hook",
        },
    )
    assert wh_resp.status_code in (200, 201), wh_resp.text

    async with _client_for(app, etl_headers) as client:
        resp = await client.get_queue_subscriptions()
        assert isinstance(resp, QueueSubscriptionsResponse)
        assert resp.service_name == "etl-service"
        assert resp.business_id == "meta"
        assert len(resp.config_version) == 16
        assert [(s.business_id, s.event_type, s.step, s.queue, s.enabled) for s in resp.subscriptions] == [
            ("meta", "media.asset.archived", "cleanup", "meta.etl-service.media_archived.cleanup", False),
            ("meta", "media.asset.download.completed", "notify", "meta.etl-service.media_download.notify", True),
            ("shop", "order.paid", "sync", "shop.etl-service.order_paid.sync", True),
        ]

        # Same version -> 304 -> None
        unchanged = await client.get_queue_subscriptions(version=resp.config_version)
        assert unchanged is None

    # Raw HTTP check for ETag header on 304
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=etl_headers
    ) as raw_client:
        r304 = await raw_client.get(
            "/api/v1/sdk/queue-subscriptions",
            params={"version": resp.config_version},
        )
        assert r304.status_code == 304
        assert r304.headers.get("etag") == resp.config_version

    # Mutate enabled state -> config_version changes and returns 200
    patch_resp = await admin_http.patch(
        "/api/v1/admin/subscriptions/meta/media.asset.archived/etl-service/cleanup",
        json={"enabled": True},
    )
    assert patch_resp.status_code == 200, patch_resp.text
    async with _client_for(app, etl_headers) as client:
        updated = await client.get_queue_subscriptions(version=resp.config_version)
        assert updated is not None
        assert updated.config_version != resp.config_version


class _StubClient:
    def __init__(self, response: QueueSubscriptionsResponse | None):
        self.response = response
        self.get_queue_subs_calls = 0
        self.pulled: list[str] = []

    async def get_queue_subscriptions(self, *, version: str | None = None):
        self.get_queue_subs_calls += 1
        return self.response

    async def pull(self, queue: str, worker_id: str, *, batch_size: int = 1):
        self.pulled.append(queue)
        return []

    async def aclose(self) -> None:
        return None


def test_event_registration_validation_and_atomic_router_merge():
    client = _StubClient(None)
    app = WorkerApp(client=client, auto_renew=True, execution_timeout=30)
    router = TaskRouter(capacity=4, execution_timeout=60)

    # Sync handler rejected
    with pytest.raises(TypeError):
        @app.on_event("media.asset.download.completed")
        def sync_handler(task: Task):
            return None

    # Empty event_type / business_id / step rejected
    with pytest.raises(ValueError, match="event_type"):
        @app.on_event("   ")
        async def bad_event(task: Task):
            return None

    with pytest.raises(ValueError, match="business_id"):
        @app.on_event("evt", business_id="")
        async def bad_biz(task: Task):
            return None

    with pytest.raises(ValueError, match="step"):
        @router.on_event("evt", step="  ")
        async def bad_step(task: Task):
            return None

    @router.task("q.one")
    async def q_one(task: Task):
        return None

    @router.on_event("evt.one", execution_timeout=None, worker_id="custom-w")
    async def evt_one(task: Task):
        return None

    # Decorator returns original function unchanged
    assert asyncio.iscoroutinefunction(evt_one)

    # Duplicate key on router
    with pytest.raises(ValueError, match="Duplicate"):
        @router.on_event("evt.one")
        async def dup_evt(task: Task):
            return None

    # Pre-register conflicting event on app -> include_router MUST be atomic (no q.one added)
    @app.on_event("evt.one")
    async def existing_evt(task: Task):
        return None

    with pytest.raises(ValueError, match="Duplicate"):
        app.include_router(router)
    assert "q.one" not in app.queues

    # Fresh app merges both queue and event routes with 3-tier inheritance
    app2 = WorkerApp(client=client, auto_renew=True, execution_timeout=30)
    app2.include_router(router)
    assert "q.one" in app2.queues
    spec = app2._event_specs[(None, "evt.one", None)]
    assert spec.auto_renew is True
    assert spec.capacity == 4
    assert spec.execution_timeout is None
    assert spec.worker_id == "custom-w"


async def test_resolve_event_subscriptions_branches(caplog):
    subs = QueueSubscriptionsResponse(
        service_name="etl-service",
        business_id="meta",
        config_version="v1",
        subscriptions=[
            QueueSubscriptionItem("meta", "media.asset.download.completed", "notify", "meta.etl.media.notify", True),
            QueueSubscriptionItem("meta", "media.multi", "step_a", "meta.etl.multi.a", True),
            QueueSubscriptionItem("meta", "media.multi", "step_b", "meta.etl.multi.b", True),
            QueueSubscriptionItem("meta", "media.disabled", "drain", "meta.etl.disabled.drain", False),
            QueueSubscriptionItem("other", "media.asset.download.completed", "notify", "other.etl.media.notify", True),
        ],
    )

    # 1. Default business_id inference + idempotency + disabled warning
    client = _StubClient(subs)
    app = WorkerApp(client=client)

    @app.on_event("media.asset.download.completed")
    async def h_media(task: Task):
        return None

    @app.on_event("media.disabled")
    async def h_disabled(task: Task):
        return None

    with caplog.at_level(logging.WARNING):
        resolved = await app.resolve_event_subscriptions()
    assert resolved == {
        (None, "media.asset.download.completed", None): "meta.etl.media.notify",
        (None, "media.disabled", None): "meta.etl.disabled.drain",
    }
    assert any("disabled" in rec.message for rec in caplog.records)
    assert client.get_queue_subs_calls == 1

    # Idempotent second call does NOT hit the server again
    resolved2 = await app.resolve_event_subscriptions()
    assert resolved2 == resolved
    assert client.get_queue_subs_calls == 1

    # 2. Zero match with auto_subscribe=False -> RuntimeError with diagnostics
    app_miss = WorkerApp(client=_StubClient(subs), auto_subscribe=False)

    @app_miss.on_event("does.not.exist")
    async def h_miss(task: Task):
        return None

    with pytest.raises(RuntimeError, match="No queue subscription found"):
        await app_miss.resolve_event_subscriptions()

    # 3. Ambiguous multi-match -> RuntimeError listing candidates
    app_amb = WorkerApp(client=_StubClient(subs))

    @app_amb.on_event("media.multi")
    async def h_amb(task: Task):
        return None

    with pytest.raises(RuntimeError, match="Ambiguous queue subscription") as exc_info:
        await app_amb.resolve_event_subscriptions()
    assert "step_a" in str(exc_info.value)
    assert "step_b" in str(exc_info.value)

    # Disambiguate with explicit step
    app_step = WorkerApp(client=_StubClient(subs))

    @app_step.on_event("media.multi", step="step_b")
    async def h_step_b(task: Task):
        return None

    assert await app_step.resolve_event_subscriptions() == {
        (None, "media.multi", "step_b"): "meta.etl.multi.b"
    }

    # 4. Target queue collision with @app.task -> atomic ValueError
    app_col = WorkerApp(client=_StubClient(subs))

    @app_col.task("meta.etl.media.notify")
    async def h_q(task: Task):
        return None

    @app_col.on_event("media.asset.download.completed")
    async def h_e(task: Task):
        return None

    @app_col.on_event("media.disabled")
    async def h_d(task: Task):
        return None

    with pytest.raises(ValueError, match="already registered"):
        await app_col.resolve_event_subscriptions()
    # Atomic: h_d must NOT have been registered
    assert "meta.etl.disabled.drain" not in app_col.queues

    # 5. Pure @app.task app calling run() never requests queue subscriptions
    pure_client = _StubClient(subs)
    pure_app = WorkerApp(client=pure_client, poll_interval=0.01)

    @pure_app.task("q.only")
    async def h_only(task: Task):
        return None

    async def stop_soon():
        await asyncio.sleep(0.03)
        pure_app.stop()

    await asyncio.gather(
        pure_app.run(install_signal_handlers=False),
        stop_soon(),
    )
    assert pure_client.get_queue_subs_calls == 0

    # 6. Empty app raises RuntimeError
    empty_app = WorkerApp(client=_StubClient(subs))
    with pytest.raises(RuntimeError, match="No task handlers"):
        await empty_app.run(install_signal_handlers=False)


async def test_end_to_end_event_binding_run_once_and_run(queue_sub_env):
    app, admin_http = queue_sub_env
    _, producer_headers = await seed_service(
        app,
        "producer-svc",
        business="meta",
        grants=[
            Grant(
                operation="event_emit",
                business_id="meta",
                event_type="media.asset.download.completed",
            )
        ],
    )
    _, etl_headers = await seed_service(
        app,
        "etl-service",
        business="meta",
        grants=[
            Grant(
                operation="pull",
                business_id="meta",
                queue="meta.etl-service.media_download.notify",
            )
        ],
    )
    await _create_event_type(admin_http, "meta", "media.asset.download.completed")
    await _create_queue_sub(
        admin_http,
        business_id="meta",
        event_type="media.asset.download.completed",
        recipient_service="etl-service",
        step="notify",
        queue="meta.etl-service.media_download.notify",
        enabled=True,
    )

    # Emit event and dispatch to target queue
    async with _client_for(app, producer_headers) as producer:
        emitted = await producer.emit_event(
            "media.asset.download.completed",
            business_id="meta",
            summary={"asset_id": "img-1"},
        )
        assert emitted.dispatch_count == 1
    await app.state.delivery_dispatcher.dispatch_once()

    seen: list[dict] = []
    async with _client_for(app, etl_headers) as etl_client:
        worker_app = WorkerApp(client=etl_client, poll_interval=0.01)

        @worker_app.on_event("media.asset.download.completed")
        async def handle_download(task: Task):
            seen.append(task.payload)
            return {"processed": True}

        with pytest.raises(KeyError):
            await worker_app.run_once_event("unknown.event")

        ack = await worker_app.run_once_event("media.asset.download.completed")
        assert ack is not None
        assert ack.status == "SUCCEEDED"
        assert len(seen) == 1
        assert seen[0]["summary"] == {"asset_id": "img-1"}
