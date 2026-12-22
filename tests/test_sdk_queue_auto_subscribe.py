import asyncio
import logging

import fakeredis.aioredis
import httpx
import pytest
from coffee_scheduler_worker import (
    EnsureQueueSubscriptionResult,
    QueueSubscriptionsResponse,
    SchedulerClient,
    Task,
    WorkerApp,
)
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.core.subscriptions import suggest_subscription_queue_name
from app.main import create_app
from app.models.tables import (
    EventSubscription,
    QueueRecord,
    ServiceGrant,
    SubscriptionQueue,
)
from tests.conftest import seed_service


def _client_for(app, headers: dict[str, str]) -> SchedulerClient:
    token = headers["Authorization"].removeprefix("Bearer ")
    return SchedulerClient(
        "http://test",
        token,
        transport=httpx.ASGITransport(app=app),
    )


@pytest.fixture
async def auto_sub_env(tmp_path):
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'sdk_auto_sub.sqlite3'}",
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


async def _create_event_type(
    admin_http: httpx.AsyncClient,
    business_id: str,
    event_type: str,
    *,
    enabled: bool = True,
) -> None:
    resp = await admin_http.put(
        f"/api/v1/admin/event-types/{business_id}/{event_type}",
        json={"enabled": enabled},
    )
    assert resp.status_code == 200, resp.text


def test_suggest_subscription_queue_name_rules_and_collision_hash():
    assert (
        suggest_subscription_queue_name(
            "meta", "etl-service", "media.asset.download.completed", "default"
        )
        == "meta.etl.media.asset.download.default"
    )
    assert (
        suggest_subscription_queue_name(
            "meta/prod", "etl_service", "media / asset.created", "step/1"
        )
        == "meta_prod.etl.media_asset.step_1"
    )

    long_name = suggest_subscription_queue_name(
        "meta",
        "analytics-processor-service",
        "very.long.namespace.segment.media.asset.download.processing.pipeline.completed",
        "extract_step",
    )
    assert len(long_name) <= 64
    assert "/" not in long_name

    # Collision suffix is deterministic and stays <= 64 chars
    c1 = suggest_subscription_queue_name(
        "meta",
        "analytics-processor-service",
        "very.long.namespace.segment.media.asset.download.processing.pipeline.completed",
        "extract_step",
        collision_index=1,
    )
    c1_again = suggest_subscription_queue_name(
        "meta",
        "analytics-processor-service",
        "very.long.namespace.segment.media.asset.download.processing.pipeline.completed",
        "extract_step",
        collision_index=1,
    )
    c2 = suggest_subscription_queue_name(
        "meta",
        "analytics-processor-service",
        "very.long.namespace.segment.media.asset.download.processing.pipeline.completed",
        "extract_step",
        collision_index=2,
    )
    assert c1 == c1_again
    assert c1 != long_name
    assert c2 != c1
    assert len(c1) <= 64
    assert len(c2) <= 64
    assert "/" not in c1


async def test_ensure_endpoint_create_idempotent_concurrent_and_guards(auto_sub_env):
    app, admin_http = auto_sub_env
    _, etl_headers = await seed_service(app, "etl-service", business="meta")
    _, kafka_headers = await seed_service(app, "kafka-svc", business="meta")
    _, webhook_headers = await seed_service(app, "webhook-svc", business="meta")
    _, multi_headers = await seed_service(app, "multi-svc", business="meta")

    await _create_event_type(admin_http, "meta", "media.asset.download.completed", enabled=True)
    await _create_event_type(admin_http, "meta", "media.disabled", enabled=False)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=etl_headers
    ) as etl_http:
        # 1. First creation -> 201 Created
        r1 = await etl_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed"},
        )
        assert r1.status_code == 201, r1.text
        d1 = r1.json()
        assert d1 == {
            "business_id": "meta",
            "event_type": "media.asset.download.completed",
            "recipient_service": "etl-service",
            "step": "default",
            "queue": "meta.etl.media.asset.download.default",
            "enabled": True,
            "created": True,
        }

        # Verify DB records created in one transaction
        async with app.state.session_factory() as session:
            qrec = await session.get(QueueRecord, d1["queue"])
            assert qrec is not None and qrec.business_id == "meta"
            sq = await session.get(SubscriptionQueue, d1["queue"])
            assert sq is not None and (sq.business_id, sq.recipient_service) == (
                "meta",
                "etl-service",
            )
            sub = await session.get(
                EventSubscription,
                ("meta", "media.asset.download.completed", "etl-service", "default"),
            )
            assert sub is not None and sub.delivery_mode == "queue" and sub.queue == d1["queue"]
            grant = await session.get(
                ServiceGrant, ("etl-service", "pull", "meta", d1["queue"], "")
            )
            assert grant is not None

        # 2. Second call -> 200 OK, created=False
        r2 = await etl_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed"},
        )
        assert r2.status_code == 200, r2.text
        assert r2.json()["created"] is False
        assert r2.json()["queue"] == d1["queue"]

        # 3. Missing EventType -> 404
        r_missing = await etl_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "does.not.exist"},
        )
        assert r_missing.status_code == 404

        # 4. Disabled EventType -> 400
        r_disabled = await etl_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.disabled"},
        )
        assert r_disabled.status_code == 400

        # 5. Cross-business unauthorized -> 403
        r_forbidden = await etl_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed", "business_id": "other"},
        )
        assert r_forbidden.status_code == 403

    # 6. Concurrent first creation -> exactly one 201, rest 200, same queue
    _, race_headers = await seed_service(app, "race-service", business="meta")
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=race_headers
    ) as race_http:
        results = await asyncio.gather(
            *[
                race_http.post(
                    "/api/v1/sdk/queue-subscriptions/ensure",
                    json={"event_type": "media.asset.download.completed"},
                )
                for _ in range(4)
            ]
        )
    statuses = sorted(r.status_code for r in results)
    assert statuses == [200, 200, 200, 201], [(r.status_code, r.text) for r in results]
    queues = {r.json()["queue"] for r in results}
    assert len(queues) == 1

    # 7. Existing Kafka subscription -> 409 Conflict
    async with app.state.session_factory.begin() as session:
        session.add(
            EventSubscription(
                business_id="meta",
                event_type="media.asset.download.completed",
                recipient_service="kafka-svc",
                step="stream",
                queue=None,
                delivery_mode="kafka",
                kafka_group_id="cs.meta.kafka-svc.stream",
                enabled=True,
            )
        )
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=kafka_headers
    ) as kafka_http:
        rk = await kafka_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed"},
        )
        assert rk.status_code == 409
        assert "kafka" in rk.json()["detail"].lower()

    # 8. Existing Webhook subscription -> 409 Conflict
    w_resp = await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "meta",
            "event_type": "media.asset.download.completed",
            "recipient_service": "webhook-svc",
            "step": "hook",
            "delivery_mode": "webhook",
            "webhook_url": "https://example.com/hook",
        },
    )
    assert w_resp.status_code in (200, 201), w_resp.text
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=webhook_headers
    ) as webhook_http:
        rw = await webhook_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed"},
        )
        assert rw.status_code == 409
        assert "webhook" in rw.json()["detail"].lower()

    # 9. Multiple queue steps without step -> 409 ambiguity
    for st in ("step_a", "step_b"):
        mr = await admin_http.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "meta",
                "event_type": "media.asset.download.completed",
                "recipient_service": "multi-svc",
                "step": st,
                "delivery_mode": "queue",
                "queue": f"meta.multi.{st}",
            },
        )
        assert mr.status_code in (200, 201), mr.text
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers=multi_headers
    ) as multi_http:
        rm = await multi_http.post(
            "/api/v1/sdk/queue-subscriptions/ensure",
            json={"event_type": "media.asset.download.completed"},
        )
        assert rm.status_code == 409
        assert "step_a" in rm.json()["detail"]
        assert "step_b" in rm.json()["detail"]


async def test_ensure_endpoint_avoids_queue_collision_and_self_loop(auto_sub_env):
    app, admin_http = auto_sub_env
    await _create_event_type(admin_http, "meta", "media.asset.download.completed", enabled=True)
    _, svc_headers = await seed_service(app, "etl-service", business="meta")

    default_name = suggest_subscription_queue_name(
        "meta", "etl-service", "media.asset.download.completed", "default"
    )
    # Create a queue with the same name and default_event_type -> direct self-loop risk
    q_resp = await admin_http.post(
        "/api/v1/admin/queues",
        json={
            "queue": default_name,
            "business_id": "meta",
            "default_event_type": "media.asset.download.completed",
        },
    )
    assert q_resp.status_code in (200, 201), q_resp.text

    async with _client_for(app, svc_headers) as client:
        ensured = await client.ensure_queue_subscription("media.asset.download.completed")
        assert isinstance(ensured, EnsureQueueSubscriptionResult)
        assert ensured.created is True
        assert ensured.queue != default_name
        assert len(ensured.queue) <= 64
        assert ensured.queue.startswith(f"{default_name}_")


class _AutoSubStubClient:
    def __init__(
        self,
        subs: QueueSubscriptionsResponse,
        ensure_result: EnsureQueueSubscriptionResult | None = None,
        ensure_error: Exception | None = None,
    ):
        self.subs = subs
        self.ensure_result = ensure_result
        self.ensure_error = ensure_error
        self.ensure_calls: list[tuple[str, str | None, str | None]] = []

    async def get_queue_subscriptions(self, *, version: str | None = None):
        return self.subs

    async def ensure_queue_subscription(
        self,
        event_type: str,
        *,
        business_id: str | None = None,
        step: str | None = None,
    ) -> EnsureQueueSubscriptionResult:
        self.ensure_calls.append((event_type, business_id, step))
        if self.ensure_error is not None:
            raise self.ensure_error
        assert self.ensure_result is not None
        return self.ensure_result

    async def aclose(self) -> None:
        return None


async def test_worker_app_auto_subscribe_behavior_and_error_translation(caplog):
    empty_subs = QueueSubscriptionsResponse(
        service_name="etl-service",
        business_id="meta",
        config_version="v0",
        subscriptions=[],
    )

    # 1. auto_subscribe=True (default) -> ensures, logs INFO, binds queue
    ensured = EnsureQueueSubscriptionResult(
        business_id="meta",
        event_type="media.asset.download.completed",
        recipient_service="etl-service",
        step="default",
        queue="meta.etl.media.asset.download.default",
        enabled=True,
        created=True,
    )
    stub = _AutoSubStubClient(empty_subs, ensure_result=ensured)
    app = WorkerApp(client=stub)
    assert app.auto_subscribe is True

    @app.on_event("media.asset.download.completed")
    async def handle_dl(task: Task):
        return None

    with caplog.at_level(logging.INFO):
        resolved = await app.resolve_event_subscriptions()
    assert resolved == {
        (None, "media.asset.download.completed", None): "meta.etl.media.asset.download.default"
    }
    assert stub.ensure_calls == [("media.asset.download.completed", "meta", None)]
    assert any("Auto-subscribed" in rec.message for rec in caplog.records)

    # 2. auto_subscribe=False -> does not call ensure, fails fast with RuntimeError
    stub_off = _AutoSubStubClient(empty_subs, ensure_result=ensured)
    app_off = WorkerApp(client=stub_off, auto_subscribe=False)
    assert app_off.auto_subscribe is False

    @app_off.on_event("media.asset.download.completed")
    async def handle_dl_off(task: Task):
        return None

    with pytest.raises(RuntimeError, match="No queue subscription found"):
        await app_off.resolve_event_subscriptions()
    assert stub_off.ensure_calls == []

    # 3. 409 Conflict -> translated into clear RuntimeError
    req = httpx.Request("POST", "http://test/api/v1/sdk/queue-subscriptions/ensure")
    resp_409 = httpx.Response(
        409,
        json={"detail": "Already configured with delivery_mode='kafka'"},
        request=req,
    )
    stub_409 = _AutoSubStubClient(
        empty_subs,
        ensure_error=httpx.HTTPStatusError("conflict", request=req, response=resp_409),
    )
    app_409 = WorkerApp(client=stub_409)

    @app_409.on_event("media.asset.download.completed")
    async def handle_dl_409(task: Task):
        return None

    with pytest.raises(RuntimeError, match="kafka") as exc_info:
        await app_409.resolve_event_subscriptions()
    assert "409" in str(exc_info.value)


async def test_end_to_end_fanout_and_replica_load_balancing(auto_sub_env):
    app, admin_http = auto_sub_env
    await _create_event_type(admin_http, "meta", "media.asset.download.completed", enabled=True)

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
    _, svc_a_headers = await seed_service(app, "svc-a", business="meta")
    _, svc_b_headers = await seed_service(app, "svc-b", business="meta")

    async with (
        _client_for(app, svc_a_headers) as client_a1,
        _client_for(app, svc_a_headers) as client_a2,
        _client_for(app, svc_b_headers) as client_b,
        _client_for(app, producer_headers) as producer,
    ):
        app_a1 = WorkerApp(client=client_a1, worker_id="a-1", poll_interval=0.01)
        app_a2 = WorkerApp(client=client_a2, worker_id="a-2", poll_interval=0.01)
        app_b = WorkerApp(client=client_b, worker_id="b-1", poll_interval=0.01)

        seen_a: list[str] = []
        seen_b: list[str] = []

        @app_a1.on_event("media.asset.download.completed")
        async def handle_a1(task: Task):
            seen_a.append(f"a1:{task.payload['summary']['asset_id']}")
            return {"ok": True}

        @app_a2.on_event("media.asset.download.completed")
        async def handle_a2(task: Task):
            seen_a.append(f"a2:{task.payload['summary']['asset_id']}")
            return {"ok": True}

        @app_b.on_event("media.asset.download.completed")
        async def handle_b(task: Task):
            seen_b.append(f"b1:{task.payload['summary']['asset_id']}")
            return {"ok": True}

        res_a1 = await app_a1.resolve_event_subscriptions()
        res_a2 = await app_a2.resolve_event_subscriptions()
        res_b = await app_b.resolve_event_subscriptions()

        q_a1 = res_a1[(None, "media.asset.download.completed", None)]
        q_a2 = res_a2[(None, "media.asset.download.completed", None)]
        q_b = res_b[(None, "media.asset.download.completed", None)]

        # Same service replicas converge to one queue; different services get distinct queues
        assert q_a1 == q_a2
        assert q_a1 != q_b

        emitted = await producer.emit_event(
            "media.asset.download.completed",
            business_id="meta",
            summary={"asset_id": "video-42"},
        )
        assert emitted.dispatch_count == 2
        await app.state.delivery_dispatcher.dispatch_once()

        # Fan-out: svc-a receives 1 copy (competed by a1/a2), svc-b receives 1 copy
        ack_a1 = await app_a1.run_once_event("media.asset.download.completed")
        ack_a2 = await app_a2.run_once_event("media.asset.download.completed")
        ack_b = await app_b.run_once_event("media.asset.download.completed")

        assert ack_a1 is not None and ack_a1.status == "SUCCEEDED"
        assert ack_a2 is None
        assert ack_b is not None and ack_b.status == "SUCCEEDED"
        assert seen_a == ["a1:video-42"]
        assert seen_b == ["b1:video-42"]
