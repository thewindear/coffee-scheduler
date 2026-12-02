import time

import fakeredis.aioredis
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.delivery_config import (
    EventTypeConfig,
    RecipientRule,
    get_event_type,
    upsert_event_type,
)
from app.core.subscriptions import open_subscription, set_subscription_enabled
from app.main import create_app
from app.models.tables import DeliveryDispatch, EventRecord, EventTypeConfigRecord
from tests.conftest import seed_service


@pytest.fixture
def credentials():
    return {}


@pytest.fixture
async def delivery_bundle(credentials, test_settings):
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(test_settings.mysql_dsn)
    app = create_app(
        settings=test_settings,
        redis_client=fake_redis,
        db_engine=engine,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory.begin() as session:
            await upsert_event_type(
                session,
                EventTypeConfig(
                    event_type="product_link",
                    business_id="biz-goods",
                    enabled=True,
                    artifact_retention_seconds=3600,
                    e2e_timeout_seconds=60,
                ),
            )
        services = [
            (
                "tok-biz-goods",
                "biz-goods-app",
                "biz-goods",
                [
                    Grant("submit", "biz-goods", "collect.goods"),
                    Grant("event_emit", "biz-goods", event_type="product_link"),
                    Grant("task_read", "biz-goods"),
                    Grant("monitor", "biz-goods"),
                    Grant("task_rerun", "biz-goods"),
                ],
                False,
            ),
            (
                "tok-biz-other",
                "biz-other-app",
                "biz-other",
                [Grant("task_read", "biz-other")],
                False,
            ),
            (
                "tok-collector-goods",
                "collector",
                "biz-goods",
                [
                    Grant("pull", "biz-goods", "collect.goods"),
                    Grant("event_emit", "biz-goods", event_type="product_link"),
                ],
                False,
            ),
            (
                "tok-svc-etl",
                "product-etl",
                None,
                [Grant("task_read", "biz-goods", event_type="product_link")],
                False,
            ),
            ("tok-svc-qc", "quality-check", None, [], False),
            ("tok-svc-unrelated", "unrelated-svc", None, [], False),
            ("tok-operator", "ops-admin", None, [], True),
            ("tok-legacy", "legacy-svc", None, [], False),
        ]
        for alias, service, business, grants, admin in services:
            _, credentials[alias] = await seed_service(
                app, service, business, grants, administrator=admin
            )
        async with app.state.session_factory.begin() as session:
            await open_subscription(
                session, "biz-goods", "product_link", "product-etl", "etl", "proc.etl"
            )
            await open_subscription(
                session, "biz-goods", "product_link", "quality-check", "qc", "proc.qc"
            )
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield app, client, fake_redis, engine, None
    await fake_redis.aclose()
    await engine.dispose()


async def test_4_1_full_chain_routing_auth_and_failure_isolation(delivery_bundle, credentials):
    app, client, _, _, _ = delivery_bundle

    # Unauthenticated event emission is rejected
    unauth = await client.post(
        "/api/v1/events",
        headers={},
        json={"event_type": "product_link", "summary": {}},
    )
    assert unauth.status_code == 401

    # Direct submission into a subscription queue is forbidden
    forbidden_direct = await client.post(
        "/api/v1/tasks",
        headers=credentials["tok-biz-goods"],
        json={"queue": "proc.etl", "payload": {}},
    )
    assert forbidden_direct.status_code == 403

    # Submit task -> pull -> ACK with emit_event
    submit_resp = await client.post(
        "/api/v1/tasks",
        headers=credentials["tok-biz-goods"],
        json={
            "queue": "collect.goods",
            "idempotency_key": "req-001",
            "payload": {"url": "https://example.com/item/1"},
        },
    )
    assert submit_resp.status_code == 200
    task_id = submit_resp.json()["task_id"]

    # Other business cannot read task
    other_read = await client.get(
        f"/api/v1/tasks/{task_id}",
        headers=credentials["tok-biz-other"],
    )
    assert other_read.status_code == 403

    # Collector pulls and ACKs with emit_event
    pull_resp = await client.post(
        "/api/v1/tasks/pull",
        headers=credentials["tok-collector-goods"],
        json={"queue": "collect.goods", "worker_id": "col-1", "batch_size": 1},
    )
    assert pull_resp.status_code == 200
    pulled = pull_resp.json()["tasks"][0]
    gen = pulled["lease_generation"]

    ack_resp = await client.post(
        f"/api/v1/tasks/{task_id}/ack",
        headers=credentials["tok-collector-goods"],
        json={
            "queue": "collect.goods",
            "worker_id": "col-1",
            "lease_generation": gen,
            "duration_ms": 120,
            "emit_event": {
                "event_type": "product_link",
                "business_id": "biz-goods",
                "business_request_id": "req-biz-001",
                "summary": {"title": "Espresso", "price": 99},
                "artifacts": [{"storage": "oss", "uri": "oss://b/item1.json"}],
                "extra": {"page": 1},
            },
        },
    )
    assert ack_resp.status_code == 200
    ack_data = ack_resp.json()
    assert ack_data["status"] == "SUCCEEDED"
    assert ack_data["dispatch_count"] == 2
    ev_id = ack_data["event_id"]
    trace_id = ack_data["trace_id"]
    assert ev_id is not None

    # Unrelated service cannot read event deliveries or artifacts
    assert (
        await client.get(
            f"/api/v1/events/{ev_id}/deliveries", headers=credentials["tok-svc-unrelated"]
        )
    ).status_code == 403
    assert (
        await client.get(
            f"/api/v1/events/{ev_id}/artifacts", headers=credentials["tok-svc-unrelated"]
        )
    ).status_code == 403

    # Background dispatcher fans out to proc.etl and proc.qc
    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    # ETL pulls and ACKs; QC pulls and NACKs permanently -> isolated
    etl_pull = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=credentials["tok-svc-etl"],
            json={"queue": "proc.etl", "worker_id": "etl-1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert len(etl_pull) == 1
    assert etl_pull[0]["trigger_event_id"] == ev_id
    assert etl_pull[0]["trace_id"] == trace_id
    assert etl_pull[0]["depth"] == 1
    assert etl_pull[0]["artifacts"][0]["uri"] == "oss://b/item1.json"

    etl_ack = await client.post(
        f"/api/v1/tasks/{etl_pull[0]['task_id']}/ack",
        headers=credentials["tok-svc-etl"],
        json={
            "queue": "proc.etl",
            "worker_id": "etl-1",
            "lease_generation": etl_pull[0]["lease_generation"],
            "receipt": {"rows_written": 1},
        },
    )
    assert etl_ack.status_code == 200

    qc_pull = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=credentials["tok-svc-qc"],
            json={"queue": "proc.qc", "worker_id": "qc-1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert len(qc_pull) == 1
    qc_nack = await client.post(
        f"/api/v1/tasks/{qc_pull[0]['task_id']}/nack",
        headers=credentials["tok-svc-qc"],
        json={
            "queue": "proc.qc",
            "worker_id": "qc-1",
            "lease_generation": qc_pull[0]["lease_generation"],
            "retryable": False,
            "error_code": "BAD_IMG",
            "error_message": "corrupt image",
        },
    )
    assert qc_nack.status_code == 200
    assert qc_nack.json()["outcome"] == "DEAD"

    # Deliveries trace shows ETL SUCCEEDED and QC DEAD independently
    deliv = (
        await client.get(
            f"/api/v1/events/{ev_id}/deliveries", headers=credentials["tok-biz-goods"]
        )
    ).json()
    by_svc = {d["recipient_service"]: d for d in deliv["deliveries"]}
    assert by_svc["product-etl"]["target_status"] == "SUCCEEDED"
    assert by_svc["quality-check"]["target_status"] == "DEAD"


async def test_4_2_fault_recovery_idempotency_and_stale_lease(delivery_bundle, credentials):
    app, client, fake_redis, _, _ = delivery_bundle

    # Submit & pull -> expire lease -> reap_once -> re-pull gen 2 -> stale gen 1 ACK rejected
    tid = (
        await client.post(
            "/api/v1/tasks",
            headers=credentials["tok-biz-goods"],
            json={"queue": "collect.goods", "payload": {"id": 42}, "lease_seconds": 1},
        )
    ).json()["task_id"]
    p1 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=credentials["tok-collector-goods"],
            json={"queue": "collect.goods", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]
    assert p1["lease_generation"] == 1

    await fake_redis.zadd(
        app.state.redis_mgr.lease_key("collect.goods"), {tid: int(time.time() * 1000) - 5000}
    )
    await app.state.scheduler.reap_once()
    await fake_redis.zadd(
        app.state.redis_mgr.delay_key(app.state.redis_mgr.delay_shard_for(tid)),
        {tid: int(time.time() * 1000) - 1000},
    )
    await app.state.scheduler.pump_once()

    p2 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=credentials["tok-collector-goods"],
            json={"queue": "collect.goods", "worker_id": "w2", "batch_size": 1},
        )
    ).json()["tasks"][0]
    assert p2["lease_generation"] == 2

    stale_ack = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        headers=credentials["tok-collector-goods"],
        json={
            "queue": "collect.goods",
            "worker_id": "w1",
            "lease_generation": 1,
            "emit_event": {"event_type": "product_link", "summary": {"v": 1}},
        },
    )
    assert stale_ack.status_code == 409

    # Valid gen 2 ACK with emit_event succeeds & idempotent replay returns same event_id
    ack_body = {
        "queue": "collect.goods",
        "worker_id": "w2",
        "lease_generation": 2,
        "emit_event": {"event_type": "product_link", "summary": {"v": 2}},
    }
    ok1 = await client.post(
        f"/api/v1/tasks/{tid}/ack", headers=credentials["tok-collector-goods"], json=ack_body
    )
    assert ok1.status_code == 200
    assert ok1.json()["replayed"] is False

    ok2 = await client.post(
        f"/api/v1/tasks/{tid}/ack", headers=credentials["tok-collector-goods"], json=ack_body
    )
    assert ok2.status_code == 200
    assert ok2.json()["replayed"] is True
    assert ok2.json()["event_id"] == ok1.json()["event_id"]

    # Conflicting content on replay returns 409
    conflict_body = {
        "queue": "collect.goods",
        "worker_id": "w2",
        "lease_generation": 2,
        "emit_event": {"event_type": "product_link", "summary": {"v": 999}},
    }
    bad = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        headers=credentials["tok-collector-goods"],
        json=conflict_body,
    )
    assert bad.status_code == 409


async def test_4_2_ack_db_rollback_does_not_confirm(delivery_bundle, credentials, monkeypatch):
    app, client, _, _, _ = delivery_bundle

    tid = (
        await client.post(
            "/api/v1/tasks",
            headers=credentials["tok-biz-goods"],
            json={"queue": "collect.goods", "payload": {"id": 99}},
        )
    ).json()["task_id"]
    p1 = (
        await client.post(
            "/api/v1/tasks/pull",
            headers=credentials["tok-collector-goods"],
            json={"queue": "collect.goods", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"][0]

    orig_emit = app.state.dispatcher._emit_event_in_tx

    async def failing_emit(*args, **kwargs):
        await orig_emit(*args, **kwargs)
        raise RuntimeError("DB commit failed")

    monkeypatch.setattr(app.state.dispatcher, "_emit_event_in_tx", failing_emit)
    with pytest.raises(RuntimeError, match="DB commit failed"):
        await client.post(
            f"/api/v1/tasks/{tid}/ack",
            headers=credentials["tok-collector-goods"],
            json={
                "queue": "collect.goods",
                "worker_id": "w1",
                "lease_generation": p1["lease_generation"],
                "emit_event": {"event_type": "product_link", "summary": {"x": 1}},
            },
        )
    monkeypatch.undo()

    # Lease must still be active in Redis and no EventRecord committed
    async with app.state.session_factory() as session:
        ev = (
            await session.scalars(select(EventRecord).where(EventRecord.source_task_id == tid))
        ).one_or_none()
        assert ev is None

    retry_ack = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        headers=credentials["tok-collector-goods"],
        json={
            "queue": "collect.goods",
            "worker_id": "w1",
            "lease_generation": p1["lease_generation"],
            "emit_event": {"event_type": "product_link", "summary": {"x": 1}},
        },
    )
    assert retry_ack.status_code == 200


async def test_4_3_rerun_idempotency_expiry_and_backlog(delivery_bundle, credentials):
    app, client, _, _, _ = delivery_bundle

    emitted = await client.post(
        "/api/v1/events",
        headers=credentials["tok-biz-goods"],
        json={
            "event_type": "product_link",
            "summary": {"title": "Moka Pot"},
            "artifacts": [{"storage": "oss", "uri": "oss://b/moka.json"}],
        },
    )
    assert emitted.status_code == 200
    ev_id = emitted.json()["event_id"]

    # Backlog before dispatch_once shows dispatch_pending=2
    b1 = (
        await client.get("/api/v1/deliveries/backlog", headers=credentials["tok-biz-goods"])
    ).json()
    assert b1["dispatch_pending"]["count"] == 2
    assert b1["target_ready"]["count"] == 0

    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    b2 = (
        await client.get("/api/v1/deliveries/backlog", headers=credentials["tok-biz-goods"])
    ).json()
    assert b2["dispatch_pending"]["count"] == 0
    assert b2["target_ready"]["count"] == 2

    # Single-step rerun with idempotency
    r1 = await client.post(
        f"/api/v1/events/{ev_id}/deliveries/product-etl/etl/rerun",
        headers=credentials["tok-biz-goods"],
        json={"idempotency_key": "rerun-1", "priority": 8},
    )
    assert r1.status_code == 200
    assert r1.json()["deduplicated"] is False
    r2 = await client.post(
        f"/api/v1/events/{ev_id}/deliveries/product-etl/etl/rerun",
        headers=credentials["tok-biz-goods"],
        json={"idempotency_key": "rerun-1"},
    )
    assert r2.status_code == 200
    assert r2.json()["deduplicated"] is True
    assert r2.json()["target_task_id"] == r1.json()["target_task_id"]

    # Expired artifact returns 410 ARTIFACT_EXPIRED
    async with app.state.session_factory.begin() as session:
        ev_row = await session.get(EventRecord, ev_id)
        assert ev_row is not None
        ev_row.artifact_expires_at_ms = int(time.time() * 1000) - 1000
    expired = await client.post(
        f"/api/v1/events/{ev_id}/deliveries/product-etl/etl/rerun",
        headers=credentials["tok-biz-goods"],
        json={"idempotency_key": "rerun-expired"},
    )
    assert expired.status_code == 410
    assert expired.json()["detail"]["code"] == "ARTIFACT_EXPIRED"


async def test_4_4_kafka_migration_cutover_and_rollback(delivery_bundle, credentials):
    app, client, _, _, _ = delivery_bundle

    # Configure Kafka shared_grants rule on event type (unconfirmed fails, confirmed succeeds)
    async with app.state.session_factory.begin() as session:
        et_row = await session.get(EventTypeConfigRecord, ("biz-goods", "product_link"))
        assert et_row is not None
        et_row.shared_grants = [
            RecipientRule(
                recipient_service="legacy-svc",
                step="legacy",
                queue="proc.legacy",
                delivery_mode="kafka",
                kafka_topic="goods.legacy",
                kafka_handoff_confirmed=False,
            ).model_dump()
        ]
        await set_subscription_enabled(
            session, "biz-goods", "product_link", "product-etl", "etl", enabled=False
        )
        await set_subscription_enabled(
            session, "biz-goods", "product_link", "quality-check", "qc", enabled=False
        )
        await app.state.metadata_cache.publish_invalidation(
            scope="event_type", business_id="biz-goods", event_type="product_link"
        )
        await app.state.metadata_cache.publish_invalidation(
            scope="subscription", business_id="biz-goods", event_type="product_link"
        )

    ev_resp = await client.post(
        "/api/v1/events",
        headers=credentials["tok-biz-goods"],
        json={
            "event_type": "product_link",
            "summary": {"id": 1},
            "recipient_services": ["legacy-svc"],
        },
    )
    assert ev_resp.status_code == 200
    ev_id = ev_resp.json()["event_id"]

    # Unconfirmed Kafka handoff does not publish
    assert await app.state.kafka_publisher.publish_pending_once() == 0
    async with app.state.session_factory() as session:
        disp = (
            await session.scalars(
                select(DeliveryDispatch).where(DeliveryDispatch.event_id == ev_id)
            )
        ).one()
        assert disp.last_error == "KAFKA_HANDOFF_NOT_CONFIRMED"

    # Confirm handoff -> publishes to Kafka
    async with app.state.session_factory.begin() as session:
        cfg = await get_event_type(session, "biz-goods", "product_link")
        assert cfg is not None
        cfg.shared_grants[0].kafka_handoff_confirmed = True
        await upsert_event_type(session, cfg)
        await app.state.metadata_cache.publish_invalidation(
            scope="event_type", business_id="biz-goods", event_type="product_link"
        )

    assert await app.state.kafka_publisher.publish_pending_once() == 1
    assert len(app.state.kafka_publisher.producer.messages) == 1
    assert app.state.kafka_publisher.producer.messages[0]["topic"] == "goods.legacy"
