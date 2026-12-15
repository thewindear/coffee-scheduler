import json
import time

import fakeredis.aioredis
import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.core.crypto import decrypt_secret, encrypt_secret
from app.main import create_app
from app.models.tables import DeliveryDispatch, EventKafkaOutbox, EventSubscription, TaskRecord
from app.services.kafka_publisher import InMemoryKafkaClient
from tests.conftest import seed_service


@pytest.fixture
async def kafka_bundle(tmp_path):
    enc_key = Fernet.generate_key().decode("utf-8")
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'kafka_scheduler.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        max_receipt_bytes=16384,
        kafka_enabled=True,
        kafka_auto_create_topics=True,
        kafka_default_partitions=3,
        kafka_default_replication_factor=1,
        kafka_config_encryption_key=enc_key,
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    kafka_client = InMemoryKafkaClient()
    app = create_app(
        settings=settings,
        redis_client=fake_redis,
        db_engine=engine,
        kafka_client=kafka_client,
    )
    async with app.router.lifespan_context(app):
        _, admin_headers = await seed_service(app, "test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=admin_headers
        ) as client:
            yield app, client, kafka_client, settings

    await fake_redis.aclose()
    await engine.dispose()


def test_crypto_roundtrip_and_errors():
    key = Fernet.generate_key().decode("utf-8")
    cipher = encrypt_secret("super-secret-pw", key)
    assert cipher != "super-secret-pw"
    assert decrypt_secret(cipher, key) == "super-secret-pw"

    with pytest.raises(ValueError, match="KAFKA_CONFIG_ENCRYPTION_KEY is required"):
        encrypt_secret("pw", "")
    with pytest.raises(ValueError, match="valid 32-byte"):
        encrypt_secret("pw", "not-a-fernet-key")
    with pytest.raises(ValueError, match="Failed to decrypt"):
        decrypt_secret(cipher, Fernet.generate_key().decode("utf-8"))


async def test_service_kafka_config_crud_and_masking(kafka_bundle):
    app, client, _, _ = kafka_bundle
    await seed_service(app, "svc-ext", business="biz-k")

    # Missing config -> 404
    assert (await client.get("/api/v1/admin/services/svc-ext/kafka-config")).status_code == 404

    # Upsert SASL_SSL config
    put_resp = await client.put(
        "/api/v1/admin/services/svc-ext/kafka-config",
        json={
            "bootstrap_servers": "ext-kafka.example.com:9094",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "SCRAM-SHA-256",
            "sasl_username": "svc-ext-user",
            "sasl_password": "plain-password-123",
            "ssl_ca_pem": "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----",
        },
    )
    assert put_resp.status_code == 200
    body = put_resp.json()
    assert body["service_name"] == "svc-ext"
    assert body["bootstrap_servers"] == "ext-kafka.example.com:9094"
    assert body["security_protocol"] == "SASL_SSL"
    assert body["sasl_mechanism"] == "SCRAM-SHA-256"
    assert body["sasl_username"] == "svc-ext-user"
    assert body["has_sasl_password"] is True
    assert body["has_ssl_ca_pem"] is True
    assert body["config_version"] == 1
    assert "sasl_password" not in body
    assert "sasl_password_encrypted" not in body
    assert "plain-password-123" not in json.dumps(body)

    # Service summary & detail mask password
    svc_list = (await client.get("/api/v1/admin/services", params={"search": "svc-ext"})).json()
    assert svc_list[0]["kafka_configured"] is True
    svc_detail = (await client.get("/api/v1/admin/services/svc-ext")).json()
    assert svc_detail["kafka_config"]["has_sasl_password"] is True
    assert "plain-password-123" not in json.dumps(svc_detail)

    # Partial update with sasl_password=None preserves existing password & bumps config_version
    upd_resp = await client.put(
        "/api/v1/admin/services/svc-ext/kafka-config",
        json={
            "bootstrap_servers": "ext-kafka-2.example.com:9094",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "SCRAM-SHA-256",
            "sasl_username": "svc-ext-user",
            "sasl_password": None,
            "ssl_ca_pem": "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----",
        },
    )
    assert upd_resp.status_code == 200
    assert upd_resp.json()["config_version"] == 2
    assert upd_resp.json()["has_sasl_password"] is True

    # Delete Kafka config
    del_cfg = await client.delete("/api/v1/admin/services/svc-ext/kafka-config")
    assert del_cfg.status_code == 204
    assert (await client.get("/api/v1/admin/services/svc-ext/kafka-config")).status_code == 404

    # Re-bind then delete service -> cleans up ServiceKafkaConfig cleanly
    assert (
        await client.put(
            "/api/v1/admin/services/svc-ext/kafka-config",
            json={"bootstrap_servers": "10.0.0.5:9092", "security_protocol": "PLAINTEXT"},
        )
    ).status_code == 200
    assert (await client.delete("/api/v1/admin/services/svc-ext")).status_code == 204


async def test_dual_mode_subscriptions_topic_creation_and_sdk_config(kafka_bundle):
    app, client, kafka_client, _ = kafka_bundle
    await seed_service(app, "svc-pull", business="biz-d")
    _, svc_a_headers = await seed_service(app, "svc-a", business="biz-d")
    _, svc_b_headers = await seed_service(app, "svc-b", business="biz-d")

    # Configure event type without custom topic -> uses default cs.events.biz-d.item.crawled
    et_resp = await client.put(
        "/api/v1/admin/event-types/biz-d/item.crawled",
        json={"enabled": True},
    )
    assert et_resp.status_code == 200
    assert et_resp.json()["kafka_topic"] is None

    # Open queue subscription for svc-pull
    q_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-d",
            "event_type": "item.crawled",
            "recipient_service": "svc-pull",
            "step": "pull_step",
            "delivery_mode": "queue",
            "queue": "proc.pull",
        },
    )
    assert q_sub.status_code == 201
    assert q_sub.json()["delivery_mode"] == "queue"

    # Admin failure on first Kafka subscription rolls back cleanly (502, no dirty row)
    kafka_client.fail_ensure_topic = RuntimeError("TOPIC_AUTHORIZATION_FAILED")
    fail_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-d",
            "event_type": "item.crawled",
            "recipient_service": "svc-a",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )
    assert fail_sub.status_code == 502
    async with app.state.session_factory() as session:
        dirty = await session.get(EventSubscription, ("biz-d", "item.crawled", "svc-a", "etl"))
        assert dirty is None
    kafka_client.fail_ensure_topic = None

    # Open Kafka subscription for svc-a -> auto-creates default topic
    ka_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-d",
            "event_type": "item.crawled",
            "recipient_service": "svc-a",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )
    assert ka_sub.status_code == 201
    assert ka_sub.json()["delivery_mode"] == "kafka"
    assert ka_sub.json()["kafka_topic"] == "cs.events.biz-d.item.crawled"
    assert ka_sub.json()["kafka_group_id"] == "cs.biz-d.svc-a.etl"
    assert ka_sub.json()["queue"] is None
    assert "cs.events.biz-d.item.crawled" in kafka_client.topics

    # Conflicting delivery_mode or kafka_group_id -> 409
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-d",
                "event_type": "item.crawled",
                "recipient_service": "svc-a",
                "step": "etl",
                "delivery_mode": "queue",
                "queue": "proc.other",
            },
        )
    ).status_code == 409
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            json={
                "business_id": "biz-d",
                "event_type": "item.crawled",
                "recipient_service": "svc-a",
                "step": "etl",
                "delivery_mode": "kafka",
                "kafka_group_id": "other-group",
            },
        )
    ).status_code == 409

    # Bind Kafka connection for svc-b and open custom group subscription
    await client.put(
        "/api/v1/admin/services/svc-b/kafka-config",
        json={
            "bootstrap_servers": "public-kafka.example.com:9094",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "SCRAM-SHA-256",
            "sasl_username": "user-b",
            "sasl_password": "secret-b-password",
        },
    )
    await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-d",
            "event_type": "item.crawled",
            "recipient_service": "svc-b",
            "step": "index",
            "delivery_mode": "kafka",
            "kafka_group_id": "custom-group-b",
        },
    )

    # SDK config for svc-b returns decrypted credentials and ONLY svc-b's subscriptions
    sdk_b = await client.get("/api/v1/sdk/kafka-config", headers=svc_b_headers)
    assert sdk_b.status_code == 200
    b_data = sdk_b.json()
    assert b_data["service_name"] == "svc-b"
    assert b_data["kafka_configured"] is True
    assert b_data["connection"]["bootstrap_servers"] == "public-kafka.example.com:9094"
    assert b_data["connection"]["sasl_password"] == "secret-b-password"
    assert b_data["subscriptions"] == [
        {
            "business_id": "biz-d",
            "event_type": "item.crawled",
            "topic": "cs.events.biz-d.item.crawled",
            "group_id": "custom-group-b",
            "step": "index",
        }
    ]

    # Version match -> 304 Not Modified
    sdk_304 = await client.get(
        "/api/v1/sdk/kafka-config",
        headers=svc_b_headers,
        params={"version": b_data["config_version"]},
    )
    assert sdk_304.status_code == 304

    # Disable svc-b subscription -> config_version changes & subscription list becomes empty
    await client.patch(
        "/api/v1/admin/subscriptions/biz-d/item.crawled/svc-b/index",
        json={"enabled": False},
    )
    sdk_b_after = (await client.get("/api/v1/sdk/kafka-config", headers=svc_b_headers)).json()
    assert sdk_b_after["config_version"] != b_data["config_version"]
    assert sdk_b_after["subscriptions"] == []

    # svc-a has no kafka_config bound -> kafka_configured=False, only svc-a subscription
    sdk_a = (await client.get("/api/v1/sdk/kafka-config", headers=svc_a_headers)).json()
    assert sdk_a["kafka_configured"] is False
    assert sdk_a["connection"] is None
    assert len(sdk_a["subscriptions"]) == 1
    assert sdk_a["subscriptions"][0]["group_id"] == "cs.biz-d.svc-a.etl"


async def test_kafka_outbox_shared_publish_rerun_and_microbatch_receipts(kafka_bundle):
    app, client, kafka_client, _ = kafka_bundle
    _, producer_headers = await seed_service(
        app,
        "producer-svc",
        business="biz-k",
        grants=[
            Grant("event_emit", "biz-k", "", "order.done"),
            Grant("task_read", "biz-k", "", ""),
            Grant("task_rerun", "biz-k", "", "order.done"),
            Grant("monitor", "biz-k", "", ""),
        ],
    )
    _, svc_a_headers = await seed_service(app, "svc-a", business="biz-k")
    _, svc_b_headers = await seed_service(app, "svc-b", business="biz-k")
    await seed_service(app, "svc-shared", business="biz-k")

    await client.put(
        "/api/v1/admin/event-types/biz-k/order.done",
        json={
            "enabled": True,
            "kafka_topic": "custom.orders.topic",
            "shared_grants": [
                {
                    "recipient_service": "svc-shared",
                    "step": "audit",
                    "delivery_mode": "kafka",
                    "kafka_group_id": "grp-shared-audit",
                    "enabled": True,
                }
            ],
        },
    )
    await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-k",
            "event_type": "order.done",
            "recipient_service": "svc-a",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )
    await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-k",
            "event_type": "order.done",
            "recipient_service": "svc-b",
            "step": "notify",
            "delivery_mode": "kafka",
        },
    )

    # Emit event with shared_grants recipient
    emit_resp = await client.post(
        "/api/v1/events",
        headers=producer_headers,
        json={
            "business_id": "biz-k",
            "event_type": "order.done",
            "producer_id": "p-1",
            "summary": {"order_id": 42},
            "recipient_services": ["svc-shared"],
        },
    )
    assert emit_resp.status_code == 200
    ev_data = emit_resp.json()
    event_id = ev_data["event_id"]
    trace_id = ev_data["trace_id"]
    assert ev_data["dispatch_count"] == 3

    # Queue dispatcher must NOT project Kafka dispatches into TaskRecord
    assert await app.state.delivery_dispatcher.dispatch_once() == 0
    async with app.state.session_factory() as session:
        tasks = (await session.scalars(select(TaskRecord))).all()
        assert tasks == []
        outboxes = (
            await session.scalars(
                select(EventKafkaOutbox).where(EventKafkaOutbox.event_id == event_id)
            )
        ).all()
        # 1 normal outbox (shared between svc-a & svc-b) + 1 targeted shared outbox (svc-shared)
        assert sorted(o.dispatch_kind for o in outboxes) == ["normal", "shared"]

    # Simulated broker failure keeps outbox PENDING with last_error, then recovers on retry
    kafka_client.fail_publish = RuntimeError("BROKER_NOT_AVAILABLE")
    assert await app.state.delivery_dispatcher.publish_kafka_once() == 0
    async with app.state.session_factory() as session:
        normal_box = (
            await session.scalars(
                select(EventKafkaOutbox).where(
                    EventKafkaOutbox.event_id == event_id,
                    EventKafkaOutbox.dispatch_kind == "normal",
                )
            )
        ).one()
        assert normal_box.status == "PENDING"
        assert "BROKER_NOT_AVAILABLE" in (normal_box.last_error or "")

    kafka_client.fail_publish = None
    assert await app.state.delivery_dispatcher.publish_kafka_once() == 2
    assert len(kafka_client.messages) == 2

    normal_msg = next(m for m in kafka_client.messages if m["headers"]["x-cs-dispatch-kind"] == "normal")
    shared_msg = next(m for m in kafka_client.messages if m["headers"]["x-cs-dispatch-kind"] == "shared")
    assert normal_msg["topic"] == "custom.orders.topic"
    assert normal_msg["key"] == trace_id
    assert json.loads(normal_msg["value"])["summary"] == {"order_id": 42}
    assert shared_msg["headers"]["x-cs-target-service"] == "svc-shared"
    assert shared_msg["headers"]["x-cs-target-step"] == "audit"
    assert "x-cs-dispatch-id" in shared_msg["headers"]

    # Dispatches should now be KAFKA_PUBLISHED with partition & offset populated
    deliv_resp = (
        await client.get(f"/api/v1/events/{event_id}/deliveries", headers=producer_headers)
    ).json()["deliveries"]
    assert all(d["status"] == "KAFKA_PUBLISHED" for d in deliv_resp)
    deliv_by_svc = {d["recipient_service"]: d for d in deliv_resp}
    assert deliv_by_svc["svc-a"]["kafka_partition"] == normal_msg["partition"]
    assert deliv_by_svc["svc-a"]["kafka_offset"] == normal_msg["offset"]
    assert deliv_by_svc["svc-b"]["kafka_partition"] == normal_msg["partition"]
    assert deliv_by_svc["svc-b"]["kafka_offset"] == normal_msg["offset"]
    assert deliv_by_svc["svc-shared"]["kafka_partition"] == shared_msg["partition"]
    assert deliv_by_svc["svc-shared"]["kafka_offset"] == shared_msg["offset"]
    assert deliv_by_svc["svc-shared"]["kafka_offset"] != deliv_by_svc["svc-a"]["kafka_offset"]

    # Cross-service receipt forgery -> 403
    b_dispatch_id = next(d["dispatch_id"] for d in deliv_resp if d["recipient_service"] == "svc-b")
    forged = await client.post(
        "/api/v1/events/kafka-receipts/batch",
        headers=svc_a_headers,
        json={
            "receipts": [
                {
                    "event_id": event_id,
                    "step": "notify",
                    "dispatch_id": b_dispatch_id,
                    "status": "CONSUMED",
                }
            ]
        },
    )
    assert forged.status_code == 403

    # svc-a reports CONSUMED (by event_id + step) and duplicate is idempotent
    rec_a = await client.post(
        "/api/v1/events/kafka-receipts/batch",
        headers=svc_a_headers,
        json={
            "receipts": [
                {
                    "event_id": event_id,
                    "step": "etl",
                    "status": "CONSUMED",
                    "duration_ms": 37,
                    "consumed_at_ms": int(time.time() * 1000),
                    "receipt": {"rows": 10},
                }
            ]
        },
    )
    assert rec_a.status_code == 200
    assert rec_a.json() == {"updated_count": 1, "deduplicated_count": 0}

    dup_a = await client.post(
        "/api/v1/events/kafka-receipts/batch",
        headers=svc_a_headers,
        json={
            "receipts": [
                {
                    "event_id": event_id,
                    "step": "etl",
                    "status": "CONSUMED",
                    "duration_ms": 37,
                    "receipt": {"rows": 10},
                }
            ]
        },
    )
    assert dup_a.status_code == 200
    assert dup_a.json() == {"updated_count": 0, "deduplicated_count": 1}

    # svc-b reports FAILED
    rec_b = await client.post(
        "/api/v1/events/kafka-receipts/batch",
        headers=svc_b_headers,
        json={
            "receipts": [
                {
                    "event_id": event_id,
                    "step": "notify",
                    "status": "FAILED",
                    "duration_ms": 12,
                    "error_message": "downstream timeout",
                }
            ]
        },
    )
    assert rec_b.status_code == 200
    assert rec_b.json() == {"updated_count": 1, "deduplicated_count": 0}

    # Verify Trace & DeliveryStats reflect Kafka statuses
    trace_data = (
        await client.get(f"/api/v1/traces/{trace_id}", headers=producer_headers)
    ).json()
    by_svc = {d["recipient_service"]: d for d in trace_data["dispatches"]}
    assert by_svc["svc-a"]["status"] == "CONSUMED"
    assert by_svc["svc-a"]["duration_ms"] == 37
    assert by_svc["svc-a"]["kafka_partition"] == normal_msg["partition"]
    assert by_svc["svc-a"]["kafka_offset"] == normal_msg["offset"]
    assert by_svc["svc-shared"]["kafka_partition"] == shared_msg["partition"]
    assert by_svc["svc-shared"]["kafka_offset"] == shared_msg["offset"]
    assert by_svc["svc-b"]["status"] == "FAILED"
    assert by_svc["svc-b"]["last_error"] == "downstream timeout"

    stats = (
        await client.get(
            "/api/v1/deliveries/stats",
            headers=producer_headers,
            params={"business_id": "biz-k"},
        )
    ).json()
    assert stats["kafka_consumed_count"] == 1
    assert stats["kafka_failed_count"] == 1
    assert stats["kafka_published_count"] == 1  # svc-shared still KAFKA_PUBLISHED

    # Targeted Rerun for svc-b -> publishes rerun message with target headers & deduplicates
    rerun1 = await client.post(
        f"/api/v1/events/{event_id}/deliveries/svc-b/notify/rerun",
        headers=producer_headers,
        json={"idempotency_key": "rerun-b-1"},
    )
    assert rerun1.status_code == 200
    assert rerun1.json()["deduplicated"] is False
    rerun_disp_id = rerun1.json()["dispatch_id"]

    rerun2 = await client.post(
        f"/api/v1/events/{event_id}/deliveries/svc-b/notify/rerun",
        headers=producer_headers,
        json={"idempotency_key": "rerun-b-1"},
    )
    assert rerun2.status_code == 200
    assert rerun2.json()["deduplicated"] is True

    # Unpublished rerun dispatch has null partition & offset
    pending_delivs = (
        await client.get(f"/api/v1/events/{event_id}/deliveries", headers=producer_headers)
    ).json()["deliveries"]
    pending_rerun = next(d for d in pending_delivs if d["dispatch_id"] == rerun_disp_id)
    assert pending_rerun["status"] == "PENDING"
    assert pending_rerun["kafka_partition"] is None
    assert pending_rerun["kafka_offset"] is None

    assert await app.state.delivery_dispatcher.publish_kafka_once() == 1
    rerun_msg = kafka_client.messages[-1]
    assert rerun_msg["headers"]["x-cs-dispatch-kind"] == "rerun"
    assert rerun_msg["headers"]["x-cs-target-service"] == "svc-b"
    assert rerun_msg["headers"]["x-cs-target-step"] == "notify"
    assert rerun_msg["headers"]["x-cs-dispatch-id"] == rerun_disp_id

    # Published rerun dispatch exposes its own partition & offset
    after_rerun_delivs = (
        await client.get(f"/api/v1/events/{event_id}/deliveries", headers=producer_headers)
    ).json()["deliveries"]
    published_rerun = next(d for d in after_rerun_delivs if d["dispatch_id"] == rerun_disp_id)
    assert published_rerun["kafka_partition"] == rerun_msg["partition"]
    assert published_rerun["kafka_offset"] == rerun_msg["offset"]
    assert published_rerun["kafka_offset"] != deliv_by_svc["svc-b"]["kafka_offset"]

    # Mark artifact deleted -> rerun returns 410 Gone
    async with app.state.session_factory.begin() as session:
        from app.models.tables import EventRecord

        ev_row = await session.get(EventRecord, event_id)
        assert ev_row is not None
        ev_row.artifact_deleted = True

    gone = await client.post(
        f"/api/v1/events/{event_id}/deliveries/svc-b/notify/rerun",
        headers=producer_headers,
        json={"idempotency_key": "rerun-b-2"},
    )
    assert gone.status_code == 410

    # Verify DeliveryDispatch row exists for rerun
    async with app.state.session_factory() as session:
        rerun_row = await session.get(DeliveryDispatch, rerun_disp_id)
        assert rerun_row is not None
        assert rerun_row.status == "KAFKA_PUBLISHED"


async def test_event_type_kafka_partitions_and_online_expansion(kafka_bundle):
    app, client, kafka_client, _ = kafka_bundle
    await seed_service(app, "svc-part", administrator=False)

    # Validation rejects 0 and 129
    bad_zero = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": 0},
    )
    assert bad_zero.status_code == 422

    bad_max = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": 129},
    )
    assert bad_max.status_code == 422

    # Pre-configure kafka_partitions=6 before topic exists
    r_create = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": 6},
    )
    assert r_create.status_code == 200
    assert r_create.json()["kafka_partitions"] == 6
    topic = "cs.events.biz-p.order.paid"
    assert topic not in kafka_client.topics

    # First Kafka subscription creates topic with 6 partitions
    r_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-p",
            "event_type": "order.paid",
            "recipient_service": "svc-part",
            "step": "process",
            "delivery_mode": "kafka",
        },
    )
    assert r_sub.status_code == 201
    assert kafka_client.topic_partitions[topic] == 6

    # Expand partitions online to 10
    r_expand = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": 10},
    )
    assert r_expand.status_code == 200
    assert r_expand.json()["kafka_partitions"] == 10
    assert kafka_client.topic_partitions[topic] == 10

    # Reject reducing partitions from 10 to 4
    r_shrink = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": 4},
    )
    assert r_shrink.status_code == 400
    assert "reducing topic partitions" in r_shrink.json()["detail"]
    assert kafka_client.topic_partitions[topic] == 10

    # Clearing kafka_partitions to null preserves existing broker partitions
    r_clear = await client.put(
        "/api/v1/admin/event-types/biz-p/order.paid",
        json={"kafka_partitions": None},
    )
    assert r_clear.status_code == 200
    assert r_clear.json()["kafka_partitions"] is None
    assert kafka_client.topic_partitions[topic] == 10

    # Default fallback (kafka_partitions=None) uses KAFKA_DEFAULT_PARTITIONS (3)
    r_default_et = await client.put(
        "/api/v1/admin/event-types/biz-p/order.shipped",
        json={},
    )
    assert r_default_et.status_code == 200
    assert r_default_et.json()["kafka_partitions"] is None
    r_default_sub = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-p",
            "event_type": "order.shipped",
            "recipient_service": "svc-part",
            "step": "notify",
            "delivery_mode": "kafka",
        },
    )
    assert r_default_sub.status_code == 201
    assert kafka_client.topic_partitions["cs.events.biz-p.order.shipped"] == 3


@pytest.fixture
async def manual_kafka_bundle(tmp_path):
    enc_key = Fernet.generate_key().decode("utf-8")
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'manual_kafka.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        max_receipt_bytes=16384,
        kafka_enabled=True,
        kafka_auto_create_topics=False,
        kafka_default_partitions=3,
        kafka_default_replication_factor=1,
        kafka_config_encryption_key=enc_key,
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    kafka_client = InMemoryKafkaClient()
    app = create_app(
        settings=settings,
        redis_client=fake_redis,
        db_engine=engine,
        kafka_client=kafka_client,
    )
    async with app.router.lifespan_context(app):
        _, admin_headers = await seed_service(app, "test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=admin_headers
        ) as client:
            yield app, client, kafka_client, settings

    await fake_redis.aclose()
    await engine.dispose()


async def test_auth_me_exposes_kafka_topic_management_config(kafka_bundle, manual_kafka_bundle):
    _, auto_client, _, _ = kafka_bundle
    r_auto = await auto_client.get("/api/v1/auth/me")
    assert r_auto.status_code == 200
    assert r_auto.json()["kafka_enabled"] is True
    assert r_auto.json()["kafka_auto_create_topics"] is True
    assert r_auto.json()["kafka_default_partitions"] == 3

    _, manual_client, _, _ = manual_kafka_bundle
    r_manual = await manual_client.get("/api/v1/auth/me")
    assert r_manual.status_code == 200
    assert r_manual.json()["kafka_enabled"] is True
    assert r_manual.json()["kafka_auto_create_topics"] is False
    assert r_manual.json()["kafka_default_partitions"] == 3


async def test_manual_topic_mode_subscription_creation(manual_kafka_bundle):
    app, client, kafka_client, _ = manual_kafka_bundle
    await seed_service(app, "svc-m", administrator=False)

    # Pure queue event type can be created without touching Kafka
    r_et = await client.put("/api/v1/admin/event-types/biz-m/order.created", json={})
    assert r_et.status_code == 200

    # Missing topic -> rejected with topic name and default partition count (3)
    r_missing = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-m",
            "event_type": "order.created",
            "recipient_service": "svc-m",
            "step": "notify",
            "delivery_mode": "kafka",
        },
    )
    assert r_missing.status_code == 502
    detail = r_missing.json()["detail"]
    assert "cs.events.biz-m.order.created" in detail
    assert "3 partition(s)" in detail
    assert "cs.events.biz-m.order.created" not in kafka_client.topics

    # Pre-create topic on broker -> subscription creation succeeds
    kafka_client.topics.add("cs.events.biz-m.order.created")
    kafka_client.topic_partitions["cs.events.biz-m.order.created"] = 3
    r_ok = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-m",
            "event_type": "order.created",
            "recipient_service": "svc-m",
            "step": "notify",
            "delivery_mode": "kafka",
        },
    )
    assert r_ok.status_code == 201
    assert r_ok.json()["kafka_topic"] == "cs.events.biz-m.order.created"


async def test_manual_topic_mode_event_type_validation_and_partitions(manual_kafka_bundle):
    app, client, kafka_client, _ = manual_kafka_bundle
    await seed_service(app, "svc-et", administrator=False)

    # 1. Pure queue event type succeeds without Kafka check
    r_queue_only = await client.put(
        "/api/v1/admin/event-types/biz-m/queue.only",
        json={
            "shared_grants": [
                {
                    "recipient_service": "svc-et",
                    "step": "pull",
                    "delivery_mode": "queue",
                    "queue": "q-et",
                }
            ]
        },
    )
    assert r_queue_only.status_code == 200

    # 2. EventType with kafka_partitions when topic is missing -> 400 with topic + partitions
    r_missing_part = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={"kafka_partitions": 6},
    )
    assert r_missing_part.status_code == 400
    assert "cs.events.biz-m.order.paid" in r_missing_part.json()["detail"]
    assert "6 partition(s)" in r_missing_part.json()["detail"]
    assert (await client.get("/api/v1/admin/event-types/biz-m/order.paid")).status_code == 404

    # 3. EventType with delivery_mode="kafka" rule when topic is missing -> 400 with default partitions (3)
    r_missing_rule = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={
            "shared_grants": [
                {
                    "recipient_service": "svc-et",
                    "step": "notify",
                    "delivery_mode": "kafka",
                }
            ]
        },
    )
    assert r_missing_rule.status_code == 400
    assert "cs.events.biz-m.order.paid" in r_missing_rule.json()["detail"]
    assert "3 partition(s)" in r_missing_rule.json()["detail"]

    # 4. Pre-create topic with 3 partitions -> mismatch (6) returns 400 without expanding
    kafka_client.topics.add("cs.events.biz-m.order.paid")
    kafka_client.topic_partitions["cs.events.biz-m.order.paid"] = 3
    r_mismatch_grow = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={"kafka_partitions": 6},
    )
    assert r_mismatch_grow.status_code == 400
    assert "3 partition(s)" in r_mismatch_grow.json()["detail"]
    assert "requested 6" in r_mismatch_grow.json()["detail"]
    assert kafka_client.topic_partitions["cs.events.biz-m.order.paid"] == 3

    # 5. Mismatch smaller (2 vs 3) -> also returns 400
    r_mismatch_shrink = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={"kafka_partitions": 2},
    )
    assert r_mismatch_shrink.status_code == 400
    assert "3 partition(s)" in r_mismatch_shrink.json()["detail"]
    assert "requested 2" in r_mismatch_shrink.json()["detail"]

    # 6. Matching partition count (3) -> succeeds
    r_match = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={"kafka_partitions": 3},
    )
    assert r_match.status_code == 200
    assert r_match.json()["kafka_partitions"] == 3

    # 7. Clearing kafka_partitions to None -> succeeds
    r_clear = await client.put(
        "/api/v1/admin/event-types/biz-m/order.paid",
        json={"kafka_partitions": None},
    )
    assert r_clear.status_code == 200
    assert r_clear.json()["kafka_partitions"] is None


def test_aiokafka_client_ssl_context_fallback() -> None:
    import ssl

    from app.core.config import Settings
    from app.services.kafka_publisher import AioKafkaClient

    ssl_client = AioKafkaClient(
        Settings(
            kafka_bootstrap_servers="broker:9093",
            kafka_security_protocol="SASL_SSL",
            kafka_ssl_ca_pem=None,
        )
    )
    ssl_kwargs = ssl_client._connection_kwargs()
    assert isinstance(ssl_kwargs.get("ssl_context"), ssl.SSLContext)

    plain_client = AioKafkaClient(
        Settings(
            kafka_bootstrap_servers="broker:9092",
            kafka_security_protocol="PLAINTEXT",
            kafka_ssl_ca_pem=None,
        )
    )
    assert "ssl_context" not in plain_client._connection_kwargs()

