import asyncio
from dataclasses import dataclass, field
from typing import Any

import fakeredis.aioredis
import httpx
import pytest
from coffee_scheduler_worker import (
    EventContext,
    KafkaEventConsumer,
    KafkaReceiptItem,
    SchedulerClient,
    Worker,
)
from coffee_scheduler_worker.kafka_consumer import (
    ReceiptBatcher,
    parse_kafka_headers,
    should_process_message,
)
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.main import create_app
from app.services.kafka_publisher import InMemoryKafkaClient
from tests.conftest import seed_service


@dataclass
class _FakeRecord:
    topic: str
    value: bytes
    headers: list[tuple[str, bytes]] = field(default_factory=list)
    key: bytes | None = None


class _FakeAioKafkaConsumer:
    def __init__(self, connection, topic: str, group_id: str) -> None:
        self.connection = connection
        self.topic = topic
        self.group_id = group_id
        self.started = False
        self.stopped = False
        self.commits = 0
        self._queue: asyncio.Queue[_FakeRecord] = asyncio.Queue()

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def commit(self) -> None:
        self.commits += 1

    async def getone(self) -> _FakeRecord:
        return await self._queue.get()

    def push(self, record: _FakeRecord) -> None:
        self._queue.put_nowait(record)


def _client_for(app, headers: dict[str, str]) -> SchedulerClient:
    token = headers["Authorization"].removeprefix("Bearer ")
    return SchedulerClient(
        "http://test",
        token,
        transport=httpx.ASGITransport(app=app),
    )


@pytest.fixture
async def sdk_kafka_env(tmp_path):
    enc_key = Fernet.generate_key().decode("utf-8")
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'sdk_kafka.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        max_receipt_bytes=16384,
        kafka_enabled=True,
        kafka_auto_create_topics=True,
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
        ) as admin_http:
            yield app, admin_http, kafka_client

    await fake_redis.aclose()
    await engine.dispose()


def test_missing_aiokafka_raises_clear_importerror_without_affecting_worker():
    assert Worker is not None
    with pytest.raises(ImportError, match=r"coffee-scheduler-worker\[kafka\]"):
        KafkaEventConsumer(base_url="http://test", token="tok")


def test_header_parsing_and_target_filtering():
    raw = [
        ("x-cs-dispatch-kind", b"rerun"),
        ("x-cs-target-service", b"svc-b"),
        ("x-cs-target-step", b"etl"),
        ("x-cs-dispatch-id", b"disp-1"),
    ]
    headers = parse_kafka_headers(raw)
    assert should_process_message(headers, service_name="svc-b", step="etl") is True
    assert should_process_message(headers, service_name="svc-a", step="etl") is False
    assert should_process_message(headers, service_name="svc-b", step="other") is False
    assert should_process_message({"x-cs-dispatch-kind": "normal"}, service_name="svc-a", step="x") is True


async def test_scheduler_client_kafka_config_and_receipts(sdk_kafka_env):
    app, admin_http, _ = sdk_kafka_env
    _, svc_headers = await seed_service(app, "svc-client", business="biz-c")
    await admin_http.put(
        "/api/v1/admin/services/svc-client/kafka-config",
        json={
            "bootstrap_servers": "kafka.internal:9092",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "PLAIN",
            "sasl_username": "u",
            "sasl_password": "pw",
        },
    )
    await admin_http.put("/api/v1/admin/event-types/biz-c/doc.ready", json={"enabled": True})
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-c",
            "event_type": "doc.ready",
            "recipient_service": "svc-client",
            "step": "parse",
            "delivery_mode": "kafka",
        },
    )

    async with _client_for(app, svc_headers) as sdk_client:
        cfg = await sdk_client.get_kafka_config()
        assert cfg is not None
        assert cfg.service_name == "svc-client"
        assert cfg.kafka_configured is True
        assert cfg.connection is not None
        assert cfg.connection.sasl_password == "pw"
        assert len(cfg.subscriptions) == 1
        assert cfg.subscriptions[0].topic == "cs.events.biz-c.doc.ready"

        unchanged = await sdk_client.get_kafka_config(version=cfg.config_version)
        assert unchanged is None


async def test_receipt_batcher_triggers_and_graceful_flush():
    sent_batches: list[list[dict[str, Any]]] = []
    attempts = 0

    class _FakeClient:
        async def report_kafka_receipts_batch(self, receipts):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RuntimeError("transient 503")
            sent_batches.append([r.to_payload() for r in receipts])
            return None

    batcher = ReceiptBatcher(
        _FakeClient(),  # type: ignore[arg-type]
        batch_size=2,
        flush_interval=0.5,
        max_retries=2,
        retry_base_delay=0.01,
    )
    batcher.start()
    batcher.enqueue(KafkaReceiptItem(event_id="ev-1", step="s1", status="CONSUMED", duration_ms=5))
    batcher.enqueue(KafkaReceiptItem(event_id="ev-2", step="s1", status="CONSUMED", duration_ms=6))
    await asyncio.sleep(0.08)
    assert len(sent_batches) == 1
    assert len(sent_batches[0]) == 2

    # Remaining item flushed on graceful shutdown
    batcher.enqueue(KafkaReceiptItem(event_id="ev-3", step="s1", status="FAILED", error_message="err"))
    await batcher.flush_and_close()
    assert len(sent_batches) == 2
    assert sent_batches[1][0]["event_id"] == "ev-3"


async def test_kafka_consumer_e2e_filtering_retry_dag_and_hot_reload(sdk_kafka_env):
    app, admin_http, kafka_client = sdk_kafka_env
    _, producer_headers = await seed_service(
        app,
        "producer-svc",
        business="biz-e",
        grants=[
            Grant("event_emit", "biz-e", "", ""),
            Grant("task_read", "biz-e", "", ""),
            Grant("task_rerun", "biz-e", "", ""),
        ],
    )
    _, svc_a_headers = await seed_service(
        app,
        "svc-a",
        business="biz-e",
        grants=[Grant("event_emit", "biz-e", "", "item.etl_done")],
    )
    _, svc_b_headers = await seed_service(app, "svc-b", business="biz-e")

    await admin_http.put(
        "/api/v1/admin/services/svc-a/kafka-config",
        json={"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"},
    )
    await admin_http.put(
        "/api/v1/admin/services/svc-b/kafka-config",
        json={"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"},
    )
    await admin_http.put("/api/v1/admin/event-types/biz-e/item.raw", json={"enabled": True})
    await admin_http.put("/api/v1/admin/event-types/biz-e/item.etl_done", json={"enabled": True})
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-e",
            "event_type": "item.raw",
            "recipient_service": "svc-a",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-e",
            "event_type": "item.raw",
            "recipient_service": "svc-b",
            "step": "notify",
            "delivery_mode": "kafka",
        },
    )

    created_consumers: list[_FakeAioKafkaConsumer] = []

    def _factory(conn, topic: str, group_id: str) -> _FakeAioKafkaConsumer:
        c = _FakeAioKafkaConsumer(conn, topic, group_id)
        created_consumers.append(c)
        return c

    sdk_a = _client_for(app, svc_a_headers)
    consumer_a = KafkaEventConsumer(
        client=sdk_a,
        max_retries=1,
        retry_base_delay=0.01,
        config_poll_interval=60.0,
        receipt_batch_size=10,
        receipt_flush_interval=0.05,
        consumer_factory=_factory,
    )

    handled_a: list[str] = []
    attempts_for_fail = 0

    @consumer_a.on("item.raw", step="etl")
    async def handle_a(ctx: EventContext):
        nonlocal attempts_for_fail
        if ctx.summary.get("should_fail"):
            attempts_for_fail += 1
            raise RuntimeError("boom-etl")
        handled_a.append(ctx.event_id)
        await ctx.emit_event("item.etl_done", summary={"from": ctx.event_id})
        return {"ok": True}

    await consumer_a.start()
    assert len(created_consumers) == 1
    fake_c_a = created_consumers[0]
    assert fake_c_a.started is True

    # 1. Emit root event & publish via Outbox -> feed to fake consumer A
    async with _client_for(app, producer_headers) as prod_client:
        ev1 = await prod_client.emit_event("item.raw", summary={"id": 1})
    assert await app.state.delivery_dispatcher.publish_kafka_once() == 1
    msg1 = kafka_client.messages[-1]
    fake_c_a.push(
        _FakeRecord(
            topic=msg1["topic"],
            value=msg1["value"],
            headers=[(k, v.encode("utf-8")) for k, v in msg1["headers"].items()],
        )
    )

    # 2. Push a targeted rerun meant for svc-b -> svc-a MUST skip, commit, and report NO receipt
    rerun_resp = await admin_http.post(
        f"/api/v1/events/{ev1.event_id}/deliveries/svc-b/notify/rerun",
        headers=producer_headers,
        json={"idempotency_key": "rerun-b-skip"},
    )
    assert rerun_resp.status_code == 200
    assert await app.state.delivery_dispatcher.publish_kafka_once() == 1
    msg_rerun_b = kafka_client.messages[-1]
    fake_c_a.push(
        _FakeRecord(
            topic=msg_rerun_b["topic"],
            value=msg_rerun_b["value"],
            headers=[(k, v.encode("utf-8")) for k, v in msg_rerun_b["headers"].items()],
        )
    )

    # 3. Emit failing event -> retries once (max_retries=1 => 2 total attempts), commits, reports FAILED
    async with _client_for(app, producer_headers) as prod_client:
        ev2 = await prod_client.emit_event("item.raw", summary={"should_fail": True})
    assert await app.state.delivery_dispatcher.publish_kafka_once() == 1
    msg2 = kafka_client.messages[-1]
    fake_c_a.push(
        _FakeRecord(
            topic=msg2["topic"],
            value=msg2["value"],
            headers=[(k, v.encode("utf-8")) for k, v in msg2["headers"].items()],
        )
    )

    await asyncio.sleep(0.25)
    assert handled_a == [ev1.event_id]
    assert attempts_for_fail == 2
    assert fake_c_a.commits == 3  # ev1 + skipped rerun for svc-b + failed ev2

    # Verify Trace 1 shows CONSUMED for svc-a AND downstream item.etl_done event with depth=1
    async with _client_for(app, producer_headers) as prod_client:
        trace1 = await prod_client.get_trace(ev1.trace_id)
    assert len(trace1["events"]) == 2
    child_ev = next(e for e in trace1["events"] if e["event_type"] == "item.etl_done")
    assert child_ev["parent_event_id"] == ev1.event_id
    assert child_ev["depth"] == 1
    disp_a_1 = next(d for d in trace1["dispatches"] if d["recipient_service"] == "svc-a")
    assert disp_a_1["status"] == "CONSUMED"
    disp_b_1 = next(
        d
        for d in trace1["dispatches"]
        if d["recipient_service"] == "svc-b" and d["dispatch_kind"] == "rerun"
    )
    assert disp_b_1["status"] == "KAFKA_PUBLISHED"  # Untouched by svc-a!

    # Verify Trace 2 shows FAILED with error_message
    async with _client_for(app, producer_headers) as prod_client:
        trace2 = await prod_client.get_trace(ev2.trace_id)
    disp_a_2 = next(d for d in trace2["dispatches"] if d["recipient_service"] == "svc-a")
    assert disp_a_2["status"] == "FAILED"
    assert disp_a_2["last_error"] == "boom-etl"

    # 4. Hot-reload: disable svc-a subscription -> sync_config_once stops fake_c_a
    await admin_http.patch(
        "/api/v1/admin/subscriptions/biz-e/item.raw/svc-a/etl",
        json={"enabled": False},
    )
    assert await consumer_a.sync_config_once() is True
    assert fake_c_a.stopped is True

    # Re-enable + rotate connection -> spawns new consumer
    await admin_http.patch(
        "/api/v1/admin/subscriptions/biz-e/item.raw/svc-a/etl",
        json={"enabled": True},
    )
    await admin_http.put(
        "/api/v1/admin/services/svc-a/kafka-config",
        json={"bootstrap_servers": "kafka-2:9092", "security_protocol": "PLAINTEXT"},
    )
    assert await consumer_a.sync_config_once() is True
    assert len(created_consumers) == 2
    assert created_consumers[1].connection.bootstrap_servers == "kafka-2:9092"

    await consumer_a.stop()
    await sdk_a.aclose()
    assert created_consumers[1].stopped is True
