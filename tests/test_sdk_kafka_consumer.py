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


@dataclass(frozen=True)
class _FakeTopicPartition:
    topic: str
    partition: int


@dataclass
class _BatchFakeRecord:
    topic: str
    partition: int
    offset: int
    value: bytes
    headers: list[tuple[str, bytes]] = field(default_factory=list)
    key: bytes | None = None


class _BatchFakeAioKafkaConsumer:
    def __init__(self, connection, topic: str, group_id: str) -> None:
        self.connection = connection
        self.topic = topic
        self.group_id = group_id
        self.started = False
        self.stopped = False
        self.commits = 0
        self.committed_offsets: list[dict[Any, Any]] = []
        self._batches: asyncio.Queue[dict[Any, list[_BatchFakeRecord]]] = asyncio.Queue()

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def commit(self, offsets: dict[Any, Any] | None = None) -> None:
        self.commits += 1
        if offsets is not None:
            self.committed_offsets.append(dict(offsets))

    async def getmany(self, timeout_ms: int = 500) -> dict[Any, list[_BatchFakeRecord]]:
        return await self._batches.get()

    def push_batch(self, batch: dict[Any, list[_BatchFakeRecord]]) -> None:
        self._batches.put_nowait(batch)


def test_concurrency_mode_validation():
    with pytest.raises(ValueError, match="Unsupported concurrency_mode"):
        KafkaEventConsumer(
            base_url="http://test",
            token="tok",
            consumer_factory=_FakeAioKafkaConsumer,
            concurrency_mode="invalid",  # type: ignore[arg-type]
        )

    with pytest.raises(ValueError, match="consumer_instances must be an integer >= 1"):
        KafkaEventConsumer(
            base_url="http://test",
            token="tok",
            consumer_factory=_FakeAioKafkaConsumer,
            concurrency_mode="multi_consumer",
            consumer_instances=0,
        )

    with pytest.raises(ValueError, match="consumer_instances must be an integer >= 1"):
        KafkaEventConsumer(
            base_url="http://test",
            token="tok",
            consumer_factory=_FakeAioKafkaConsumer,
            concurrency_mode="multi_consumer",
            consumer_instances=True,  # type: ignore[arg-type]
        )

    with pytest.raises(ValueError, match="consumer_instances > 1 is only allowed"):
        KafkaEventConsumer(
            base_url="http://test",
            token="tok",
            consumer_factory=_FakeAioKafkaConsumer,
            concurrency_mode="per_partition",
            consumer_instances=3,
        )

    with pytest.raises(ValueError, match="consumer_instances > 1 is only allowed"):
        KafkaEventConsumer(
            base_url="http://test",
            token="tok",
            consumer_factory=_FakeAioKafkaConsumer,
            concurrency_mode="serial",
            consumer_instances=2,
        )

    c_default = KafkaEventConsumer(
        base_url="http://test",
        token="tok",
        consumer_factory=_FakeAioKafkaConsumer,
    )
    assert c_default.concurrency_mode == "per_partition"
    assert c_default.consumer_instances == 1

    c_multi = KafkaEventConsumer(
        base_url="http://test",
        token="tok",
        consumer_factory=_FakeAioKafkaConsumer,
        concurrency_mode="multi_consumer",
        consumer_instances=3,
    )
    assert c_multi.concurrency_mode == "multi_consumer"
    assert c_multi.consumer_instances == 3


async def test_per_partition_concurrent_execution_and_intra_partition_order(sdk_kafka_env):
    import json

    app, admin_http, _ = sdk_kafka_env
    _, svc_headers = await seed_service(app, "svc-par", business="biz-par")
    await admin_http.put(
        "/api/v1/admin/services/svc-par/kafka-config",
        json={"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"},
    )
    await admin_http.put(
        "/api/v1/admin/event-types/biz-par/item.par",
        json={"enabled": True},
    )
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-par",
            "event_type": "item.par",
            "recipient_service": "svc-par",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )

    created: list[_BatchFakeAioKafkaConsumer] = []

    def _factory(conn, topic, group_id):
        c = _BatchFakeAioKafkaConsumer(conn, topic, group_id)
        created.append(c)
        return c

    sdk = _client_for(app, svc_headers)
    consumer = KafkaEventConsumer(
        client=sdk,
        concurrency_mode="per_partition",
        config_poll_interval=60.0,
        receipt_batch_size=10,
        receipt_flush_interval=0.05,
        consumer_factory=_factory,
    )

    p1_entered = asyncio.Event()
    p0_order: list[str] = []

    @consumer.on("item.par", step="etl")
    async def handle_par(ctx: EventContext):
        seq = ctx.summary["seq"]
        if seq == "p0-0":
            # Wait for partition 1 to enter concurrently before completing p0-0
            await asyncio.wait_for(p1_entered.wait(), timeout=2.0)
            p0_order.append("p0-0-done")
        elif seq == "p0-1":
            p0_order.append("p0-1-start")
        elif seq == "p1-0":
            p1_entered.set()
        return {"seq": seq}

    await consumer.start()
    assert len(created) == 1
    fake_c = created[0]

    tp0 = _FakeTopicPartition("cs.events.biz-par.item.par", 0)
    tp1 = _FakeTopicPartition("cs.events.biz-par.item.par", 1)

    def _rec(tp, offset, seq, extra_headers=None):
        payload = json.dumps(
            {
                "event_id": f"ev-{seq}",
                "trace_id": f"tr-{seq}",
                "business_id": "biz-par",
                "event_type": "item.par",
                "depth": 0,
                "emitted_at_ms": 1,
                "summary": {"seq": seq},
            }
        ).encode("utf-8")
        hdrs = [("x-cs-dispatch-kind", b"normal")]
        if extra_headers:
            hdrs.extend(extra_headers)
        return _BatchFakeRecord(
            topic=tp.topic,
            partition=tp.partition,
            offset=offset,
            value=payload,
            headers=hdrs,
        )

    fake_c.push_batch(
        {
            tp0: [
                _rec(tp0, 0, "p0-0"),
                _rec(tp0, 1, "p0-1"),
            ],
            tp1: [
                _rec(tp1, 0, "p1-0"),
                _rec(
                    tp1,
                    1,
                    "p1-skip",
                    extra_headers=[
                        ("x-cs-dispatch-kind", b"rerun"),
                        ("x-cs-target-service", b"other-svc"),
                        ("x-cs-target-step", b"other-step"),
                    ],
                ),
            ],
        }
    )

    await asyncio.sleep(0.2)
    assert p1_entered.is_set()
    assert p0_order == ["p0-0-done", "p0-1-start"]

    # Verify per-partition commits with exact offset + 1
    p0_commits = [getattr(c[tp0], "offset", c[tp0]) for c in fake_c.committed_offsets if tp0 in c]
    p1_commits = [getattr(c[tp1], "offset", c[tp1]) for c in fake_c.committed_offsets if tp1 in c]
    assert p0_commits == [1, 2]
    assert p1_commits == [1, 2]  # includes skipped rerun message

    await consumer.stop()
    await sdk.aclose()
    assert fake_c.stopped is True


async def test_multi_consumer_lifecycle_and_reload(sdk_kafka_env):
    app, admin_http, _ = sdk_kafka_env
    _, svc_headers = await seed_service(app, "svc-mc", business="biz-mc")
    await admin_http.put(
        "/api/v1/admin/services/svc-mc/kafka-config",
        json={"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"},
    )
    await admin_http.put(
        "/api/v1/admin/event-types/biz-mc/item.mc",
        json={"enabled": True},
    )
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-mc",
            "event_type": "item.mc",
            "recipient_service": "svc-mc",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )

    created: list[_FakeAioKafkaConsumer] = []

    def _factory(conn, topic, group_id):
        c = _FakeAioKafkaConsumer(conn, topic, group_id)
        created.append(c)
        return c

    sdk = _client_for(app, svc_headers)
    consumer = KafkaEventConsumer(
        client=sdk,
        concurrency_mode="multi_consumer",
        consumer_instances=3,
        config_poll_interval=60.0,
        consumer_factory=_factory,
    )

    await consumer.start()
    assert len(created) == 3
    assert all(c.started and not c.stopped for c in created)
    assert len({c.group_id for c in created}) == 1

    # Disable subscription -> all 3 instances stop
    await admin_http.patch(
        "/api/v1/admin/subscriptions/biz-mc/item.mc/svc-mc/etl",
        json={"enabled": False},
    )
    assert await consumer.sync_config_once() is True
    assert all(c.stopped for c in created)

    # Re-enable subscription -> 3 new instances start, then stop on shutdown
    await admin_http.patch(
        "/api/v1/admin/subscriptions/biz-mc/item.mc/svc-mc/etl",
        json={"enabled": True},
    )
    assert await consumer.sync_config_once() is True
    assert len(created) == 6
    assert all(c.started and not c.stopped for c in created[3:])

    await consumer.stop()
    await sdk.aclose()
    assert all(c.stopped for c in created[3:])


async def test_serial_mode_uses_getone(sdk_kafka_env):
    import json

    app, admin_http, _ = sdk_kafka_env
    _, svc_headers = await seed_service(app, "svc-ser", business="biz-ser")
    await admin_http.put(
        "/api/v1/admin/services/svc-ser/kafka-config",
        json={"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"},
    )
    await admin_http.put(
        "/api/v1/admin/event-types/biz-ser/item.ser",
        json={"enabled": True},
    )
    await admin_http.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-ser",
            "event_type": "item.ser",
            "recipient_service": "svc-ser",
            "step": "etl",
            "delivery_mode": "kafka",
        },
    )

    created: list[_FakeAioKafkaConsumer] = []

    def _factory(conn, topic, group_id):
        c = _FakeAioKafkaConsumer(conn, topic, group_id)
        created.append(c)
        return c

    sdk = _client_for(app, svc_headers)
    consumer = KafkaEventConsumer(
        client=sdk,
        concurrency_mode="serial",
        config_poll_interval=60.0,
        receipt_batch_size=10,
        receipt_flush_interval=0.05,
        consumer_factory=_factory,
    )

    seen: list[str] = []

    @consumer.on("item.ser", step="etl")
    async def handle_ser(ctx: EventContext):
        seen.append(ctx.event_id)
        return {"ok": True}

    await consumer.start()
    assert len(created) == 1
    fake_c = created[0]

    for idx in range(2):
        fake_c.push(
            _FakeRecord(
                topic="cs.events.biz-ser.item.ser",
                value=json.dumps(
                    {
                        "event_id": f"ev-ser-{idx}",
                        "trace_id": f"tr-ser-{idx}",
                        "business_id": "biz-ser",
                        "event_type": "item.ser",
                        "depth": 0,
                        "emitted_at_ms": 1,
                        "summary": {},
                    }
                ).encode("utf-8"),
                headers=[("x-cs-dispatch-kind", b"normal")],
            )
        )

    await asyncio.sleep(0.15)
    assert seen == ["ev-ser-0", "ev-ser-1"]
    assert fake_c.commits == 2

    await consumer.stop()
    await sdk.aclose()
    assert fake_c.stopped is True


def test_default_consumer_factory_ssl_context_fallback(monkeypatch) -> None:
    import ssl
    from types import SimpleNamespace

    from coffee_scheduler_worker import kafka_consumer as kc_mod
    from coffee_scheduler_worker.client import KafkaConnectionConfig

    captured: list[tuple[str, dict]] = []

    class _FakeModule:
        @staticmethod
        def AIOKafkaConsumer(topic: str, **kwargs):
            captured.append((topic, kwargs))
            return SimpleNamespace(topic=topic, kwargs=kwargs)

    monkeypatch.setattr(kc_mod, "_ensure_aiokafka_installed", lambda: _FakeModule)

    kc_mod._default_consumer_factory(
        KafkaConnectionConfig(
            bootstrap_servers="broker:9093",
            security_protocol="SASL_SSL",
            ssl_ca_pem=None,
        ),
        "cs.events.biz.ev",
        "group-1",
    )
    assert len(captured) == 1
    assert isinstance(captured[0][1].get("ssl_context"), ssl.SSLContext)

    kc_mod._default_consumer_factory(
        KafkaConnectionConfig(
            bootstrap_servers="broker:9092",
            security_protocol="PLAINTEXT",
            ssl_ca_pem=None,
        ),
        "cs.events.biz.ev",
        "group-1",
    )
    assert len(captured) == 2
    assert "ssl_context" not in captured[1][1]

