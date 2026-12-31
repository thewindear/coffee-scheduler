import json
import time

import fakeredis.aioredis
import httpx
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.delivery_config import EventTypeConfig, upsert_event_type
from app.core.payload_codec import ZLIB_PREFIX, decode_redis_payload
from app.core.subscriptions import open_subscription
from app.main import create_app
from app.models.tables import TaskRecord
from tests.conftest import seed_service


def _compact_json_bytes(payload: object) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _large_payload(tag: str) -> dict:
    return {
        "tag": tag,
        "title": "咖啡调度大载荷测试",
        "items": [{"idx": i, "desc": f"重复内容片段-{tag}-payload-compression"} for i in range(30)],
    }


async def test_submit_compresses_large_payload_and_transparently_reads(app_bundle):
    app, client, fake_redis, _ = app_bundle
    payload = _large_payload("submit")
    raw_json = _compact_json_bytes(payload)
    assert len(raw_json) > 512

    resp = await client.post("/api/v1/tasks", json={"queue": "comp_q", "payload": payload})
    assert resp.status_code == 200
    tid = resp.json()["task_id"]

    stored = await fake_redis.hget(app.state.redis_mgr.task_key(tid), "payload")
    assert isinstance(stored, bytes)
    assert stored.startswith(ZLIB_PREFIX)
    assert len(stored) < len(raw_json)
    assert decode_redis_payload(stored) == payload

    detail_redis = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail_redis["source"] == "redis"
    assert detail_redis["payload"] == payload

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "comp_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert len(pulled) == 1
    assert pulled[0]["task_id"] == tid
    assert pulled[0]["payload"] == payload

    ack = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        json={"queue": "comp_q", "worker_id": "w1", "lease_generation": 1},
    )
    assert ack.status_code == 200

    await app.state.flusher.drain_once()
    detail_db = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail_db["source"] == "db"
    assert detail_db["payload"] == payload


async def test_small_payload_and_disabled_compression_store_plaintext(test_settings):
    # Small payload with default settings stays plaintext.
    small_payload = {"ok": True, "msg": "hi"}
    disabled_settings = test_settings.model_copy(
        update={"redis_payload_compression_enabled": False}
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(disabled_settings.mysql_dsn)
    app = create_app(settings=disabled_settings, redis_client=fake_redis, db_engine=engine)
    async with app.router.lifespan_context(app):
        _, headers = await seed_service(app, "test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=headers
        ) as client:
            r_small = await client.post(
                "/api/v1/tasks", json={"queue": "plain_q", "payload": small_payload}
            )
            tid_small = r_small.json()["task_id"]
            stored_small = await fake_redis.hget(
                app.state.redis_mgr.task_key(tid_small), "payload"
            )
            assert not stored_small.startswith(ZLIB_PREFIX)
            assert stored_small == _compact_json_bytes(small_payload)

            large_payload = _large_payload("disabled")
            r_large = await client.post(
                "/api/v1/tasks", json={"queue": "plain_q", "payload": large_payload}
            )
            tid_large = r_large.json()["task_id"]
            stored_large = await fake_redis.hget(
                app.state.redis_mgr.task_key(tid_large), "payload"
            )
            assert not stored_large.startswith(ZLIB_PREFIX)
            assert stored_large == _compact_json_bytes(large_payload)

            pulled = (
                await client.post(
                    "/api/v1/tasks/pull",
                    json={"queue": "plain_q", "worker_id": "w1", "batch_size": 2},
                )
            ).json()["tasks"]
            by_id = {t["task_id"]: t["payload"] for t in pulled}
            assert by_id[tid_small] == small_payload
            assert by_id[tid_large] == large_payload
    await fake_redis.aclose()
    await engine.dispose()


async def test_batch_submit_compresses_only_large_payloads(app_bundle):
    app, client, fake_redis, _ = app_bundle
    small = {"size": "small"}
    large = _large_payload("batch")

    resp = await client.post(
        "/api/v1/tasks/batch",
        json={
            "tasks": [
                {"queue": "batch_comp_q", "payload": small},
                {"queue": "batch_comp_q", "payload": large},
            ]
        },
    )
    assert resp.status_code == 200
    items = resp.json()
    tid_small, tid_large = items[0]["task_id"], items[1]["task_id"]

    stored_small = await fake_redis.hget(app.state.redis_mgr.task_key(tid_small), "payload")
    stored_large = await fake_redis.hget(app.state.redis_mgr.task_key(tid_large), "payload")
    assert not stored_small.startswith(ZLIB_PREFIX)
    assert stored_large.startswith(ZLIB_PREFIX)
    assert len(stored_large) < len(_compact_json_bytes(large))

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "batch_comp_q", "worker_id": "w1", "batch_size": 2},
        )
    ).json()["tasks"]
    by_id = {t["task_id"]: t["payload"] for t in pulled}
    assert by_id[tid_small] == small
    assert by_id[tid_large] == large


async def test_ack_db_fallback_decodes_compressed_payload(app_bundle):
    app, client, fake_redis, _ = app_bundle
    async with app.state.session_factory.begin() as session:
        await upsert_event_type(
            session,
            EventTypeConfig(
                event_type="comp_done",
                business_id="biz-comp",
                enabled=True,
                artifact_retention_seconds=3600,
                e2e_timeout_seconds=60,
            ),
        )

    payload = _large_payload("ack-fallback")
    resp = await client.post(
        "/api/v1/tasks",
        json={"queue": "ack_fb_q", "business_id": "biz-comp", "payload": payload},
    )
    assert resp.status_code == 200
    tid = resp.json()["task_id"]

    stored = await fake_redis.hget(app.state.redis_mgr.task_key(tid), "payload")
    assert stored.startswith(ZLIB_PREFIX)

    # Confirm the row is not yet flushed to DB so ack hits the HGETALL fallback.
    async with app.state.session_factory() as session:
        assert (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid))
        ).one_or_none() is None

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "ack_fb_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert pulled[0]["payload"] == payload

    ack = await client.post(
        f"/api/v1/tasks/{tid}/ack",
        json={
            "queue": "ack_fb_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "emit_event": {"event_type": "comp_done", "summary": {"ok": True}},
        },
    )
    assert ack.status_code == 200

    async with app.state.session_factory() as session:
        row = (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid))
        ).one_or_none()
        assert row is not None
        assert row.payload == payload


async def test_nack_dead_reap_dead_and_retry_with_compressed_payload(app_bundle):
    app, client, fake_redis, _ = app_bundle
    payload = _large_payload("nack-retry")

    r = await client.post(
        "/api/v1/tasks",
        json={"queue": "nack_comp_q", "payload": payload, "max_retries": 0},
    )
    tid = r.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "nack_comp_q", "worker_id": "w1", "batch_size": 1},
    )
    nack = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        json={
            "queue": "nack_comp_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "error_code": "ERR",
            "error_message": "boom",
            "retryable": False,
        },
    )
    assert nack.status_code == 200
    assert nack.json()["outcome"] == "DEAD"

    await app.state.flusher.drain_once()
    detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail["payload"] == payload

    retry = await client.post(f"/api/v1/tasks/{tid}/retry", json={})
    assert retry.status_code == 200

    re_stored = await fake_redis.hget(app.state.redis_mgr.task_key(tid), "payload")
    assert re_stored.startswith(ZLIB_PREFIX)
    assert len(re_stored) < len(_compact_json_bytes(payload))

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "nack_comp_q", "worker_id": "w2", "batch_size": 1},
        )
    ).json()["tasks"]
    assert pulled[0]["task_id"] == tid
    assert pulled[0]["payload"] == payload

    # Expire lease to verify reap_lease DEAD -> _enqueue_terminal_flush decodes compressed payload.
    r2 = await client.post(
        "/api/v1/tasks",
        json={"queue": "reap_comp_q", "payload": _large_payload("reap"), "max_retries": 0},
    )
    tid2 = r2.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "reap_comp_q", "worker_id": "w-timeout", "batch_size": 1},
    )
    await fake_redis.zadd(
        app.state.redis_mgr.lease_key("reap_comp_q"),
        {tid2: int(time.time() * 1000) - 1000},
    )
    assert await app.state.scheduler.reap_once() == 1
    await app.state.flusher.drain_once()
    detail2 = (await client.get(f"/api/v1/tasks/{tid2}")).json()
    assert detail2["status"] == "DEAD"
    assert detail2["payload"] == _large_payload("reap")


async def test_event_delivery_projection_compresses_large_payload(app_bundle):
    app, client, fake_redis, _ = app_bundle
    target_queue = "ev_comp_target_q"
    _, consumer_headers = await seed_service(
        app,
        "consumer-svc",
        business="biz-ev",
        grants=[Grant("pull", "biz-ev", target_queue)],
    )
    async with app.state.session_factory.begin() as session:
        await upsert_event_type(
            session,
            EventTypeConfig(
                event_type="big_event",
                business_id="biz-ev",
                enabled=True,
                artifact_retention_seconds=3600,
                e2e_timeout_seconds=60,
            ),
        )
        await open_subscription(
            session,
            business_id="biz-ev",
            event_type="big_event",
            recipient_service="consumer-svc",
            step="default",
            delivery_mode="queue",
            queue=target_queue,
        )

    large_summary = _large_payload("event-summary")
    emit = await client.post(
        "/api/v1/events",
        json={
            "event_type": "big_event",
            "business_id": "biz-ev",
            "summary": large_summary,
        },
    )
    assert emit.status_code == 200

    dispatched = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched == 1

    keys = await fake_redis.keys(f"{app.state.redis_mgr.prefix}:task:*")
    target_tid: str | None = None
    for key in keys:
        raw_payload = await fake_redis.hget(key, "payload")
        if raw_payload and raw_payload.startswith(ZLIB_PREFIX):
            decoded = decode_redis_payload(raw_payload)
            if decoded.get("event_type") == "big_event":
                assert len(raw_payload) < len(_compact_json_bytes(decoded))
                target_tid = key.decode("utf-8").rsplit(":", 1)[-1]
                break
    assert target_tid is not None

    detail = (await client.get(f"/api/v1/tasks/{target_tid}")).json()
    assert detail["payload"]["summary"] == large_summary

    pulled = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": target_queue, "worker_id": "cw1", "batch_size": 1},
        headers=consumer_headers,
    )
    assert pulled.status_code == 200
    tasks = pulled.json()["tasks"]
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == target_tid
    assert tasks[0]["payload"]["summary"] == large_summary


async def test_legacy_uncompressed_plaintext_hash_backward_compatible(app_bundle):
    app, client, fake_redis, _ = app_bundle
    legacy_payload = _large_payload("legacy")
    legacy_raw = _compact_json_bytes(legacy_payload)
    assert not legacy_raw.startswith(ZLIB_PREFIX)

    # 1. GET (_get_task) and pull
    r1 = await client.post("/api/v1/tasks", json={"queue": "legacy_q", "payload": {"tmp": 1}})
    tid1 = r1.json()["task_id"]
    await fake_redis.hset(app.state.redis_mgr.task_key(tid1), "payload", legacy_raw)

    assert (await client.get(f"/api/v1/tasks/{tid1}")).json()["payload"] == legacy_payload
    pulled1 = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "legacy_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert pulled1[0]["payload"] == legacy_payload

    # 2. nack DEAD (_enqueue_terminal_flush)
    nack = await client.post(
        f"/api/v1/tasks/{tid1}/nack",
        json={
            "queue": "legacy_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "error_code": "ERR",
            "error_message": "dead",
            "retryable": False,
        },
    )
    assert nack.status_code == 200
    await app.state.flusher.drain_once()
    assert (await client.get(f"/api/v1/tasks/{tid1}")).json()["payload"] == legacy_payload

    # 3. ack DB fallback
    async with app.state.session_factory.begin() as session:
        await upsert_event_type(
            session,
            EventTypeConfig(
                event_type="legacy_done",
                business_id="biz-leg",
                enabled=True,
                artifact_retention_seconds=3600,
                e2e_timeout_seconds=60,
            ),
        )
    r2 = await client.post(
        "/api/v1/tasks",
        json={"queue": "legacy_fb_q", "business_id": "biz-leg", "payload": {"tmp": 2}},
    )
    tid2 = r2.json()["task_id"]
    await fake_redis.hset(app.state.redis_mgr.task_key(tid2), "payload", legacy_raw)
    await app.state.flusher.drain_once()
    async with app.state.session_factory.begin() as session:
        await session.execute(delete(TaskRecord).where(TaskRecord.task_id == tid2))
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "legacy_fb_q", "worker_id": "w1", "batch_size": 1},
    )
    ack = await client.post(
        f"/api/v1/tasks/{tid2}/ack",
        json={
            "queue": "legacy_fb_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "emit_event": {"event_type": "legacy_done", "summary": {"ok": True}},
        },
    )
    assert ack.status_code == 200
    async with app.state.session_factory() as session:
        row = (
            await session.scalars(select(TaskRecord).where(TaskRecord.task_id == tid2))
        ).one_or_none()
        assert row is not None
        assert row.payload == legacy_payload
