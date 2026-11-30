import time

from app.core.config import Settings
from app.services.dispatcher import TERMINAL_PRUNE_FIELDS


def _decode_hash(raw: dict) -> dict[str, str]:
    return {
        (k.decode() if isinstance(k, bytes) else str(k)): (
            v.decode() if isinstance(v, bytes) else str(v)
        )
        for k, v in raw.items()
    }


def test_default_task_hash_ttl_is_300():
    assert Settings().task_hash_ttl_seconds == 300


async def test_active_normal_task_omits_redundant_empty_and_default_fields(app_bundle):
    app, client, fake_redis, _ = app_bundle

    r = await client.post(
        "/api/v1/tasks",
        json={"queue": "slim_q", "payload": {"url": "https://example.com/1"}},
    )
    assert r.status_code == 200
    tid = r.json()["task_id"]

    task_key = app.state.redis_mgr.task_key(tid)
    fields = _decode_hash(await fake_redis.hgetall(task_key))

    for omitted in (
        "task_id",
        "created_at_ms",
        "idempotency_key",
        "business_id",
        "task_type",
        "business_request_id",
        "task_kind",
        "retry_count",
        "lease_generation",
    ):
        assert omitted not in fields, f"Unexpected field {omitted!r} in active Redis hash"

    assert fields["status"] == "READY"
    assert fields["queue"] == "slim_q"
    assert "payload" in fields

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "slim_q", "worker_id": "w1", "batch_size": 1},
        )
    ).json()["tasks"]
    assert len(pulled) == 1
    assert pulled[0]["task_id"] == tid
    assert pulled[0]["lease_generation"] == 1
    assert pulled[0]["payload"] == {"url": "https://example.com/1"}


async def test_ack_creates_minimal_tombstone_supports_idempotent_replay_and_db_lookup(app_bundle):
    app, client, fake_redis, _ = app_bundle

    r = await client.post(
        "/api/v1/tasks",
        json={
            "queue": "ack_slim_q",
            "payload": {"product_id": "p1", "large": "x" * 512},
            "idempotency_key": "idem-slim-1",
        },
    )
    tid = r.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "ack_slim_q", "worker_id": "w1", "batch_size": 1},
    )

    ack_body = {
        "queue": "ack_slim_q",
        "worker_id": "w1",
        "lease_generation": 1,
        "duration_ms": 42,
        "summary": {"ok": True, "count": 7},
    }
    ack1 = await client.post(f"/api/v1/tasks/{tid}/ack", json=ack_body)
    assert ack1.status_code == 200
    assert ack1.json()["replayed"] is False

    task_key = app.state.redis_mgr.task_key(tid)
    fields = _decode_hash(await fake_redis.hgetall(task_key))
    for pruned in TERMINAL_PRUNE_FIELDS:
        assert pruned not in fields, f"Field {pruned!r} should be pruned on ack"

    assert fields["status"] == "SUCCEEDED"
    assert fields["queue"] == "ack_slim_q"
    assert fields["worker_id"] == "w1"
    assert fields["lease_generation"] == "1"
    assert "receipt_hash" in fields
    assert "finished_at" in fields

    ttl = await fake_redis.ttl(task_key)
    assert 0 < ttl <= app.state.settings.task_hash_ttl_seconds

    # Before flusher drains, GET still sees SUCCEEDED via Redis tombstone fallback
    pre_flush_detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert pre_flush_detail["status"] == "SUCCEEDED"

    # Idempotent ack replay hits Redis tombstone directly
    ack2 = await client.post(f"/api/v1/tasks/{tid}/ack", json=ack_body)
    assert ack2.status_code == 200
    assert ack2.json()["replayed"] is True

    # After flusher drains, GET reads full payload and receipt from DB
    await app.state.flusher.drain_once()
    detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail["status"] == "SUCCEEDED"
    assert detail["source"] == "db"
    assert detail["payload"] == {"product_id": "p1", "large": "x" * 512}
    assert detail["receipt"]["summary"] == {"ok": True, "count": 7}


async def test_nack_dead_prunes_redis_and_allows_retry_with_full_payload(app_bundle):
    app, client, fake_redis, _ = app_bundle

    r = await client.post(
        "/api/v1/tasks",
        json={"queue": "nack_slim_q", "payload": {"item": "keep-me"}, "max_retries": 2},
    )
    tid = r.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "nack_slim_q", "worker_id": "w1", "batch_size": 1},
    )

    nack = await client.post(
        f"/api/v1/tasks/{tid}/nack",
        json={
            "queue": "nack_slim_q",
            "worker_id": "w1",
            "lease_generation": 1,
            "error_code": "FATAL",
            "error_message": "permanent error",
            "retryable": False,
        },
    )
    assert nack.status_code == 200
    assert nack.json()["outcome"] == "DEAD"

    task_key = app.state.redis_mgr.task_key(tid)
    fields = _decode_hash(await fake_redis.hgetall(task_key))
    assert fields["status"] == "DEAD"
    for pruned in TERMINAL_PRUNE_FIELDS:
        assert pruned not in fields, f"Field {pruned!r} should be pruned on DEAD nack"

    await app.state.flusher.drain_once()
    detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail["status"] == "DEAD"
    assert detail["payload"] == {"item": "keep-me"}
    assert detail["receipt"]["error_code"] == "FATAL"

    retry_resp = await client.post(f"/api/v1/tasks/{tid}/retry", json={})
    assert retry_resp.status_code == 200

    pulled = (
        await client.post(
            "/api/v1/tasks/pull",
            json={"queue": "nack_slim_q", "worker_id": "w2", "batch_size": 1},
        )
    ).json()["tasks"]
    assert len(pulled) == 1
    assert pulled[0]["task_id"] == tid
    assert pulled[0]["payload"] == {"item": "keep-me"}
    assert pulled[0]["retry_count"] == 0
    assert pulled[0]["lease_generation"] == 3


async def test_reap_lease_dead_prunes_redis_and_persists_payload_and_receipt(app_bundle):
    app, client, fake_redis, _ = app_bundle

    r = await client.post(
        "/api/v1/tasks",
        json={
            "queue": "reap_slim_q",
            "payload": {"reap": True},
            "max_retries": 0,
            "lease_seconds": 1,
        },
    )
    tid = r.json()["task_id"]
    await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "reap_slim_q", "worker_id": "w-timeout", "batch_size": 1},
    )
    await fake_redis.zadd(
        app.state.redis_mgr.lease_key("reap_slim_q"),
        {tid: int(time.time() * 1000) - 1000},
    )

    reaped = await app.state.scheduler.reap_once()
    assert reaped == 1

    task_key = app.state.redis_mgr.task_key(tid)
    fields = _decode_hash(await fake_redis.hgetall(task_key))
    assert fields["status"] == "DEAD"
    for pruned in TERMINAL_PRUNE_FIELDS:
        assert pruned not in fields, f"Field {pruned!r} should be pruned on DEAD lease reap"

    await app.state.flusher.drain_once()
    detail = (await client.get(f"/api/v1/tasks/{tid}")).json()
    assert detail["status"] == "DEAD"
    assert detail["payload"] == {"reap": True}
    assert detail["receipt"]["error_code"] == "LEASE_TIMEOUT"
