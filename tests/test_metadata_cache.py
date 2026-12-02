import asyncio
import json

import fakeredis.aioredis
import httpx
from sqlalchemy import event
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.core.metadata_cache import MetadataCache
from app.main import create_app
from tests.conftest import seed_service


def _attach_sql_counter(engine) -> list[str]:
    queries: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _record(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    return queries


def test_pool_defaults_and_config():
    cfg = Settings()
    assert cfg.db_pool_pre_ping is False
    assert cfg.db_pool_recycle_seconds == 1800
    assert cfg.redis_max_connections == 200
    assert cfg.metadata_cache_ttl_seconds == 15
    assert cfg.metadata_cache_max_entries == 10000


async def test_hot_path_metadata_cache_avoids_repeated_db_reads(app_bundle):
    app, client, _, engine = app_bundle

    # Setup task type and worker service via admin API
    res = await client.put(
        "/api/v1/admin/task-types/biz-cache/video",
        json={"queue": "source_q", "delivery_enabled": True},
    )
    assert res.status_code == 200

    _, worker_headers = await seed_service(
        app,
        "cache-worker",
        business="biz-cache",
        grants=[
            Grant("submit", "biz-cache", "source_q", "video"),
            Grant("pull", "biz-cache", "source_q", "video"),
            Grant("submit", "biz-cache", "normal_q"),
            Grant("pull", "biz-cache", "normal_q"),
        ],
    )

    # Warm up caches with 1 submit + 1 pull on normal_q and 1 submit on task_type
    r1 = await client.post(
        "/api/v1/tasks",
        headers=worker_headers,
        json={"queue": "normal_q", "payload": {"k": 1}},
    )
    assert r1.status_code == 200
    r2 = await client.post(
        "/api/v1/tasks",
        headers=worker_headers,
        json={"task_type": "video", "business_id": "biz-cache", "payload": {"k": 2}},
    )
    assert r2.status_code == 200
    p1 = await client.post(
        "/api/v1/tasks/pull",
        headers=worker_headers,
        json={"queue": "normal_q", "worker_id": "w1", "batch_size": 5},
    )
    assert p1.status_code == 200

    # Now measure SQL queries on repeated auth + route + pull
    queries = _attach_sql_counter(engine)

    for _ in range(5):
        me = await client.get("/api/v1/auth/me", headers=worker_headers)
        assert me.status_code == 200

        sub = await client.post(
            "/api/v1/tasks",
            headers=worker_headers,
            json={"queue": "normal_q", "payload": {"k": 3}},
        )
        assert sub.status_code == 200

        pull = await client.post(
            "/api/v1/tasks/pull",
            headers=worker_headers,
            json={"queue": "normal_q", "worker_id": "w1", "batch_size": 5},
        )
        assert pull.status_code == 200

    # Zero queries to auth/routing metadata tables!
    meta_tables = ("service_credentials", "service_identities", "service_grants", "task_type_configs", "subscription_queues")
    assert not any(any(tbl in q for tbl in meta_tables) for q in queries), queries

    # Unknown / invalid-signature credentials are negative-cached after 1st miss
    unknown_headers = {"Authorization": f"Bearer {'a' * 32}.{'b' * 43}"}
    queries.clear()
    for _ in range(5):
        resp = await client.get("/api/v1/auth/me", headers=unknown_headers)
        assert resp.status_code == 401
    cred_queries = [q for q in queries if "service_credentials" in q]
    assert len(cred_queries) == 1


async def test_singleflight_coalesces_concurrent_cache_misses(tmp_path):
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    cache = MetadataCache(redis=fake_redis, prefix="sf", ttl_seconds=15)
    calls = 0

    async def loader():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return ("digest", False, None)

    results = await asyncio.gather(*(cache.get_credential("cred-1", loader) for _ in range(20)))
    assert calls == 1
    assert all(r == ("digest", False, None) for r in results)
    await fake_redis.aclose()


async def test_multi_instance_pubsub_invalidation_on_revoke_and_grant(tmp_path):
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'shared.sqlite3'}"
    engine1 = create_async_engine(dsn)
    engine2 = create_async_engine(dsn)
    cfg = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=dsn,
        metadata_cache_ttl_seconds=60,
    )
    app1 = create_app(settings=cfg, redis_client=fake_redis, db_engine=engine1)
    app2 = create_app(settings=cfg, redis_client=fake_redis, db_engine=engine2)

    async with app1.router.lifespan_context(app1), app2.router.lifespan_context(app2):
        _, admin_headers = await seed_service(app1, "admin", administrator=True)
        cred_id, worker_headers = await seed_service(
            app1,
            "worker-svc",
            business="biz-1",
            grants=[Grant("submit", "biz-1", "q1"), Grant("pull", "biz-1", "q1")],
        )

        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app1), base_url="http://app1"
            ) as c1,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app2), base_url="http://app2"
            ) as c2,
        ):
            # Warm app2's cache with worker_headers
            r_ok = await c2.post(
                "/api/v1/tasks",
                headers=worker_headers,
                json={"queue": "q1", "payload": {"x": 1}},
            )
            assert r_ok.status_code == 200

            # Revoke grant via app1 -> app2 should reject immediately via Pub/Sub
            rev_grant = await c1.post(
                "/api/v1/admin/services/worker-svc/grants/revoke",
                headers=admin_headers,
                json={"operation": "submit", "business_id": "biz-1", "queue": "q1", "task_type": ""},
            )
            assert rev_grant.status_code == 204
            await asyncio.sleep(0.05)

            r_forbidden = await c2.post(
                "/api/v1/tasks",
                headers=worker_headers,
                json={"queue": "q1", "payload": {"x": 2}},
            )
            assert r_forbidden.status_code == 403

            # Update task type via app1 -> app2 should see updated route immediately
            await c1.put(
                "/api/v1/admin/task-types/biz-1/doc",
                headers=admin_headers,
                json={"queue": "q_doc_v1", "delivery_enabled": True},
            )
            await c1.post(
                "/api/v1/admin/services/worker-svc/grants",
                headers=admin_headers,
                json={"operation": "submit", "business_id": "biz-1", "queue": "", "task_type": "doc"},
            )
            await asyncio.sleep(0.05)
            r_v1 = await c2.post(
                "/api/v1/tasks",
                headers=worker_headers,
                json={"task_type": "doc", "business_id": "biz-1", "payload": {"d": 1}},
            )
            assert r_v1.status_code == 200
            assert r_v1.json()["queue"] == "q_doc_v1"

            await c1.put(
                "/api/v1/admin/task-types/biz-1/doc",
                headers=admin_headers,
                json={"queue": "q_doc_v2", "delivery_enabled": True},
            )
            await asyncio.sleep(0.05)
            r_v2 = await c2.post(
                "/api/v1/tasks",
                headers=worker_headers,
                json={"task_type": "doc", "business_id": "biz-1", "payload": {"d": 2}},
            )
            assert r_v2.status_code == 200
            assert r_v2.json()["queue"] == "q_doc_v2"

            # Revoke credential via app1 -> app2 should return 401 immediately via Pub/Sub
            rev_cred = await c1.post(
                f"/api/v1/admin/services/worker-svc/credentials/{cred_id}/revoke",
                headers=admin_headers,
            )
            assert rev_cred.status_code == 200
            await asyncio.sleep(0.05)

            r_unauth = await c2.get("/api/v1/auth/me", headers=worker_headers)
            assert r_unauth.status_code == 401

    await fake_redis.aclose()
    await engine1.dispose()
    await engine2.dispose()


async def test_ttl_expiration_and_pubsub_reconnect_clears_cache():
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    cache = MetadataCache(redis=fake_redis, prefix="ttl", ttl_seconds=1)
    await cache.start()
    try:
        loads = 0

        async def loader():
            nonlocal loads
            loads += 1
            return (f"biz-{loads}", "svc")

        assert await cache.get_subscription_queue("q-ttl", loader) == ("biz-1", "svc")
        assert await cache.get_subscription_queue("q-ttl", loader) == ("biz-1", "svc")
        assert loads == 1

        # Wait past TTL
        await asyncio.sleep(1.05)
        assert await cache.get_subscription_queue("q-ttl", loader) == ("biz-2", "svc")
        assert loads == 2

        # Simulate Pub/Sub disconnect/reconnect by clearing via apply_invalidation("all")
        await fake_redis.publish("ttl:cache:invalidate", json.dumps({"scope": "all"}))
        await asyncio.sleep(0.05)
        assert await cache.get_subscription_queue("q-ttl", loader) == ("biz-3", "svc")
        assert loads == 3
    finally:
        await cache.stop()
        await fake_redis.aclose()
