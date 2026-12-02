import asyncio
import time
from uuid import uuid4

import fakeredis.aioredis
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant, issue_credential, set_grant
from app.core.config import Settings
from app.core.delivery_config import EventTypeConfig, RecipientRule, upsert_event_type
from app.core.subscriptions import open_subscription
from app.main import create_app
from app.models.tables import (
    CronJob,
    ServiceCredential,
    ServiceIdentity,
)

DOC_TYPE = "document.inspect"
SOURCE = "documents.inspect"
ARCHIVE = "documents.archive"
PREVIEW = "documents.preview"
BUSINESS = "editorial"


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def http_client(app, token: str | None = None, ip: str = "127.0.0.1") -> httpx.AsyncClient:
    headers = bearer(token) if token else {}
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, client=(ip, 12345)),
        base_url="http://test",
        headers=headers,
    )


async def seed_identity(app, name: str, business: str | None = None, *, administrator: bool = False) -> str:
    async with app.state.session_factory.begin() as session:
        session.add(ServiceIdentity(name=name, business_id=business, administrator=administrator))
        _, token = issue_credential(session, name)
    return token


async def add_grant(
    app,
    service: str,
    operation: str,
    *,
    business: str = "",
    queue: str = "",
    event_type: str = "",
) -> None:
    async with app.state.session_factory.begin() as session:
        await set_grant(session, service, Grant(operation, business, queue, event_type))
    if app.state.metadata_cache is not None:
        await app.state.metadata_cache.publish_invalidation(scope="service", service_name=service)


@pytest.fixture
async def access_app(tmp_path):
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'access.sqlite3'}"
    settings = Settings(
        app_env="test",
        require_https=False,
        mysql_dsn=dsn,
        embedded_scheduler=False,
        worker_heartbeat_ttl_seconds=1,
        retry_base_delay_ms=5,
        default_max_retries=1,
        trusted_proxy_ips=["10.10.0.0/24"],
        redis_key_prefix=f"acc_{uuid4().hex}",
    )
    redis = fakeredis.aioredis.FakeRedis()
    engine = create_async_engine(dsn)
    app = create_app(settings=settings, db_engine=engine, redis_client=redis)
    async with app.router.lifespan_context(app):
        async with app.state.session_factory.begin() as session:
            await upsert_event_type(
                session,
                EventTypeConfig(
                    event_type=DOC_TYPE,
                    business_id=BUSINESS,
                    shared_grants=[
                        RecipientRule(
                            recipient_service="archive", step="archive", queue=ARCHIVE
                        )
                    ],
                ),
            )
        yield app
    await redis.aclose()
    await engine.dispose()


async def test_authenticated_entrypoints_and_lease_owner(access_app):
    app = access_app
    author_tok = await seed_identity(app, "author", BUSINESS)
    worker_a_tok = await seed_identity(app, "worker-a", BUSINESS)
    worker_b_tok = await seed_identity(app, "worker-b", BUSINESS)
    await add_grant(app, "author", "submit", business=BUSINESS, queue=SOURCE)
    await add_grant(app, "worker-a", "pull", business=BUSINESS, queue=SOURCE)
    await add_grant(app, "worker-b", "pull", business=BUSINESS, queue=SOURCE)

    async with http_client(app) as anon:
        assert (await anon.post("/api/v1/tasks", json={"queue": SOURCE, "payload": {}})).status_code == 401
        assert (await anon.get("/metrics")).status_code == 401

    async with http_client(app, author_tok) as author, http_client(app, worker_a_tok) as wa, http_client(app, worker_b_tok) as wb:
        assert (await author.post("/api/v1/tasks/pull", json={"queue": SOURCE, "worker_id": "x"})).status_code == 403
        sub = await author.post("/api/v1/tasks", json={"queue": SOURCE, "payload": {"k": 1}})
        assert sub.status_code == 200
        tid = sub.json()["task_id"]

        pulled = (await wa.post("/api/v1/tasks/pull", json={"queue": SOURCE, "worker_id": "wa-1"})).json()["tasks"][0]
        gen = pulled["lease_generation"]

        # worker-b cannot heartbeat, ack, or nack worker-a's lease
        assert (
            await wb.post(
                f"/api/v1/tasks/{tid}/heartbeat",
                json={"queue": SOURCE, "worker_id": "wa-1", "lease_generation": gen},
            )
        ).status_code == 403
        assert (
            await wb.post(
                f"/api/v1/tasks/{tid}/ack",
                json={"queue": SOURCE, "worker_id": "wa-1", "lease_generation": gen},
            )
        ).status_code == 403
        assert (
            await wb.post(
                f"/api/v1/tasks/{tid}/nack",
                json={"queue": SOURCE, "worker_id": "wa-1", "lease_generation": gen},
            )
        ).status_code == 403

        # worker-a can ack cleanly
        assert (
            await wa.post(
                f"/api/v1/tasks/{tid}/ack",
                json={"queue": SOURCE, "worker_id": "wa-1", "lease_generation": gen},
            )
        ).status_code == 200


async def test_scoped_queries_dlq_and_metrics(access_app):
    app = access_app
    admin_tok = await seed_identity(app, "ops", administrator=True)
    reader_tok = await seed_identity(app, "reader", BUSINESS)
    await add_grant(app, "reader", "task_read", business=BUSINESS, queue="q-a")
    await add_grant(app, "reader", "dlq_read", business=BUSINESS, queue="q-a")
    await add_grant(app, "reader", "metrics")

    async with http_client(app, admin_tok) as admin, http_client(app, reader_tok) as reader:
        t_a = (
            await admin.post("/api/v1/tasks", json={"queue": "q-a", "business_id": BUSINESS, "payload": {}})
        ).json()["task_id"]
        t_b = (
            await admin.post("/api/v1/tasks", json={"queue": "q-b", "business_id": "other", "payload": {}})
        ).json()["task_id"]
        await app.state.flusher.drain_once()

        assert (await reader.get(f"/api/v1/tasks/{t_a}")).status_code == 200
        assert (await reader.get(f"/api/v1/tasks/{t_b}")).status_code == 403
        assert (await reader.get("/api/v1/dlq/q-a")).status_code == 200
        assert (await reader.get("/api/v1/dlq/q-b")).status_code == 403
        assert (await reader.get("/metrics")).status_code == 200


async def test_cron_rechecks_owner_submission_grant(access_app):
    app = access_app
    owner_tok = await seed_identity(app, "cron-owner", BUSINESS)
    await add_grant(app, "cron-owner", "cron_manage", business=BUSINESS, queue="q-cron")
    await add_grant(app, "cron-owner", "submit", business=BUSINESS, queue="q-cron")

    async with http_client(app, owner_tok) as owner:
        resp = await owner.post(
            "/api/v1/cron-jobs",
            json={"name": "c1", "business_id": BUSINESS, "queue": "q-cron", "cron_expr": "* * * * *", "payload": {}},
        )
        assert resp.status_code == 201

    # Force due and revoke submit grant -> cron scanner skips/fails without creating task
    async with app.state.session_factory.begin() as session:
        job = (await session.scalars(select(CronJob).where(CronJob.name == "c1"))).one()
        job.next_run_at = int(time.time() * 1000) - 1000
        await set_grant(session, "cron-owner", Grant("submit", BUSINESS, "q-cron"), revoke=True)
    if app.state.metadata_cache is not None:
        await app.state.metadata_cache.publish_invalidation(scope="service", service_name="cron-owner")

    assert await app.state.scheduler.scan_cron_once() == 0


async def test_subscription_credential_rotation_and_cross_instance(access_app):
    app = access_app
    await seed_identity(app, "archive", BUSINESS)
    async with app.state.session_factory.begin() as session:
        await open_subscription(session, BUSINESS, DOC_TYPE, "archive", "archive", ARCHIVE)
        cred1_id, tok1 = issue_credential(session, "archive")
        _, tok2 = issue_credential(session, "archive")

    async with http_client(app, tok1) as c1, http_client(app, tok2) as c2:
        assert (await c1.get("/api/v1/auth/me")).status_code == 200
        assert (await c2.get("/api/v1/auth/me")).status_code == 200

    async with app.state.session_factory.begin() as session:
        row = await session.get(ServiceCredential, cred1_id)
        assert row is not None
        row.revoked = True
    if app.state.metadata_cache is not None:
        await app.state.metadata_cache.publish_invalidation(scope="credential", credential_id=cred1_id)

    async with http_client(app, tok1) as c1, http_client(app, tok2) as c2:
        assert (await c1.get("/api/v1/auth/me")).status_code == 401
        assert (await c2.get("/api/v1/auth/me")).status_code == 200


async def test_two_subscribers_parallel_dispatch_and_dead_letter(access_app):
    app = access_app
    producer_tok = await seed_identity(app, "producer", BUSINESS)
    archive_tok = await seed_identity(app, "archive", BUSINESS)
    preview_tok = await seed_identity(app, "preview", BUSINESS)
    await add_grant(app, "producer", "event_emit", business=BUSINESS, event_type=DOC_TYPE)
    async with app.state.session_factory.begin() as session:
        await open_subscription(session, BUSINESS, DOC_TYPE, "archive", "archive", ARCHIVE)
        await open_subscription(session, BUSINESS, DOC_TYPE, "preview", "preview", PREVIEW)

    async with http_client(app, producer_tok) as prod:
        ev = (
            await prod.post(
                "/api/v1/events",
                json={"event_type": DOC_TYPE, "summary": {"doc": "d1"}},
            )
        ).json()
        assert ev["dispatch_count"] == 2
        ev_id = ev["event_id"]

    assert await app.state.delivery_dispatcher.dispatch_once() == 2

    async with http_client(app, archive_tok) as arc, http_client(app, preview_tok) as prv:
        t_arc = (await arc.post("/api/v1/tasks/pull", json={"queue": ARCHIVE, "worker_id": "a1"})).json()["tasks"][0]
        t_prv = (await prv.post("/api/v1/tasks/pull", json={"queue": PREVIEW, "worker_id": "p1"})).json()["tasks"][0]
        assert (
            await arc.post(
                f"/api/v1/tasks/{t_arc['task_id']}/ack",
                json={"queue": ARCHIVE, "worker_id": "a1", "lease_generation": t_arc["lease_generation"]},
            )
        ).status_code == 200
        assert (
            await prv.post(
                f"/api/v1/tasks/{t_prv['task_id']}/nack",
                json={"queue": PREVIEW, "worker_id": "p1", "lease_generation": t_prv["lease_generation"], "retryable": False},
            )
        ).status_code == 200

    async with http_client(app, producer_tok) as prod:
        await add_grant(app, "producer", "task_read", business=BUSINESS)
        trace = (await prod.get(f"/api/v1/events/{ev_id}/deliveries")).json()
        by_svc = {d["recipient_service"]: d for d in trace["deliveries"]}
        assert by_svc["archive"]["target_status"] == "SUCCEEDED"
        assert by_svc["preview"]["target_status"] == "DEAD"


async def test_worker_activity_proxy_filters_and_expiry(access_app):
    app = access_app
    admin_tok = await seed_identity(app, "ops-w", administrator=True)
    worker_tok = await seed_identity(app, "w-svc", BUSINESS)
    await add_grant(app, "w-svc", "pull", business=BUSINESS, queue=SOURCE)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, client=("10.10.0.10", 1234)),
        base_url="http://test",
        headers={**bearer(worker_tok), "X-Forwarded-For": "203.0.113.9"},
    ) as w_client:
        await w_client.post("/api/v1/tasks/pull", json={"queue": SOURCE, "worker_id": "w1"})

    async with http_client(app, admin_tok) as admin:
        workers = (await admin.get("/api/v1/admin/workers", params={"queue": SOURCE})).json()
        assert workers["online_count"] == 1
        assert workers["workers"][0]["last_seen_ip"] == "203.0.113.9"

        await asyncio.sleep(1.1)
        expired = (await admin.get("/api/v1/admin/workers", params={"queue": SOURCE})).json()
        assert expired["online_count"] == 0


async def test_tls_requires_trusted_gateway_or_secure_transport(access_app):
    app = access_app
    ops_tok = await seed_identity(app, "ops-tls", administrator=True)
    app.state.settings.require_https = True
    async with http_client(app, ops_tok, ip="192.0.2.1") as untrusted:
        assert (await untrusted.get("/api/v1/tasks", headers={"X-Forwarded-Proto": "https"})).status_code == 403
        assert (await untrusted.get("/health")).json() == {"status": "ok"}
    async with http_client(app, ops_tok, ip="10.10.0.5") as trusted:
        assert (await trusted.get("/api/v1/tasks", headers={"X-Forwarded-Proto": "https"})).status_code == 200
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://scheduler.test",
        headers=bearer(ops_tok),
    ) as secure:
        assert (await secure.get("/api/v1/tasks")).json() == {"items": [], "next_cursor": None}


async def test_monitoring_delivery_aggregates_and_rerun_target_are_scoped(access_app):
    app = access_app
    await seed_identity(app, "archive", BUSINESS)
    await seed_identity(app, "preview", BUSINESS)
    author_tok = await seed_identity(app, "author-m", BUSINESS)
    other_tok = await seed_identity(app, "other-m", "other", administrator=True)
    reader_tok = await seed_identity(app, "delivery-reader", BUSINESS)

    await add_grant(app, "author-m", "event_emit", business=BUSINESS, event_type=DOC_TYPE)
    await add_grant(app, "delivery-reader", "task_read", business=BUSINESS, event_type=DOC_TYPE)
    await add_grant(app, "delivery-reader", "monitor", business=BUSINESS, queue=ARCHIVE)
    await add_grant(app, "delivery-reader", "monitor", business=BUSINESS)
    await add_grant(app, "delivery-reader", "task_rerun", business=BUSINESS, queue=SOURCE)

    async with app.state.session_factory.begin() as session:
        await open_subscription(session, BUSINESS, DOC_TYPE, "archive", "archive", ARCHIVE)
        await open_subscription(session, BUSINESS, DOC_TYPE, "preview", "preview", PREVIEW)
        await upsert_event_type(
            session, EventTypeConfig(event_type=DOC_TYPE, business_id="other")
        )

    async with http_client(app, author_tok) as author, http_client(app, other_tok) as other:
        ev_id = (
            await author.post("/api/v1/events", json={"event_type": DOC_TYPE, "summary": {}})
        ).json()["event_id"]
        foreign_ev = (
            await other.post(
                "/api/v1/events",
                json={"event_type": DOC_TYPE, "business_id": "other", "summary": {}},
            )
        ).json()["event_id"]

    async with http_client(app, reader_tok) as monitor:
        stats = (await monitor.get("/api/v1/deliveries/stats")).json()
        assert stats["event_emitted_count"] == 1
        assert (await monitor.get("/api/v1/deliveries/stats?business_id=other")).status_code == 403
        assert (await monitor.get(f"/api/v1/events/{foreign_ev}/deliveries")).status_code == 403

        rerun_path = f"/api/v1/events/{ev_id}/deliveries/archive/archive/rerun"
        assert (await monitor.post(rerun_path, json={"idempotency_key": "step"})).status_code == 403
        await add_grant(app, "delivery-reader", "task_rerun", business=BUSINESS, queue=ARCHIVE)
        assert (await monitor.post(rerun_path, json={"idempotency_key": "step"})).status_code == 200
        stats2 = (await monitor.get("/api/v1/deliveries/stats")).json()
        assert stats2["manual_rerun_count"] == 1


async def test_openapi_exposes_unified_task_event_contract(access_app):
    async with http_client(access_app) as http:
        spec = (await http.get("/openapi.json")).json()
    paths = spec["paths"]
    for method, path in [
        ("post", "/api/v1/events"),
        ("post", "/api/v1/events/batch"),
        ("get", "/api/v1/events/{event_id}/deliveries"),
        ("get", "/api/v1/events/{event_id}/artifacts"),
        ("post", "/api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun"),
        ("get", "/api/v1/traces/{trace_id}"),
    ]:
        assert paths[path][method]["security"] == [{"HTTPBearer": []}]
    schema = spec["components"]["schemas"]
    assert "queue" in schema["TaskSubmitRequest"]["properties"]
    assert "task_type" not in schema["TaskSubmitRequest"]["properties"]
    assert "emit_event" in schema["TaskAckRequest"]["properties"]
    assert "event_emitted_count" in schema["DeliveryStatsResponse"]["properties"]
    assert "target_ready" in schema["DeliveryBacklogResponse"]["properties"]


async def test_parallel_dispatch_is_single_for_event(access_app):
    app = access_app
    await seed_identity(app, "archive", BUSINESS)
    await seed_identity(app, "preview", BUSINESS)
    author_tok = await seed_identity(app, "author-p", BUSINESS)
    await add_grant(app, "author-p", "event_emit", business=BUSINESS, event_type=DOC_TYPE)
    await add_grant(app, "author-p", "task_read", business=BUSINESS)
    async with app.state.session_factory.begin() as session:
        await open_subscription(session, BUSINESS, DOC_TYPE, "archive", "archive", ARCHIVE)
        await open_subscription(session, BUSINESS, DOC_TYPE, "preview", "preview", PREVIEW)

    async with http_client(app, author_tok) as author:
        emitted = await asyncio.gather(
            *(
                author.post(
                    "/api/v1/events",
                    json={"event_type": DOC_TYPE, "idempotency_key": "persistent", "summary": {"ok": 1}},
                )
                for _ in range(4)
            )
        )
        assert len({r.json()["event_id"] for r in emitted}) == 1
        assert sum(not r.json()["deduplicated"] for r in emitted) == 1
        ev_id = emitted[0].json()["event_id"]

        dispatched = await asyncio.gather(
            *(app.state.delivery_dispatcher.dispatch_once() for _ in range(3))
        )
        assert sum(dispatched) == 2
        trace = (await author.get(f"/api/v1/events/{ev_id}/deliveries")).json()
        assert len({item["target_task_id"] for item in trace["deliveries"]}) == 2
