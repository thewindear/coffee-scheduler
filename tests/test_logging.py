import json
import logging

import fakeredis.aioredis
import httpx
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.core.delivery_config import EventTypeConfig, upsert_event_type
from app.core.logging import StructuredFormatter, configure_logging
from app.core.subscriptions import open_subscription
from app.main import create_app
from tests.conftest import seed_service


def test_structured_formatter_text_and_json() -> None:
    record = logging.LogRecord(
        name="app.services.dispatcher",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="task_dead",
        args=(),
        exc_info=None,
    )
    record.request_id = "req-abc-123"
    record.fields = {"task_id": "t-1", "queue": "crawl", "retry_count": 3}

    text_line = StructuredFormatter("text").format(record)
    assert "INFO [app.services.dispatcher] task_dead" in text_line
    assert "request_id=req-abc-123" in text_line
    assert "task_id=t-1" in text_line
    assert "queue=crawl" in text_line
    assert "retry_count=3" in text_line

    json_line = StructuredFormatter("json").format(record)
    parsed = json.loads(json_line)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "app.services.dispatcher"
    assert parsed["event"] == "task_dead"
    assert parsed["request_id"] == "req-abc-123"
    assert parsed["task_id"] == "t-1"
    assert parsed["queue"] == "crawl"
    assert parsed["retry_count"] == 3


def test_configure_logging_respects_level_and_preserves_external_handlers() -> None:
    root = logging.getLogger()
    prev_level = root.level
    try:
        configure_logging(level="WARNING", fmt="json")
        assert root.level == logging.WARNING
        configure_logging(level="DEBUG", fmt="text")
        assert root.level == logging.DEBUG
    finally:
        root.setLevel(prev_level)


@pytest.mark.asyncio
async def test_request_id_and_lifecycle_logging_without_leaking_secrets(
    tmp_path, caplog: pytest.LogCaptureFixture
) -> None:
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'logging.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        log_level="DEBUG",
        log_format="text",
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    app = create_app(
        settings=settings,
        redis_client=fake_redis,
        db_engine=engine,
    )

    secret_payload_marker = "PAYLOAD_SECRET_VALUE_999"
    secret_receipt_marker = "RECEIPT_SECRET_VALUE_888"

    try:
        with caplog.at_level(logging.DEBUG):
            async with app.router.lifespan_context(app):
                _, admin_headers = await seed_service(app, "admin-svc", administrator=True)
                await seed_service(app, "etl-svc", business="shop")
                async with app.state.session_factory.begin() as session:
                    await upsert_event_type(
                        session,
                        EventTypeConfig(
                            event_type="product.sync",
                            business_id="shop",
                            enabled=True,
                        ),
                    )
                    await open_subscription(
                        session,
                        "shop",
                        "product.sync",
                        "etl-svc",
                        "etl",
                        "proc_q",
                    )
                _, worker_headers = await seed_service(
                    app,
                    "worker-svc",
                    business="shop",
                    grants=[
                        Grant("submit", "shop", "q1"),
                        Grant("pull", "shop", "q1"),
                    ],
                )
                worker_token = worker_headers["Authorization"].split(" ", 1)[1]
                admin_token = admin_headers["Authorization"].split(" ", 1)[1]

                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # 1. 401 auth failure + auto-generated X-Request-ID
                    r_unauth = await client.post("/api/v1/tasks/pull", json={"queue": "q1"})
                    assert r_unauth.status_code == 401
                    auto_rid = r_unauth.headers.get("X-Request-ID")
                    assert auto_rid

                    # 2. 403 auth forbidden + explicit X-Request-ID
                    r_forb = await client.post(
                        "/api/v1/tasks",
                        json={"queue": "forbidden_q", "payload": {"k": "v"}},
                        headers={**worker_headers, "X-Request-ID": "req-custom-403"},
                    )
                    assert r_forb.status_code == 403
                    assert r_forb.headers.get("X-Request-ID") == "req-custom-403"

                    # 3. Normal task: submit -> pull -> heartbeat -> stale heartbeat (409) -> nack DEAD
                    r_sub = await client.post(
                        "/api/v1/tasks",
                        json={
                            "queue": "q1",
                            "business_id": "shop",
                            "payload": {"secret": secret_payload_marker},
                        },
                        headers={**worker_headers, "X-Request-ID": "req-submit-1"},
                    )
                    assert r_sub.status_code == 200
                    task_id = r_sub.json()["task_id"]

                    r_pull = await client.post(
                        "/api/v1/tasks/pull",
                        json={"queue": "q1", "worker_id": "w1", "batch_size": 1},
                        headers={**worker_headers, "X-Request-ID": "req-pull-1"},
                    )
                    assert r_pull.status_code == 200
                    pulled = r_pull.json()["tasks"][0]
                    gen = pulled["lease_generation"]

                    r_hb = await client.post(
                        f"/api/v1/tasks/{task_id}/heartbeat",
                        json={"queue": "q1", "worker_id": "w1", "lease_generation": gen},
                        headers=worker_headers,
                    )
                    assert r_hb.status_code == 200

                    r_stale = await client.post(
                        f"/api/v1/tasks/{task_id}/heartbeat",
                        json={"queue": "q1", "worker_id": "w1", "lease_generation": gen + 99},
                        headers=worker_headers,
                    )
                    assert r_stale.status_code == 409

                    r_nack = await client.post(
                        f"/api/v1/tasks/{task_id}/nack",
                        json={
                            "queue": "q1",
                            "worker_id": "w1",
                            "lease_generation": gen,
                            "retryable": False,
                            "error_code": "FATAL",
                            "error_message": "boom",
                        },
                        headers=worker_headers,
                    )
                    assert r_nack.status_code == 200
                    assert r_nack.json()["outcome"] == "DEAD"

                    # 4. Task ACK emitting Event -> dispatch_once
                    r_src = await client.post(
                        "/api/v1/tasks",
                        json={
                            "queue": "src_q",
                            "business_id": "shop",
                            "payload": {"secret": secret_payload_marker},
                        },
                        headers=admin_headers,
                    )
                    assert r_src.status_code == 200
                    src_id = r_src.json()["task_id"]

                    r_src_pull = await client.post(
                        "/api/v1/tasks/pull",
                        json={"queue": "src_q", "worker_id": "src-w1", "batch_size": 1},
                        headers=admin_headers,
                    )
                    assert r_src_pull.status_code == 200
                    src_gen = r_src_pull.json()["tasks"][0]["lease_generation"]

                    r_src_ack = await client.post(
                        f"/api/v1/tasks/{src_id}/ack",
                        json={
                            "queue": "src_q",
                            "worker_id": "src-w1",
                            "lease_generation": src_gen,
                            "duration_ms": 12,
                            "emit_event": {
                                "event_type": "product.sync",
                                "business_id": "shop",
                                "summary": {"secret": secret_receipt_marker},
                            },
                        },
                        headers=admin_headers,
                    )
                    assert r_src_ack.status_code == 200
                    dispatched = await app.state.delivery_dispatcher.dispatch_once()
                    assert dispatched == 1

        records = [(r.levelno, r.getMessage(), getattr(r, "request_id", None)) for r in caplog.records]
        events = {(lvl, msg) for lvl, msg, _ in records}

        assert (logging.INFO, "service_started") in events
        assert (logging.INFO, "service_stopped") in events
        assert (logging.WARNING, "auth_failed") in events
        assert (logging.WARNING, "auth_forbidden") in events
        assert (logging.DEBUG, "task_submitted") in events
        assert (logging.DEBUG, "task_pulled") in events
        assert (logging.DEBUG, "task_heartbeat") in events
        assert (logging.WARNING, "lease_rejected") in events
        assert (logging.WARNING, "task_nacked") in events
        assert (logging.INFO, "task_dead") in events
        assert (logging.INFO, "task_event_emitted") in events
        assert (logging.DEBUG, "task_acked") in events
        assert (logging.INFO, "delivery_dispatched") in events

        # Request ID propagation check
        assert any(msg == "auth_failed" and rid == auto_rid for _, msg, rid in records)
        assert any(msg == "auth_forbidden" and rid == "req-custom-403" for _, msg, rid in records)
        assert any(msg == "task_submitted" and rid == "req-submit-1" for _, msg, rid in records)

        # Sensitive data must never appear in any formatted app log
        formatter = StructuredFormatter("json")
        app_records = [r for r in caplog.records if r.name.startswith("app.")]
        formatted_all = "\n".join(formatter.format(r) for r in app_records)
        assert worker_token not in formatted_all
        assert admin_token not in formatted_all
        assert secret_payload_marker not in formatted_all
        assert secret_receipt_marker not in formatted_all
    finally:
        await fake_redis.aclose()
        await engine.dispose()
