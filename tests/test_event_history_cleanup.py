from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from app.core.access import Grant
from app.core.system_settings import (
    event_cleanup_lock_key,
    get_event_cleanup_last_run,
    get_event_cleanup_policy,
    run_event_history_cleanup,
    save_event_cleanup_policy,
)
from app.core.uuidv7 import uuid7
from app.models.tables import DeliveryDispatch, EventKafkaOutbox, EventRecord
from tests.conftest import seed_service


def _make_event(event_id: str, created_at: datetime, *, business_id: str = "biz-a") -> EventRecord:
    ts_ms = int(created_at.timestamp() * 1000)
    return EventRecord(
        event_id=event_id,
        business_id=business_id,
        event_type="video.rendered",
        trace_id=uuid7(),
        depth=0,
        producer_id="worker-1",
        emitted_at_ms=ts_ms,
        receipt_hash="a" * 64,
        summary={"ok": True},
        artifacts=[],
        extra={},
        recipient_snapshot=[],
        artifact_deleted=False,
        created_at=created_at,
    )


def _make_dispatch(
    dispatch_id: str,
    event_id: str,
    status: str,
    created_at: datetime,
    *,
    step: str = "step-a",
) -> DeliveryDispatch:
    ts_ms = int(created_at.timestamp() * 1000)
    return DeliveryDispatch(
        dispatch_id=dispatch_id,
        event_id=event_id,
        trace_id=uuid7(),
        business_id="biz-a",
        recipient_service="svc-downstream",
        step=step,
        delivery_mode="queue",
        dispatch_kind="normal",
        status=status,
        emitted_at_ms=ts_ms,
        created_at=created_at,
    )


def _make_outbox(
    outbox_id: str,
    event_id: str,
    status: str,
    created_at: datetime,
) -> EventKafkaOutbox:
    return EventKafkaOutbox(
        outbox_id=outbox_id,
        event_id=event_id,
        trace_id=uuid7(),
        business_id="biz-a",
        event_type="video.rendered",
        topic="cs.events.biz-a.video.rendered",
        dispatch_kind="normal",
        status=status,
        created_at=created_at,
    )


async def test_event_cleanup_deletes_expired_and_protects_pending_and_referenced(
    app_bundle,
) -> None:
    app, _, _, _ = app_bundle
    today_utc = datetime.now(UTC).date()
    old_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=40)
    recent_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=2)

    # 1. Fully expired completed event with PUBLISHED outbox and every terminal dispatch status
    ev_clean = uuid7()
    ev_clean_2 = uuid7()
    outbox_old_pub_1 = uuid7()
    outbox_old_pub_2 = uuid7()
    disp_statuses = [
        "DISPATCHED",
        "KAFKA_PUBLISHED",
        "CONSUMED",
        "FAILED",
        "WEBHOOK_SUCCEEDED",
        "WEBHOOK_FAILED",
    ]
    disp_old_ids = [uuid7() for _ in disp_statuses]

    # 2. Expired event protected by PENDING outbox
    ev_pending_outbox = uuid7()
    outbox_old_pending = uuid7()

    # 3. Expired event protected by PENDING dispatch
    ev_pending_dispatch = uuid7()
    disp_old_pending = uuid7()

    # 4. Expired event protected by a recent (non-expired) rerun dispatch
    ev_recent_rerun = uuid7()
    disp_recent_rerun = uuid7()

    # 5. Non-expired event, dispatch, and outbox
    ev_recent = uuid7()
    disp_recent = uuid7()
    outbox_recent = uuid7()

    async with app.state.session_factory.begin() as session:
        session.add_all(
            [
                _make_event(ev_clean, old_ts),
                _make_event(ev_clean_2, old_ts + timedelta(hours=1)),
                _make_event(ev_pending_outbox, old_ts),
                _make_event(ev_pending_dispatch, old_ts),
                _make_event(ev_recent_rerun, old_ts),
                _make_event(ev_recent, recent_ts),
                _make_outbox(outbox_old_pub_1, ev_clean, "PUBLISHED", old_ts),
                _make_outbox(outbox_old_pub_2, ev_clean_2, "PUBLISHED", old_ts),
                _make_outbox(outbox_old_pending, ev_pending_outbox, "PENDING", old_ts),
                _make_outbox(outbox_recent, ev_recent, "PUBLISHED", recent_ts),
                *[
                    _make_dispatch(did, ev_clean, st, old_ts, step=f"step-{i}")
                    for i, (did, st) in enumerate(zip(disp_old_ids, disp_statuses, strict=True))
                ],
                _make_dispatch(disp_old_pending, ev_pending_dispatch, "PENDING", old_ts),
                _make_dispatch(disp_recent_rerun, ev_recent_rerun, "DISPATCHED", recent_ts),
                _make_dispatch(disp_recent, ev_recent, "CONSUMED", recent_ts),
            ]
        )

    summary = await run_event_history_cleanup(
        app.state.session_factory,
        policy={
            "enabled": False,
            "retention_days": 30,
            "schedule_time": "03:30",
            "last_scheduled_date": None,
        },
        triggered_by="manual",
        batch_size=1,
        today_utc=today_utc,
    )

    assert summary["error"] is None
    assert summary["deleted_outbox_rows"] == 2
    assert summary["deleted_dispatch_rows"] == len(disp_statuses)
    assert summary["deleted_event_rows"] == 2
    assert summary["skipped_event_rows"] == 3

    async with app.state.session_factory() as session:
        remaining_events = set(await session.scalars(select(EventRecord.event_id)))
        remaining_dispatches = set(await session.scalars(select(DeliveryDispatch.dispatch_id)))
        remaining_outbox = set(await session.scalars(select(EventKafkaOutbox.outbox_id)))

    assert remaining_events == {
        ev_pending_outbox,
        ev_pending_dispatch,
        ev_recent_rerun,
        ev_recent,
    }
    assert remaining_dispatches == {disp_old_pending, disp_recent_rerun, disp_recent}
    assert remaining_outbox == {outbox_old_pending, outbox_recent}


async def test_scheduler_event_cleanup_daily_trigger_and_lock(app_bundle) -> None:
    app, _, fake_redis, _ = app_bundle
    scheduler = app.state.scheduler
    now = datetime(2026, 12, 27, 3, 35).astimezone()

    # Disabled by default -> skipped
    assert await scheduler.cleanup_event_history_once(now_local=now) is None

    await save_event_cleanup_policy(
        app.state.session_factory,
        {
            "enabled": True,
            "retention_days": 30,
            "schedule_time": "03:30",
            "last_scheduled_date": None,
        },
    )

    # Before schedule_time -> skipped
    before = datetime(2026, 12, 27, 3, 29).astimezone()
    assert await scheduler.cleanup_event_history_once(now_local=before) is None

    # Redis lock held -> skipped
    lock = fake_redis.lock(
        event_cleanup_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        assert await scheduler.cleanup_event_history_once(now_local=now) is None
    finally:
        await lock.release()

    # At/after schedule_time -> runs once
    summary = await scheduler.cleanup_event_history_once(now_local=now)
    assert summary is not None
    assert summary["triggered_by"] == "scheduled"
    assert summary["error"] is None

    policy = await get_event_cleanup_policy(app.state.session_factory)
    assert policy["last_scheduled_date"] == "2026-12-27"
    assert await get_event_cleanup_last_run(app.state.session_factory) is not None

    # Same local date -> skipped
    later = datetime(2026, 12, 27, 23, 59).astimezone()
    assert await scheduler.cleanup_event_history_once(now_local=later) is None


async def test_event_settings_api_defaults_validation_permissions_and_manual_run(
    app_bundle,
) -> None:
    app, client, fake_redis, _ = app_bundle

    # Default GET
    res = await client.get("/api/v1/admin/settings/event-cleanup")
    assert res.status_code == 200
    assert res.json() == {
        "enabled": False,
        "retention_days": 30,
        "schedule_time": "03:30",
        "last_scheduled_date": None,
        "last_run": None,
    }

    # Non-admin 403
    _, svc_headers = await seed_service(
        app,
        "non-admin-event-svc",
        business="biz-a",
        grants=(Grant("monitor", "biz-a"),),
    )
    for method, path, kwargs in (
        ("GET", "/api/v1/admin/settings/event-cleanup", {}),
        ("PATCH", "/api/v1/admin/settings/event-cleanup", {"json": {"enabled": True}}),
        ("POST", "/api/v1/admin/settings/event-cleanup/run", {}),
    ):
        r = await client.request(method, path, headers=svc_headers, **kwargs)
        assert r.status_code == 403

    # Validation 422
    for bad_payload in (
        {"retention_days": 0},
        {"retention_days": -5},
        {"schedule_time": "25:00"},
        {"schedule_time": "3:30"},
        {"unknown_field": True},
    ):
        r = await client.patch("/api/v1/admin/settings/event-cleanup", json=bad_payload)
        assert r.status_code == 422, f"Expected 422 for {bad_payload}, got {r.status_code}"

    # Seed expired event and trigger manual run while enabled=false
    today_utc = datetime.now(UTC).date()
    old_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=35)
    async with app.state.session_factory.begin() as session:
        session.add(_make_event(uuid7(), old_ts))

    run_res = await client.post("/api/v1/admin/settings/event-cleanup/run")
    assert run_res.status_code == 200
    run_data = run_res.json()
    assert run_data["triggered_by"] == "manual"
    assert run_data["deleted_event_rows"] == 1
    assert run_data["skipped_event_rows"] == 0
    assert run_data["error"] is None

    # GET now includes persisted last_run
    after_run = await client.get("/api/v1/admin/settings/event-cleanup")
    assert after_run.status_code == 200
    assert after_run.json()["last_run"]["deleted_event_rows"] == 1

    # Save last_scheduled_date and verify PATCH preserves it
    await save_event_cleanup_policy(
        app.state.session_factory,
        {
            "enabled": False,
            "retention_days": 30,
            "schedule_time": "03:30",
            "last_scheduled_date": "2026-12-26",
        },
    )
    patch_res = await client.patch(
        "/api/v1/admin/settings/event-cleanup",
        json={"enabled": True, "retention_days": 14, "schedule_time": "04:30"},
    )
    assert patch_res.status_code == 200
    patched = patch_res.json()
    assert patched["enabled"] is True
    assert patched["retention_days"] == 14
    assert patched["schedule_time"] == "04:30"
    assert patched["last_scheduled_date"] == "2026-12-26"

    # Manual trigger returns 409 when Redis lock is held
    lock = fake_redis.lock(
        event_cleanup_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        conflict = await client.post("/api/v1/admin/settings/event-cleanup/run")
        assert conflict.status_code == 409
    finally:
        await lock.release()
