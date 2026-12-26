from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.core.access import Grant
from app.core.db import drop_expired_mysql_task_records_partitions, parse_task_partition_date
from app.core.system_settings import (
    get_task_cleanup_last_run,
    get_task_cleanup_policy,
    run_task_history_cleanup,
    save_task_cleanup_policy,
    task_cleanup_lock_key,
)
from app.core.uuidv7 import uuid7
from app.models.tables import TaskRecord
from tests.conftest import seed_service


def _make_task(task_id: str, status: str, created_at: datetime, queue: str = "demo") -> TaskRecord:
    return TaskRecord(
        task_id=task_id,
        queue=queue,
        priority=5,
        status=status,
        payload={"x": 1},
        retry_count=0,
        scheduled_at=int(created_at.timestamp() * 1000),
        created_at=created_at,
        lease_generation=0,
        depth=0,
    )


def test_parse_task_partition_date() -> None:
    assert parse_task_partition_date("p20261227") == date(2026, 12, 27)
    assert parse_task_partition_date("p20260230") is None
    assert parse_task_partition_date("pmax") is None
    assert parse_task_partition_date("other_20261227") is None


def test_mysql_drop_expired_partitions_drops_clean_and_skips_protected() -> None:
    executed_sql: list[str] = []
    conn = MagicMock()

    def fake_scalar(stmt, params=None):
        sql = str(stmt)
        if "GET_LOCK" in sql:
            return 1
        if "SELECT 1 FROM task_records" in sql:
            # p20261218 has protected residual row; p20261217 is clean
            if params and params["start"] == datetime(2026, 12, 18):
                return 1
            return None
        return None

    def fake_scalars(stmt):
        sql = str(stmt)
        if "information_schema.PARTITIONS" in sql:
            return ["p20261217", "p20261218", "p20261226", "p20261227"]
        return []

    def fake_execute(stmt):
        executed_sql.append(str(stmt))

    conn.scalar.side_effect = fake_scalar
    conn.scalars.side_effect = fake_scalars
    conn.execute.side_effect = fake_execute

    dropped, skipped = drop_expired_mysql_task_records_partitions(
        conn,
        retention_days=7,
        allowed_statuses=["SUCCEEDED", "EXPIRED"],
        today_utc=date(2026, 12, 27),
    )

    assert dropped == ["p20261217"]
    assert skipped == ["p20261218"]
    assert "ALTER TABLE task_records DROP PARTITION p20261217" in executed_sql
    assert all("DROP PARTITION p20261218" not in sql for sql in executed_sql)
    assert any("RELEASE_LOCK" in sql for sql in executed_sql)


def test_mysql_drop_expired_partitions_keeps_at_least_one_partition() -> None:
    conn = MagicMock()
    conn.scalar.side_effect = lambda stmt, params=None: 1 if "GET_LOCK" in str(stmt) else None
    conn.scalars.return_value = ["p20261201"]

    dropped, skipped = drop_expired_mysql_task_records_partitions(
        conn,
        retention_days=1,
        allowed_statuses=["SUCCEEDED"],
        today_utc=date(2026, 12, 27),
    )

    assert dropped == []
    assert skipped == []
    assert all("DROP PARTITION" not in str(call.args[0]) for call in conn.execute.call_args_list)


def test_mysql_drop_expired_partitions_raises_when_lock_unavailable() -> None:
    conn = MagicMock()
    conn.scalar.return_value = 0

    with pytest.raises(RuntimeError, match="partition maintenance lock"):
        drop_expired_mysql_task_records_partitions(
            conn,
            retention_days=7,
            allowed_statuses=["SUCCEEDED"],
            today_utc=date(2026, 12, 27),
        )


async def test_mysql_skipped_partition_falls_back_to_batched_delete(monkeypatch) -> None:
    fake_drop = AsyncMock(return_value=(["p20261217"], ["p20261218"]))
    monkeypatch.setattr("app.core.system_settings.drop_expired_task_records_partitions", fake_drop)

    rowcounts = iter([2, 1])
    captured_params: list[dict] = []

    class FakeSession:
        async def execute(self, stmt, params=None):
            if "DELETE FROM task_records" in str(stmt):
                captured_params.append(dict(params or {}))
                return SimpleNamespace(rowcount=next(rowcounts))
            return SimpleNamespace(rowcount=0)

    class FakeBegin:
        async def __aenter__(self):
            return FakeSession()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    fake_session_factory = MagicMock()
    fake_session_factory.begin.return_value = FakeBegin()
    fake_engine = SimpleNamespace(dialect=SimpleNamespace(name="mysql"))

    monkeypatch.setattr(
        "app.core.system_settings.save_task_cleanup_last_run", AsyncMock()
    )
    save_policy = AsyncMock()
    monkeypatch.setattr("app.core.system_settings.save_task_cleanup_policy", save_policy)

    summary = await run_task_history_cleanup(
        fake_engine,
        fake_session_factory,
        policy={
            "enabled": True,
            "retention_days": 7,
            "schedule_time": "03:00",
            "statuses": ["SUCCEEDED", "EXPIRED"],
            "last_scheduled_date": None,
        },
        triggered_by="scheduled",
        batch_size=2,
        today_utc=date(2026, 12, 27),
        now_local=datetime(2026, 12, 27, 3, 5).astimezone(),
    )

    assert summary["dropped_partitions"] == ["p20261217"]
    assert summary["skipped_partitions"] == ["p20261218"]
    assert summary["deleted_rows"] == 3
    assert summary["error"] is None
    assert len(captured_params) == 2
    assert captured_params[0]["start"] == datetime(2026, 12, 18)
    assert captured_params[0]["end"] == datetime(2026, 12, 19)
    assert captured_params[0]["statuses"] == ["SUCCEEDED", "EXPIRED"]
    assert save_policy.await_count == 1


async def test_sqlite_cleanup_preserves_protected_and_unselected_statuses(app_bundle) -> None:
    app, _, _, engine = app_bundle
    today_utc = datetime.now(UTC).date()
    old_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=10)
    recent_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=1)

    t_old_succeeded = uuid7()
    t_old_expired = uuid7()
    t_old_dead = uuid7()
    t_old_delayed = uuid7()
    t_old_ready = uuid7()
    t_old_running = uuid7()
    t_recent_succeeded = uuid7()

    async with app.state.session_factory.begin() as session:
        session.add_all(
            [
                _make_task(t_old_succeeded, "SUCCEEDED", old_ts),
                _make_task(t_old_expired, "EXPIRED", old_ts),
                _make_task(t_old_dead, "DEAD", old_ts),
                _make_task(t_old_delayed, "DELAYED", old_ts),
                _make_task(t_old_ready, "READY", old_ts),
                _make_task(t_old_running, "RUNNING", old_ts),
                _make_task(t_recent_succeeded, "SUCCEEDED", recent_ts),
            ]
        )

    summary = await run_task_history_cleanup(
        engine,
        app.state.session_factory,
        policy={
            "enabled": False,
            "retention_days": 7,
            "schedule_time": "03:00",
            "statuses": ["SUCCEEDED", "EXPIRED"],
            "last_scheduled_date": None,
        },
        triggered_by="manual",
        batch_size=1,
        today_utc=today_utc,
    )

    assert summary["deleted_rows"] == 2
    assert summary["dropped_partitions"] == []
    assert summary["skipped_partitions"] == []
    assert summary["error"] is None

    async with app.state.session_factory() as session:
        from sqlalchemy import select

        remaining_ids = set(await session.scalars(select(TaskRecord.task_id)))

    assert t_old_succeeded not in remaining_ids
    assert t_old_expired not in remaining_ids
    assert {t_old_dead, t_old_delayed, t_old_ready, t_old_running, t_recent_succeeded} <= (
        remaining_ids
    )


async def test_scheduler_daily_trigger_runs_once_and_respects_disabled(app_bundle) -> None:
    app, _, fake_redis, _ = app_bundle
    scheduler = app.state.scheduler
    now = datetime(2026, 12, 27, 3, 10).astimezone()

    # Disabled by default -> skipped
    assert await scheduler.cleanup_task_history_once(now_local=now) is None

    # Enable with schedule_time=03:00
    await save_task_cleanup_policy(
        app.state.session_factory,
        {
            "enabled": True,
            "retention_days": 7,
            "schedule_time": "03:00",
            "statuses": ["SUCCEEDED", "EXPIRED"],
            "last_scheduled_date": None,
        },
    )

    # Before schedule_time -> skipped
    before = datetime(2026, 12, 27, 2, 59).astimezone()
    assert await scheduler.cleanup_task_history_once(now_local=before) is None

    # Lock held -> skipped
    lock = fake_redis.lock(
        task_cleanup_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        assert await scheduler.cleanup_task_history_once(now_local=now) is None
    finally:
        await lock.release()

    # At/after schedule_time -> runs once
    summary = await scheduler.cleanup_task_history_once(now_local=now)
    assert summary is not None
    assert summary["triggered_by"] == "scheduled"
    assert summary["error"] is None

    policy = await get_task_cleanup_policy(app.state.session_factory)
    assert policy["last_scheduled_date"] == "2026-12-27"
    assert await get_task_cleanup_last_run(app.state.session_factory) is not None

    # Same local date -> skipped
    later = datetime(2026, 12, 27, 23, 59).astimezone()
    assert await scheduler.cleanup_task_history_once(now_local=later) is None


async def test_settings_api_defaults_validation_permissions_and_manual_run(app_bundle) -> None:
    app, client, fake_redis, _ = app_bundle

    # Default GET
    res = await client.get("/api/v1/admin/settings/task-cleanup")
    assert res.status_code == 200
    assert res.json() == {
        "enabled": False,
        "retention_days": 7,
        "schedule_time": "03:00",
        "statuses": ["SUCCEEDED", "EXPIRED"],
        "last_scheduled_date": None,
        "last_run": None,
    }

    # Non-admin 403
    _, svc_headers = await seed_service(
        app,
        "non-admin-svc",
        business="biz-a",
        grants=(Grant("monitor", "biz-a"),),
    )
    for method, path, kwargs in (
        ("GET", "/api/v1/admin/settings/task-cleanup", {}),
        ("PATCH", "/api/v1/admin/settings/task-cleanup", {"json": {"enabled": True}}),
        ("POST", "/api/v1/admin/settings/task-cleanup/run", {}),
    ):
        r = await client.request(method, path, headers=svc_headers, **kwargs)
        assert r.status_code == 403

    # Validation 422
    for bad_payload in (
        {"statuses": ["SUCCEEDED", "DELAYED"]},
        {"statuses": ["READY"]},
        {"statuses": ["RUNNING"]},
        {"statuses": []},
        {"statuses": ["UNKNOWN"]},
        {"retention_days": 0},
        {"schedule_time": "24:00"},
        {"schedule_time": "3:00"},
    ):
        r = await client.patch("/api/v1/admin/settings/task-cleanup", json=bad_payload)
        assert r.status_code == 422, f"Expected 422 for {bad_payload}, got {r.status_code}"

    # Seed old succeeded task and trigger manual run while enabled=false
    today_utc = datetime.now(UTC).date()
    old_ts = datetime(today_utc.year, today_utc.month, today_utc.day) - timedelta(days=9)
    async with app.state.session_factory.begin() as session:
        session.add(_make_task(uuid7(), "SUCCEEDED", old_ts))

    run_res = await client.post("/api/v1/admin/settings/task-cleanup/run")
    assert run_res.status_code == 200
    run_data = run_res.json()
    assert run_data["triggered_by"] == "manual"
    assert run_data["deleted_rows"] == 1
    assert run_data["error"] is None

    # GET now includes persisted last_run
    after_run = await client.get("/api/v1/admin/settings/task-cleanup")
    assert after_run.status_code == 200
    assert after_run.json()["last_run"]["deleted_rows"] == 1

    # PATCH updates policy
    patch_res = await client.patch(
        "/api/v1/admin/settings/task-cleanup",
        json={"enabled": True, "retention_days": 14, "schedule_time": "04:30", "statuses": ["SUCCEEDED", "DEAD"]},
    )
    assert patch_res.status_code == 200
    patched = patch_res.json()
    assert patched["enabled"] is True
    assert patched["retention_days"] == 14
    assert patched["schedule_time"] == "04:30"
    assert patched["statuses"] == ["SUCCEEDED", "DEAD"]

    # Manual trigger returns 409 when lock is held
    lock = fake_redis.lock(
        task_cleanup_lock_key(app.state.settings.redis_key_prefix), timeout=30
    )
    assert await lock.acquire(blocking=False)
    try:
        conflict = await client.post("/api/v1/admin/settings/task-cleanup/run")
        assert conflict.status_code == 409
    finally:
        await lock.release()
