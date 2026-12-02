from sqlalchemy import event, select

from app.core.access import Grant
from app.models.tables import EventRecord, TaskRecord
from tests.conftest import seed_service


def _attach_sql_counter(engine) -> list[str]:
    queries: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _record(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    return queries


async def test_batch_submission_single_transaction_mixed_and_dedup(app_bundle):
    app, client, fake_redis, engine = app_bundle

    assert (
        await client.put(
            "/api/v1/admin/event-types/biz-batch/video",
            json={"enabled": True},
        )
    ).status_code == 200

    _, headers = await seed_service(
        app,
        "batch-sub",
        business="biz-batch",
        grants=[
            Grant("event_emit", "biz-batch", "", "video"),
            Grant("submit", "biz-batch", "batch_norm_q"),
        ],
    )

    # Pre-seed 1 existing event and 1 existing task for DB/Redis dedup checks
    pre_ev = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "existing-ev",
            "summary": {"v": 0},
        },
    )
    assert pre_ev.status_code == 200
    pre_ev_id = pre_ev.json()["event_id"]

    pre_norm = await client.post(
        "/api/v1/tasks",
        headers=headers,
        json={
            "queue": "batch_norm_q",
            "idempotency_key": "existing-norm",
            "payload": {"n": 0},
        },
    )
    assert pre_norm.status_code == 200
    pre_norm_id = pre_norm.json()["task_id"]

    # 1) Batch task submission (pipeline + AsyncFlusher)
    task_items = [
        {"queue": "batch_norm_q", "idempotency_key": "nk1", "payload": {"idx": 0}},
        {"queue": "batch_norm_q", "idempotency_key": "existing-norm", "payload": {"idx": 1}},
        {"queue": "batch_norm_q", "idempotency_key": "nk1", "payload": {"idx": 2}},
    ]
    task_resp = await client.post("/api/v1/tasks/batch", headers=headers, json={"tasks": task_items})
    assert task_resp.status_code == 200
    task_results = task_resp.json()
    assert task_results[0]["deduplicated"] is False
    assert task_results[1]["deduplicated"] is True
    assert task_results[1]["task_id"] == pre_norm_id
    assert task_results[2]["deduplicated"] is True
    assert task_results[2]["task_id"] == task_results[0]["task_id"]

    await app.state.flusher.drain_once()
    assert await fake_redis.zcard(app.state.redis_mgr.ready_key("batch_norm_q")) == 2

    async with app.state.session_factory() as session:
        norm_count = len(
            (
                await session.scalars(
                    select(TaskRecord.task_id).where(TaskRecord.queue == "batch_norm_q")
                )
            ).all()
        )
        assert norm_count == 2

    # 2) Batch event emission in a single DB transaction (with dedup)
    queries = _attach_sql_counter(engine)
    event_items = [
        {
            "event_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "k1",
            "summary": {"idx": 0},
        },
        {
            "event_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "existing-ev",
            "summary": {"v": 0},
        },
        {
            "event_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "k1",
            "summary": {"idx": 0},
        },
        *[
            {
                "event_type": "video",
                "business_id": "biz-batch",
                "summary": {"idx": 3 + i},
            }
            for i in range(30)
        ],
    ]
    queries.clear()
    ev_resp = await client.post("/api/v1/events/batch", headers=headers, json={"events": event_items})
    assert ev_resp.status_code == 200, ev_resp.text
    ev_results = ev_resp.json()
    assert len(ev_results) == 33
    assert ev_results[0]["deduplicated"] is False
    assert ev_results[1]["deduplicated"] is True
    assert ev_results[1]["event_id"] == pre_ev_id
    assert ev_results[2]["deduplicated"] is True
    assert ev_results[2]["event_id"] == ev_results[0]["event_id"]
    for i in range(3, 33):
        assert ev_results[i]["deduplicated"] is False

    begin_count = sum(1 for q in queries if q.strip().upper().startswith("BEGIN"))
    assert begin_count <= 1

    async with app.state.session_factory() as session:
        ev_count = len(
            (
                await session.scalars(
                    select(EventRecord.event_id).where(EventRecord.business_id == "biz-batch")
                )
            ).all()
        )
        assert ev_count == 32
