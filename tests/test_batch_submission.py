from sqlalchemy import event, select

from app.core.access import Grant
from app.models.tables import TaskRecord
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
            "/api/v1/admin/task-types/biz-batch/video",
            json={"queue": "batch_src_q", "delivery_enabled": True},
        )
    ).status_code == 200

    _, headers = await seed_service(
        app,
        "batch-sub",
        business="biz-batch",
        grants=[
            Grant("submit", "biz-batch", "batch_src_q", "video"),
            Grant("submit", "biz-batch", "batch_norm_q"),
        ],
    )

    # Pre-seed 1 existing source task and 1 existing normal task for DB/Redis dedup checks
    pre_src = await client.post(
        "/api/v1/tasks",
        headers=headers,
        json={
            "task_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "existing-src",
            "payload": {"v": 0},
        },
    )
    assert pre_src.status_code == 200
    pre_src_id = pre_src.json()["task_id"]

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

    # Stop background flusher loop so flusher upserts don't race with SQL counter
    await app.state.flusher.stop()
    queries = _attach_sql_counter(engine)

    # Mixed batch:
    # 0: new source (key=k1)
    # 1: existing source (key=existing-src) -> dedup=True
    # 2: intra-batch dup source (key=k1) -> dedup=True, same task_id as #0
    # 3: new normal (key=nk1)
    # 4: existing normal (key=existing-norm) -> dedup=True
    # 5: intra-batch dup normal (key=nk1) -> dedup=True, same task_id as #3
    # 6..35: 30 new source tasks without idempotency keys
    batch_items = [
        {
            "task_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "k1",
            "payload": {"idx": 0},
        },
        {
            "task_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "existing-src",
            "payload": {"idx": 1},
        },
        {
            "task_type": "video",
            "business_id": "biz-batch",
            "idempotency_key": "k1",
            "payload": {"idx": 2},
        },
        {
            "queue": "batch_norm_q",
            "idempotency_key": "nk1",
            "payload": {"idx": 3},
        },
        {
            "queue": "batch_norm_q",
            "idempotency_key": "existing-norm",
            "payload": {"idx": 4},
        },
        {
            "queue": "batch_norm_q",
            "idempotency_key": "nk1",
            "payload": {"idx": 5},
        },
        *[
            {
                "task_type": "video",
                "business_id": "biz-batch",
                "payload": {"idx": 6 + i},
            }
            for i in range(30)
        ],
    ]

    queries.clear()
    resp = await client.post("/api/v1/tasks/batch", headers=headers, json={"tasks": batch_items})
    assert resp.status_code == 200, resp.text
    results = resp.json()
    assert len(results) == 36

    # Check exact ordering & deduplication flags
    assert results[0]["deduplicated"] is False
    assert results[0]["task_kind"] == "source"

    assert results[1]["deduplicated"] is True
    assert results[1]["task_id"] == pre_src_id

    assert results[2]["deduplicated"] is True
    assert results[2]["task_id"] == results[0]["task_id"]

    assert results[3]["deduplicated"] is False
    assert results[3]["task_kind"] == "normal"

    assert results[4]["deduplicated"] is True
    assert results[4]["task_id"] == pre_norm_id

    assert results[5]["deduplicated"] is True
    assert results[5]["task_id"] == results[3]["task_id"]

    for i in range(6, 36):
        assert results[i]["deduplicated"] is False
        assert results[i]["task_kind"] == "source"

    # Constant-number SQL statements for 31 new source tasks (single transaction, not 31 transactions!)
    begin_like = [q for q in queries if "INSERT INTO task_records" in q]
    assert len(begin_like) == 1

    await app.state.flusher.drain_once()

    # Verify Redis ready queues and DB persistence
    assert await fake_redis.zcard(app.state.redis_mgr.ready_key("batch_src_q")) == 32
    assert await fake_redis.zcard(app.state.redis_mgr.ready_key("batch_norm_q")) == 2

    async with app.state.session_factory() as session:
        src_count = len(
            (
                await session.scalars(
                    select(TaskRecord.task_id).where(TaskRecord.queue == "batch_src_q")
                )
            ).all()
        )
        assert src_count == 32
