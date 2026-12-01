import json

import httpx
import pytest
from croniter import croniter

from app.core.access import Grant
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    create_cron_job,
    create_subscription,
    read_frontend_file,
    run_node_json,
    seed_source_and_dispatch,
    strip_ts_comments,
    upsert_task_type,
)

pytestmark = pytest.mark.tier2


def _extract_ts_function(source: str, func_name: str) -> str:
    """Extract a top-level TypeScript function block by balanced brace scanning."""
    marker = f"function {func_name}("
    start = source.find(marker)
    assert start != -1, f"Could not find {marker!r}"
    brace_start = source.find("{\n", start)
    if brace_start == -1:
        brace_start = source.find("{", start)
    assert brace_start != -1, f"Missing opening brace for {func_name}"
    depth = 0
    in_quote: str | None = None
    escaped = False
    for idx in range(brace_start, len(source)):
        ch = source[idx]
        if in_quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
            continue
        if ch in ("'", '"', "`"):
            in_quote = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return source[start : idx + 1]
    raise AssertionError(f"Unbalanced braces extracting {func_name}")


# ---------------------------------------------------------------------------
# F13: Cron Jobs API (`web/src/api/cron-jobs.ts`, `app/api/v1/cron_jobs.py`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f13_create_numeric_and_string_exact_boundaries(app_bundle):
    _, client, _, _ = app_bundle

    # Exact 64-char valid cron expression (19 two-digit minutes + 18 commas = 56, + " * * * *" = 64)
    expr_64 = "10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28 * * * *"
    assert len(expr_64) == 64
    assert croniter.is_valid(expr_64)

    expr_65 = "10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28 01 * * *"
    assert len(expr_65) == 65
    assert croniter.is_valid(expr_65)

    r_min = await client.post(
        "/api/v1/cron-jobs",
        json={
            "name": "a",
            "queue": "q",
            "business_id": "b",
            "priority": 0,
            "cron_expr": "* * * * *",
            "payload": {},
            "max_retries": 0,
            "lease_seconds": 1,
        },
    )
    assert r_min.status_code == 201
    assert r_min.json()["priority"] == 0
    assert r_min.json()["max_retries"] == 0
    assert r_min.json()["lease_seconds"] == 1

    r_max = await client.post(
        "/api/v1/cron-jobs",
        json={
            "name": "n" * 128,
            "queue": "q" * 64,
            "business_id": "b" * 64,
            "priority": 9,
            "cron_expr": expr_64,
            "payload": {"max": True},
            "max_retries": 20,
            "lease_seconds": 86400,
        },
    )
    assert r_max.status_code == 201
    assert r_max.json()["cron_expr"] == expr_64
    assert r_max.json()["priority"] == 9
    assert r_max.json()["max_retries"] == 20
    assert r_max.json()["lease_seconds"] == 86400

    base = {"name": "valid-cron", "queue": "q-valid", "cron_expr": "* * * * *", "payload": {}}
    out_of_bounds = [
        {**base, "name": ""},
        {**base, "name": "n" * 129},
        {**base, "queue": ""},
        {**base, "queue": "q" * 65},
        {**base, "business_id": ""},
        {**base, "business_id": "b" * 65},
        {**base, "priority": -1},
        {**base, "priority": 10},
        {**base, "max_retries": -1},
        {**base, "max_retries": 21},
        {**base, "lease_seconds": 0},
        {**base, "lease_seconds": 86401},
        {**base, "cron_expr": "@123"},
        {**base, "cron_expr": expr_65},
    ]
    for bad in out_of_bounds:
        resp = await client.post("/api/v1/cron-jobs", json=bad)
        assert resp.status_code == 422, f"Expected 422 for {bad}, got {resp.status_code}: {resp.text}"


async def test_f13_duplicate_name_returns_409_and_missing_id_returns_404(app_bundle):
    _, client, _, _ = app_bundle

    await create_cron_job(client, name="dup-cron", queue="q-dup")
    dup = await client.post(
        "/api/v1/cron-jobs",
        json={"name": "dup-cron", "queue": "q-dup", "cron_expr": "0 2 * * *", "payload": {}},
    )
    assert dup.status_code == 409
    assert "Cron job name already exists" in dup.json()["detail"]

    assert (await client.get("/api/v1/cron-jobs/999999")).status_code == 404
    assert (await client.patch("/api/v1/cron-jobs/999999", json={"enabled": False})).status_code == 404
    assert (await client.delete("/api/v1/cron-jobs/999999")).status_code == 404


async def test_f13_patch_null_rejection_and_empty_patch_and_invalid_cron_400(app_bundle):
    _, client, _, _ = app_bundle

    created = await create_cron_job(client, name="cj-patch-bva", queue="q-patch-bva")
    job_id = created["id"]
    assert created["version"] == 0

    for null_field in ("queue", "priority", "cron_expr", "payload", "max_retries", "lease_seconds", "enabled"):
        resp = await client.patch(f"/api/v1/cron-jobs/{job_id}", json={null_field: None})
        assert resp.status_code == 422
        assert "null" in str(resp.json()["detail"]).lower()

    empty_patch = await client.patch(f"/api/v1/cron-jobs/{job_id}", json={})
    assert empty_patch.status_code == 200
    assert empty_patch.json()["version"] == 1

    for bad_cron in ("60 * * * *", "@invalid", "a b c d e"):
        bad_resp = await client.patch(
            f"/api/v1/cron-jobs/{job_id}",
            json={"cron_expr": bad_cron},
        )
        assert bad_resp.status_code == 400
        assert "Invalid cron expression" in bad_resp.json()["detail"]

    after_bad = await client.get(f"/api/v1/cron-jobs/{job_id}")
    assert after_bad.json()["version"] == 1

    ok_patch = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        json={"cron_expr": "30 4 * * *"},
    )
    assert ok_patch.status_code == 200
    assert ok_patch.json()["version"] == 2
    assert ok_patch.json()["cron_expr"] == "30 4 * * *"


async def test_f13_list_pagination_boundaries_and_queue_scope_isolation(app_bundle):
    app, client, _, _ = app_bundle

    j1 = await create_cron_job(client, name="pg-1", queue="q-a", business_id="biz-1")
    j2 = await create_cron_job(client, name="pg-2", queue="q-a", business_id="biz-1")
    j3 = await create_cron_job(client, name="pg-3", queue="q-b", business_id="biz-1")

    assert (await client.get("/api/v1/cron-jobs", params={"limit": 0})).status_code == 422
    assert (await client.get("/api/v1/cron-jobs", params={"limit": 201})).status_code == 422
    assert (await client.get("/api/v1/cron-jobs", params={"offset": -1})).status_code == 422

    mid = await client.get("/api/v1/cron-jobs", params={"limit": 1, "offset": 1})
    assert mid.status_code == 200
    assert [x["id"] for x in mid.json()] == [j2["id"]]

    tail = await client.get("/api/v1/cron-jobs", params={"limit": 200, "offset": 1})
    assert tail.status_code == 200
    assert [x["id"] for x in tail.json()] == [j2["id"], j1["id"]]
    assert j3["id"] > j2["id"] > j1["id"]

    _, scoped_reader = await seed_service(
        app,
        "cron-scoped-reader",
        business="biz-1",
        grants=[Grant("cron_read", "biz-1", "q-a")],
    )
    assert (
        await client.get("/api/v1/cron-jobs", params={"queue": "q-b"}, headers=scoped_reader)
    ).status_code == 403


async def test_f13_rbac_unauth_401_and_owner_submit_check_and_processing_queue_block(app_bundle):
    app, client, _, _ = app_bundle

    assert (await client.get("/api/v1/cron-jobs")).status_code == 200

    unauth = {"Authorization": ""}
    assert (await client.get("/api/v1/cron-jobs", headers=unauth)).status_code == 401
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            headers=unauth,
            json={"name": "u", "queue": "q", "cron_expr": "* * * * *"},
        )
    ).status_code == 401
    assert (
        await client.patch("/api/v1/cron-jobs/1", headers=unauth, json={"enabled": False})
    ).status_code == 401
    assert (await client.delete("/api/v1/cron-jobs/1", headers=unauth)).status_code == 401

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as anon_client:
        assert (await anon_client.get("/api/v1/cron-jobs")).status_code == 401
        assert (
            await anon_client.post(
                "/api/v1/cron-jobs",
                json={"name": "u", "queue": "q", "cron_expr": "* * * * *"},
            )
        ).status_code == 401
        assert (
            await anon_client.patch("/api/v1/cron-jobs/1", json={"enabled": False})
        ).status_code == 401
        assert (await anon_client.delete("/api/v1/cron-jobs/1")).status_code == 401

    await seed_service(app, "proc-rec")
    await upsert_task_type(
        client,
        "biz-c",
        "c.type",
        queue="q-c-src",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "proc-rec",
                "step": "s1",
                "queue": "q-c-proc",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )
    await create_subscription(
        client,
        business_id="biz-c",
        task_type="c.type",
        recipient_service="proc-rec",
        step="s2",
        queue="q-c-sub",
    )

    for forbidden_q in ("q-c-proc", "q-c-sub"):
        resp = await client.post(
            "/api/v1/cron-jobs",
            json={
                "name": f"forb-{forbidden_q}",
                "queue": forbidden_q,
                "business_id": "biz-c",
                "cron_expr": "* * * * *",
                "payload": {},
            },
        )
        assert resp.status_code == 403

    _, owner_headers = await seed_service(
        app,
        "owner-svc",
        business="biz-own",
        grants=[
            Grant("cron_manage", "biz-own", "q-1"),
            Grant("cron_read", "biz-own", "q-1"),
            Grant("submit", "biz-own", "q-1"),
        ],
    )
    _, manager_headers = await seed_service(
        app,
        "manager-svc",
        business="biz-own",
        grants=[
            Grant("cron_manage", "biz-own", "q-1"),
            Grant("cron_manage", "biz-own", "q-2"),
            Grant("submit", "biz-own", "q-2"),
        ],
    )
    owned_job = await create_cron_job(
        client,
        name="owned-q1",
        queue="q-1",
        headers=owner_headers,
    )
    # manager_svc has cron_manage on q-1/q-2 and submit on q-2, but owner-svc lacks submit on q-2!
    move_resp = await client.patch(
        f"/api/v1/cron-jobs/{owned_job['id']}",
        headers=manager_headers,
        json={"queue": "q-2"},
    )
    assert move_resp.status_code == 403
    recheck = await client.get(f"/api/v1/cron-jobs/{owned_job['id']}", headers=owner_headers)
    assert recheck.status_code == 200
    assert recheck.json()["queue"] == "q-1"


def test_f13_frontend_update_cron_job_preserves_falsy_and_strips_null_in_node():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/cron-jobs.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url, cfg) => {
            calls.push({ method: 'GET', url, cfg });
            return { data: [] };
          },
          patch: async (url, body) => {
            calls.push({ method: 'PATCH', url, body });
            return { data: { id: 12 } };
          },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.updateCronJob(12, {
            priority: 0,
            max_retries: 0,
            enabled: false,
            payload: {},
            queue: undefined,
            cron_expr: null,
          });
          await mod.exports.listCronJobs({ queue: 'q1', enabled: false, limit: 1, offset: 0 });
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"][0] == {
        "method": "PATCH",
        "url": "/api/v1/cron-jobs/12",
        "body": {"priority": 0, "max_retries": 0, "enabled": False, "payload": {}},
    }
    assert res["calls"][1] == {
        "method": "GET",
        "url": "/api/v1/cron-jobs",
        "cfg": {"params": {"queue": "q1", "enabled": False, "limit": 1, "offset": 0}},
    }


# ---------------------------------------------------------------------------
# F14: Task Types Admin API (`web/src/api/task-types.ts`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f14_upsert_request_extra_forbid_and_field_boundaries(app_bundle):
    _, client, _, _ = app_bundle

    r_min = await client.put(
        "/api/v1/admin/task-types/biz-bva/t.min",
        json={
            "queue": "q",
            "delivery_enabled": True,
            "artifact_retention_seconds": 1,
            "e2e_timeout_seconds": 1,
            "default_services": [
                {
                    "recipient_service": "k-off",
                    "step": "s1",
                    "queue": "q-k-off",
                    "delivery_mode": "kafka",
                    "kafka_topic": None,
                    "kafka_handoff_confirmed": False,
                    "enabled": False,
                }
            ],
        },
    )
    assert r_min.status_code == 200
    assert r_min.json()["artifact_retention_seconds"] == 1
    assert r_min.json()["e2e_timeout_seconds"] == 1
    assert r_min.json()["default_services"][0]["enabled"] is False

    r_max = await client.put(
        "/api/v1/admin/task-types/biz-bva/t.max",
        json={
            "queue": "q" * 64,
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "k-on",
                    "step": "s1",
                    "queue": "q-k-on",
                    "delivery_mode": "kafka",
                    "kafka_topic": "t" * 128,
                    "kafka_handoff_confirmed": True,
                    "enabled": True,
                }
            ],
        },
    )
    assert r_max.status_code == 200

    invalid_bodies = [
        {"queue": "q-ok", "extra_field": 1},
        {"queue": ""},
        {"queue": "q" * 65},
        {"queue": "q-ok", "artifact_retention_seconds": 0},
        {"queue": "q-ok", "e2e_timeout_seconds": 0},
        {
            "queue": "q-ok",
            "default_services": [
                {
                    "recipient_service": "s",
                    "step": "p",
                    "queue": "q-r",
                    "delivery_mode": "grpc",
                }
            ],
        },
        {
            "queue": "q-ok",
            "default_services": [
                {
                    "recipient_service": "s",
                    "step": "p",
                    "queue": "q-r",
                    "delivery_mode": "kafka",
                    "kafka_topic": "t" * 129,
                }
            ],
        },
    ]
    for bad in invalid_bodies:
        resp = await client.put("/api/v1/admin/task-types/biz-bva/t.bad", json=bad)
        assert resp.status_code == 422, f"Expected 422 for {bad}, got {resp.status_code}"


async def test_f14_duplicate_recipient_step_and_kafka_enabled_validation_400(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-a")
    await seed_service(app, "svc-b")

    # (a) Duplicate (svc-a, s1) across default_services and shared_grants
    r_cross_dup = await client.put(
        "/api/v1/admin/task-types/biz-v/t.dup1",
        json={
            "queue": "q-v1",
            "default_services": [
                {
                    "recipient_service": "svc-a",
                    "step": "s1",
                    "queue": "q-k1",
                    "delivery_mode": "kafka",
                    "kafka_topic": "top1",
                    "kafka_handoff_confirmed": True,
                    "enabled": True,
                }
            ],
            "shared_grants": [
                {
                    "recipient_service": "svc-a",
                    "step": "s1",
                    "queue": "q-h1",
                    "delivery_mode": "http",
                    "enabled": True,
                }
            ],
        },
    )
    assert r_cross_dup.status_code == 400
    assert "Duplicate recipient/step" in r_cross_dup.json()["detail"]

    # (b) Duplicate (svc-b, s2) within shared_grants
    r_intra_dup = await client.put(
        "/api/v1/admin/task-types/biz-v/t.dup2",
        json={
            "queue": "q-v2",
            "shared_grants": [
                {"recipient_service": "svc-b", "step": "s2", "queue": "q-h2a", "delivery_mode": "http"},
                {"recipient_service": "svc-b", "step": "s2", "queue": "q-h2b", "delivery_mode": "http"},
            ],
        },
    )
    assert r_intra_dup.status_code == 400
    assert "Duplicate recipient/step" in r_intra_dup.json()["detail"]

    # (c) Enabled Kafka without topic or handoff confirmed
    for bad_kafka in (
        {"kafka_topic": "", "kafka_handoff_confirmed": True},
        {"kafka_topic": "top", "kafka_handoff_confirmed": False},
    ):
        r_k = await client.put(
            "/api/v1/admin/task-types/biz-v/t.kbad",
            json={
                "queue": "q-vk",
                "default_services": [
                    {
                        "recipient_service": "svc-a",
                        "step": "s1",
                        "queue": "q-k",
                        "delivery_mode": "kafka",
                        "enabled": True,
                        **bad_kafka,
                    }
                ],
            },
        )
        assert r_k.status_code == 400
        assert "requires a topic and confirmed handoff" in r_k.json()["detail"]

    # (d) HTTP inside default_services forbidden
    r_http_def = await client.put(
        "/api/v1/admin/task-types/biz-v/t.httpdef",
        json={
            "queue": "q-vh",
            "default_services": [
                {"recipient_service": "svc-a", "step": "s1", "queue": "q-h", "delivery_mode": "http"}
            ],
        },
    )
    assert r_http_def.status_code == 400
    assert "subscription CLI" in r_http_def.json()["detail"]


async def test_f14_queue_conflict_matrix_returns_409_and_self_update_returns_200(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-r")
    await seed_service(app, "svc-1")
    await seed_service(app, "svc-2")
    await seed_service(app, "svc-sub")

    await upsert_task_type(
        client,
        "biz-c",
        "t1",
        queue="q-src-1",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-r",
                "step": "s1",
                "queue": "q-proc-1",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )
    await create_subscription(
        client,
        business_id="biz-c",
        task_type="t1",
        recipient_service="svc-sub",
        step="s2",
        queue="q-sub-1",
    )

    # (a) t2 source queue collides with SubscriptionQueue
    assert (
        await client.put("/api/v1/admin/task-types/biz-c/t2", json={"queue": "q-sub-1"})
    ).status_code == 409

    # (b) t2 source queue collides with t1 shared_grants HTTP queue
    assert (
        await client.put("/api/v1/admin/task-types/biz-c/t2", json={"queue": "q-proc-1"})
    ).status_code == 409

    # (c) t2 shared_grants HTTP queue == t2 source queue (self-collision)
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-c/t2",
            json={
                "queue": "q-self",
                "shared_grants": [
                    {"recipient_service": "svc-1", "step": "s1", "queue": "q-self", "delivery_mode": "http"}
                ],
            },
        )
    ).status_code == 409

    # (d) t2 shared_grants HTTP queue collides with t1 source queue
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-c/t2",
            json={
                "queue": "q-src-2",
                "shared_grants": [
                    {"recipient_service": "svc-1", "step": "s1", "queue": "q-src-1", "delivery_mode": "http"}
                ],
            },
        )
    ).status_code == 409

    # (e) Two shared_grants HTTP rules on same task type sharing queue across different services
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-c/t2",
            json={
                "queue": "q-src-2",
                "shared_grants": [
                    {"recipient_service": "svc-1", "step": "s1", "queue": "q-shared-x", "delivery_mode": "http"},
                    {"recipient_service": "svc-2", "step": "s1", "queue": "q-shared-x", "delivery_mode": "http"},
                ],
            },
        )
    ).status_code == 409

    # (f) Idempotent self-update of t1 returns 200
    self_ok = await client.put(
        "/api/v1/admin/task-types/biz-c/t1",
        json={
            "queue": "q-src-1",
            "delivery_enabled": True,
            "shared_grants": [
                {
                    "recipient_service": "svc-r",
                    "step": "s1",
                    "queue": "q-proc-1",
                    "delivery_mode": "http",
                    "enabled": True,
                }
            ],
        },
    )
    assert self_ok.status_code == 200


async def test_f14_get_and_delete_missing_404_and_disabled_subscription_blocks_delete_409(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await seed_service(app, "sub-prot")

    assert (await client.get("/api/v1/admin/task-types/missing-biz/missing-type")).status_code == 404
    assert (
        await client.delete("/api/v1/admin/task-types/missing-biz/missing-type")
    ).status_code == 404

    await upsert_task_type(client, "biz-p", "t.sub", queue="q-p-src", delivery_enabled=True)
    await create_subscription(
        client,
        business_id="biz-p",
        task_type="t.sub",
        recipient_service="sub-prot",
        step="s1",
        queue="q-p-sub",
    )
    patched = await client.patch(
        "/api/v1/admin/subscriptions/biz-p/t.sub/sub-prot/s1",
        json={"enabled": False},
    )
    assert patched.status_code == 200
    assert patched.json()["enabled"] is False

    blocked = await client.delete("/api/v1/admin/task-types/biz-p/t.sub")
    assert blocked.status_code == 409
    assert "Cannot delete task type while subscriptions exist" in blocked.json()["detail"]


async def test_f14_non_admin_with_all_grants_gets_403_and_unauth_gets_401(app_bundle):
    app, client, _, _ = app_bundle

    all_ops = (
        "monitor",
        "pull",
        "submit",
        "task_read",
        "task_retry",
        "task_rerun",
        "dlq_read",
        "dlq_retry",
        "cron_read",
        "cron_manage",
        "metrics",
    )
    _, non_admin = await seed_service(
        app,
        "non-admin-tt",
        grants=[Grant(op) for op in all_ops],
        administrator=False,
    )

    assert (await client.get("/api/v1/admin/task-types", headers={"Authorization": ""})).status_code == 401
    assert (await client.get("/api/v1/admin/task-types", headers=non_admin)).status_code == 403
    assert (await client.get("/api/v1/admin/task-types/b/t", headers=non_admin)).status_code == 403
    assert (
        await client.put("/api/v1/admin/task-types/b/t", headers=non_admin, json={"queue": "q"})
    ).status_code == 403
    assert (await client.delete("/api/v1/admin/task-types/b/t", headers=non_admin)).status_code == 403


def test_f14_frontend_task_types_api_encodes_special_segments_in_node():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/task-types.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url) => { calls.push({ method: 'GET', url }); return { data: {} }; },
          put: async (url, body) => { calls.push({ method: 'PUT', url, body }); return { data: {} }; },
          delete: async (url) => { calls.push({ method: 'DELETE', url }); return { data: {} }; },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.getTaskType('biz/1', 'type a+b');
          await mod.exports.upsertTaskType('biz/1', 'type a+b', { queue: 'q1' });
          await mod.exports.deleteTaskType('biz/1', 'type a+b');
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    expected = "/api/v1/admin/task-types/biz%2F1/type%20a%2Bb"
    assert [c["url"] for c in res["calls"]] == [expected, expected, expected]


# ---------------------------------------------------------------------------
# F15: Subscriptions Admin API (`web/src/api/subscriptions.ts`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f15_create_and_patch_schema_bounds_and_extra_forbid(app_bundle):
    app, client, _, _ = app_bundle

    await seed_service(app, "r")
    await seed_service(app, "r" * 64)
    await upsert_task_type(client, "b", "t", queue="q-s1", delivery_enabled=True)
    await upsert_task_type(client, "b" * 64, "t" * 64, queue="q-s64", delivery_enabled=True)

    r_min = await client.post(
        "/api/v1/admin/subscriptions",
        json={"business_id": "b", "task_type": "t", "recipient_service": "r", "step": "s", "queue": "q"},
    )
    assert r_min.status_code == 201

    r_max = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "b" * 64,
            "task_type": "t" * 64,
            "recipient_service": "r" * 64,
            "step": "s" * 64,
            "queue": "k" * 64,
        },
    )
    assert r_max.status_code == 201

    base = {
        "business_id": "b",
        "task_type": "t",
        "recipient_service": "r",
        "step": "s2",
        "queue": "q2",
    }
    for field in ("business_id", "task_type", "recipient_service", "step", "queue"):
        assert (
            await client.post("/api/v1/admin/subscriptions", json={**base, field: ""})
        ).status_code == 422
        assert (
            await client.post("/api/v1/admin/subscriptions", json={**base, field: "x" * 65})
        ).status_code == 422

    assert (
        await client.post("/api/v1/admin/subscriptions", json={**base, "enabled": True})
    ).status_code == 422
    assert (
        await client.patch("/api/v1/admin/subscriptions/b/t/r/s", json={})
    ).status_code == 422
    assert (
        await client.patch("/api/v1/admin/subscriptions/b/t/r/s", json={"enabled": True, "extra": 1})
    ).status_code == 422


async def test_f15_slash_in_recipient_or_step_returns_400_and_missing_patch_returns_404(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc/a")
    await seed_service(app, "svc-ok")
    await upsert_task_type(client, "biz", "type", queue="q-sl", delivery_enabled=True)

    r1 = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz",
            "task_type": "type",
            "recipient_service": "svc/a",
            "step": "step1",
            "queue": "q-sl1",
        },
    )
    assert r1.status_code == 400
    assert "one HTTP path segment" in r1.json()["detail"]

    r2 = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz",
            "task_type": "type",
            "recipient_service": "svc-ok",
            "step": "step/1",
            "queue": "q-sl2",
        },
    )
    assert r2.status_code == 400
    assert "one HTTP path segment" in r2.json()["detail"]

    r_miss = await client.patch(
        "/api/v1/admin/subscriptions/biz/type/svc-ok/missing",
        json={"enabled": False},
    )
    assert r_miss.status_code == 404
    assert "Subscription does not exist" in r_miss.json()["detail"]


async def test_f15_idempotent_repost_201_vs_different_queue_409_and_same_service_reuse_201(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-a")
    await seed_service(app, "svc-b")
    await upsert_task_type(client, "biz", "t1", queue="q-src", delivery_enabled=True)

    payload = {
        "business_id": "biz",
        "task_type": "t1",
        "recipient_service": "svc-a",
        "step": "s1",
        "queue": "q-a",
    }
    first = await client.post("/api/v1/admin/subscriptions", json=payload)
    assert first.status_code == 201
    second = await client.post("/api/v1/admin/subscriptions", json=payload)
    assert second.status_code == 201

    diff_q = await client.post("/api/v1/admin/subscriptions", json={**payload, "queue": "q-other"})
    assert diff_q.status_code == 409

    same_svc_reuse = await client.post(
        "/api/v1/admin/subscriptions",
        json={**payload, "step": "s2"},
    )
    assert same_svc_reuse.status_code == 201

    other_svc_reuse = await client.post(
        "/api/v1/admin/subscriptions",
        json={**payload, "recipient_service": "svc-b"},
    )
    assert other_svc_reuse.status_code == 409

    src_q_conflict = await client.post(
        "/api/v1/admin/subscriptions",
        json={**payload, "recipient_service": "svc-b", "queue": "q-src"},
    )
    assert src_q_conflict.status_code == 409


async def test_f15_subscription_auto_grants_pull_and_re_enable_resumes_future_dispatch(app_bundle):
    app, client, _, _ = app_bundle
    _, rec_headers = await seed_service(app, "sub-rec")
    await upsert_task_type(client, "biz", "t.tog", queue="q-tog-src", delivery_enabled=True)

    await create_subscription(
        client,
        business_id="biz",
        task_type="t.tog",
        recipient_service="sub-rec",
        step="st1",
        queue="q-tog",
    )

    # Verify auto-granted pull works without explicit Grant("pull", ...)
    pull_ok = await client.post(
        "/api/v1/tasks/pull",
        headers=rec_headers,
        json={"queue": "q-tog", "worker_id": "w-sub", "batch_size": 1},
    )
    assert pull_ok.status_code == 200

    # Disable subscription -> 0 dispatches
    off = await client.patch(
        "/api/v1/admin/subscriptions/biz/t.tog/sub-rec/st1",
        json={"enabled": False},
    )
    assert off.status_code == 200
    assert off.json()["enabled"] is False

    s_off = await seed_source_and_dispatch(
        app,
        client,
        task_type="t.tog",
        business_id="biz",
        priority=8,
        batch_size=1,
    )
    assert s_off["dispatched_count"] == 0
    assert (await client.get(f"/api/v1/tasks/{s_off['task_id']}/deliveries")).json()["deliveries"] == []

    # Re-enable -> 1 dispatch delivered and pullable
    on = await client.patch(
        "/api/v1/admin/subscriptions/biz/t.tog/sub-rec/st1",
        json={"enabled": True},
    )
    assert on.status_code == 200
    assert on.json()["enabled"] is True

    s_on = await seed_source_and_dispatch(
        app,
        client,
        task_type="t.tog",
        business_id="biz",
        priority=8,
        batch_size=1,
    )
    assert s_on["dispatched_count"] == 1
    pulled = await client.post(
        "/api/v1/tasks/pull",
        headers=rec_headers,
        json={"queue": "q-tog", "worker_id": "w-sub", "batch_size": 1},
    )
    assert len(pulled.json()["tasks"]) == 1


async def test_f15_non_admin_403_and_unauth_401_on_all_subscription_endpoints(app_bundle):
    app, client, _, _ = app_bundle
    _, non_admin = await seed_service(
        app,
        "non-admin-sub",
        grants=[Grant("task_read"), Grant("cron_manage")],
        administrator=False,
    )

    unauth = {"Authorization": ""}
    assert (await client.get("/api/v1/admin/subscriptions", headers=unauth)).status_code == 401
    assert (
        await client.post("/api/v1/admin/subscriptions", headers=unauth, json={})
    ).status_code == 401
    assert (
        await client.patch(
            "/api/v1/admin/subscriptions/b/t/s/st", headers=unauth, json={"enabled": False}
        )
    ).status_code == 401

    assert (await client.get("/api/v1/admin/subscriptions", headers=non_admin)).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            headers=non_admin,
            json={
                "business_id": "b",
                "task_type": "t",
                "recipient_service": "s",
                "step": "st",
                "queue": "q",
            },
        )
    ).status_code == 403
    assert (
        await client.patch(
            "/api/v1/admin/subscriptions/b/t/s/st", headers=non_admin, json={"enabled": False}
        )
    ).status_code == 403


def test_f15_frontend_subscriptions_api_encodes_all_four_segments_in_node():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/api/subscriptions.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const calls = [];
        const mockApiClient = {
          get: async (url, cfg) => { calls.push({ method: 'GET', url, cfg }); return { data: [] }; },
          patch: async (url, body) => { calls.push({ method: 'PATCH', url, body }); return { data: {} }; },
        };
        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient };
          }
          return require(id);
        };
        new Function('exports', 'require', 'module', compiled)(mod.exports, customRequire, mod);

        (async () => {
          await mod.exports.updateSubscriptionEnabled('b/1', 't.1', 'svc 1', 'st#1', { enabled: false });
          await mod.exports.listSubscriptions({ business_id: 'b/1' });
          console.log(JSON.stringify({ calls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    assert res["calls"][0] == {
        "method": "PATCH",
        "url": "/api/v1/admin/subscriptions/b%2F1/t.1/svc%201/st%231",
        "body": {"enabled": False},
    }
    assert res["calls"][1] == {
        "method": "GET",
        "url": "/api/v1/admin/subscriptions",
        "cfg": {"params": {"business_id": "b/1"}},
    }


# ---------------------------------------------------------------------------
# F16: Cron Jobs Page (`/cron-jobs`) — 6 tests
# ---------------------------------------------------------------------------


def test_f16_cron_utils_edge_expressions_and_6field_croniter_reversal_in_node():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');

        const transpile = (rel) => ts.transpileModule(
          fs.readFileSync(path.join(process.cwd(), rel), 'utf8'),
          {
            compilerOptions: {
              module: ts.ModuleKind.CommonJS,
              target: ts.ScriptTarget.ES2022,
              esModuleInterop: true,
            },
          },
        ).outputText;

        const timeMod = { exports: {} };
        new Function('exports', 'require', 'module', transpile('src/lib/time.ts'))(
          timeMod.exports,
          require,
          timeMod,
        );

        const cronMod = { exports: {} };
        const customRequire = (id) => {
          if (id === '@/lib/time') return timeMod.exports;
          return require(id);
        };
        new Function('exports', 'require', 'module', transpile('src/features/cron-jobs/cronUtils.ts'))(
          cronMod.exports,
          customRequire,
          cronMod,
        );

        const ev = (expr) => cronMod.exports.evaluateCronExpression(expr, 'en-US', 'utc');
        console.log(JSON.stringify({
          empty: ev(''),
          spaces: ev('   '),
          short4: ev('0 2*'),
          long65: ev('0 2 * * *' + ' '.repeat(0) + ' ' + '*'.repeat(55)),
          midnight: ev('@midnight'),
          hourly: ev('@hourly'),
          invalidAlias: ev('@invalid'),
          fourFields: ev('* * * *'),
          sevenFields: ev('0 0 2 * * * 2026'),
          sixFieldSec30: ev('0 2 * * * 30'),
          leapDay: ev('0 0 29 2 *'),
          feb31: ev('0 0 31 2 *'),
          min60: ev('60 * * * *'),
        }));
        """
    )
    assert res["empty"] == {
        "valid": False,
        "isEmpty": True,
        "description": None,
        "nextRuns": [],
        "errorMessage": None,
    }
    assert res["spaces"]["isEmpty"] is True and res["spaces"]["valid"] is False
    for bad_key in ("short4", "long65", "invalidAlias", "fourFields", "sevenFields", "feb31", "min60"):
        assert res[bad_key]["valid"] is False, f"Expected invalid for {bad_key}: {res[bad_key]}"
        assert res[bad_key]["errorMessage"], f"Expected errorMessage for {bad_key}"

    assert res["midnight"]["valid"] is True
    assert res["hourly"]["valid"] is True
    assert len(res["sixFieldSec30"]["nextRuns"]) == 5
    assert all(":00:30 UTC" in r for r in res["sixFieldSec30"]["nextRuns"])
    assert "30" in res["sixFieldSec30"]["description"]

    assert res["leapDay"]["valid"] is True
    assert len(res["leapDay"]["nextRuns"]) == 5
    assert all("-02-29 00:00:00 UTC" in r for r in res["leapDay"]["nextRuns"])


def test_f16_cron_utils_timezone_and_locale_switching_and_extract_api_detail_in_node():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');

        const transpile = (rel) => ts.transpileModule(
          fs.readFileSync(path.join(process.cwd(), rel), 'utf8'),
          {
            compilerOptions: {
              module: ts.ModuleKind.CommonJS,
              target: ts.ScriptTarget.ES2022,
              esModuleInterop: true,
            },
          },
        ).outputText;

        const timeMod = { exports: {} };
        new Function('exports', 'require', 'module', transpile('src/lib/time.ts'))(
          timeMod.exports,
          require,
          timeMod,
        );

        const cronMod = { exports: {} };
        const customRequire = (id) => {
          if (id === '@/lib/time') return timeMod.exports;
          return require(id);
        };
        new Function('exports', 'require', 'module', transpile('src/features/cron-jobs/cronUtils.ts'))(
          cronMod.exports,
          customRequire,
          cronMod,
        );

        const ev = cronMod.exports.evaluateCronExpression;
        const ex = cronMod.exports.extractApiDetail;
        console.log(JSON.stringify({
          zhUtc: ev('0 2 * * *', 'zh-CN', 'utc'),
          zhLocal: ev('0 2 * * *', 'zh-CN', 'local'),
          enUtc: ev('0 2 * * *', 'en-US', 'utc'),
          enLocal: ev('0 2 * * *', 'en-US', 'local'),
          strErr: ex({ isAxiosError: true, response: { data: { detail: 'Bad cron' } } }, 'fb'),
          arrErr: ex({ isAxiosError: true, response: { data: { detail: [{ msg: 'err1' }, { msg: 'err2' }] } } }, 'fb'),
          plainErr: ex(new Error('net'), 'fb'),
        }));
        """
    )
    assert all(r.endswith(" UTC") for r in res["zhUtc"]["nextRuns"])
    assert all(r.endswith(" UTC") for r in res["enUtc"]["nextRuns"])
    assert all(not r.endswith(" UTC") for r in res["zhLocal"]["nextRuns"])
    assert all(not r.endswith(" UTC") for r in res["enLocal"]["nextRuns"])
    assert "02:00" in res["zhUtc"]["description"]
    assert "02:00" in res["enUtc"]["description"]
    assert res["zhUtc"]["description"] != res["enUtc"]["description"]
    assert res["strErr"] == "Bad cron"
    assert res["arrErr"] == "err1; err2"
    assert res["plainErr"] == "net"


def test_f16_cron_drawer_client_validation_bounds_and_edit_readonly_guards():
    stripped = strip_ts_comments(read_frontend_file("src/features/cron-jobs/CronJobDrawer.tsx"))

    assert "!Array.isArray(parsed)" in stripped
    assert "trimmedName.length > 128" in stripped
    assert "trimmedBusiness.length > 64" in stripped
    assert "trimmedQueue.length > 64" in stripped
    assert "parsedPriority < 0" in stripped and "parsedPriority > 9" in stripped
    assert "parsedRetries < 0 ||" in stripped and "parsedRetries > 20" in stripped
    assert "parsedLease < 1 ||" in stripped and "parsedLease > 86400" in stripped
    assert 'id="cron-name"' in stripped
    assert 'id="cron-business"' in stripped
    assert "disabled={isEditing}" in stripped
    assert "const patchBody: CronJobUpdateRequest = {" in stripped


async def test_f16_cron_drawer_gates_queues_query_on_monitor_and_page_gates_cron_read(app_bundle):
    app, client, _, _ = app_bundle

    drawer_src = strip_ts_comments(read_frontend_file("src/features/cron-jobs/CronJobDrawer.tsx"))
    page_src = strip_ts_comments(read_frontend_file("src/features/cron-jobs/CronJobsPage.tsx"))
    assert "enabled: open && canMonitor" in drawer_src
    assert "enabled: canRead" in page_src

    _, cron_reader = await seed_service(
        app,
        "cron-r-only",
        business="biz-cr",
        grants=[Grant("cron_read", "biz-cr", "q-cr")],
    )
    _, cron_manager = await seed_service(
        app,
        "cron-m-only",
        business="biz-cr",
        grants=[Grant("cron_manage", "biz-cr", "q-cr"), Grant("submit", "biz-cr", "q-cr")],
    )

    assert (await client.get("/api/v1/cron-jobs", headers=cron_reader)).status_code == 200
    assert (await client.get("/api/v1/queues", headers=cron_reader)).status_code == 403
    assert (
        await client.post(
            "/api/v1/cron-jobs",
            headers=cron_reader,
            json={"name": "denied", "queue": "q-cr", "cron_expr": "* * * * *"},
        )
    ).status_code == 403

    created = await create_cron_job(client, name="mgr-ok", queue="q-cr", headers=cron_manager)
    assert created["owner_service"] == "cron-m-only"
    assert (await client.get("/api/v1/queues", headers=cron_manager)).status_code == 403


async def test_f16_cron_jobs_page_filters_reset_and_unauthenticated_401(app_bundle):
    _, client, _, _ = app_bundle

    page_src = strip_ts_comments(read_frontend_file("src/features/cron-jobs/CronJobsPage.tsx"))
    assert "enabledFilter" in page_src
    assert '<SelectItem value="__all__">' in page_src
    assert '<SelectItem value="">' not in page_src
    assert "if (enabledFilter === 'true') params.enabled = true" in page_src
    assert "if (enabledFilter === 'false') params.enabled = false" in page_src
    assert "setEnabledFilter('__all__')" in page_src
    assert "{canManage && (" in page_src

    assert (await client.get("/api/v1/cron-jobs", headers={"Authorization": ""})).status_code == 401


def test_f16_cron_jobs_payload_json_validation_in_node():
    drawer_src = read_frontend_file("src/features/cron-jobs/CronJobDrawer.tsx")
    fn_src = _extract_ts_function(drawer_src, "parsePlainJsonObject")

    res = run_node_json(
        f"""
        const ts = require('typescript');
        const compiled = ts.transpileModule({json.dumps(fn_src)}, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
          }},
        }}).outputText;
        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled + '; module.exports = parsePlainJsonObject;')(
          mod.exports, require, mod
        );
        const p = mod.exports;
        console.log(JSON.stringify({{
          empty: p(''),
          emptyObj: p('{{}}'),
          arr: p('[]'),
          num: p('123'),
          str: p('"str"'),
          nil: p('null'),
          bad: p('{{bad'),
          valid: p('{{"k": 1}}'),
        }}));
        """
    )
    assert res == {
        "empty": {},
        "emptyObj": {},
        "arr": None,
        "num": None,
        "str": None,
        "nil": None,
        "bad": None,
        "valid": {"k": 1},
    }

    page_src = strip_ts_comments(read_frontend_file("src/features/cron-jobs/CronJobsPage.tsx"))
    assert "setTogglingId(job.id)" in page_src
    assert "const isRowBusy = togglingId === job.id" in page_src
    assert "disabled={!canManage || isRowBusy}" in page_src
    assert "setTogglingId(null)" in page_src


# ---------------------------------------------------------------------------
# F17: Task Types Config Page (`/admin/task-types`) — 6 tests
# ---------------------------------------------------------------------------


def test_f17_recipient_rules_editor_json_normalization_boundaries_in_node():
    editor_src = read_frontend_file("src/features/task-types/RecipientRulesEditor.tsx")
    fn_src = _extract_ts_function(editor_src, "normalizeRulesArray")

    res = run_node_json(
        f"""
        const ts = require('typescript');
        const compiled = ts.transpileModule({json.dumps(fn_src)}, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
          }},
        }}).outputText;
        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled + '; module.exports = normalizeRulesArray;')(
          mod.exports, require, mod
        );
        const norm = mod.exports;
        console.log(JSON.stringify({{
          nonArray: norm('{{}}', true),
          nonObjItem: norm('[123]', true),
          invalidMode: norm('[{{"delivery_mode":"grpc"}}]', true),
          httpDisallowed: norm('[{{"recipient_service":"s","step":"p","queue":"q","delivery_mode":"http"}}]', false),
          httpAllowed: norm('[{{"recipient_service":"s","step":"p","queue":"q","delivery_mode":"http"}}]', true),
          nonStringSvc: norm('[{{"recipient_service":123}}]', true),
          syntaxErr: norm('{{invalid', true),
          kafkaValid: norm('[{{"recipient_service":"k","step":"s1","queue":"q1","delivery_mode":"kafka","kafka_topic":"t","kafka_handoff_confirmed":true}}]', false),
        }}));
        """
    )
    assert res["nonArray"] == {"ok": False, "reason": "invalid_format"}
    assert res["nonObjItem"] == {"ok": False, "reason": "invalid_format"}
    assert res["invalidMode"] == {"ok": False, "reason": "invalid_format"}
    assert res["httpDisallowed"] == {"ok": False, "reason": "http_forbidden"}
    assert res["httpAllowed"]["ok"] is True
    assert res["nonStringSvc"] == {"ok": False, "reason": "invalid_format"}
    assert res["syntaxErr"] == {"ok": False, "reason": "invalid_format"}
    assert res["kafkaValid"]["ok"] is True
    assert res["kafkaValid"]["rules"][0]["enabled"] is True


def test_f17_task_type_drawer_key_segment_and_positive_int_validation_boundaries():
    drawer_src = read_frontend_file("src/features/task-types/TaskTypeDrawer.tsx")
    fn_src = _extract_ts_function(drawer_src, "parseOptionalPositiveInt")

    res = run_node_json(
        f"""
        const ts = require('typescript');
        const compiled = ts.transpileModule({json.dumps(fn_src)}, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
          }},
        }}).outputText;
        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled + '; module.exports = parseOptionalPositiveInt;')(
          mod.exports, require, mod
        );
        const parse = mod.exports;
        console.log(JSON.stringify({{
          empty: parse(''),
          one: parse('1'),
          zero: parse('0'),
          neg: parse('-1'),
          floatNum: parse('1.5'),
          abc: parse('abc'),
        }}));
        """
    )
    assert res["empty"] == {"valid": True, "value": None}
    assert res["one"] == {"valid": True, "value": 1}
    for bad in ("zero", "neg", "floatNum", "abc"):
        assert res[bad] == {"valid": False, "value": None}

    stripped = strip_ts_comments(drawer_src)
    assert "biz.length > 64" in stripped
    assert "type.length > 64" in stripped
    assert "biz.includes('/')" in stripped
    assert "type.includes('/')" in stripped
    assert "biz === '.'" in stripped and "biz === '..'" in stripped
    assert "type === '.'" in stripped and "type === '..'" in stripped
    assert "!q || q.length > 64" in stripped
    assert "disabled={upsertMutation.isPending || !defaultJsonValid || !sharedJsonValid}" in stripped


async def test_f17_task_type_drawer_duplicate_and_kafka_client_guards_match_backend(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-g")

    drawer_src = strip_ts_comments(read_frontend_file("src/features/task-types/TaskTypeDrawer.tsx"))
    assert "rule.delivery_mode === 'http'" in drawer_src
    assert "${rule.recipient_service}\\u0000${rule.step}" in drawer_src
    assert "[...normalizedDefaults, ...normalizedShared]" in drawer_src
    assert "rule.delivery_mode === 'kafka'" in drawer_src
    assert "!rule.kafka_topic || !rule.kafka_handoff_confirmed" in drawer_src

    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-m/t.m1",
            json={
                "queue": "q-m1",
                "default_services": [
                    {"recipient_service": "svc-g", "step": "s1", "queue": "q-mh", "delivery_mode": "http"}
                ],
            },
        )
    ).status_code == 400
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-m/t.m2",
            json={
                "queue": "q-m2",
                "default_services": [
                    {
                        "recipient_service": "svc-g",
                        "step": "s1",
                        "queue": "q-mk",
                        "delivery_mode": "kafka",
                        "kafka_topic": "t",
                        "kafka_handoff_confirmed": True,
                        "enabled": True,
                    }
                ],
                "shared_grants": [
                    {"recipient_service": "svc-g", "step": "s1", "queue": "q-mh2", "delivery_mode": "http"}
                ],
            },
        )
    ).status_code == 400
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-m/t.m3",
            json={
                "queue": "q-m3",
                "default_services": [
                    {
                        "recipient_service": "svc-g",
                        "step": "s1",
                        "queue": "q-mk3",
                        "delivery_mode": "kafka",
                        "kafka_topic": "",
                        "kafka_handoff_confirmed": False,
                        "enabled": True,
                    }
                ],
            },
        )
    ).status_code == 400


async def test_f17_delete_409_conflict_keeps_dialog_open_with_subscriptions_link(app_bundle):
    app, client, _, _ = app_bundle

    page_src = strip_ts_comments(read_frontend_file("src/features/task-types/TaskTypesPage.tsx"))
    assert "err.response?.status === 409" in page_src
    assert "setDeleteConflictDetail" in page_src
    assert '<Link' in page_src and 'to="/admin/subscriptions"' in page_src
    assert "setDeleteConflictDetail(null)" in page_src

    await seed_service(app, "sub-del-test")
    await upsert_task_type(client, "biz-d", "t.del", queue="q-d-src", delivery_enabled=True)
    assert (await client.delete("/api/v1/admin/task-types/biz-d/t.del")).status_code == 200

    await upsert_task_type(client, "biz-d", "t.del2", queue="q-d-src2", delivery_enabled=True)
    await create_subscription(
        client,
        business_id="biz-d",
        task_type="t.del2",
        recipient_service="sub-del-test",
        step="s1",
        queue="q-d-sub2",
    )
    assert (await client.delete("/api/v1/admin/task-types/biz-d/t.del2")).status_code == 409


async def test_f17_normalize_utc_iso_handles_naive_and_zoned_timestamps(app_bundle):
    _, client, _, _ = app_bundle
    await upsert_task_type(client, "biz-ts", "t.ts", queue="q-ts", delivery_enabled=False)
    listed = (await client.get("/api/v1/admin/task-types", params={"business_id": "biz-ts"})).json()
    live_created = listed[0]["created_at"]

    page_src = read_frontend_file("src/features/task-types/TaskTypesPage.tsx")
    fn_src = _extract_ts_function(page_src, "normalizeUtcIso")

    res = run_node_json(
        f"""
        const ts = require('typescript');
        const dayjs = require('dayjs');
        const compiled = ts.transpileModule({json.dumps(fn_src)}, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
          }},
        }}).outputText;
        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled + '; module.exports = normalizeUtcIso;')(
          mod.exports, require, mod
        );
        const norm = mod.exports;
        const liveNorm = norm({json.dumps(live_created)});
        console.log(JSON.stringify({{
          naive: norm('2026-12-01T07:00:00'),
          zulu: norm('2026-12-01T07:00:00Z'),
          offset: norm('2026-12-01T07:00:00+08:00'),
          empty: norm(''),
          liveValid: dayjs(liveNorm).isValid(),
        }}));
        """
    )
    assert res == {
        "naive": "2026-12-01T07:00:00Z",
        "zulu": "2026-12-01T07:00:00Z",
        "offset": "2026-12-01T07:00:00+08:00",
        "empty": "",
        "liveValid": True,
    }


async def test_f17_non_admin_ui_gate_and_query_disabled(app_bundle):
    app, client, _, _ = app_bundle

    page_src = strip_ts_comments(read_frontend_file("src/features/task-types/TaskTypesPage.tsx"))
    assert "enabled: admin" in page_src
    assert "if (!admin)" in page_src
    assert "administrator" in page_src

    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/lib/permissions.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
          },
        }).outputText;
        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);
        console.log(JSON.stringify({
          nonAdmin: mod.exports.isAdmin({
            service_name: 's',
            business_id: 'b',
            administrator: false,
            grants: [{ operation: 'monitor', business_id: '', queue: '' }],
          }),
          admin: mod.exports.isAdmin({
            service_name: 'a',
            business_id: null,
            administrator: true,
            grants: [],
          }),
        }));
        """
    )
    assert res == {"nonAdmin": False, "admin": True}

    _, non_admin = await seed_service(app, "tt-na", grants=[Grant("monitor")], administrator=False)
    assert (await client.get("/api/v1/admin/task-types", headers=non_admin)).status_code == 403


# ---------------------------------------------------------------------------
# F18: Result Subscriptions Page (`/admin/subscriptions`) — 5 tests
# ---------------------------------------------------------------------------


def test_f18_create_dialog_path_segment_and_length_64_validation():
    stripped = strip_ts_comments(
        read_frontend_file("src/features/subscriptions/CreateSubscriptionDialog.tsx")
    )

    assert "if (!biz || !type || !svc || !stp || !q)" in stripped
    assert (
        "biz.length > 64 || type.length > 64 || svc.length > 64 || stp.length > 64 || q.length > 64"
        in stripped
    )
    assert "[biz, type, svc, stp].some((seg) => seg.includes('/') || seg === '.' || seg === '..')" in stripped
    assert "if (!open) return" in stripped
    assert "setFormError(null)" in stripped


async def test_f18_create_dialog_surfaces_400_and_409_inline_detail(app_bundle):
    app, client, _, _ = app_bundle

    stripped = strip_ts_comments(
        read_frontend_file("src/features/subscriptions/CreateSubscriptionDialog.tsx")
    )
    assert "setFormError(extractApiDetail(err, t('errors.unknown')))" in stripped
    assert "{formError && (" in stripped

    await upsert_task_type(client, "biz-4", "t.nodel", queue="q-nodel", delivery_enabled=False)
    r400 = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-4",
            "task_type": "t.nodel",
            "recipient_service": "missing-svc",
            "step": "s1",
            "queue": "q-sub-400",
        },
    )
    assert r400.status_code == 400
    assert r400.json()["detail"]

    await seed_service(app, "svc-409")
    await upsert_task_type(client, "biz-4", "t.deliv", queue="q-src-409", delivery_enabled=True)
    r409 = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-4",
            "task_type": "t.deliv",
            "recipient_service": "svc-409",
            "step": "s1",
            "queue": "q-src-409",
        },
    )
    assert r409.status_code == 409
    assert r409.json()["detail"]


async def test_f18_inline_switch_row_isolation_and_concurrent_toggle_lock(app_bundle):
    app, client, _, _ = app_bundle

    page_src = strip_ts_comments(
        read_frontend_file("src/features/subscriptions/SubscriptionsPage.tsx")
    )
    assert "\\u0000" in page_src
    assert "const busy = togglingKey === rowKey" in page_src
    assert "disabled={busy}" in page_src

    await seed_service(app, "svc-iso")
    await upsert_task_type(client, "biz-iso", "t.iso", queue="q-iso-src", delivery_enabled=True)
    await create_subscription(
        client,
        business_id="biz-iso",
        task_type="t.iso",
        recipient_service="svc-iso",
        step="s1",
        queue="q-iso-sub",
    )
    await create_subscription(
        client,
        business_id="biz-iso",
        task_type="t.iso",
        recipient_service="svc-iso",
        step="s2",
        queue="q-iso-sub",
    )

    p = await client.patch(
        "/api/v1/admin/subscriptions/biz-iso/t.iso/svc-iso/s1",
        json={"enabled": False},
    )
    assert p.status_code == 200 and p.json()["enabled"] is False

    rows = (
        await client.get(
            "/api/v1/admin/subscriptions",
            params={"business_id": "biz-iso", "task_type": "t.iso"},
        )
    ).json()
    by_step = {r["step"]: r["enabled"] for r in rows}
    assert by_step == {"s1": False, "s2": True}


async def test_f18_disable_subscription_overrides_even_shared_or_default_snapshot(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-over")
    await upsert_task_type(
        client,
        "biz-ov",
        "t.ov",
        queue="q-ov-src",
        delivery_enabled=True,
        shared_grants=[
            {
                "recipient_service": "svc-over",
                "step": "s1",
                "queue": "q-ov",
                "delivery_mode": "http",
                "enabled": True,
            }
        ],
    )
    await create_subscription(
        client,
        business_id="biz-ov",
        task_type="t.ov",
        recipient_service="svc-over",
        step="s1",
        queue="q-ov",
    )
    off = await client.patch(
        "/api/v1/admin/subscriptions/biz-ov/t.ov/svc-over/s1",
        json={"enabled": False},
    )
    assert off.status_code == 200

    seeded = await seed_source_and_dispatch(
        app,
        client,
        task_type="t.ov",
        business_id="biz-ov",
        recipient_services=["svc-over"],
        priority=8,
        batch_size=1,
    )
    deliv = await client.get(f"/api/v1/tasks/{seeded['task_id']}/deliveries")
    assert deliv.status_code == 200
    assert deliv.json()["deliveries"] == []


async def test_f18_non_admin_ui_gate_and_notice_banner_and_filter_reset(app_bundle):
    app, client, _, _ = app_bundle

    page_src = strip_ts_comments(
        read_frontend_file("src/features/subscriptions/SubscriptionsPage.tsx")
    )
    assert "enabled: admin" in page_src
    assert "subscriptions.notice" in page_src
    assert "handleResetFilters" in page_src
    assert "setAppliedBusiness('')" in page_src
    assert "setAppliedTaskType('')" in page_src
    assert "if (!admin)" in page_src

    _, non_admin = await seed_service(app, "sub-na", grants=[Grant("monitor")], administrator=False)
    assert (await client.get("/api/v1/admin/subscriptions", headers=non_admin)).status_code == 403
    assert (
        await client.get("/api/v1/admin/subscriptions", headers={"Authorization": ""})
    ).status_code == 401
