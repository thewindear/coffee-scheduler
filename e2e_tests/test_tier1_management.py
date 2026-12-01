import re

import pytest

from app.core.access import Grant
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    WEB_SRC_DIR,
    ack_task,
    assert_route_wired,
    create_cron_job,
    create_subscription,
    pull_tasks,
    read_feature_sources,
    read_frontend_file,
    run_node_json,
    seed_source_and_dispatch,
    upsert_task_type,
)

pytestmark = pytest.mark.tier1


# ---------------------------------------------------------------------------
# F13: Cron Jobs API (`web/src/api/cron-jobs.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f13_create_and_list_cron_jobs_with_filters(app_bundle):
    _, client, _, _ = app_bundle

    cj1 = await create_cron_job(
        client,
        name="cj-enabled",
        queue="q-cron-1",
        cron_expr="0 2 * * *",
        payload={"run": 1},
        enabled=True,
    )
    cj2 = await create_cron_job(
        client,
        name="cj-disabled",
        queue="q-cron-2",
        cron_expr="15 4 * * *",
        payload={"run": 2},
        enabled=False,
    )

    assert cj1["next_run_at"] > 0
    assert cj1["version"] == 0
    assert cj1["enabled"] is True
    assert cj2["enabled"] is False

    by_queue = await client.get("/api/v1/cron-jobs", params={"queue": "q-cron-1"})
    assert by_queue.status_code == 200
    assert [item["name"] for item in by_queue.json()] == ["cj-enabled"]

    by_enabled = await client.get("/api/v1/cron-jobs", params={"enabled": "false"})
    assert by_enabled.status_code == 200
    assert [item["name"] for item in by_enabled.json()] == ["cj-disabled"]


async def test_f13_patch_cron_job_updates_fields_and_increments_version(app_bundle):
    _, client, _, _ = app_bundle

    created = await create_cron_job(
        client,
        name="cj-patch",
        queue="q-cj-patch",
        cron_expr="0 1 * * *",
        priority=3,
        enabled=True,
    )
    assert created["version"] == 0
    job_id = created["id"]

    patched = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        json={"enabled": False, "priority": 8, "cron_expr": "30 3 * * *"},
    )
    assert patched.status_code == 200
    data = patched.json()
    assert data["enabled"] is False
    assert data["priority"] == 8
    assert data["cron_expr"] == "30 3 * * *"
    assert data["version"] == 1


async def test_f13_patch_cron_job_rejects_null_fields_per_contract(app_bundle):
    _, client, _, _ = app_bundle

    created = await create_cron_job(client, name="cj-null", queue="q-cj-null")
    resp = await client.patch(f"/api/v1/cron-jobs/{created['id']}", json={"priority": None})
    assert resp.status_code == 422


async def test_f13_delete_cron_job_removes_record(app_bundle):
    _, client, _, _ = app_bundle

    created = await create_cron_job(client, name="cj-del", queue="q-cj-del")
    job_id = created["id"]

    deleted = await client.delete(f"/api/v1/cron-jobs/{job_id}")
    assert deleted.status_code == 204

    fetched = await client.get(f"/api/v1/cron-jobs/{job_id}")
    assert fetched.status_code == 404


def test_f13_frontend_cron_jobs_api_module_omits_null_on_patch():
    content = read_frontend_file("src/api/cron-jobs.ts")
    assert "apiClient" in content
    for token in ("CronJob", "CronJobCreate", "CronJobUpdate", "/api/v1/cron-jobs"):
        assert token in content, f"Missing {token!r} in src/api/cron-jobs.ts"

    result = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');

        const tsSource = fs.readFileSync(
          path.join(process.cwd(), 'src/api/cron-jobs.ts'),
          'utf8'
        );
        const compiled = ts.transpileModule(tsSource, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;

        const patchCalls = [];
        const mockApiClient = {
          get: async () => ({ data: [] }),
          post: async () => ({ data: {} }),
          delete: async () => ({ data: undefined }),
          patch: async (url, body) => {
            const nullOrUndefKeys = Object.entries(body || {})
              .filter(([, v]) => v === null || v === undefined)
              .map(([k]) => k);
            patchCalls.push({
              url,
              nullOrUndefKeys,
              jsonBody: JSON.parse(JSON.stringify(body || {})),
            });
            return { data: { id: 42 } };
          },
        };

        const mod = { exports: {} };
        const customRequire = (id) => {
          if (id === './client' || id === '@/api/client' || id.endsWith('/client')) {
            return { apiClient: mockApiClient, default: mockApiClient };
          }
          return require(id);
        };
        const fn = new Function('exports', 'require', 'module', compiled);
        fn(mod.exports, customRequire, mod);

        (async () => {
          if (typeof mod.exports.updateCronJob !== 'function') {
            throw new Error('src/api/cron-jobs.ts must export updateCronJob');
          }
          await mod.exports.updateCronJob(7, { priority: 7, payload: undefined });
          await mod.exports.updateCronJob(99, { queue: 'q2', extra: null, enabled: false });
          console.log(JSON.stringify({ patchCalls }));
        })().catch((err) => {
          console.error(err);
          process.exit(1);
        });
        """
    )
    calls = result["patchCalls"]
    assert len(calls) == 2, f"Expected 2 PATCH calls, got {calls}"

    assert calls[0]["url"] == "/api/v1/cron-jobs/7"
    assert calls[0]["nullOrUndefKeys"] == [], (
        f"updateCronJob leaked null/undefined keys on PATCH: {calls[0]}"
    )
    assert calls[0]["jsonBody"] == {"priority": 7}

    assert calls[1]["url"] == "/api/v1/cron-jobs/99"
    assert calls[1]["nullOrUndefKeys"] == [], (
        f"updateCronJob leaked null/undefined keys on PATCH: {calls[1]}"
    )
    assert calls[1]["jsonBody"] == {"queue": "q2", "enabled": False}


# ---------------------------------------------------------------------------
# F14: Task Types Admin API (`web/src/api/task-types.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f14_upsert_get_and_list_task_type_configs(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "svc-http-opt")

    upserted = await upsert_task_type(
        client,
        "biz-tt",
        "doc.ocr",
        queue="q-ocr",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "kafka-sink",
                "step": "emit",
                "queue": "q-kafka-sink",
                "enabled": True,
                "delivery_mode": "kafka",
                "kafka_topic": "doc.ocr.events",
                "kafka_handoff_confirmed": True,
            }
        ],
        shared_grants=[
            {
                "recipient_service": "svc-http-opt",
                "step": "postprocess",
                "queue": "q-post",
                "enabled": True,
                "delivery_mode": "http",
            }
        ],
        artifact_retention_seconds=86400,
        e2e_timeout_seconds=1800,
    )
    assert upserted["business_id"] == "biz-tt"
    assert upserted["task_type"] == "doc.ocr"
    assert upserted["queue"] == "q-ocr"
    assert upserted["artifact_retention_seconds"] == 86400
    assert upserted["e2e_timeout_seconds"] == 1800
    assert len(upserted["default_services"]) == 1
    assert len(upserted["shared_grants"]) == 1

    listed = await client.get("/api/v1/admin/task-types", params={"business_id": "biz-tt"})
    assert listed.status_code == 200
    assert [item["task_type"] for item in listed.json()] == ["doc.ocr"]

    fetched = await client.get("/api/v1/admin/task-types/biz-tt/doc.ocr")
    assert fetched.status_code == 200
    assert fetched.json()["default_services"][0]["kafka_topic"] == "doc.ocr.events"


async def test_f14_delete_task_type_succeeds_without_subscriptions_and_409_with_subscription(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await seed_service(app, "sub-holder")

    await upsert_task_type(client, "biz-del", "t.clean", queue="q-clean", delivery_enabled=False)
    await upsert_task_type(client, "biz-del", "t.bound", queue="q-bound", delivery_enabled=True)
    await create_subscription(
        client,
        business_id="biz-del",
        task_type="t.bound",
        recipient_service="sub-holder",
        step="consume",
        queue="q-consume",
    )

    del_clean = await client.delete("/api/v1/admin/task-types/biz-del/t.clean")
    assert del_clean.status_code == 200
    assert del_clean.json()["deleted"] is True

    del_bound = await client.delete("/api/v1/admin/task-types/biz-del/t.bound")
    assert del_bound.status_code == 409


async def test_f14_put_task_type_forbids_http_in_default_services(app_bundle):
    _, client, _, _ = app_bundle

    resp = await client.put(
        "/api/v1/admin/task-types/biz-bad/t.http_default",
        json={
            "queue": "q-bad",
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "svc-x",
                    "step": "s1",
                    "queue": "q-s1",
                    "enabled": True,
                    "delivery_mode": "http",
                }
            ],
        },
    )
    assert resp.status_code == 400


async def test_f14_task_types_api_denies_non_admin_with_403(app_bundle):
    app, client, _, _ = app_bundle
    _, non_admin = await seed_service(app, "tt-non-admin", business="biz-na")

    assert (await client.get("/api/v1/admin/task-types", headers=non_admin)).status_code == 403
    assert (
        await client.put(
            "/api/v1/admin/task-types/biz-na/t1",
            headers=non_admin,
            json={"queue": "q1", "delivery_enabled": False},
        )
    ).status_code == 403
    assert (
        await client.delete("/api/v1/admin/task-types/biz-na/t1", headers=non_admin)
    ).status_code == 403


def test_f14_frontend_task_types_api_module_exports_and_types():
    content = read_frontend_file("src/api/task-types.ts")
    assert "apiClient" in content
    for token in ("RecipientRule", "TaskTypeConfig", "/api/v1/admin/task-types"):
        assert token in content, f"Missing {token!r} in src/api/task-types.ts"
    assert "put" in content.lower()
    assert "delete" in content.lower()


# ---------------------------------------------------------------------------
# F15: Subscriptions Admin API (`web/src/api/subscriptions.ts`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f15_create_list_and_toggle_subscription(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "sub-worker")
    await upsert_task_type(client, "biz-sub", "doc.sub", queue="q-sub-src", delivery_enabled=True)

    created = await create_subscription(
        client,
        business_id="biz-sub",
        task_type="doc.sub",
        recipient_service="sub-worker",
        step="index",
        queue="q-sub-proc",
    )
    assert created["enabled"] is True

    listed = await client.get(
        "/api/v1/admin/subscriptions",
        params={"business_id": "biz-sub", "task_type": "doc.sub"},
    )
    assert listed.status_code == 200
    assert len(listed.json()) == 1
    assert listed.json()[0]["step"] == "index"

    disabled = await client.patch(
        "/api/v1/admin/subscriptions/biz-sub/doc.sub/sub-worker/index",
        json={"enabled": False},
    )
    assert disabled.status_code == 200
    assert disabled.json()["enabled"] is False

    enabled = await client.patch(
        "/api/v1/admin/subscriptions/biz-sub/doc.sub/sub-worker/index",
        json={"enabled": True},
    )
    assert enabled.status_code == 200
    assert enabled.json()["enabled"] is True


async def test_f15_create_subscription_returns_400_when_delivery_disabled_or_missing_service(
    app_bundle,
):
    app, client, _, _ = app_bundle
    await seed_service(app, "real-worker")
    await upsert_task_type(client, "biz-e", "t.no_deliv", queue="q-nd", delivery_enabled=False)
    await upsert_task_type(client, "biz-e", "t.deliv", queue="q-d", delivery_enabled=True)

    bad_deliv = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-e",
            "task_type": "t.no_deliv",
            "recipient_service": "real-worker",
            "step": "s1",
            "queue": "q-p1",
        },
    )
    assert bad_deliv.status_code == 400
    assert bad_deliv.json()["detail"]

    missing_svc = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-e",
            "task_type": "t.deliv",
            "recipient_service": "ghost-worker",
            "step": "s1",
            "queue": "q-p2",
        },
    )
    assert missing_svc.status_code == 400
    assert missing_svc.json()["detail"]


async def test_f15_create_subscription_returns_409_on_queue_conflict(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "conflict-svc")
    await upsert_task_type(client, "biz-c", "t.conf", queue="q-conf-src", delivery_enabled=True)

    await create_subscription(
        client,
        business_id="biz-c",
        task_type="t.conf",
        recipient_service="conflict-svc",
        step="s1",
        queue="q-sub-1",
    )

    conflict = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": "biz-c",
            "task_type": "t.conf",
            "recipient_service": "conflict-svc",
            "step": "s1",
            "queue": "q-sub-2",
        },
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]


async def test_f15_subscriptions_api_denies_non_admin_with_403(app_bundle):
    app, client, _, _ = app_bundle
    _, non_admin = await seed_service(app, "sub-non-admin", business="biz-na")

    assert (await client.get("/api/v1/admin/subscriptions", headers=non_admin)).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/subscriptions",
            headers=non_admin,
            json={
                "business_id": "biz-na",
                "task_type": "t1",
                "recipient_service": "s1",
                "step": "st1",
                "queue": "q1",
            },
        )
    ).status_code == 403
    assert (
        await client.patch(
            "/api/v1/admin/subscriptions/biz-na/t1/s1/st1",
            headers=non_admin,
            json={"enabled": False},
        )
    ).status_code == 403


def test_f15_frontend_subscriptions_api_module_exports_and_types():
    content = read_frontend_file("src/api/subscriptions.ts")
    assert "apiClient" in content
    assert "/api/v1/admin/subscriptions" in content
    assert "enabled" in content
    assert "patch" in content.lower()
    assert "post" in content.lower()


# ---------------------------------------------------------------------------
# F16: Cron Jobs Page (`/cron-jobs`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f16_cron_jobs_backend_permission_and_toggle_flow(app_bundle):
    app, client, _, _ = app_bundle

    _, reader = await seed_service(
        app,
        "cj-reader",
        business="biz-cj",
        grants=[Grant("cron_read", "biz-cj", "q-cj")],
    )
    _, manager = await seed_service(
        app,
        "cj-manager",
        business="biz-cj",
        grants=[
            Grant("cron_read", "biz-cj", "q-cj"),
            Grant("cron_manage", "biz-cj", "q-cj"),
            Grant("submit", "biz-cj", "q-cj"),
        ],
    )

    created = await create_cron_job(
        client,
        name="cj-perm-job",
        queue="q-cj",
        business_id="biz-cj",
        headers=manager,
    )
    job_id = created["id"]

    assert (await client.get("/api/v1/cron-jobs", headers=reader)).status_code == 200
    assert (
        await client.patch(
            f"/api/v1/cron-jobs/{job_id}", headers=reader, json={"enabled": False}
        )
    ).status_code == 403
    assert (await client.delete(f"/api/v1/cron-jobs/{job_id}", headers=reader)).status_code == 403

    toggled = await client.patch(
        f"/api/v1/cron-jobs/{job_id}",
        headers=manager,
        json={"enabled": False},
    )
    assert toggled.status_code == 200
    assert toggled.json()["enabled"] is False


async def test_f16_cron_jobs_invalid_cron_expr_returns_400(app_bundle):
    _, client, _, _ = app_bundle

    resp = await client.post(
        "/api/v1/cron-jobs",
        json={"name": "bad-cron", "queue": "q-bad-cron", "cron_expr": "not a cron", "payload": {}},
    )
    assert resp.status_code == 400
    assert "Invalid cron expression" in resp.json()["detail"]


def test_f16_cron_jobs_page_export_and_router_wiring():
    page = read_frontend_file("src/features/cron-jobs/CronJobsPage.tsx")
    assert "export function CronJobsPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "CronJobsPage" in router
    assert_route_wired(router, "/cron-jobs", "CronJobsPage")


def test_f16_cronstrue_i18n_and_cron_parser_v5_runtime_preview():
    result = run_node_json(
        """
        const { CronExpressionParser } = require('cron-parser');
        const cronstrue = require('cronstrue/i18n');
        const expr = CronExpressionParser.parse('0 2 * * *', {
          currentDate: new Date('2026-11-30T19:00:00.000Z'),
          tz: 'UTC',
        });
        const next5 = expr.take(5).map((d) => d.toDate().toISOString());
        console.log(JSON.stringify({
          next5,
          zh: cronstrue.toString('0 2 * * *', { locale: 'zh_CN' }),
          en: cronstrue.toString('0 2 * * *', { locale: 'en' }),
        }));
        """
    )
    assert result["next5"] == [
        "2026-12-01T02:00:00.000Z",
        "2026-12-02T02:00:00.000Z",
        "2026-12-03T02:00:00.000Z",
        "2026-12-04T02:00:00.000Z",
        "2026-12-05T02:00:00.000Z",
    ]
    assert isinstance(result["zh"], str) and len(result["zh"]) > 0
    assert isinstance(result["en"], str) and len(result["en"]) > 0
    assert "02:00" in result["zh"]
    assert "02:00" in result["en"]


def test_f16_cron_jobs_page_imports_cronstrue_i18n_and_cron_parser_v5_and_json_editor():
    sources = "\n".join(read_feature_sources("cron-jobs").values())
    assert "cronstrue/i18n" in sources
    assert "CronExpressionParser" in sources
    assert "cron-parser" in sources
    assert "JsonEditor" in sources
    assert "Switch" in sources
    assert "cron_manage" in sources


def test_f16_cron_jobs_page_uses_non_empty_select_sentinels():
    sources = "\n".join(read_feature_sources("cron-jobs").values())
    assert "<SelectItem" in sources
    assert not re.search(r'<SelectItem[^>]*value\s*=\s*["\']\s*["\']', sources), (
        "Radix <SelectItem> must never use empty string value=''"
    )


# ---------------------------------------------------------------------------
# F17: Task Types Config Page (`/admin/task-types`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f17_task_types_backend_create_update_and_409_delete_conflict(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "tt-sub-svc")

    created = await upsert_task_type(
        client,
        "biz-u",
        "media.probe",
        queue="q-probe",
        delivery_enabled=True,
        e2e_timeout_seconds=600,
    )
    assert created["e2e_timeout_seconds"] == 600

    updated = await upsert_task_type(
        client,
        "biz-u",
        "media.probe",
        queue="q-probe",
        delivery_enabled=True,
        e2e_timeout_seconds=1200,
    )
    assert updated["e2e_timeout_seconds"] == 1200

    await create_subscription(
        client,
        business_id="biz-u",
        task_type="media.probe",
        recipient_service="tt-sub-svc",
        step="analyze",
        queue="q-analyze",
    )

    conflict = await client.delete("/api/v1/admin/task-types/biz-u/media.probe")
    assert conflict.status_code == 409


async def test_f17_task_types_kafka_rule_validation_and_persistence(app_bundle):
    _, client, _, _ = app_bundle

    unconfirmed = await client.put(
        "/api/v1/admin/task-types/biz-k/evt.emit",
        json={
            "queue": "q-evt",
            "delivery_enabled": True,
            "default_services": [
                {
                    "recipient_service": "kafka-bus",
                    "step": "publish",
                    "queue": "q-k-pub",
                    "enabled": True,
                    "delivery_mode": "kafka",
                    "kafka_topic": "topic.events",
                    "kafka_handoff_confirmed": False,
                }
            ],
        },
    )
    assert unconfirmed.status_code == 400

    confirmed = await upsert_task_type(
        client,
        "biz-k",
        "evt.emit",
        queue="q-evt",
        delivery_enabled=True,
        default_services=[
            {
                "recipient_service": "kafka-bus",
                "step": "publish",
                "queue": "q-k-pub",
                "enabled": True,
                "delivery_mode": "kafka",
                "kafka_topic": "topic.events",
                "kafka_handoff_confirmed": True,
            }
        ],
    )
    assert confirmed["default_services"][0]["kafka_handoff_confirmed"] is True
    assert confirmed["default_services"][0]["kafka_topic"] == "topic.events"


def test_f17_task_types_page_export_and_router_wiring():
    page = read_frontend_file("src/features/task-types/TaskTypesPage.tsx")
    assert "export function TaskTypesPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "TaskTypesPage" in router
    assert_route_wired(router, "/admin/task-types", "TaskTypesPage")


def test_f17_task_types_page_supports_dual_mode_rules_and_409_handling():
    sources = "\n".join(read_feature_sources("task-types").values())
    assert "default_services" in sources
    assert "shared_grants" in sources
    assert "kafka_handoff_confirmed" in sources
    assert "409" in sources
    assert "JsonEditor" in sources


def test_f17_task_types_page_gates_admin_access():
    sources = "\n".join(read_feature_sources("task-types").values())
    assert "isAdmin" in sources


# ---------------------------------------------------------------------------
# F18: Result Subscriptions Page (`/admin/subscriptions`) — 5 tests
# ---------------------------------------------------------------------------


async def test_f18_subscriptions_page_backend_create_filter_and_inline_toggle(app_bundle):
    app, client, _, _ = app_bundle
    await seed_service(app, "dest-a")
    await upsert_task_type(client, "biz-sp", "sp.job", queue="q-sp-src", delivery_enabled=True)

    await create_subscription(
        client,
        business_id="biz-sp",
        task_type="sp.job",
        recipient_service="dest-a",
        step="store",
        queue="q-sp-dest",
    )

    filtered = await client.get(
        "/api/v1/admin/subscriptions",
        params={"business_id": "biz-sp", "task_type": "sp.job"},
    )
    assert filtered.status_code == 200
    assert len(filtered.json()) == 1
    assert filtered.json()[0]["enabled"] is True

    toggled = await client.patch(
        "/api/v1/admin/subscriptions/biz-sp/sp.job/dest-a/store",
        json={"enabled": False},
    )
    assert toggled.status_code == 200
    assert toggled.json()["enabled"] is False

    refetched = await client.get(
        "/api/v1/admin/subscriptions",
        params={"business_id": "biz-sp", "task_type": "sp.job"},
    )
    assert refetched.json()[0]["enabled"] is False


async def test_f18_disabling_subscription_stops_future_dispatch_only(app_bundle):
    app, client, _, _ = app_bundle
    _, svc_dest_headers = await seed_service(app, "svc-dest")
    await upsert_task_type(client, "biz-stop", "stop.job", queue="q-stop-src", delivery_enabled=True)
    await create_subscription(
        client,
        business_id="biz-stop",
        task_type="stop.job",
        recipient_service="svc-dest",
        step="deliver",
        queue="q-stop-dest",
    )

    s1 = await seed_source_and_dispatch(
        app,
        client,
        task_type="stop.job",
        business_id="biz-stop",
        dispatch=False,
    )

    off = await client.patch(
        "/api/v1/admin/subscriptions/biz-stop/stop.job/svc-dest/deliver",
        json={"enabled": False},
    )
    assert off.status_code == 200

    dispatched = await app.state.delivery_dispatcher.dispatch_once()
    assert dispatched == 1

    pulled = await pull_tasks(
        client,
        queue="q-stop-dest",
        worker_id="w-dest",
        batch_size=1,
        headers=svc_dest_headers,
    )
    assert len(pulled) == 1
    assert pulled[0]["source_task_id"] == s1["task_id"]
    await ack_task(
        client,
        pulled[0]["task_id"],
        queue="q-stop-dest",
        worker_id="w-dest",
        lease_generation=pulled[0]["lease_generation"],
        headers=svc_dest_headers,
    )

    s2 = await seed_source_and_dispatch(
        app,
        client,
        task_type="stop.job",
        business_id="biz-stop",
        dispatch=True,
    )
    s2_deliv = await client.get(f"/api/v1/tasks/{s2['task_id']}/deliveries")
    assert s2_deliv.status_code == 200
    assert s2_deliv.json()["deliveries"] == []


def test_f18_subscriptions_page_export_and_router_wiring():
    page = read_frontend_file("src/features/subscriptions/SubscriptionsPage.tsx")
    assert "export function SubscriptionsPage" in page

    router = read_frontend_file("src/routes/router.tsx")
    assert "SubscriptionsPage" in router
    assert_route_wired(router, "/admin/subscriptions", "SubscriptionsPage")


def test_f18_subscriptions_page_renders_banner_create_dialog_inline_switch_and_error_detail():
    sources = "\n".join(read_feature_sources("subscriptions").values())
    assert "Switch" in sources
    assert "isAdmin" in sources
    assert "detail" in sources.lower()
    assert "onError" in sources
    assert "Dialog" in sources


def test_f18_subscriptions_page_avoids_empty_select_items():
    # Direct non-vacuous checks on Subscriptions feature and repo-wide <SelectItem> usage
    sub_sources = "\n".join(read_feature_sources("subscriptions").values())
    assert "isError" in sub_sources and "refetch()" in sub_sources
    assert "allFieldsRequired" in sub_sources

    tsx_files = sorted(WEB_SRC_DIR.rglob("*.tsx"))
    assert tsx_files, "Expected frontend TSX files"
    select_item_count = 0
    for tsx in tsx_files:
        text = tsx.read_text(encoding="utf-8")
        select_item_count += len(re.findall(r"<SelectItem\b", text))
        assert not re.search(r'<SelectItem[^>]*value\s*=\s*["\']\s*["\']', text), (
            f"Radix <SelectItem> must never use empty string value='' in {tsx}"
        )
    assert select_item_count > 0, "Expected at least one <SelectItem> across web/src/**/*.tsx"
