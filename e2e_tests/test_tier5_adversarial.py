import json
import os
import re
import subprocess
from pathlib import Path

import fakeredis.aioredis
import httpx
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import Settings
from app.main import create_app
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    WEB_DIR,
    WEB_SRC_DIR,
    flatten_i18n_keys,
    load_i18n_dict,
    read_frontend_file,
    run_node_json,
    strip_ts_comments,
    submit_task,
)

pytestmark = pytest.mark.tier5


def _run_node_json_with_tz(js_code: str, *, tz: str = "Asia/Shanghai", timeout: float = 15.0):
    env = {
        **os.environ,
        "TZ": tz,
        "NODE_PATH": str(WEB_DIR / "node_modules"),
    }
    proc = subprocess.run(
        ["node", "-e", js_code],
        cwd=WEB_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    assert proc.returncode == 0, f"Node script failed ({proc.returncode}): {proc.stderr}"
    return json.loads(proc.stdout)


# ---------------------------------------------------------------------------
# Gap 1: Malformed Static Paths & Symlink Escape Isolation
# ---------------------------------------------------------------------------


async def test_t5_gap1_malformed_paths_and_asset_symlinks_return_404(tmp_path: Path):
    outside_secret = tmp_path / "secret.txt"
    outside_secret.write_text("TOP_SECRET_OUTSIDE", encoding="utf-8")

    dist_dir = tmp_path / "dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html>SPA_T5</html>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('t5');", encoding="utf-8")
    (dist_dir / "leak_root.txt").symlink_to(outside_secret)
    (assets_dir / "leak_asset.js").symlink_to(outside_secret)

    settings = Settings(
        _env_file=None,
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 't5_gap1.sqlite3'}",
        delay_shard_count=4,
        flusher_batch_size=50,
        flusher_flush_interval_ms=20,
        retry_base_delay_ms=10,
        max_receipt_bytes=16384,
        web_dist_dir=str(dist_dir),
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    app = create_app(settings=settings, redis_client=fake_redis, db_engine=engine)

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                malformed_targets = (
                    "/%00secret.txt",
                    "/sub/%00",
                    "/" + ("a" * 300),
                    "/assets/%00foo.js",
                    "/assets/" + ("a" * 300),
                )
                for path in malformed_targets:
                    resp = await client.get(path)
                    assert resp.status_code == 404, f"{path!r} returned {resp.status_code}"
                    assert resp.json() == {"detail": "Not Found"}

                for symlink_path in ("/leak_root.txt", "/assets/leak_asset.js"):
                    resp = await client.get(symlink_path)
                    assert resp.status_code == 404, f"{symlink_path!r} returned {resp.status_code}"
                    assert "TOP_SECRET_OUTSIDE" not in resp.text
    finally:
        await fake_redis.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# Gap 2: /api/* Method Isolation Parity (Mounted vs Unmounted)
# ---------------------------------------------------------------------------


async def test_t5_gap2_api_method_isolation_matches_unmounted_mode(tmp_path: Path):
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html>SPA_API_ISO</html>", encoding="utf-8")

    async def _probe_mode(web_dist_dir: Path) -> dict[str, tuple[int, dict | None]]:
        mode_dir = tmp_path / ("mounted" if web_dist_dir == dist_dir else "unmounted")
        mode_dir.mkdir(parents=True, exist_ok=True)
        settings = Settings(
            _env_file=None,
            app_env="test",
            require_https=False,
            embedded_scheduler=False,
            mysql_dsn=f"sqlite+aiosqlite:///{mode_dir / 'db.sqlite3'}",
            delay_shard_count=4,
            flusher_batch_size=50,
            flusher_flush_interval_ms=20,
            retry_base_delay_ms=10,
            max_receipt_bytes=16384,
            web_dist_dir=str(web_dist_dir),
        )
        fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
        engine = create_async_engine(settings.mysql_dsn)
        app = create_app(settings=settings, redis_client=fake_redis, db_engine=engine)
        results: dict[str, tuple[int, dict | None]] = {}
        try:
            async with app.router.lifespan_context(app):
                _, admin_headers = await seed_service(app, "t5-admin", administrator=True)
                transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://test", headers=admin_headers
                ) as client:
                    probes = [
                        ("GET", "/api"),
                        ("GET", "/api/"),
                        ("POST", "/api"),
                        ("PUT", "/api"),
                        ("PATCH", "/api"),
                        ("DELETE", "/api"),
                        ("GET", "/api/v1/does-not-exist"),
                        ("HEAD", "/api/v1/does-not-exist"),
                        ("POST", "/api/v1/does-not-exist"),
                        ("PUT", "/api/v1/does-not-exist"),
                        ("PATCH", "/api/v1/does-not-exist"),
                        ("DELETE", "/api/v1/does-not-exist"),
                        ("OPTIONS", "/api/v1/does-not-exist"),
                        ("DELETE", "/api/v1/auth/me"),
                        ("POST", "/health"),
                    ]
                    for method, path in probes:
                        resp = await client.request(method, path)
                        body = resp.json() if method != "HEAD" else None
                        results[f"{method} {path}"] = (resp.status_code, body)

                    if web_dist_dir == dist_dir:
                        for method, spa_path in (
                            ("POST", "/tasks"),
                            ("PUT", "/cron-jobs"),
                            ("DELETE", "/"),
                        ):
                            spa_405 = await client.request(method, spa_path)
                            assert spa_405.status_code == 405
                            assert spa_405.json() == {"detail": "Method Not Allowed"}

                        for spa_ok_path in ("/api-docs", "/apiv1/dashboard"):
                            spa_200 = await client.get(spa_ok_path)
                            assert spa_200.status_code == 200
                            assert "SPA_API_ISO" in spa_200.text

                        openapi = await client.get("/openapi.json")
                        assert openapi.status_code == 200
                        assert "/{full_path:path}" not in openapi.json().get("paths", {})
        finally:
            await fake_redis.aclose()
            await engine.dispose()
        return results

    mounted_results = await _probe_mode(dist_dir)
    unmounted_results = await _probe_mode(tmp_path / "does-not-exist")

    assert mounted_results == unmounted_results
    for key, (status, body) in mounted_results.items():
        if key in ("DELETE /api/v1/auth/me", "POST /health"):
            assert status == 405, f"{key} expected 405, got {status}"
            assert body == {"detail": "Method Not Allowed"}
        else:
            assert status == 404, f"{key} expected 404, got {status}"
            if body is not None:
                assert body == {"detail": "Not Found"}


# ---------------------------------------------------------------------------
# Gap 3: Naive UTC ISO Parsing in web/src/lib/time.ts (TZ=Asia/Shanghai)
# ---------------------------------------------------------------------------


async def test_t5_gap3_time_utils_parse_naive_backend_utc_iso_under_non_utc_tz(app_bundle):
    _, client, _, _ = app_bundle
    sub = await submit_task(client, queue="q-time-t5", payload={"hello": "utc"})
    detail_resp = await client.get(f"/api/v1/tasks/{sub['task_id']}")
    assert detail_resp.status_code == 200
    created_at = detail_resp.json()["created_at"]
    assert isinstance(created_at, str) and "T" in created_at

    res = _run_node_json_with_tz(
        f"""
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/lib/time.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {{
          compilerOptions: {{
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          }},
        }}).outputText;
        const mod = {{ exports: {{}} }};
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);
        const {{ toDayjs, formatTime, formatRelativeTime }} = mod.exports;

        const naiveIso = '2026-12-01T12:22:01.000000';
        const naiveNoFrac = '2026-12-01T12:22:01';
        const naiveSpace = '2026-12-01 12:22:01';
        const zonedZ = '2026-12-01T12:22:01.000000Z';
        const offsetPlus8 = '2026-12-01T20:22:01+08:00';
        const offsetMinus5 = '2026-12-01T07:22:01-05:00';
        const liveCreatedAt = {json.dumps(created_at)};
        const liveCreatedAtZ = liveCreatedAt.endsWith('Z') ? liveCreatedAt : liveCreatedAt + 'Z';

        const recentNaive = new Date(Date.now() - 15000).toISOString().replace('Z', '');
        const recentZ = recentNaive + 'Z';

        console.log(JSON.stringify({{
          naiveUtc: formatTime(naiveIso, 'utc'),
          naiveLocal: formatTime(naiveIso, 'local'),
          naiveNoFracUtc: formatTime(naiveNoFrac, 'utc'),
          naiveSpaceUtc: formatTime(naiveSpace, 'utc'),
          naiveSpaceLocal: formatTime(naiveSpace, 'local'),
          zonedUtc: formatTime(zonedZ, 'utc'),
          zonedLocal: formatTime(zonedZ, 'local'),
          plus8Utc: formatTime(offsetPlus8, 'utc'),
          minus5Utc: formatTime(offsetMinus5, 'utc'),
          relNaiveEn: formatRelativeTime(recentNaive, 'en-US'),
          relZEn: formatRelativeTime(recentZ, 'en-US'),
          relNaiveZh: formatRelativeTime(recentNaive, 'zh-CN'),
          relZZh: formatRelativeTime(recentZ, 'zh-CN'),
          invalidBlank: toDayjs('   '),
          invalidGarbage: toDayjs('not-a-timestamp'),
          liveUtc: formatTime(liveCreatedAt, 'utc'),
          liveZUtc: formatTime(liveCreatedAtZ, 'utc'),
          liveLocal: formatTime(liveCreatedAt, 'local'),
          liveZLocal: formatTime(liveCreatedAtZ, 'local'),
        }}));
        """,
        tz="Asia/Shanghai",
    )

    assert res["naiveUtc"] == "2026-12-01 12:22:01 UTC"
    assert res["naiveLocal"] == "2026-12-01 20:22:01"
    assert res["naiveNoFracUtc"] == "2026-12-01 12:22:01 UTC"
    assert res["naiveSpaceUtc"] == "2026-12-01 12:22:01 UTC"
    assert res["naiveSpaceLocal"] == "2026-12-01 20:22:01"
    assert res["zonedUtc"] == "2026-12-01 12:22:01 UTC"
    assert res["zonedLocal"] == "2026-12-01 20:22:01"
    assert res["plus8Utc"] == "2026-12-01 12:22:01 UTC"
    assert res["minus5Utc"] == "2026-12-01 12:22:01 UTC"
    assert res["relNaiveEn"] == res["relZEn"]
    assert res["relNaiveZh"] == res["relZZh"]
    assert res["invalidBlank"] is None
    assert res["invalidGarbage"] is None
    assert res["liveUtc"] == res["liveZUtc"]
    assert res["liveLocal"] == res["liveZLocal"]


# ---------------------------------------------------------------------------
# Gap 4: resolveSafeRedirect Dot-Segment Collapse Defense-in-Depth
# ---------------------------------------------------------------------------


def test_t5_gap4_resolve_safe_redirect_blocks_dot_segment_protocol_relative():
    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/features/auth/LoginPage.tsx'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            jsx: ts.JsxEmit.ReactJSX,
            esModuleInterop: true,
          },
        }).outputText;

        const dummyProxy = new Proxy(function () { return null; }, {
          get: (_t, prop) => (prop === '__esModule' ? true : dummyProxy),
        });
        const stubRequire = (id) => {
          if (id === 'react/jsx-runtime') return { jsx: () => null, jsxs: () => null, Fragment: 'Fragment' };
          if (id === 'react') return { useState: () => [null, () => {}] };
          return dummyProxy;
        };

        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, stubRequire, mod);
        const fn = mod.exports.resolveSafeRedirect;
        if (typeof fn !== 'function') {
          throw new Error('resolveSafeRedirect must be exported from LoginPage.tsx');
        }

        const cases = [
          '/.//evil.com',
          '/././/evil.com',
          '/a/../..//evil.com',
          '/a/..//evil.com?x=1#h',
          '//evil.com',
          '///evil.com',
          '/\\\\evil.com',
          '/tasks\\n/evil',
          'https://evil.com/tasks',
          'javascript:alert(1)',
          '',
          '   ',
          '/tasks?status=DEAD&queue=q1#top',
          '/dlq?queue=q-1',
        ];
        const out = {};
        for (const c of cases) {
          out[c] = fn(c);
        }
        console.log(JSON.stringify(out));
        """
    )

    rejected = [
        "/.//evil.com",
        "/././/evil.com",
        "/a/../..//evil.com",
        "/a/..//evil.com?x=1#h",
        "//evil.com",
        "///evil.com",
        "/\\evil.com",
        "/tasks\n/evil",
        "https://evil.com/tasks",
        "javascript:alert(1)",
        "",
        "   ",
    ]
    for target in rejected:
        assert res[target] is None, f"Expected None for {target!r}, got {res[target]!r}"

    assert res["/tasks?status=DEAD&queue=q1#top"] == "/tasks?status=DEAD&queue=q1#top"
    assert res["/dlq?queue=q-1"] == "/dlq?queue=q-1"


# ---------------------------------------------------------------------------
# Gap 5: Empty/Whitespace Numeric String Validation in Task Dialogs
# ---------------------------------------------------------------------------


def test_t5_gap5_task_dialogs_reject_empty_whitespace_numeric_strings():
    submit_src = strip_ts_comments(read_frontend_file("src/features/tasks/SubmitTaskDialog.tsx"))
    drawer_src = strip_ts_comments(read_frontend_file("src/features/tasks/TaskDetailDrawer.tsx"))

    # Every required numeric field must trim and reject '' before Number(...)
    for var_name in ("priority", "delaySeconds", "maxRetries", "leaseSeconds"):
        assert re.search(
            rf"{var_name}\.trim\(\)[\s\S]{{0,120}}===\s*''\s*\?\s*Number\.NaN\s*:\s*Number\(",
            submit_src,
        ), f"SubmitTaskDialog.tsx missing empty-string guard before Number({var_name})"

    for var_name in ("retryDelay", "sourceDelay"):
        assert re.search(
            rf"{var_name}\.trim\(\)[\s\S]{{0,120}}===\s*''\s*\?\s*Number\.NaN\s*:\s*Number\(",
            drawer_src,
        ), f"TaskDetailDrawer.tsx missing empty-string guard before Number({var_name})"

    # Runtime JS verification of the integer parsing predicate
    res = run_node_json(
        """
        function parseRequiredInt(raw, min, max) {
          const trimmed = raw.trim();
          const n = trimmed === '' ? Number.NaN : Number(trimmed);
          if (!Number.isInteger(n) || n < min || (max !== undefined && n > max)) {
            return { valid: false };
          }
          return { valid: true, value: n };
        }
        console.log(JSON.stringify({
          emptyPriority: parseRequiredInt('', 0, 9),
          spacePriority: parseRequiredInt('   ', 0, 9),
          zeroPriority: parseRequiredInt('0', 0, 9),
          emptyDelay: parseRequiredInt('', 0),
          spaceDelay: parseRequiredInt('\\t ', 0),
          zeroDelay: parseRequiredInt('0', 0),
          emptyRetries: parseRequiredInt('', 0, 20),
          floatRetries: parseRequiredInt('1.5', 0, 20),
          negDelay: parseRequiredInt('-1', 0),
        }));
        """
    )
    assert res["emptyPriority"] == {"valid": False}
    assert res["spacePriority"] == {"valid": False}
    assert res["zeroPriority"] == {"valid": True, "value": 0}
    assert res["emptyDelay"] == {"valid": False}
    assert res["spaceDelay"] == {"valid": False}
    assert res["zeroDelay"] == {"valid": True, "value": 0}
    assert res["emptyRetries"] == {"valid": False}
    assert res["floatRetries"] == {"valid": False}
    assert res["negDelay"] == {"valid": False}


# ---------------------------------------------------------------------------
# Gap 6: Management Pages Render Accessible isError Recovery Banners
# ---------------------------------------------------------------------------


def test_t5_gap6_management_pages_render_iserror_recovery_ui():
    pages = [
        ("src/features/cron-jobs/CronJobsPage.tsx", "cronQuery", "cronJobs"),
        ("src/features/task-types/TaskTypesPage.tsx", "taskTypesQuery", "taskTypes"),
        ("src/features/subscriptions/SubscriptionsPage.tsx", "subscriptionsQuery", "subscriptions"),
    ]
    zh = flatten_i18n_keys(load_i18n_dict("zh-CN"))
    en = flatten_i18n_keys(load_i18n_dict("en-US"))

    for rel_path, query_name, ns in pages:
        src = strip_ts_comments(read_frontend_file(rel_path))
        assert f"{query_name}.isError" in src, f"{rel_path} missing {query_name}.isError check"
        assert f"{query_name}.refetch()" in src, f"{rel_path} missing {query_name}.refetch() retry"
        assert 'role="alert"' in src, f"{rel_path} error banner missing role='alert'"
        assert f"{ns}.errorBanner" in src, f"{rel_path} missing {ns}.errorBanner i18n fallback"
        assert f"{ns}.retry" in src, f"{rel_path} missing {ns}.retry i18n button label"

        for suffix in ("errorBanner", "retry"):
            key = f"{ns}.{suffix}"
            assert key in zh and zh[key].strip(), f"Missing {key} in zh-CN.json"
            assert key in en and en[key].strip(), f"Missing {key} in en-US.json"


# ---------------------------------------------------------------------------
# Gap 7: Repo-Wide Non-Vacuous <SelectItem> Scan & permissions.ts Coverage
# ---------------------------------------------------------------------------


def test_t5_gap7_repo_wide_select_items_non_empty_and_permissions_runtime():
    tsx_files = sorted(WEB_SRC_DIR.rglob("*.tsx"))
    assert tsx_files, "Expected frontend TSX files"

    total_select_items = 0
    for tsx in tsx_files:
        content = strip_ts_comments(tsx.read_text(encoding="utf-8"))
        matches = re.findall(r"<SelectItem\b", content)
        total_select_items += len(matches)
        assert not re.search(r'<SelectItem[^>]*value\s*=\s*["\']\s*["\']', content), (
            f"Empty <SelectItem value=''> found in {tsx}"
        )
    assert total_select_items > 0, "Expected non-zero <SelectItem> occurrences in web/src/**/*.tsx"

    perm_res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/lib/permissions.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;
        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);
        const { isAdmin, hasPermission, getFirstAllowedPath } = mod.exports;

        const adminId = { service_name: 'adm', administrator: true, grants: [] };
        const taskOnlyId = {
          service_name: 't',
          administrator: false,
          grants: [{ operation: 'task_read', queue: 'q1' }],
        };
        const multiId = {
          service_name: 'm',
          administrator: false,
          grants: [
            { operation: 'cron_read', queue: 'q1' },
            { operation: 'dlq_read', queue: 'q1' },
          ],
        };
        const emptyId = { service_name: 'empty', administrator: false, grants: [] };

        console.log(JSON.stringify({
          isAdminNull: isAdmin(null),
          isAdminTrue: isAdmin(adminId),
          isAdminFalse: isAdmin(taskOnlyId),
          hasPermNull: hasPermission(null, 'monitor'),
          hasPermAdmin: hasPermission(adminId, 'anything'),
          hasPermGranted: hasPermission(taskOnlyId, 'task_read'),
          hasPermDenied: hasPermission(taskOnlyId, 'monitor'),
          firstNull: getFirstAllowedPath(null),
          firstAdmin: getFirstAllowedPath(adminId),
          firstTaskOnly: getFirstAllowedPath(taskOnlyId),
          firstMultiPriority: getFirstAllowedPath(multiId),
          firstEmpty: getFirstAllowedPath(emptyId),
        }));
        """
    )

    assert perm_res["isAdminNull"] is False
    assert perm_res["isAdminTrue"] is True
    assert perm_res["isAdminFalse"] is False
    assert perm_res["hasPermNull"] is False
    assert perm_res["hasPermAdmin"] is True
    assert perm_res["hasPermGranted"] is True
    assert perm_res["hasPermDenied"] is False
    assert perm_res["firstNull"] == "/login"
    assert perm_res["firstAdmin"] == "/"
    assert perm_res["firstTaskOnly"] == "/tasks"
    assert perm_res["firstMultiPriority"] == "/dlq"
    assert perm_res["firstEmpty"] == "/"
