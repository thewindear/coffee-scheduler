import ast
import json
import re
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from app.core.access import Grant
from app.core.config import Settings
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    DOCKERFILE_PATH,
    REPO_ROOT,
    WEB_DIST_DIR,
    flatten_i18n_keys,
    frontend_bundle_check,
    load_i18n_dict,
    read_frontend_file,
    run_node_json,
    run_vite_build,
    strip_ts_comments,
)

pytestmark = pytest.mark.tier2

FEATURE_NAMESPACES = (
    "dashboard",
    "tasks",
    "dlq",
    "queues",
    "workers",
    "cronJobs",
    "taskTypes",
    "subscriptions",
)

ALL_14_STATUSES = (
    "PENDING",
    "READY",
    "DELAYED",
    "RUNNING",
    "SUCCEEDED",
    "DELIVERED",
    "DISPATCHED",
    "KAFKA_PUBLISHED",
    "PENDING_DISPATCH",
    "DEAD",
    "FAILED",
    "RETRY",
    "SKIPPED",
    "UNKNOWN",
)

_PLACEHOLDER_RE = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}")


# ---------------------------------------------------------------------------
# F19: Bilingual i18n Dictionaries (`web/src/i18n/*`) — 6 tests
# ---------------------------------------------------------------------------


def test_f19_interpolation_placeholder_parity_across_all_canonical_keys():
    zh_dict = load_i18n_dict("zh-CN")
    en_dict = load_i18n_dict("en-US")
    for ns in FEATURE_NAMESPACES:
        assert ns in zh_dict, f"Namespace {ns!r} missing in canonical zh-CN.json (M3 pending)"
        assert ns in en_dict, f"Namespace {ns!r} missing in canonical en-US.json (M3 pending)"

    zh = flatten_i18n_keys(zh_dict)
    en = flatten_i18n_keys(en_dict)
    assert set(zh.keys()) == set(en.keys())

    mismatches = {}
    for key in sorted(zh.keys()):
        zh_vars = set(_PLACEHOLDER_RE.findall(zh[key]))
        en_vars = set(_PLACEHOLDER_RE.findall(en[key]))
        if zh_vars != en_vars:
            mismatches[key] = {"zh-CN": sorted(zh_vars), "en-US": sorted(en_vars)}
    assert not mismatches, f"Placeholder variable mismatches between locales: {mismatches}"


def test_f19_no_whitespace_only_or_untranslated_placeholder_values():
    zh_dict = load_i18n_dict("zh-CN")
    en_dict = load_i18n_dict("en-US")
    for ns in FEATURE_NAMESPACES:
        assert ns in zh_dict and ns in en_dict, f"Namespace {ns!r} missing (M3 pending)"

    zh = flatten_i18n_keys(zh_dict)
    en = flatten_i18n_keys(en_dict)

    for locale_name, flat in (("zh-CN", zh), ("en-US", en)):
        for key, val in flat.items():
            assert val.strip(), f"Whitespace-only value for {key!r} in {locale_name}"
            upper = val.strip().upper()
            assert upper not in {"TODO", "TBD", "FIXME"}, (
                f"Placeholder marker {val!r} found at {key!r} in {locale_name}"
            )

    for title_key in (
        "dashboard.title",
        "tasks.title",
        "dlq.title",
        "queues.title",
        "workers.title",
        "cronJobs.title",
        "taskTypes.title",
        "subscriptions.title",
    ):
        assert title_key in zh and title_key in en, f"Missing {title_key!r}"
        assert zh[title_key] != en[title_key], (
            f"zh-CN {title_key!r} appears untranslated (identical to en-US: {en[title_key]!r})"
        )


def test_f19_i18next_runtime_interpolation_for_management_and_monitoring_keys():
    zh_dict = load_i18n_dict("zh-CN")
    en_dict = load_i18n_dict("en-US")
    for ns in FEATURE_NAMESPACES:
        assert ns in zh_dict and ns in en_dict, f"Namespace {ns!r} missing (M3 pending)"

    cases = [
        ("dashboard.kpi.onlineWindowDesc", {"seconds": 60}, ["60"]),
        ("queues.totalCount", {"count": 7}, ["7"]),
        (
            "tasks.drawer.stepRerunConfirmDesc",
            {"service": "worker-svc", "step": "encode"},
            ["worker-svc", "encode"],
        ),
        ("dlq.confirmDialog.selectedDesc", {"queue": "q-orders", "count": 3}, ["q-orders", "3"]),
        ("workers.onlineWindowBanner", {"seconds": 45}, ["45"]),
        ("cronJobs.toast.toggledOn", {"name": "nightly"}, ["nightly"]),
        ("cronJobs.deleteDialog.description", {"name": "nightly"}, ["nightly"]),
        ("taskTypes.rulesCount", {"defaults": 2, "shared": 1}, ["2", "1"]),
        (
            "taskTypes.deleteDialog.conflictGuide",
            {"businessId": "b1", "taskType": "t1"},
            ["b1", "t1"],
        ),
        ("subscriptions.toast.toggledOff", {"service": "svc", "step": "s1"}, ["svc", "s1"]),
    ]

    res = run_node_json(
        f"""
        const i18next = require('i18next');
        const zh = require('./src/i18n/zh-CN.json');
        const en = require('./src/i18n/en-US.json');
        (async () => {{
          const inst = i18next.createInstance();
          await inst.init({{
            lng: 'zh-CN',
            fallbackLng: false,
            interpolation: {{ escapeValue: false }},
            resources: {{
              'zh-CN': {{ translation: zh }},
              'en-US': {{ translation: en }},
            }},
          }});
          const cases = {json.dumps(cases)};
          const out = [];
          for (const [key, vars, expected] of cases) {{
            out.push({{
              key,
              expected,
              zh: inst.t(key, {{ ...vars, lng: 'zh-CN' }}),
              en: inst.t(key, {{ ...vars, lng: 'en-US' }}),
            }});
          }}
          console.log(JSON.stringify(out));
        }})();
        """
    )
    for row in res:
        assert row["zh"] != row["en"], f"Expected localized difference for {row['key']}: {row}"
        for locale_key in ("zh", "en"):
            rendered = row[locale_key]
            assert rendered != row["key"]
            assert "{{" not in rendered and "}}" not in rendered, (
                f"Unreplaced placeholder in {row['key']} ({locale_key}): {rendered!r}"
            )
            for token in row["expected"]:
                assert token in rendered, (
                    f"Missing interpolated token {token!r} in {row['key']} ({locale_key}): {rendered!r}"
                )


def test_f19_all_14_status_keys_present_and_rendered_in_both_locales():
    zh_dict = load_i18n_dict("zh-CN")
    en_dict = load_i18n_dict("en-US")

    for st in ALL_14_STATUSES:
        assert st in zh_dict.get("status", {}), f"status.{st} missing in zh-CN.json"
        assert st in en_dict.get("status", {}), f"status.{st} missing in en-US.json"

    res = run_node_json(
        f"""
        const i18next = require('i18next');
        const zh = require('./src/i18n/zh-CN.json');
        const en = require('./src/i18n/en-US.json');
        (async () => {{
          const inst = i18next.createInstance();
          await inst.init({{
            lng: 'zh-CN',
            resources: {{
              'zh-CN': {{ translation: zh }},
              'en-US': {{ translation: en }},
            }},
          }});
          const statuses = {json.dumps(list(ALL_14_STATUSES))};
          const out = {{}};
          for (const s of statuses) {{
            out[s] = {{
              zh: inst.t('status.' + s, {{ lng: 'zh-CN' }}),
              en: inst.t('status.' + s, {{ lng: 'en-US' }}),
            }};
          }}
          console.log(JSON.stringify(out));
        }})();
        """
    )
    for st in ALL_14_STATUSES:
        assert res[st]["zh"].strip() and res[st]["zh"] != f"status.{st}"
        assert res[st]["en"].strip() and res[st]["en"] != f"status.{st}"


def test_f19_i18next_fallback_locale_missing_key_and_unescaped_interpolation():
    idx_src = strip_ts_comments(read_frontend_file("src/i18n/index.ts"))
    assert "fallbackLng: 'zh-CN'" in idx_src
    assert "escapeValue: false" in idx_src

    res = run_node_json(
        """
        const i18next = require('i18next');
        const zh = require('./src/i18n/zh-CN.json');
        const en = require('./src/i18n/en-US.json');
        (async () => {
          const inst = i18next.createInstance();
          await inst.init({
            lng: 'fr-FR',
            fallbackLng: 'zh-CN',
            interpolation: { escapeValue: false },
            resources: {
              'zh-CN': { translation: zh },
              'en-US': { translation: en },
            },
          });
          inst.addResourceBundle('zh-CN', 'translation', {
            __probe__: { echo: 'Echo: {{val}}' },
          }, true, true);
          console.log(JSON.stringify({
            fallbackSave: inst.t('common.save'),
            missingKey: inst.t('nonexistent.section.key'),
            unescaped: inst.t('__probe__.echo', { val: '<script>x</script>' }),
          }));
        })();
        """
    )
    assert res["fallbackSave"] == "保存"
    assert res["missingKey"] == "nonexistent.section.key"
    assert res["unescaped"] == "Echo: <script>x</script>"
    assert "&lt;" not in res["unescaped"] and "&gt;" not in res["unescaped"]


def test_f19_status_badge_unknown_fallback_and_time_format_boundaries():
    badge_src = strip_ts_comments(read_frontend_file("src/components/common/StatusBadge.tsx"))
    assert "status.toUpperCase()" in badge_src
    assert "{ defaultValue: normalized }" in badge_src

    res = run_node_json(
        """
        const fs = require('fs');
        const path = require('path');
        const ts = require('typescript');
        const src = fs.readFileSync(path.join(process.cwd(), 'src/lib/time.ts'), 'utf8');
        const compiled = ts.transpileModule(src, {
          compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2022,
            esModuleInterop: true,
          },
        }).outputText;
        const mod = { exports: {} };
        new Function('exports', 'require', 'module', compiled)(mod.exports, require, mod);
        const { formatTime, formatRelativeTime } = mod.exports;
        console.log(JSON.stringify({
          fNull: formatTime(null, 'utc'),
          fUndef: formatTime(undefined, 'utc'),
          fEmpty: formatTime('', 'utc'),
          fBad: formatTime('not-a-date', 'utc'),
          fZeroUtc: formatTime(0, 'utc'),
          fEpochUtc: formatTime(1764554400000, 'utc'),
          fEpochLocal: formatTime(1764554400000, 'local'),
          relNull: formatRelativeTime(null, 'zh-CN'),
          relZh: formatRelativeTime(Date.now() - 60000, 'zh-CN'),
        }));
        """
    )
    assert res["fNull"] == "-"
    assert res["fUndef"] == "-"
    assert res["fEmpty"] == "-"
    assert res["fBad"] == "-"
    assert res["fZeroUtc"] == "1970-01-01 00:00:00 UTC"
    assert res["fEpochUtc"].endswith(" UTC")
    assert not res["fEpochLocal"].endswith(" UTC")
    assert res["relNull"] == "-"
    assert res["relZh"] != "-" and len(res["relZh"]) > 0


# ---------------------------------------------------------------------------
# F20: FastAPI Static Serving (`app/core/config.py`, `app/main.py`) — 6 tests
# ---------------------------------------------------------------------------


async def test_f20_dist_dir_without_index_or_pointing_to_file_skips_mounting(
    tmp_path: Path, bundle_factory
):
    dist_no_index = tmp_path / "dist_no_index"
    (dist_no_index / "assets").mkdir(parents=True)
    (dist_no_index / "assets" / "app.js").write_text("console.log(1);", encoding="utf-8")
    (dist_no_index / "robots.txt").write_text("User-agent: *", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist_no_index) as (_, client, _, _):
        assert (await client.get("/")).status_code == 404
        assert (await client.get("/tasks")).status_code == 404
        assert (await client.get("/assets/app.js")).status_code == 404
        health = await client.get("/health")
        assert health.status_code == 200 and health.json() == {"status": "ok"}

    regular_file = tmp_path / "not_a_dir.txt"
    regular_file.write_text("plain file", encoding="utf-8")

    async with bundle_factory(web_dist_dir=regular_file) as (_, client, _, _):
        assert (await client.get("/")).status_code == 404
        assert (await client.get("/health")).status_code == 200


async def test_f20_api_boundary_routes_vs_api_prefix_spa_routes(tmp_path: Path, bundle_factory):
    dist = tmp_path / "dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA_BOUNDARY</html>", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        for api_route in ("/api", "/api/", "/api/v1", "/api/v1/nonexistent", "/api/foo/bar"):
            resp = await client.get(api_route)
            assert resp.status_code == 404, f"{api_route} returned {resp.status_code}"
            assert "application/json" in resp.headers.get("content-type", "")
            assert resp.json() == {"detail": "Not Found"}

        for spa_route in ("/api-docs", "/apiv1/dashboard", "/tasks/123/nested"):
            resp = await client.get(spa_route)
            assert resp.status_code == 200, f"{spa_route} returned {resp.status_code}"
            assert "text/html" in resp.headers.get("content-type", "")
            assert "SPA_BOUNDARY" in resp.text


async def test_f20_unsupported_http_methods_on_spa_return_405_and_unknown_api_return_404(
    tmp_path: Path, bundle_factory
):
    dist = tmp_path / "dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA_METHODS</html>", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        for method, path in (
            ("POST", "/tasks"),
            ("PUT", "/cron-jobs"),
            ("DELETE", "/"),
        ):
            resp = await client.request(method, path)
            assert resp.status_code == 405, f"{method} {path} returned {resp.status_code}"
            assert resp.json() == {"detail": "Method Not Allowed"}

        for method, api_path in (
            ("POST", "/api/v1/nonexistent"),
            ("PUT", "/api/v1/nonexistent"),
            ("PATCH", "/api/v1/nonexistent"),
            ("DELETE", "/api/v1/nonexistent"),
            ("POST", "/api"),
        ):
            api_resp = await client.request(method, api_path)
            assert api_resp.status_code == 404, (
                f"{method} {api_path} returned {api_resp.status_code}"
            )
            assert api_resp.json() == {"detail": "Not Found"}

        valid_post = await client.post("/api/v1/tasks", json={"queue": "q-spa-post", "payload": {}})
        assert valid_post.status_code == 200


async def test_f20_missing_assets_directory_listing_and_sub_dir_fallback(
    tmp_path: Path, bundle_factory
):
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "sub").mkdir(parents=True)
    (dist / "nested").mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA_SUBDIR</html>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log('app');", encoding="utf-8")
    (dist / "nested" / "sub.js").write_text("export const nested = true;", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        assert (await client.get("/assets/missing.js")).status_code == 404
        assert (await client.get("/assets/")).status_code == 404

        sub_resp = await client.get("/sub")
        assert sub_resp.status_code == 200
        assert "SPA_SUBDIR" in sub_resp.text

        nested_file = await client.get("/nested/sub.js")
        assert nested_file.status_code == 200
        assert "export const nested = true;" in nested_file.text


async def test_f20_advanced_traversal_and_symlink_escape_vectors_blocked(
    tmp_path: Path, bundle_factory
):
    outside = tmp_path / "outside"
    outside.mkdir(parents=True)
    secret_file = outside / "secret.txt"
    secret_file.write_text("SECRET_DO_NOT_LEAK", encoding="utf-8")

    dist = outside / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "sub").mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA_SEC</html>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log(1);", encoding="utf-8")
    (dist / "sym_leak.txt").symlink_to(secret_file)

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        strict_404_targets = [
            "/%2e%2e/secret.txt",
            "/sub/%2e%2e/%2e%2e/secret.txt",
            "/assets/%2e%2e/secret.txt",
            "/%2e%2e%2fsecret.txt",
            "/sym_leak.txt",
            httpx.URL("http://test").copy_with(raw_path=b"//etc/passwd"),
        ]
        for target in strict_404_targets:
            resp = await client.get(target)
            assert "SECRET_DO_NOT_LEAK" not in resp.text, f"Leaked secret via {target!r}"
            assert resp.status_code in (400, 403, 404), (
                f"Traversal target {target!r} returned unexpected {resp.status_code}"
            )

        for normalized_target in ("/../secret.txt", "/sub/../../secret.txt"):
            resp = await client.get(normalized_target)
            assert "SECRET_DO_NOT_LEAK" not in resp.text, f"Leaked secret via {normalized_target!r}"


async def test_f20_metrics_and_auth_routes_retain_precedence_over_spa(
    tmp_path: Path, bundle_factory
):
    dist = tmp_path / "dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA_AUTH</html>", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (app, client, _, _):
        unauth = {"Authorization": ""}
        assert (await client.get("/metrics", headers=unauth)).status_code == 401
        assert (await client.get("/api/v1/auth/me", headers=unauth)).status_code == 401
        assert (await client.get("/api/v1/cron-jobs", headers=unauth)).status_code == 401

        _, no_metrics = await seed_service(app, "no-metrics", grants=[Grant("monitor")])
        assert (await client.get("/metrics", headers=no_metrics)).status_code == 403

        _, with_metrics = await seed_service(app, "with-metrics", grants=[Grant("metrics")])
        m_ok = await client.get("/metrics", headers=with_metrics)
        assert m_ok.status_code == 200
        assert "python_info" in m_ok.text or "process_" in m_ok.text or "# HELP" in m_ok.text


# ---------------------------------------------------------------------------
# F21: Multi-stage Dockerfile (`Dockerfile`) — 5 tests
# ---------------------------------------------------------------------------


def _split_dockerfile_stages(content: str) -> list[str]:
    stages: list[str] = []
    current: list[str] = []
    for line in content.splitlines():
        if re.match(r"^\s*FROM\s+", line):
            if current:
                stages.append("\n".join(current))
            current = [line]
        elif current:
            current.append(line)
    if current:
        stages.append("\n".join(current))
    return stages


def test_f21_dockerfile_web_builder_copy_sources_all_exist_in_repo():
    content = DOCKERFILE_PATH.read_text(encoding="utf-8")
    stages = _split_dockerfile_stages(content)
    web_stage = next(s for s in stages if "AS web-builder" in s)

    expected_paths = (
        "web/package.json",
        "web/package-lock.json",
        "web/index.html",
        "web/tsconfig.json",
        "web/tsconfig.app.json",
        "web/tsconfig.node.json",
        "web/vite.config.ts",
        "web/src",
    )
    for rel in expected_paths:
        assert rel in web_stage, f"{rel!r} not copied in web-builder stage"
        assert (REPO_ROOT / rel).exists(), f"Missing repo source referenced by Dockerfile: {rel}"

    dockerignore = REPO_ROOT / ".dockerignore"
    if dockerignore.is_file():
        ignored = {line.strip() for line in dockerignore.read_text(encoding="utf-8").splitlines()}
        for rel in ("web/src", "web/package.json", "web/vite.config.ts", "web/tsconfig.json"):
            assert rel not in ignored


def test_f21_dockerfile_runtime_stage_excludes_node_modules_and_web_src():
    stages = _split_dockerfile_stages(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    runtime_stage = stages[-1]

    copy_lines = [line.strip() for line in runtime_stage.splitlines() if line.strip().startswith("COPY")]
    web_copies = [line for line in copy_lines if "web" in line]
    assert web_copies == ["COPY --from=web-builder /web/dist /app/web/dist"]
    assert "node_modules" not in runtime_stage
    assert "web/src" not in runtime_stage
    assert "nodejs" not in runtime_stage


def test_f21_dockerfile_stage_order_and_workdir_align_with_settings_web_dist_dir():
    stages = _split_dockerfile_stages(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    assert len(stages) == 3
    assert "AS web-builder" in stages[0]
    assert "AS builder" in stages[1]
    assert "AS " not in stages[2]

    runtime_stage = stages[2]
    assert "WORKDIR /app" in runtime_stage
    assert "COPY --from=web-builder /web/dist /app/web/dist" in runtime_stage

    default_web_dist = Settings(_env_file=None).web_dist_dir
    assert (Path("/app") / default_web_dist).as_posix() == "/app/web/dist"


def test_f21_dockerfile_non_root_user_healthcheck_and_uvicorn_flags():
    stages = _split_dockerfile_stages(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    runtime_stage = stages[-1]

    copy_idx = runtime_stage.rfind("COPY ")
    user_idx = runtime_stage.find("USER scheduler")
    cmd_idx = runtime_stage.find("CMD ")
    assert copy_idx != -1 and user_idx != -1 and cmd_idx != -1
    assert copy_idx < user_idx < cmd_idx
    assert "EXPOSE 8000" in runtime_stage
    assert "http://localhost:8000/health" in runtime_stage
    assert "--no-proxy-headers" in runtime_stage
    assert "--host" in runtime_stage and "0.0.0.0" in runtime_stage
    assert "--port" in runtime_stage and "8000" in runtime_stage


def test_f21_vite_production_build_produces_assets_matching_dockerfile_expectation(
    tmp_path: Path,
):
    out_dir = tmp_path / "dist"
    proc = run_vite_build(out_dir)
    assert proc.returncode == 0, f"vite build failed:\n{proc.stdout}\n{proc.stderr}"

    bundle = frontend_bundle_check(out_dir)
    assert bundle["js_assets"]
    assert bundle["css_assets"]
    assert "/src/main.tsx" not in bundle["index_html"]


# ---------------------------------------------------------------------------
# F22: Static Serving Tests (`tests/test_web_static_serving.py`) — 5 tests
# ---------------------------------------------------------------------------


def test_f22_static_serving_test_file_covers_edge_cases_and_clean_isolation():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    source = test_file.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(test_file))

    imported_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)

    assert not any(m.startswith("e2e_tests") for m in imported_modules)
    assert "time.sleep" not in source
    for token in (
        "missing_web_dist_dir",
        "dist_without_assets_dir",
        ".head(",
        "/assets/missing.js",
        "symlink_to",
        "raw_path",
    ):
        assert token in source, f"Expected edge-case token {token!r} in {test_file}"


def test_f22_static_serving_tests_use_isolated_tmp_path_and_cleanup():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    source = test_file.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(test_file))

    test_funcs = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name.startswith("test_")
    ]
    assert test_funcs
    for fn in test_funcs:
        arg_names = [a.arg for a in fn.args.args]
        assert "tmp_path" in arg_names, f"{fn.name} must accept tmp_path for isolation"

    assert "fake_redis.aclose()" in source
    assert "engine.dispose()" in source

    before_mtime = WEB_DIST_DIR.stat().st_mtime_ns if WEB_DIST_DIR.exists() else None
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(test_file), "-q"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert proc.returncode == 0, f"pytest failed:\n{proc.stdout}\n{proc.stderr}"
    after_mtime = WEB_DIST_DIR.stat().st_mtime_ns if WEB_DIST_DIR.exists() else None
    assert before_mtime == after_mtime


def test_f22_static_serving_suite_passes_in_verbose_mode_with_zero_skips():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(test_file), "-v"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert proc.returncode == 0, f"pytest -v failed:\n{proc.stdout}\n{proc.stderr}"
    outcomes = re.findall(
        r"^tests/test_web_static_serving\.py::\S+\s+(PASSED|FAILED|SKIPPED|ERROR|XFAIL|XPASS)\b",
        proc.stdout,
        re.MULTILINE,
    )
    assert len(outcomes) >= 3
    assert all(status == "PASSED" for status in outcomes), f"Unexpected outcomes: {outcomes}"

    summary_match = re.search(r"=+\s+(.+?)\s+in\s+[0-9.]+s\s+=+", proc.stdout)
    assert summary_match, f"Missing pytest summary line in:\n{proc.stdout}"
    summary_text = summary_match.group(1)
    passed_match = re.search(r"(\d+)\s+passed\b", summary_text)
    assert passed_match and int(passed_match.group(1)) >= 3
    for bad_kw in ("skipped", "failed", "error", "xfailed", "xpassed"):
        assert bad_kw not in summary_text.lower(), (
            f"Unexpected {bad_kw!r} in pytest summary: {summary_text}"
        )


async def test_f22_live_built_dist_serves_head_and_static_assets_and_api_404_isolation(
    tmp_path: Path, bundle_factory
):
    dist = tmp_path / "dist"
    proc = run_vite_build(dist)
    assert proc.returncode == 0, f"vite build failed:\n{proc.stdout}\n{proc.stderr}"
    bundle = frontend_bundle_check(dist)

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        for spa_route in ("/", "/tasks"):
            head_resp = await client.head(spa_route)
            assert head_resp.status_code == 200
            assert head_resp.content == b""

        head_api = await client.head("/api/v1/missing")
        assert head_api.status_code == 404

        missing_asset = await client.get("/assets/definitely_missing_bundle.js")
        assert missing_asset.status_code == 404

        for asset_url in [*bundle["js_assets"], *bundle["css_assets"]]:
            asset_resp = await client.get(asset_url)
            assert asset_resp.status_code == 200
            assert len(asset_resp.content) > 0

        get_api = await client.get("/api/v1/missing")
        assert get_api.status_code == 404
        assert get_api.json() == {"detail": "Not Found"}


def test_f22_static_serving_and_main_config_pass_ruff_with_zero_warnings():
    ruff_bin = REPO_ROOT / ".venv" / "bin" / "ruff"
    proc = subprocess.run(
        [
            str(ruff_bin),
            "check",
            "app/main.py",
            "app/core/config.py",
            "tests/test_web_static_serving.py",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    assert proc.returncode == 0, f"ruff check failed:\n{proc.stdout}\n{proc.stderr}"
    assert "All checks passed!" in proc.stdout
