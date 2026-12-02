import ast
import json
import re
import subprocess
import sys

import pytest

from app.core.config import Settings
from e2e_tests.helpers import (
    DOCKERFILE_PATH,
    REPO_ROOT,
    WEB_DIR,
    WEB_SRC_DIR,
    flatten_i18n_keys,
    frontend_bundle_check,
    load_i18n_dict,
    run_frontend_typecheck,
    run_node_json,
    run_vite_build,
)

pytestmark = pytest.mark.tier1

FEATURE_NAMESPACES = (
    "dashboard",
    "tasks",
    "dlq",
    "queues",
    "workers",
    "cronJobs",
    "eventTypes",
    "subscriptions",
)

EXTENDED_STATUSES = (
    "DELAYED",
    "DISPATCHED",
    "KAFKA_PUBLISHED",
    "PENDING_DISPATCH",
    "UNKNOWN",
)


# ---------------------------------------------------------------------------
# F19: Bilingual i18n Dictionaries (`zh-CN.json`, `en-US.json`) — 6 tests
# ---------------------------------------------------------------------------


def test_f19_i18n_files_valid_json_and_100_percent_key_parity():
    zh = flatten_i18n_keys(load_i18n_dict("zh-CN"))
    en = flatten_i18n_keys(load_i18n_dict("en-US"))

    assert set(zh.keys()) == set(en.keys()), (
        f"i18n key mismatch: zh-only={set(zh) - set(en)}, en-only={set(en) - set(zh)}"
    )
    for k, v in zh.items():
        assert v.strip(), f"Empty zh-CN translation for {k!r}"
    for k, v in en.items():
        assert v.strip(), f"Empty en-US translation for {k!r}"


def test_f19_i18n_contains_all_8_feature_namespaces_and_extended_statuses():
    for locale in ("zh-CN", "en-US"):
        data = load_i18n_dict(locale)
        for ns in FEATURE_NAMESPACES:
            assert ns in data and isinstance(data[ns], dict), (
                f"Missing namespace {ns!r} in {locale}.json"
            )
            flat_ns = flatten_i18n_keys(data[ns], ns)
            assert len(flat_ns) >= 5, (
                f"Namespace {ns!r} in {locale}.json has fewer than 5 keys ({len(flat_ns)})"
            )
        statuses = data.get("status", {})
        for st in EXTENDED_STATUSES:
            assert st in statuses and isinstance(statuses[st], str) and statuses[st].strip(), (
                f"Missing extended status {st!r} in {locale}.json"
            )


def test_f19_i18n_runtime_translation_switching_in_node():
    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    for ns in FEATURE_NAMESPACES:
        assert ns in zh and ns in en, f"Namespace {ns!r} missing before i18next runtime check"

    sample_keys = [
        *[f"{ns}.{next(iter(flatten_i18n_keys(zh[ns]).keys()))}" for ns in FEATURE_NAMESPACES],
        "status.KAFKA_PUBLISHED",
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
            resources: {{
              'zh-CN': {{ translation: zh }},
              'en-US': {{ translation: en }},
            }},
          }});
          const keys = {json.dumps(sample_keys)};
          const out = {{}};
          for (const k of keys) {{
            out[k] = {{
              zh: inst.t(k, {{ lng: 'zh-CN' }}),
              en: inst.t(k, {{ lng: 'en-US' }}),
            }};
          }}
          console.log(JSON.stringify(out));
        }})();
        """
    )
    for key in sample_keys:
        assert res[key]["zh"] and res[key]["zh"] != key
        assert res[key]["en"] and res[key]["en"] != key


def test_f19_all_frontend_t_calls_exist_in_both_dictionaries():
    zh = flatten_i18n_keys(load_i18n_dict("zh-CN"))
    en = flatten_i18n_keys(load_i18n_dict("en-US"))

    pattern = re.compile(
        r"(?:(?<![a-zA-Z0-9_$.])|(?<=\bi18n\.))t\(\s*(['\"])([a-zA-Z0-9_-]+\.[a-zA-Z0-9_.-]+)\1"
    )
    discovered: set[str] = set()
    for src in [*WEB_SRC_DIR.rglob("*.ts"), *WEB_SRC_DIR.rglob("*.tsx")]:
        text = src.read_text(encoding="utf-8")
        for match in pattern.finditer(text):
            discovered.add(match.group(2))

    assert discovered, "Expected static t('ns.key') calls in web/src"
    missing_zh = sorted(k for k in discovered if k not in zh)
    missing_en = sorted(k for k in discovered if k not in en)
    assert not missing_zh, f"Keys used in frontend missing in zh-CN.json: {missing_zh}"
    assert not missing_en, f"Keys used in frontend missing in en-US.json: {missing_en}"


def test_f19_no_leftover_staging_i18n_files_after_integration():
    i18n_dir = WEB_SRC_DIR / "i18n"
    zh = load_i18n_dict("zh-CN")
    en = load_i18n_dict("en-US")
    for ns in FEATURE_NAMESPACES:
        assert ns in zh and ns in en, f"Namespace {ns!r} not yet merged into canonical i18n JSON"

    leftovers = sorted(
        p.name
        for p in i18n_dir.glob("*.json")
        if p.name.startswith(("monitoring.", "management."))
    )
    assert not leftovers, f"Leftover staging i18n files remain: {leftovers}"


def test_f19_typescript_typecheck_and_vite_production_build_succeed(tmp_path):
    for proc in run_frontend_typecheck():
        assert proc.returncode == 0, (
            f"TypeScript check failed:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )

    out_dir = tmp_path / "vite_dist"
    build = run_vite_build(out_dir)
    assert build.returncode == 0, (
        f"Vite build failed:\nstdout:\n{build.stdout}\nstderr:\n{build.stderr}"
    )
    bundle = frontend_bundle_check(out_dir)
    assert bundle["js_assets"]


# ---------------------------------------------------------------------------
# F20: FastAPI Static Serving (`app/core/config.py`, `app/main.py`) — 5 tests
# ---------------------------------------------------------------------------


def test_f20_settings_exposes_web_dist_dir_default_and_env_override(monkeypatch):
    assert "web_dist_dir" in Settings.model_fields, "Settings must define web_dist_dir"
    default_cfg = Settings(_env_file=None)
    assert default_cfg.web_dist_dir == "web/dist"

    monkeypatch.setenv("WEB_DIST_DIR", "/custom/dist")
    env_cfg = Settings(_env_file=None)
    assert env_cfg.web_dist_dir == "/custom/dist"


async def test_f20_serves_root_and_spa_fallback_routes(tmp_path, bundle_factory):
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"

    dist = tmp_path / "web_dist"
    (dist / "assets").mkdir(parents=True)
    index_marker = "<!doctype html><html><body>SPA_INDEX_OK</body></html>"
    (dist / "index.html").write_text(index_marker, encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log('ok');", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        for route in (
            "/",
            "/tasks",
            "/dlq",
            "/cron-jobs",
            "/admin/event-types",
            "/admin/subscriptions",
        ):
            resp = await client.get(route)
            assert resp.status_code == 200, f"SPA route {route} failed: {resp.status_code}"
            assert "text/html" in resp.headers.get("content-type", "")
            assert "SPA_INDEX_OK" in resp.text


async def test_f20_isolates_unknown_api_routes_with_404_json(tmp_path, bundle_factory):
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"

    dist = tmp_path / "web_dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA</html>", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        root = await client.get("/")
        assert root.status_code == 200

        for api_path in ("/api", "/api/v1/not-exist", "/api/unknown"):
            resp = await client.get(api_path)
            assert resp.status_code == 404, f"{api_path} returned {resp.status_code}"
            assert resp.json()["detail"] == "Not Found"


async def test_f20_serves_assets_and_root_static_files_and_preserves_health_docs(
    tmp_path, bundle_factory
):
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"

    dist = tmp_path / "web_dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA</html>", encoding="utf-8")
    (dist / "favicon.svg").write_text("<svg>icon</svg>", encoding="utf-8")
    (dist / "assets" / "main.js").write_text("export const x = 1;", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        asset = await client.get("/assets/main.js")
        assert asset.status_code == 200
        assert "export const x = 1;" in asset.text

        favicon = await client.get("/favicon.svg")
        assert favicon.status_code == 200
        assert "<svg>icon</svg>" in favicon.text

        health = await client.get("/health")
        assert health.status_code == 200
        assert health.json() == {"status": "ok"}

        docs = await client.get("/docs")
        assert docs.status_code == 200

        openapi = await client.get("/openapi.json")
        assert openapi.status_code == 200


async def test_f20_skips_mounting_gracefully_when_web_dist_missing_and_blocks_traversal(
    tmp_path, bundle_factory
):
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"

    missing_dir = tmp_path / "does_not_exist"
    async with bundle_factory(web_dist_dir=missing_dir) as (_, client, _, _):
        assert (await client.get("/")).status_code == 404
        assert (await client.get("/health")).status_code == 200

    parent = tmp_path / "hosted"
    dist = parent / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<html>SPA</html>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log(1);", encoding="utf-8")
    (parent / "secret.txt").write_text("TOP_SECRET_VALUE", encoding="utf-8")

    async with bundle_factory(web_dist_dir=dist) as (_, client, _, _):
        for traversal in ("/../secret.txt", "/%2e%2e/secret.txt", "/assets/%2e%2e/secret.txt"):
            resp = await client.get(traversal)
            assert "TOP_SECRET_VALUE" not in resp.text, (
                f"Path traversal leaked secret via {traversal!r}"
            )
            if "%2e%2e" in traversal:
                assert resp.status_code in (400, 403, 404), (
                    f"Encoded traversal {traversal!r} unexpectedly returned {resp.status_code}"
                )


# ---------------------------------------------------------------------------
# F21: Multi-stage Dockerfile (`Dockerfile`) — 5 tests
# ---------------------------------------------------------------------------


def test_f21_dockerfile_has_node_22_alpine_web_builder_stage():
    assert DOCKERFILE_PATH.is_file(), f"Missing Dockerfile: {DOCKERFILE_PATH}"
    content = DOCKERFILE_PATH.read_text(encoding="utf-8")
    assert re.search(r"FROM\s+node:22-alpine\s+AS\s+web-builder", content), (
        "Dockerfile must declare 'FROM node:22-alpine AS web-builder'"
    )
    assert "WORKDIR /web" in content
    assert "npm ci || npm install" in content
    assert "npm run build" in content


def test_f21_dockerfile_copies_web_dist_to_runtime_app_web_dist():
    assert DOCKERFILE_PATH.is_file(), f"Missing Dockerfile: {DOCKERFILE_PATH}"
    content = DOCKERFILE_PATH.read_text(encoding="utf-8")
    assert "COPY --from=web-builder /web/dist /app/web/dist" in content


def test_f21_dockerfile_preserves_python_builder_and_runtime_entrypoint():
    assert DOCKERFILE_PATH.is_file(), f"Missing Dockerfile: {DOCKERFILE_PATH}"
    content = DOCKERFILE_PATH.read_text(encoding="utf-8")
    for token in (
        "FROM python:3.12-slim AS builder",
        "FROM python:3.12-slim",
        "USER scheduler",
        "EXPOSE 8000",
        "HEALTHCHECK",
        "uvicorn",
        "app.main:app",
    ):
        assert token in content, f"Dockerfile missing expected runtime token: {token!r}"


def test_f21_dockerfile_web_builder_paths_match_repo_web_layout():
    assert DOCKERFILE_PATH.is_file(), f"Missing Dockerfile: {DOCKERFILE_PATH}"
    content = DOCKERFILE_PATH.read_text(encoding="utf-8")

    pkg = json.loads((WEB_DIR / "package.json").read_text(encoding="utf-8"))
    assert pkg["scripts"]["build"] == "vite build"
    assert (WEB_DIR / "package-lock.json").is_file()

    builder_idx = content.find("AS web-builder")
    copy_idx = content.find("COPY --from=web-builder")
    assert builder_idx != -1 and copy_idx != -1 and builder_idx < copy_idx


def test_f21_built_web_dist_matches_dockerfile_runtime_target():
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"
    assert Settings(_env_file=None).web_dist_dir == "web/dist"
    bundle = frontend_bundle_check()
    assert bundle["js_assets"]


# ---------------------------------------------------------------------------
# F22: Static Serving Tests (`tests/test_web_static_serving.py`) — 5 tests
# ---------------------------------------------------------------------------


def test_f22_static_serving_test_file_exists_and_imports_cleanly():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    assert test_file.is_file(), f"Missing M2 test deliverable: {test_file}"
    tree = ast.parse(test_file.read_text(encoding="utf-8"), filename=str(test_file))
    test_funcs = [
        node.name
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name.startswith("test_")
    ]
    assert len(test_funcs) >= 3, f"Expected >= 3 tests in {test_file}, found {test_funcs}"


def test_f22_static_serving_test_file_covers_required_scenarios():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    assert test_file.is_file(), f"Missing M2 test deliverable: {test_file}"
    content = test_file.read_text(encoding="utf-8")
    for token in ("web_dist_dir", "/assets/", "/api/", "/health"):
        assert token in content, f"{test_file} missing scenario coverage for {token!r}"


def test_f22_static_serving_pytest_suite_passes():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    assert test_file.is_file(), f"Missing M2 test deliverable: {test_file}"
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(test_file), "-q"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert proc.returncode == 0, (
        f"pytest failed on {test_file}:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )
    assert "passed" in proc.stdout


async def test_f22_live_built_web_dist_served_end_to_end_by_fastapi(bundle_factory):
    assert "web_dist_dir" in Settings.model_fields, "Settings.web_dist_dir not implemented yet"
    bundle = frontend_bundle_check()

    async with bundle_factory(web_dist_dir=bundle["dist_dir"]) as (_, client, _, _):
        for route in ("/", "/tasks", "/cron-jobs", "/admin/event-types"):
            resp = await client.get(route)
            assert resp.status_code == 200
            assert "text/html" in resp.headers.get("content-type", "")

        for asset_url in [*bundle["js_assets"], *bundle["css_assets"]]:
            asset_resp = await client.get(asset_url)
            assert asset_resp.status_code == 200
            assert len(asset_resp.content) > 0

        api_404 = await client.get("/api/v1/does-not-exist")
        assert api_404.status_code == 404
        assert api_404.json()["detail"] == "Not Found"


def test_f22_existing_app_and_tests_pass_ruff_check():
    test_file = REPO_ROOT / "tests" / "test_web_static_serving.py"
    assert test_file.is_file(), f"Missing M2 test deliverable: {test_file}"
    proc = subprocess.run(
        [str(REPO_ROOT / ".venv" / "bin" / "ruff"), "check", "app/", str(test_file)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    assert proc.returncode == 0, (
        f"ruff check failed:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )
