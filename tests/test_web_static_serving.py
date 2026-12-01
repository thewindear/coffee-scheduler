from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import fakeredis.aioredis
import httpx
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import Settings
from app.main import create_app
from tests.conftest import seed_service


@asynccontextmanager
async def _build_client(
    tmp_path: Path, dist_dir: Path
) -> AsyncIterator[tuple[httpx.AsyncClient, dict[str, str]]]:
    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'scheduler.sqlite3'}",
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
    async with app.router.lifespan_context(app):
        _, admin_headers = await seed_service(app, "static-test-admin", administrator=True)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, admin_headers
    await fake_redis.aclose()
    await engine.dispose()


async def test_spa_serving_assets_and_api_isolation(tmp_path: Path) -> None:
    dist_dir = tmp_path / "web_dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text(
        "<!doctype html><html><body>spa-root</body></html>", encoding="utf-8"
    )
    (dist_dir / "favicon.svg").write_text("<svg>icon</svg>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('ok');", encoding="utf-8")

    async with _build_client(tmp_path, dist_dir) as (client, admin_headers):
        root_resp = await client.get("/")
        assert root_resp.status_code == 200
        assert "text/html" in root_resp.headers["content-type"]
        assert "spa-root" in root_resp.text

        for spa_route in ("/tasks", "/cron-jobs", "/admin/task-types", "/admin/subscriptions"):
            resp = await client.get(spa_route)
            assert resp.status_code == 200
            assert "text/html" in resp.headers["content-type"]
            assert "spa-root" in resp.text

        for head_route in ("/", "/tasks"):
            head_resp = await client.head(head_route)
            assert head_resp.status_code == 200
            assert "text/html" in head_resp.headers["content-type"]
            assert head_resp.content == b""

        head_api_404 = await client.head("/api/v1/nonexistent")
        assert head_api_404.status_code == 404

        asset_resp = await client.get("/assets/app.js")
        assert asset_resp.status_code == 200
        assert "console.log('ok');" in asset_resp.text

        missing_asset_resp = await client.get("/assets/missing.js")
        assert missing_asset_resp.status_code == 404

        favicon_resp = await client.get("/favicon.svg")
        assert favicon_resp.status_code == 200
        assert "<svg>icon</svg>" in favicon_resp.text

        health_resp = await client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json() == {"status": "ok"}

        docs_resp = await client.get("/docs")
        assert docs_resp.status_code == 200
        openapi_resp = await client.get("/openapi.json")
        assert openapi_resp.status_code == 200

        me_resp = await client.get("/api/v1/auth/me", headers=admin_headers)
        assert me_resp.status_code == 200
        assert me_resp.json()["service_name"] == "static-test-admin"

        for unknown_api in ("/api", "/api/v1/nonexistent"):
            api_404 = await client.get(unknown_api)
            assert api_404.status_code == 404
            assert "application/json" in api_404.headers["content-type"]
            assert api_404.json() == {"detail": "Not Found"}

        for traversal_target in (
            "/%2e%2e/pyproject.toml",
            "/%2e%2e/%2e%2e/etc/passwd",
            httpx.URL("http://test").copy_with(raw_path=b"//etc/passwd"),
        ):
            trav_resp = await client.get(traversal_target)
            assert trav_resp.status_code == 404
            assert trav_resp.json() == {"detail": "Not Found"}

        outside_secret = tmp_path / "secret.txt"
        outside_secret.write_text("top-secret", encoding="utf-8")
        (dist_dir / "leak.txt").symlink_to(outside_secret)
        leak_resp = await client.get("/leak.txt")
        assert leak_resp.status_code == 404
        assert leak_resp.json() == {"detail": "Not Found"}


async def test_missing_web_dist_dir_skips_mounting(tmp_path: Path) -> None:
    missing_dir = tmp_path / "does-not-exist"
    async with _build_client(tmp_path, missing_dir) as (client, _):
        health_resp = await client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json() == {"status": "ok"}

        root_resp = await client.get("/")
        assert root_resp.status_code == 404
        assert root_resp.json() == {"detail": "Not Found"}


async def test_dist_without_assets_dir_still_serves_index(tmp_path: Path) -> None:
    dist_dir = tmp_path / "dist_no_assets"
    dist_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html>spa-no-assets</html>", encoding="utf-8")

    async with _build_client(tmp_path, dist_dir) as (client, _):
        root_resp = await client.get("/")
        assert root_resp.status_code == 200
        assert "spa-no-assets" in root_resp.text

        tasks_resp = await client.get("/tasks")
        assert tasks_resp.status_code == 200
        assert "spa-no-assets" in tasks_resp.text


async def test_spa_malformed_paths_and_api_method_isolation(tmp_path: Path) -> None:
    outside_secret = tmp_path / "outside_secret.txt"
    outside_secret.write_text("do-not-leak", encoding="utf-8")

    dist_dir = tmp_path / "dist_adversarial"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html>spa-adversarial</html>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('adv');", encoding="utf-8")
    (assets_dir / "leak.js").symlink_to(outside_secret)

    settings = Settings(
        app_env="test",
        require_https=False,
        embedded_scheduler=False,
        mysql_dsn=f"sqlite+aiosqlite:///{tmp_path / 'adv.sqlite3'}",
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
            _, admin_headers = await seed_service(app, "adv-static-admin", administrator=True)
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # Gap 1: malformed paths (null bytes & >255-char segment) must return 404, never 500
                for malformed in (
                    "/%00secret.txt",
                    "/sub/%00",
                    "/" + ("a" * 300),
                    "/assets/%00foo.js",
                    "/assets/" + ("a" * 300),
                ):
                    resp = await client.get(malformed)
                    assert resp.status_code == 404, f"{malformed} returned {resp.status_code}"
                    assert resp.json() == {"detail": "Not Found"}

                # /assets/ symlink pointing outside dist_root must be blocked
                leak_asset = await client.get("/assets/leak.js")
                assert leak_asset.status_code == 404
                assert "do-not-leak" not in leak_asset.text

                # Gap 2: /api and /api/* non-GET/HEAD requests to unknown routes return 404 JSON
                for method in ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"):
                    for api_path in ("/api", "/api/", "/api/v1/does-not-exist"):
                        api_resp = await client.request(method, api_path)
                        assert api_resp.status_code == 404, (
                            f"{method} {api_path} returned {api_resp.status_code}"
                        )
                        if method != "HEAD":
                            assert api_resp.json() == {"detail": "Not Found"}

                # Registered API endpoint with unsupported method still returns 405
                wrong_method_api = await client.delete("/api/v1/auth/me", headers=admin_headers)
                assert wrong_method_api.status_code == 405
                assert wrong_method_api.json() == {"detail": "Method Not Allowed"}

                # Non-API SPA routes still return 405 for non-GET/HEAD methods
                for method, spa_path in (
                    ("POST", "/tasks"),
                    ("PUT", "/cron-jobs"),
                    ("DELETE", "/"),
                ):
                    spa_405 = await client.request(method, spa_path)
                    assert spa_405.status_code == 405, (
                        f"{method} {spa_path} returned {spa_405.status_code}"
                    )
                    assert spa_405.json() == {"detail": "Method Not Allowed"}

                # Boundary: /api-docs and /apiv1/dashboard are SPA routes -> 200 HTML
                for spa_route in ("/api-docs", "/apiv1/dashboard"):
                    spa_resp = await client.get(spa_route)
                    assert spa_resp.status_code == 200
                    assert "text/html" in spa_resp.headers["content-type"]
                    assert "spa-adversarial" in spa_resp.text
    finally:
        await fake_redis.aclose()
        await engine.dispose()
