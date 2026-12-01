from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.access import Grant
from app.core.config import Settings
from app.main import create_app


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "tier1: Tier 1 happy-path E2E tests")
    config.addinivalue_line("markers", "tier2: Tier 2 boundary and corner-case E2E tests")
    config.addinivalue_line("markers", "tier3: Tier 3 pairwise cross-feature E2E tests")
    config.addinivalue_line("markers", "tier4: Tier 4 real-world scenario E2E tests")
    config.addinivalue_line("markers", "tier5: Tier 5 adversarial coverage regression E2E tests")


def make_test_settings(
    tmp_path: Path,
    *,
    web_dist_dir: str | Path | None = None,
    **overrides: Any,
) -> Settings:
    tmp_path.mkdir(parents=True, exist_ok=True)
    params: dict[str, Any] = {
        "_env_file": None,
        "app_env": "test",
        "require_https": False,
        "embedded_scheduler": False,
        "mysql_dsn": f"sqlite+aiosqlite:///{tmp_path / 'scheduler.sqlite3'}",
        "delay_shard_count": 4,
        "flusher_batch_size": 50,
        "flusher_flush_interval_ms": 20,
        "retry_base_delay_ms": 10,
        "max_receipt_bytes": 16384,
    }
    if web_dist_dir is not None:
        params["web_dist_dir"] = str(web_dist_dir)
    params.update(overrides)
    return Settings(**params)


async def seed_service(
    app: FastAPI,
    name: str,
    business: str | None = None,
    grants: Sequence[Grant] = (),
    *,
    administrator: bool = False,
) -> tuple[str, dict[str, str]]:
    from app.core.access import issue_credential, set_grant
    from app.models.tables import ServiceIdentity

    async with app.state.session_factory.begin() as session:
        session.add(ServiceIdentity(name=name, business_id=business, administrator=administrator))
        await session.flush()
        for grant in grants:
            await set_grant(session, name, grant)
        credential_id, token = issue_credential(session, name)
    return credential_id, {"Authorization": f"Bearer {token}"}


@asynccontextmanager
async def make_app_bundle(
    tmp_path: Path,
    *,
    web_dist_dir: str | Path | None = None,
    **settings_overrides: Any,
) -> AsyncIterator[
    tuple[FastAPI, httpx.AsyncClient, fakeredis.aioredis.FakeRedis, AsyncEngine]
]:
    """Create an isolated FastAPI + FakeRedis + SQLite app bundle under ``tmp_path``.

    Note: ``tmp_path`` MUST be a fresh directory per bundle (``scheduler.sqlite3`` and
    the seeded ``test-admin`` identity are persisted there). Use the ``bundle_factory``
    fixture when creating multiple bundles within a single test.
    """
    settings = make_test_settings(
        tmp_path,
        web_dist_dir=web_dist_dir,
        **settings_overrides,
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=False)
    engine = create_async_engine(settings.mysql_dsn)
    app = create_app(settings=settings, redis_client=fake_redis, db_engine=engine)

    try:
        async with app.router.lifespan_context(app):
            _, headers = await seed_service(app, "test-admin", administrator=True)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test", headers=headers
            ) as client:
                yield app, client, fake_redis, engine
    finally:
        await fake_redis.aclose()
        await engine.dispose()


@pytest.fixture
async def app_bundle(
    tmp_path: Path,
) -> AsyncIterator[
    tuple[FastAPI, httpx.AsyncClient, fakeredis.aioredis.FakeRedis, AsyncEngine]
]:
    async with make_app_bundle(tmp_path) as bundle:
        yield bundle


@pytest.fixture
def bundle_factory(tmp_path: Path) -> Callable[..., Any]:
    counter = 0

    def _factory(
        *,
        web_dist_dir: str | Path | None = None,
        **settings_overrides: Any,
    ) -> Any:
        nonlocal counter
        counter += 1
        bundle_dir = tmp_path / f"bundle_{counter}"
        return make_app_bundle(
            bundle_dir,
            web_dist_dir=web_dist_dir,
            **settings_overrides,
        )

    return _factory
