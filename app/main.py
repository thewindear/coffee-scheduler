import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.routing import APIRoute
from fastapi.staticfiles import StaticFiles
from prometheus_fastapi_instrumentator import Instrumentator, metrics
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.routing import Match, get_route_path
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from app.api.deps import require_metrics
from app.api.v1.auth import router as auth_router
from app.api.v1.cron_jobs import router as cron_router
from app.api.v1.deliveries import router as deliveries_router
from app.api.v1.event_types import router as event_types_router
from app.api.v1.events import router as events_router
from app.api.v1.queues import router as queues_router
from app.api.v1.sdk import router as sdk_router
from app.api.v1.services import router as services_router
from app.api.v1.settings import router as settings_router
from app.api.v1.subscriptions import router as subscriptions_router
from app.api.v1.tasks import router as tasks_router
from app.api.v1.workers import router as workers_router
from app.core.config import Settings, get_settings
from app.core.db import create_db_engine, create_session_factory, init_db
from app.core.logging import configure_logging, log_event, request_id_var, sanitize_request_id
from app.core.metadata_cache import MetadataCache
from app.core.metrics import refresh_queue_metrics
from app.core.redis_client import RedisLuaManager
from app.services.artifact_storage import ArtifactStorageService
from app.services.delivery_dispatcher import DeliveryDispatcher
from app.services.dispatcher import TaskDispatcher
from app.services.flusher import AsyncFlusher
from app.services.kafka_publisher import AioKafkaClient, KafkaClientProtocol
from app.services.scheduler_loop import SchedulerEngine
from app.services.webhook_publisher import HttpxWebhookPublisher, WebhookPublisherProtocol

logger = logging.getLogger(__name__)
_DEFAULT_INSTRUMENTATION = metrics.default()


class _SpaFallbackRoute(APIRoute):
    def matches(self, scope):
        if scope["type"] == "http":
            route_path = get_route_path(scope)
            if route_path == "/api" or route_path.startswith("/api/"):
                return Match.NONE, {}
        return super().matches(scope)


def create_app(
    settings: Settings | None = None,
    redis_client: Redis | None = None,
    db_engine: AsyncEngine | None = None,
    kafka_client: KafkaClientProtocol | None = None,
    webhook_publisher: WebhookPublisherProtocol | None = None,
    artifact_storage: ArtifactStorageService | None = None,
) -> FastAPI:
    cfg = settings or get_settings()
    configure_logging(cfg.log_level, cfg.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        own_redis = redis_client is None
        own_engine = db_engine is None
        own_kafka = kafka_client is None and cfg.kafka_enabled
        own_webhook = webhook_publisher is None and cfg.webhook_enabled
        k_client: KafkaClientProtocol | None = (
            kafka_client if kafka_client is not None else (AioKafkaClient(cfg) if cfg.kafka_enabled else None)
        )
        w_publisher: WebhookPublisherProtocol | None = (
            webhook_publisher
            if webhook_publisher is not None
            else (HttpxWebhookPublisher(cfg) if cfg.webhook_enabled else None)
        )
        r_client = redis_client or Redis.from_url(
            cfg.redis_url,
            decode_responses=False,
            max_connections=cfg.redis_max_connections,
        )
        engine = db_engine or create_db_engine(cfg)
        await init_db(engine, days_ahead=cfg.partition_precreate_days)

        session_factory = create_session_factory(engine)
        redis_mgr = RedisLuaManager(
            r_client, prefix=cfg.redis_key_prefix, delay_shard_count=cfg.delay_shard_count
        )
        await redis_mgr.preload_scripts()
        metadata_cache = MetadataCache(
            redis=r_client,
            prefix=cfg.redis_key_prefix,
            ttl_seconds=cfg.metadata_cache_ttl_seconds,
            max_entries=cfg.metadata_cache_max_entries,
        )
        flusher = AsyncFlusher(
            engine=engine,
            session_factory=session_factory,
            batch_size=cfg.flusher_batch_size,
            flush_interval_ms=cfg.flusher_flush_interval_ms,
        )
        dispatcher = TaskDispatcher(
            redis_mgr=redis_mgr,
            flusher=flusher,
            session_factory=session_factory,
            settings=cfg,
            metadata_cache=metadata_cache,
        )
        await dispatcher.sync_all_queue_configs()
        delivery_dispatcher = DeliveryDispatcher(
            redis_mgr=redis_mgr,
            dispatcher=dispatcher,
            session_factory=session_factory,
            settings=cfg,
            kafka_client=k_client,
            webhook_publisher=w_publisher,
        )
        scheduler = SchedulerEngine(
            redis_mgr=redis_mgr,
            dispatcher=dispatcher,
            flusher=flusher,
            engine=engine,
            session_factory=session_factory,
            settings=cfg,
            delivery_dispatcher=delivery_dispatcher,
        )

        app.state.settings = cfg
        app.state.redis = r_client
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.redis_mgr = redis_mgr
        app.state.metadata_cache = metadata_cache
        app.state.flusher = flusher
        app.state.dispatcher = dispatcher
        app.state.delivery_dispatcher = delivery_dispatcher
        app.state.scheduler = scheduler
        app.state.kafka_client = k_client
        app.state.webhook_publisher = w_publisher
        app.state.artifact_storage = artifact_storage or ArtifactStorageService(cfg)

        await metadata_cache.start()
        flusher.start()
        if cfg.embedded_scheduler:
            scheduler.start()
        log_event(
            logger,
            logging.INFO,
            "service_started",
            component="api",
            app_env=cfg.app_env,
            embedded_scheduler=cfg.embedded_scheduler,
            log_level=cfg.log_level,
            log_format=cfg.log_format,
        )

        try:
            yield
        finally:
            log_event(logger, logging.INFO, "service_stopping", component="api")
            if cfg.embedded_scheduler:
                await scheduler.stop()
            await flusher.stop()
            await metadata_cache.stop()
            if own_kafka and k_client is not None:
                await k_client.close()
            if own_webhook and w_publisher is not None:
                await w_publisher.close()
            if own_redis:
                await r_client.aclose()
            if own_engine:
                await engine.dispose()
            log_event(logger, logging.INFO, "service_stopped", component="api")

    application = FastAPI(title="Coffee Scheduler", version="0.2.0", lifespan=lifespan)

    @application.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        rid = sanitize_request_id(request.headers.get("X-Request-ID"))
        token = request_id_var.set(rid)
        try:
            response = await call_next(request)
        except Exception as exc:
            log_event(
                logger,
                logging.ERROR,
                "unhandled_request_error",
                exc_info=True,
                method=request.method,
                path=request.url.path,
                error=type(exc).__name__,
            )
            raise
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-ID"] = rid
        return response

    application.add_middleware(ProxyHeadersMiddleware, trusted_hosts=cfg.trusted_proxy_ips)
    application.include_router(auth_router)
    application.include_router(workers_router)
    application.include_router(event_types_router)
    application.include_router(subscriptions_router)
    application.include_router(services_router)
    application.include_router(settings_router)
    application.include_router(queues_router)
    application.include_router(sdk_router)
    application.include_router(tasks_router)
    application.include_router(events_router)
    application.include_router(cron_router)
    application.include_router(deliveries_router)
    Instrumentator().add(_DEFAULT_INSTRUMENTATION).instrument(application).expose(
        application,
        endpoint="/metrics",
        dependencies=[Depends(require_metrics), Depends(refresh_queue_metrics)],
    )

    @application.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    dist_path = Path(cfg.web_dist_dir)
    index_file = dist_path / "index.html"
    if index_file.is_file():
        dist_root = dist_path.resolve()
        resolved_index = dist_root / "index.html"
        assets_dir = dist_root / "assets"
        if assets_dir.is_dir():
            application.mount("/assets", StaticFiles(directory=assets_dir), name="web-assets")

        spa_router = APIRouter(route_class=_SpaFallbackRoute)

        @spa_router.api_route("/{full_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
        async def spa_fallback(full_path: str):
            if full_path == "api" or full_path.startswith("api/"):
                raise HTTPException(status_code=404, detail="Not Found")
            if full_path:
                if "\x00" in full_path:
                    raise HTTPException(status_code=404, detail="Not Found")
                try:
                    candidate = (dist_root / full_path).resolve()
                    if not candidate.is_relative_to(dist_root):
                        raise HTTPException(status_code=404, detail="Not Found")
                    if candidate.is_file():
                        return FileResponse(candidate)
                except (ValueError, OSError):
                    raise HTTPException(status_code=404, detail="Not Found") from None
            return FileResponse(resolved_index)

        application.include_router(spa_router)

    return application


app = create_app()
