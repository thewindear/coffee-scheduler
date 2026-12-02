import asyncio
import logging
import signal

from redis.asyncio import Redis

from app.core.config import get_settings
from app.core.db import create_db_engine, create_session_factory, init_db
from app.core.logging import configure_logging, log_event
from app.core.metadata_cache import MetadataCache
from app.core.redis_client import RedisLuaManager
from app.services.delivery_dispatcher import DeliveryDispatcher
from app.services.dispatcher import TaskDispatcher
from app.services.flusher import AsyncFlusher
from app.services.kafka_publisher import KafkaCompatPublisher
from app.services.scheduler_loop import SchedulerEngine

logger = logging.getLogger(__name__)


async def run_worker_scheduler() -> None:
    cfg = get_settings()
    configure_logging(cfg.log_level, cfg.log_format)
    r_client = Redis.from_url(
        cfg.redis_url,
        decode_responses=False,
        max_connections=cfg.redis_max_connections,
    )
    engine = create_db_engine(cfg)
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
    delivery_dispatcher = DeliveryDispatcher(
        redis_mgr=redis_mgr,
        dispatcher=dispatcher,
        session_factory=session_factory,
        settings=cfg,
    )
    kafka_publisher = KafkaCompatPublisher(
        session_factory=session_factory,
        batch_size=cfg.delivery_batch_size,
    )
    scheduler = SchedulerEngine(
        redis_mgr=redis_mgr,
        dispatcher=dispatcher,
        flusher=flusher,
        engine=engine,
        session_factory=session_factory,
        settings=cfg,
        delivery_dispatcher=delivery_dispatcher,
        kafka_publisher=kafka_publisher,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await metadata_cache.start()
    flusher.start()
    scheduler.start()
    log_event(
        logger,
        logging.INFO,
        "service_started",
        component="worker_scheduler",
        app_env=cfg.app_env,
        log_level=cfg.log_level,
        log_format=cfg.log_format,
    )
    try:
        await stop_event.wait()
    finally:
        log_event(logger, logging.INFO, "service_stopping", component="worker_scheduler")
        await scheduler.stop()
        await flusher.stop()
        await metadata_cache.stop()
        await r_client.aclose()
        await engine.dispose()
        log_event(logger, logging.INFO, "service_stopped", component="worker_scheduler")


if __name__ == "__main__":
    asyncio.run(run_worker_scheduler())
