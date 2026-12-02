import logging
import time
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.delivery_config import get_event_type
from app.core.logging import log_event
from app.core.uuidv7 import uuid7
from app.models.tables import DeliveryDispatch, EventRecord

logger = logging.getLogger(__name__)


class KafkaProducerProtocol(Protocol):
    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None: ...


class InMemoryKafkaProducer:
    """In-memory Kafka producer for testing and local verification."""

    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []
        self.fail_next: bool = False

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("Simulated Kafka broker failure")
        self.messages.append({"topic": topic, "key": key, "value": value})


class KafkaCompatPublisher:
    """Publishes legacy Kafka messages for event dispatches configured with delivery_mode='kafka'."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        producer: KafkaProducerProtocol | None = None,
        batch_size: int = 100,
    ) -> None:
        self.session_factory = session_factory
        self.producer: KafkaProducerProtocol = producer or InMemoryKafkaProducer()
        self.batch_size = batch_size

    async def publish_pending_once(self) -> int:
        published_count = 0
        async with self.session_factory() as session:
            stmt = (
                select(DeliveryDispatch)
                .where(
                    DeliveryDispatch.status == "PENDING",
                    DeliveryDispatch.delivery_mode == "kafka",
                )
                .order_by(DeliveryDispatch.created_at.asc())
                .limit(self.batch_size)
            )
            dispatches = (await session.execute(stmt)).scalars().all()
            for dispatch in dispatches:
                ev = await session.get(EventRecord, dispatch.event_id)
                if ev is None:
                    continue

                et_cfg = await get_event_type(
                    session, dispatch.business_id, ev.event_type
                )
                if et_cfg is not None:
                    matching_rule = next(
                        (
                            r
                            for r in [*et_cfg.default_services, *et_cfg.shared_grants]
                            if r.recipient_service == dispatch.recipient_service
                            and r.step == dispatch.step
                        ),
                        None,
                    )
                    if (
                        matching_rule is not None
                        and matching_rule.delivery_mode == "kafka"
                        and not matching_rule.kafka_handoff_confirmed
                    ):
                        dispatch.last_error = "KAFKA_HANDOFF_NOT_CONFIRMED"
                        await session.commit()
                        log_event(
                            logger,
                            logging.WARNING,
                            "kafka_handoff_not_confirmed",
                            dispatch_id=dispatch.dispatch_id,
                            event_id=dispatch.event_id,
                            trace_id=dispatch.trace_id,
                            recipient_service=dispatch.recipient_service,
                            step=dispatch.step,
                        )
                        continue

                if not dispatch.kafka_delivery_id:
                    dispatch.kafka_delivery_id = uuid7(int(time.time() * 1000))
                    await session.commit()

                topic = dispatch.kafka_topic or f"coffee.delivery.{dispatch.recipient_service}"
                message = {
                    "delivery_id": dispatch.kafka_delivery_id,
                    "event_id": dispatch.event_id,
                    "trace_id": dispatch.trace_id,
                    "source_task_id": ev.source_task_id,
                    "business_id": dispatch.business_id,
                    "business_request_id": ev.business_request_id,
                    "event_type": ev.event_type,
                    "recipient_service": dispatch.recipient_service,
                    "step": dispatch.step,
                    "emitted_at_ms": ev.emitted_at_ms,
                    "summary": ev.summary,
                    "artifacts": ev.artifacts,
                }
                try:
                    await self.producer.publish(
                        topic=topic,
                        key=dispatch.event_id,
                        value=message,
                    )
                    dispatch.status = "KAFKA_PUBLISHED"
                    dispatch.kafka_topic = topic
                    dispatch.kafka_published_at_ms = int(time.time() * 1000)
                    dispatch.last_error = None
                    await session.commit()
                    published_count += 1
                    log_event(
                        logger,
                        logging.INFO,
                        "kafka_published",
                        dispatch_id=dispatch.dispatch_id,
                        event_id=dispatch.event_id,
                        topic=topic,
                        recipient_service=dispatch.recipient_service,
                        step=dispatch.step,
                    )
                except Exception as exc:
                    dispatch.last_error = str(exc)[:500]
                    await session.commit()
                    log_event(
                        logger,
                        logging.WARNING,
                        "kafka_publish_failed",
                        dispatch_id=dispatch.dispatch_id,
                        event_id=dispatch.event_id,
                        topic=topic,
                        error=type(exc).__name__,
                    )
        return published_count
