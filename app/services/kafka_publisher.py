"""Kafka client abstraction with lazy aiokafka implementation and in-memory test double."""

import ssl
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from app.core.config import Settings


class KafkaAdminError(RuntimeError):
    """Raised when ensuring or inspecting a Kafka topic fails."""


class KafkaPublishError(RuntimeError):
    """Raised when publishing an event message to Kafka fails."""


@dataclass(frozen=True)
class KafkaPublishResult:
    partition: int
    offset: int


@runtime_checkable
class KafkaClientProtocol(Protocol):
    async def ensure_topic(
        self,
        topic: str,
        *,
        num_partitions: int = 3,
        replication_factor: int = 1,
        create_if_missing: bool = True,
    ) -> None: ...

    async def get_topic_partition_count(self, topic: str) -> int | None: ...

    async def increase_partitions(self, topic: str, num_partitions: int) -> None: ...

    async def publish(
        self,
        topic: str,
        *,
        key: str | None,
        value: bytes,
        headers: dict[str, str] | None = None,
    ) -> KafkaPublishResult: ...

    async def close(self) -> None: ...


class AioKafkaClient:
    """Async Kafka producer and admin client backed by aiokafka (lazily imported)."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._producer: Any | None = None

    def _connection_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "bootstrap_servers": self.settings.kafka_bootstrap_servers,
            "security_protocol": self.settings.kafka_security_protocol,
        }
        if self.settings.kafka_sasl_mechanism:
            kwargs["sasl_mechanism"] = self.settings.kafka_sasl_mechanism
        if self.settings.kafka_sasl_username is not None:
            kwargs["sasl_plain_username"] = self.settings.kafka_sasl_username
        if self.settings.kafka_sasl_password is not None:
            kwargs["sasl_plain_password"] = self.settings.kafka_sasl_password
        if self.settings.kafka_ssl_ca_pem:
            ctx = ssl.create_default_context(cadata=self.settings.kafka_ssl_ca_pem)
            kwargs["ssl_context"] = ctx
        elif self.settings.kafka_security_protocol.upper() in {"SSL", "SASL_SSL"}:
            kwargs["ssl_context"] = ssl.create_default_context()
        return kwargs

    async def _get_producer(self) -> Any:
        if self._producer is None:
            try:
                from aiokafka import AIOKafkaProducer  # type: ignore[import-not-found]
            except ImportError as exc:
                raise KafkaPublishError(
                    "aiokafka is required when KAFKA_ENABLED=true; install coffee-scheduler[kafka]"
                ) from exc
            producer = AIOKafkaProducer(**self._connection_kwargs())
            await producer.start()
            self._producer = producer
        return self._producer

    async def ensure_topic(
        self,
        topic: str,
        *,
        num_partitions: int = 3,
        replication_factor: int = 1,
        create_if_missing: bool = True,
    ) -> None:
        try:
            from aiokafka.admin import (  # type: ignore[import-not-found]
                AIOKafkaAdminClient,
                NewTopic,
            )
            from aiokafka.errors import TopicAlreadyExistsError  # type: ignore[import-not-found]
        except ImportError as exc:
            raise KafkaAdminError(
                "aiokafka is required for Kafka topic administration; install coffee-scheduler[kafka]"
            ) from exc

        admin = AIOKafkaAdminClient(**self._connection_kwargs())
        try:
            await admin.start()
            existing = await admin.list_topics()
            if topic in existing:
                return
            if not create_if_missing:
                raise KafkaAdminError(
                    f"Kafka topic '{topic}' does not exist and auto-creation is disabled; "
                    f"please pre-create topic '{topic}' with {num_partitions} partition(s) on your Kafka platform"
                )
            try:
                await admin.create_topics(
                    [
                        NewTopic(
                            name=topic,
                            num_partitions=num_partitions,
                            replication_factor=replication_factor,
                        )
                    ]
                )
            except TopicAlreadyExistsError:
                return
        except KafkaAdminError:
            raise
        except Exception as exc:
            raise KafkaAdminError(
                f"Failed to ensure Kafka topic '{topic}': {exc}. Please verify broker permissions or pre-create the topic."
            ) from exc
        finally:
            await admin.close()

    async def get_topic_partition_count(self, topic: str) -> int | None:
        try:
            from aiokafka.admin import AIOKafkaAdminClient  # type: ignore[import-not-found]
        except ImportError as exc:
            raise KafkaAdminError(
                "aiokafka is required for Kafka topic administration; install coffee-scheduler[kafka]"
            ) from exc

        admin = AIOKafkaAdminClient(**self._connection_kwargs())
        try:
            await admin.start()
            existing = await admin.list_topics()
            if topic not in existing:
                return None
            described = await admin.describe_topics([topic])
            for item in described:
                topic_name = item.get("topic") if isinstance(item, dict) else getattr(item, "topic", None)
                if topic_name == topic:
                    parts = item.get("partitions", []) if isinstance(item, dict) else getattr(item, "partitions", [])
                    return len(parts)
            return None
        except KafkaAdminError:
            raise
        except Exception as exc:
            raise KafkaAdminError(
                f"Failed to inspect Kafka topic '{topic}': {exc}"
            ) from exc
        finally:
            await admin.close()

    async def increase_partitions(self, topic: str, num_partitions: int) -> None:
        try:
            from aiokafka.admin import (  # type: ignore[import-not-found]
                AIOKafkaAdminClient,
                NewPartitions,
            )
        except ImportError as exc:
            raise KafkaAdminError(
                "aiokafka is required for Kafka topic administration; install coffee-scheduler[kafka]"
            ) from exc

        admin = AIOKafkaAdminClient(**self._connection_kwargs())
        try:
            await admin.start()
            await admin.create_partitions({topic: NewPartitions(total_count=num_partitions)})
        except KafkaAdminError:
            raise
        except Exception as exc:
            raise KafkaAdminError(
                f"Failed to increase partitions for Kafka topic '{topic}' to {num_partitions}: {exc}"
            ) from exc
        finally:
            await admin.close()

    async def publish(
        self,
        topic: str,
        *,
        key: str | None,
        value: bytes,
        headers: dict[str, str] | None = None,
    ) -> KafkaPublishResult:
        try:
            producer = await self._get_producer()
            kafka_headers = (
                [(k, v.encode("utf-8")) for k, v in headers.items()] if headers else None
            )
            key_bytes = key.encode("utf-8") if key is not None else None
            metadata = await producer.send_and_wait(
                topic, value=value, key=key_bytes, headers=kafka_headers
            )
            return KafkaPublishResult(partition=int(metadata.partition), offset=int(metadata.offset))
        except KafkaPublishError:
            raise
        except Exception as exc:
            raise KafkaPublishError(f"Failed to publish message to topic '{topic}': {exc}") from exc

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None


@dataclass
class InMemoryKafkaClient:
    """In-memory Kafka client double for deterministic unit and API testing."""

    topics: set[str] = field(default_factory=set)
    topic_partitions: dict[str, int] = field(default_factory=dict)
    messages: list[dict[str, Any]] = field(default_factory=list)
    fail_ensure_topic: Exception | None = None
    fail_increase_partitions: Exception | None = None
    fail_publish: Exception | None = None
    _offsets: dict[str, int] = field(default_factory=dict)

    async def ensure_topic(
        self,
        topic: str,
        *,
        num_partitions: int = 3,
        replication_factor: int = 1,
        create_if_missing: bool = True,
    ) -> None:
        if self.fail_ensure_topic is not None:
            raise KafkaAdminError(str(self.fail_ensure_topic))
        if topic in self.topics:
            return
        if not create_if_missing:
            raise KafkaAdminError(
                f"Kafka topic '{topic}' does not exist and auto-creation is disabled; "
                f"please pre-create topic '{topic}' with {num_partitions} partition(s) on your Kafka platform"
            )
        self.topics.add(topic)
        self.topic_partitions[topic] = num_partitions

    async def get_topic_partition_count(self, topic: str) -> int | None:
        if topic not in self.topics:
            return None
        return self.topic_partitions.get(topic, 3)

    async def increase_partitions(self, topic: str, num_partitions: int) -> None:
        if self.fail_increase_partitions is not None:
            raise KafkaAdminError(str(self.fail_increase_partitions))
        if topic not in self.topics:
            raise KafkaAdminError(f"Kafka topic '{topic}' does not exist")
        current = self.topic_partitions.get(topic, 3)
        if num_partitions <= current:
            raise KafkaAdminError(
                f"Cannot reduce partitions for Kafka topic '{topic}' from {current} to {num_partitions}"
            )
        self.topic_partitions[topic] = num_partitions

    async def publish(
        self,
        topic: str,
        *,
        key: str | None,
        value: bytes,
        headers: dict[str, str] | None = None,
    ) -> KafkaPublishResult:
        if self.fail_publish is not None:
            raise KafkaPublishError(str(self.fail_publish))
        self.topics.add(topic)
        offset = self._offsets.get(topic, 0)
        self._offsets[topic] = offset + 1
        self.messages.append(
            {
                "topic": topic,
                "key": key,
                "value": value,
                "headers": dict(headers or {}),
                "partition": 0,
                "offset": offset,
            }
        )
        return KafkaPublishResult(partition=0, offset=offset)

    async def close(self) -> None:
        return None
