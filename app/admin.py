"""Deployment-side administration. Run with python -m app.admin."""

import argparse
import asyncio
import json

from redis.asyncio import Redis
from sqlalchemy import select

from app.core.access import (
    OPERATIONS,
    Grant,
    issue_credential,
    set_grant,
    validate_grant_scope,
)
from app.core.config import get_settings
from app.core.crypto import encrypt_secret
from app.core.db import create_db_engine, create_session_factory
from app.core.delivery_config import (
    EventTypeConfig,
    RecipientRule,
    delete_event_type,
    list_event_types,
    upsert_event_type,
)
from app.core.metadata_cache import publish_cache_invalidation
from app.core.subscriptions import open_subscription, set_subscription_enabled
from app.models.tables import (
    EventSubscription,
    EventTypeConfigRecord,
    ServiceCredential,
    ServiceIdentity,
    ServiceKafkaConfig,
)


def name(value: str) -> str:
    if not value or value != value.strip() or len(value) > 64:
        raise argparse.ArgumentTypeError(
            "Use a nonempty name of up to 64 characters without surrounding whitespace"
        )
    return value


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create-service")
    create.add_argument("service", type=name)
    create.add_argument("--business", type=name)
    create.add_argument("--admin", action="store_true")
    for command in ("issue", "rotate", "list-credentials"):
        sub.add_parser(command).add_argument("service", type=name)
    sub.add_parser("revoke-credential").add_argument("credential_id")
    for command in ("grant", "revoke-grant"):
        action = sub.add_parser(command)
        action.add_argument("service", type=name)
        action.add_argument("operation", choices=OPERATIONS)
        action.add_argument("--business", type=name)
        action.add_argument("--queue", type=name)
        action.add_argument("--event-type", type=name)
    for command in ("open-subscription", "disable-subscription", "enable-subscription"):
        action = sub.add_parser(command)
        action.add_argument("business", type=name)
        action.add_argument("event_type", type=name)
        action.add_argument("service", type=name)
        action.add_argument("step", type=name)
        if command == "open-subscription":
            action.add_argument("queue", nargs="?", type=name)
            action.add_argument("--delivery-mode", choices=("queue", "kafka"), default="queue")
            action.add_argument("--kafka-group-id")
    listing = sub.add_parser("list-subscriptions")
    listing.add_argument("--business", type=name)
    listing.add_argument("--event-type", type=name)

    set_kafka = sub.add_parser("set-kafka-config")
    set_kafka.add_argument("service", type=name)
    set_kafka.add_argument("bootstrap_servers")
    set_kafka.add_argument(
        "--security-protocol",
        choices=("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"),
        default="PLAINTEXT",
    )
    set_kafka.add_argument("--sasl-mechanism", choices=("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"))
    set_kafka.add_argument("--sasl-username")
    set_kafka.add_argument("--sasl-password")
    set_kafka.add_argument("--ssl-ca-pem")

    clear_kafka = sub.add_parser("clear-kafka-config")
    clear_kafka.add_argument("service", type=name)

    upsert_et = sub.add_parser("upsert-event-type")
    upsert_et.add_argument("business", type=name)
    upsert_et.add_argument("event_type", type=name)
    upsert_et.add_argument("--disabled", action="store_true")
    upsert_et.add_argument("--kafka-topic")
    upsert_et.add_argument("--kafka-partitions", type=int)
    upsert_et.add_argument("--artifact-retention-seconds", type=int)
    upsert_et.add_argument("--e2e-timeout-seconds", type=int)
    upsert_et.add_argument("--default-services-json")
    upsert_et.add_argument("--shared-grants-json")

    list_et = sub.add_parser("list-event-types")
    list_et.add_argument("--business", type=name)
    list_et.add_argument("--event-type", type=name)

    del_et = sub.add_parser("delete-event-type")
    del_et.add_argument("business", type=name)
    del_et.add_argument("event_type", type=name)
    return cli


def subscription_view(row: EventSubscription) -> dict:
    return {
        key: getattr(row, key)
        for key in (
            "business_id",
            "event_type",
            "recipient_service",
            "step",
            "delivery_mode",
            "queue",
            "kafka_group_id",
            "enabled",
        )
    }


def event_type_view(row: EventTypeConfigRecord) -> dict:
    return {
        "business_id": row.business_id,
        "event_type": row.event_type,
        "enabled": row.enabled,
        "kafka_topic": row.kafka_topic,
        "kafka_partitions": row.kafka_partitions,
        "default_services": row.default_services or [],
        "shared_grants": row.shared_grants or [],
        "artifact_retention_seconds": row.artifact_retention_seconds,
        "e2e_timeout_seconds": row.e2e_timeout_seconds,
    }


async def execute(session, args):
    command = args.command
    if command == "create-service":
        if await session.get(ServiceIdentity, args.service):
            raise ValueError("Service already exists")
        session.add(
            ServiceIdentity(name=args.service, business_id=args.business, administrator=args.admin)
        )
        return {"service_name": args.service}
    if command in ("issue", "rotate", "grant", "revoke-grant", "list-credentials"):
        if not await session.get(ServiceIdentity, args.service):
            raise ValueError("Service does not exist")
    if command in ("issue", "rotate"):
        credential_id, token = issue_credential(session, args.service)
        return {"credential_id": credential_id, "token": token}
    if command == "list-credentials":
        rows = await session.scalars(
            select(ServiceCredential).where(ServiceCredential.service_name == args.service)
        )
        return [{"credential_id": row.credential_id, "revoked": row.revoked} for row in rows]
    if command == "revoke-credential":
        row = await session.get(ServiceCredential, args.credential_id)
        if row is None:
            raise ValueError("Credential does not exist")
        row.revoked = True
        return {"credential_id": row.credential_id, "revoked": True}
    if command in ("grant", "revoke-grant"):
        validate_grant_scope(
            args.operation,
            args.business or "",
            args.queue or "",
            args.event_type or "",
        )
        await set_grant(
            session,
            args.service,
            Grant(args.operation, args.business or "", args.queue or "", args.event_type or ""),
            revoke=command == "revoke-grant",
        )
        return {
            "service_name": args.service,
            "operation": args.operation,
            "revoked": command == "revoke-grant",
        }
    if command == "set-kafka-config":
        if not await session.get(ServiceIdentity, args.service):
            raise ValueError("Service does not exist")
        cfg = get_settings()
        encrypted_pw = (
            encrypt_secret(args.sasl_password, cfg.kafka_config_encryption_key)
            if args.sasl_password is not None
            else None
        )
        row = await session.get(ServiceKafkaConfig, args.service)
        if row is None:
            row = ServiceKafkaConfig(
                service_name=args.service,
                bootstrap_servers=args.bootstrap_servers.strip(),
                security_protocol=args.security_protocol,
                sasl_mechanism=args.sasl_mechanism,
                sasl_username=args.sasl_username,
                sasl_password_encrypted=encrypted_pw,
                ssl_ca_pem=args.ssl_ca_pem,
                config_version=1,
            )
            session.add(row)
        else:
            row.bootstrap_servers = args.bootstrap_servers.strip()
            row.security_protocol = args.security_protocol
            row.sasl_mechanism = args.sasl_mechanism
            row.sasl_username = args.sasl_username
            if args.sasl_password is not None:
                row.sasl_password_encrypted = encrypted_pw
            row.ssl_ca_pem = args.ssl_ca_pem
            row.config_version += 1
        await session.flush()
        return {"service_name": row.service_name, "config_version": row.config_version}
    if command == "clear-kafka-config":
        row = await session.get(ServiceKafkaConfig, args.service)
        if row is None:
            raise ValueError("Service Kafka config does not exist")
        await session.delete(row)
        return {"service_name": args.service, "cleared": True}
    if command == "list-subscriptions":
        stmt = select(EventSubscription)
        if args.business:
            stmt = stmt.where(EventSubscription.business_id == args.business)
        if args.event_type:
            stmt = stmt.where(EventSubscription.event_type == args.event_type)
        return [subscription_view(row) for row in await session.scalars(stmt)]
    if command == "upsert-event-type":
        default_services = (
            [RecipientRule.model_validate(item) for item in json.loads(args.default_services_json)]
            if args.default_services_json
            else []
        )
        shared_grants = (
            [RecipientRule.model_validate(item) for item in json.loads(args.shared_grants_json)]
            if args.shared_grants_json
            else []
        )
        cfg = EventTypeConfig(
            business_id=args.business,
            event_type=args.event_type,
            enabled=not args.disabled,
            kafka_topic=args.kafka_topic,
            kafka_partitions=args.kafka_partitions,
            default_services=default_services,
            shared_grants=shared_grants,
            artifact_retention_seconds=args.artifact_retention_seconds,
            e2e_timeout_seconds=args.e2e_timeout_seconds,
        )
        row = await upsert_event_type(session, cfg)
        return event_type_view(row)
    if command == "list-event-types":
        rows = await list_event_types(session, business_id=args.business, event_type=args.event_type)
        return [event_type_view(row) for row in rows]
    if command == "delete-event-type":
        await delete_event_type(session, args.business, args.event_type)
        return {"deleted": True, "business_id": args.business, "event_type": args.event_type}
    binding = (args.business, args.event_type, args.service, args.step)
    if command == "open-subscription":
        row = await open_subscription(
            session,
            *binding,
            args.queue,
            delivery_mode=args.delivery_mode,
            kafka_group_id=args.kafka_group_id,
        )
    else:
        row = await set_subscription_enabled(
            session, *binding, enabled=command == "enable-subscription"
        )
    return subscription_view(row)


def _invalidation_events(args, result) -> list[dict]:
    command = args.command
    if command in ("issue", "rotate") and isinstance(result, dict) and result.get("credential_id"):
        return [{"scope": "credential", "credential_id": result["credential_id"]}]
    if command == "revoke-credential":
        return [{"scope": "credential", "credential_id": args.credential_id}]
    if command in ("grant", "revoke-grant", "set-kafka-config", "clear-kafka-config"):
        return [{"scope": "service", "service_name": args.service}]
    if command in ("upsert-event-type", "delete-event-type"):
        return [{"scope": "event_type", "business_id": args.business, "event_type": args.event_type}]
    if command == "open-subscription":
        events = [
            {"scope": "subscription", "business_id": args.business, "event_type": args.event_type},
            {"scope": "service", "service_name": args.service},
        ]
        if args.queue:
            events.append({"scope": "subscription_queue", "queue": args.queue})
        return events
    if command in ("disable-subscription", "enable-subscription"):
        return [{"scope": "subscription", "business_id": args.business, "event_type": args.event_type}]
    return []


async def run(args):
    cfg = get_settings()
    engine = create_db_engine(cfg)
    try:
        async with create_session_factory(engine).begin() as session:
            result = await execute(session, args)
        events = _invalidation_events(args, result)
        if events:
            r_client = Redis.from_url(
                cfg.redis_url,
                decode_responses=False,
                max_connections=cfg.redis_max_connections,
            )
            try:
                for event in events:
                    await publish_cache_invalidation(r_client, cfg.redis_key_prefix, event)
            finally:
                await r_client.aclose()
        return result
    finally:
        await engine.dispose()


def main() -> None:
    cli = parser()
    args = cli.parse_args()
    try:
        result = asyncio.run(run(args))
    except (ValueError, LookupError) as exc:
        cli.exit(1, f"{exc}\n")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
