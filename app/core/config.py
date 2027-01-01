from functools import lru_cache
from ipaddress import ip_network
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: str = "dev"
    host: str = "0.0.0.0"
    port: int = 8000
    embedded_scheduler: bool = True

    redis_url: str = "redis://127.0.0.1:6379/0"
    redis_key_prefix: str = "cs"
    delay_shard_count: int = 16
    redis_payload_compression_enabled: bool = True
    redis_payload_compression_threshold_bytes: int = Field(default=512, ge=0)
    redis_payload_compression_level: int = Field(default=1, ge=1, le=9)

    mysql_dsn: str = "mysql+asyncmy://root:coffee_dev_password@127.0.0.1:3306/coffee_scheduler"
    db_pool_size: int = 20
    db_max_overflow: int = 20
    db_pool_pre_ping: bool = False
    db_pool_recycle_seconds: int = Field(default=1800, ge=0)
    redis_max_connections: int = Field(default=200, ge=1)

    metadata_cache_ttl_seconds: int = Field(default=15, ge=0)
    metadata_cache_max_entries: int = Field(default=10000, ge=1)

    pump_interval_ms: int = 50
    pump_batch_size: int = 200
    lease_reap_interval_ms: int = 500
    cron_scan_interval_ms: int = 1000
    flusher_batch_size: int = 500
    flusher_flush_interval_ms: int = 100

    max_receipt_bytes: int = 16384
    task_hash_ttl_seconds: int = 300
    default_task_retention_seconds: int = Field(default=259200, ge=0)
    default_task_retention_action: Literal["expire", "delete"] = "expire"
    task_retention_interval_ms: int = Field(default=60000, ge=1000)
    task_retention_batch_size: int = Field(default=200, ge=1, le=2000)
    dlq_reconcile_interval_ms: int = Field(default=300000, ge=1000)
    dlq_reconcile_max_scan_per_queue: int = Field(default=5000, ge=100)
    idempotency_ttl_seconds: int = 86400
    worker_heartbeat_ttl_seconds: int = Field(default=60, ge=1)
    trusted_proxy_ips: list[str] = Field(default_factory=list)
    require_https: bool = True
    partition_precreate_days: int = 7

    default_max_retries: int = 3
    default_lease_seconds: int = 60
    retry_base_delay_ms: int = 1000
    max_query_span_days: int = 7

    delivery_dispatch_interval_ms: int = 100
    delivery_reconcile_interval_ms: int = 30000
    delivery_reconcile_window_hours: int = Field(default=24, ge=1)
    delivery_batch_size: int = 100
    default_artifact_retention_seconds: int = 604800
    default_e2e_timeout_seconds: int = 3600
    max_event_depth: int = Field(default=8, ge=1, le=64)

    kafka_enabled: bool = False
    kafka_bootstrap_servers: str = ""
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: str | None = None
    kafka_sasl_username: str | None = None
    kafka_sasl_password: str | None = None
    kafka_ssl_ca_pem: str | None = None
    kafka_auto_create_topics: bool = True
    kafka_default_partitions: int = Field(default=3, ge=1)
    kafka_default_replication_factor: int = Field(default=1, ge=1)
    kafka_publish_interval_ms: int = Field(default=100, ge=10)
    kafka_config_encryption_key: str = ""

    webhook_enabled: bool = True
    webhook_default_timeout_seconds: int = Field(default=10, ge=1, le=60)
    webhook_default_max_retries: int = Field(default=5, ge=0, le=20)
    webhook_retry_base_delay_ms: int = Field(default=2000, ge=100)
    webhook_concurrency: int = Field(default=16, ge=1, le=256)
    webhook_allow_private_networks: bool = False
    webhook_secret_encryption_key: str = ""
    webhook_deliver_interval_ms: int = Field(default=100, ge=10)

    cos_secret_id: str = ""
    cos_secret_key: str = ""
    cos_bucket: str = ""
    cos_region: str = ""
    cos_domain: str = ""
    cos_scheme: str = "https"
    cos_presign_expires_seconds: int = Field(default=300, ge=1, le=86400)
    cos_preview_max_bytes: int = Field(default=2097152, ge=1024)

    log_level: str = "INFO"
    log_format: str = "text"
    web_dist_dir: str = "web/dist"

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"Unsupported LOG_LEVEL: {value}")
        return normalized

    @field_validator("log_format")
    @classmethod
    def validate_log_format(cls, value: str) -> str:
        normalized = value.strip().lower()
        if normalized not in {"text", "json"}:
            raise ValueError(f"Unsupported LOG_FORMAT: {value}")
        return normalized

    @field_validator("cos_scheme")
    @classmethod
    def validate_cos_scheme(cls, value: str) -> str:
        normalized = value.strip().lower()
        if normalized not in {"http", "https"}:
            raise ValueError(f"Unsupported COS_SCHEME: {value}")
        return normalized

    @field_validator("trusted_proxy_ips")
    @classmethod
    def validate_proxies(cls, addresses: list[str]) -> list[str]:
        for address in addresses:
            ip_network(address, strict=False)
        return addresses


@lru_cache
def get_settings() -> Settings:
    return Settings()
