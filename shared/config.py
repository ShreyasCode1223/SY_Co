"""Environment configuration via Pydantic Settings."""

from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    service_name: str = "sy-service"
    environment: str = "local"
    log_level: str = "INFO"

    # Database & Redis
    database_url: str = "postgresql://sy_user:sy_password@localhost:5432/sy_company"
    redis_url: str = "redis://localhost:6379/0"
    catalog_cache_ttl_seconds: int = 60

    # Redis Streams & Outbox
    orders_stream: str = "events:orders"
    orders_dlq_stream: str = "dlq:orders"
    fulfillment_consumer_group: str = "fulfillment-group"
    notification_consumer_group: str = "notification-group"
    max_stream_retries: int = 3
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 50

    # Mock Payment Gateway
    payment_success_rate: float = 0.85
    payment_delay_ms: int = 400

    # Rate Limiting (Sliding-Window Log on POST /orders)
    rate_limit_enabled: bool = True
    order_rate_limit_max: int = 5
    order_rate_limit_window_sec: int = 10

    # CORS
    cors_origins: str = (
        "http://localhost:3000,http://localhost:3001,"
        "http://127.0.0.1:3000,http://127.0.0.1:3001"
    )

    @property
    def cors_origin_list(self) -> list[str]:
        origins = [o.strip() for o in self.cors_origins.split(",") if o.strip()]
        return origins or ["*"]


@lru_cache
def get_settings() -> Settings:
    return Settings()
