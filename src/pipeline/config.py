"""Environment-driven settings managed with pydantic-settings v2."""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class PipelineSettings(BaseSettings):
    """Typed operational configuration for connectors, quality gates, DB, alerts, and scheduler."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database
    database_url: str = Field(
        default="postgresql+psycopg://etl_user:changeme_local_only@localhost:5433/observable_etl",
        alias="DATABASE_URL",
    )

    # External REST API Connector
    api_base_url: str = Field(
        default="https://api.partner-commerce.example.com/v1",
        alias="API_BASE_URL",
    )
    api_auth_token: str = Field(default="", alias="API_AUTH_TOKEN")
    api_timeout_seconds: float = Field(default=10.0, ge=0.5, alias="API_TIMEOUT_SECONDS")
    api_max_retries: int = Field(default=4, ge=0, le=10, alias="API_MAX_RETRIES")
    api_backoff_base_seconds: float = Field(
        default=0.5,
        ge=0.01,
        alias="API_BACKOFF_BASE_SECONDS",
    )
    api_backoff_max_seconds: float = Field(
        default=15.0,
        ge=0.1,
        alias="API_BACKOFF_MAX_SECONDS",
    )
    api_rate_limit_per_sec: float = Field(
        default=5.0,
        gt=0.0,
        alias="API_RATE_LIMIT_PER_SEC",
    )
    api_use_local_mock: bool = Field(default=True, alias="API_USE_LOCAL_MOCK")
    api_mock_payload_path: Path = Field(
        default=Path("sample_data/mock_api_payload.json"),
        alias="API_MOCK_PAYLOAD_PATH",
    )

    # Quality Gates & Alerting
    reject_threshold_pct: float = Field(
        default=20.0,
        ge=0.0,
        le=100.0,
        alias="REJECT_THRESHOLD_PCT",
    )
    fail_on_threshold_breach: bool = Field(
        default=False,
        alias="FAIL_ON_THRESHOLD_BREACH",
    )
    alert_webhook_url: str = Field(default="", alias="ALERT_WEBHOOK_URL")
    alert_webhook_timeout_seconds: float = Field(
        default=4.0,
        gt=0.1,
        alias="ALERT_WEBHOOK_TIMEOUT_SECONDS",
    )

    # Exports & Structured Logging
    export_dir: Path = Field(default=Path("exports/curated"), alias="EXPORT_DIR")
    export_parquet_enabled: bool = Field(default=True, alias="EXPORT_PARQUET_ENABLED")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    log_json_format: bool = Field(default=True, alias="LOG_JSON_FORMAT")

    # Recurring Scheduler / Orchestration (Phase 3)
    schedule_enabled: bool = Field(default=False, alias="SCHEDULE_ENABLED")
    schedule_cron: str = Field(default="", alias="SCHEDULE_CRON")
    schedule_interval_seconds: int = Field(
        default=0,
        ge=0,
        alias="SCHEDULE_INTERVAL_SECONDS",
    )
    schedule_source: Literal["csv", "rest_api"] = Field(
        default="rest_api",
        alias="SCHEDULE_SOURCE",
    )
    schedule_file_path: str = Field(
        default="sample_data/orders_batch_01.csv",
        alias="SCHEDULE_FILE_PATH",
    )


@lru_cache(maxsize=1)
def get_settings() -> PipelineSettings:
    """Returns cached pipeline settings instance."""
    return PipelineSettings()
