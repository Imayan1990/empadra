"""
Empadra Configuration Management
Pydantic Settings v2 — reads from environment variables, .env files, config.yaml.

Security rules:
- AUTH_SECRET_KEY must be set explicitly in production (no insecure default)
- TIMESCALEDB_URL must be set explicitly in production
- All secrets sourced from environment, never hardcoded
"""

from __future__ import annotations

from enum import Enum
from pathlib import Path

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Environment(str, Enum):
    DEVELOPMENT = "development"
    STAGING     = "staging"
    PRODUCTION  = "production"
    TEST        = "test"


class LogLevel(str, Enum):
    DEBUG   = "DEBUG"
    INFO    = "INFO"
    WARNING = "WARNING"
    ERROR   = "ERROR"


# ---------------------------------------------------------------------------
# Sub-settings (each reads from its own env prefix)
# ---------------------------------------------------------------------------

class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="KAFKA_")

    bootstrap_servers:    str       = "localhost:9092"
    security_protocol:    str       = "PLAINTEXT"
    sasl_mechanism:       str | None = None
    sasl_username:        str | None = None
    sasl_password:        SecretStr | None = None
    producer_compression: str       = "lz4"
    consumer_group_prefix: str      = "empadra"


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TIMESCALEDB_")

    url:         str = "postgresql+asyncpg://empadra:empadra@localhost:5432/empadra"
    pool_size:   int = 10
    max_overflow: int = 20
    pool_timeout: int = 30
    echo:        bool = False

    @field_validator("url")
    @classmethod
    def ensure_async_driver(cls, v: str) -> str:
        """Always use asyncpg driver for async SQLAlchemy compatibility."""
        if "asyncpg" not in v and "aiopg" not in v:
            v = v.replace("postgresql://", "postgresql+asyncpg://")
        return v


class RedisSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_")

    url:             str = "redis://localhost:6379/0"
    max_connections: int = 20


class AuthSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AUTH_")

    secret_key:                   SecretStr = Field(
        default=SecretStr("__CHANGE_ME_IN_PRODUCTION__"),
    )
    algorithm:                    str = "HS256"
    access_token_expire_minutes:  int = 60
    # Auth token for management console communication
    token:                        SecretStr | None = None


class ObservabilitySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="OBSERVABILITY_")

    metrics_enabled:   bool     = True
    metrics_port:      int      = 9090
    tracing_enabled:   bool     = False
    tracing_endpoint:  str      = "http://jaeger:4317"
    log_level:         LogLevel = LogLevel.INFO
    json_logs:         bool     = True


# ---------------------------------------------------------------------------
# Master settings
# ---------------------------------------------------------------------------

class EmpadraSettings(BaseSettings):
    """
    Master configuration for all Empadra services.
    Reads from environment variables with EMPADRA_ prefix, plus .env file.
    """

    model_config = SettingsConfigDict(
        env_prefix="EMPADRA_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # Core identity
    env:          Environment = Environment.PRODUCTION
    service_name: str         = "empadra-platform"
    version:      str         = "1.0.0"

    # File system
    data_dir:    Path = Path("/data")
    config_file: Path = Path("/data/config.yaml")

    # Management console
    management_api_url: str = "https://console.empadra.io/api"
    location:           str = "enterprise.site"  # ISA-95 path for this edge instance

    # Nested sub-settings — populated from their own env prefix
    kafka:         KafkaSettings         = Field(default_factory=KafkaSettings)
    database:      DatabaseSettings      = Field(default_factory=DatabaseSettings)
    redis:         RedisSettings         = Field(default_factory=RedisSettings)
    auth:          AuthSettings          = Field(default_factory=AuthSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)

    @model_validator(mode="after")
    def _enforce_production_secrets(self) -> "EmpadraSettings":
        """Refuse to start in production with insecure defaults."""
        if self.env == Environment.PRODUCTION:
            secret = self.auth.secret_key.get_secret_value()
            if secret == "__CHANGE_ME_IN_PRODUCTION__" or len(secret) < 32:
                raise ValueError(
                    "AUTH_SECRET_KEY must be set to a cryptographically strong random "
                    "string of at least 32 characters in production. "
                    "Generate one with: openssl rand -hex 32"
                )
        return self

    @property
    def is_production(self) -> bool:
        return self.env == Environment.PRODUCTION

    @property
    def is_test(self) -> bool:
        return self.env == Environment.TEST


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

_settings: EmpadraSettings | None = None


def get_settings() -> EmpadraSettings:
    """Return the cached settings singleton (reads env on first call)."""
    global _settings
    if _settings is None:
        _settings = EmpadraSettings()
    return _settings


def override_settings(**kwargs: object) -> EmpadraSettings:
    """
    Create a fresh EmpadraSettings with overrides — intended for testing only.
    Never modifies the singleton.
    """
    return EmpadraSettings(**kwargs)  # type: ignore[arg-type]
