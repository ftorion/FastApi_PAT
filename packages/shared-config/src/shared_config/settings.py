"""Настройки приложения. Читаются из env с префиксом ORDERFLOW_."""

from functools import lru_cache
from typing import Literal

from pydantic import PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Единый Settings для всех сервисов."""

    model_config = SettingsConfigDict(
        env_prefix="ORDERFLOW_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    db_url: PostgresDsn
    kafka_brokers: str
    redis_url: RedisDsn

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    env: Literal["dev", "staging", "prod"] = "dev"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Singleton-настройки на процесс. В тестах — get_settings.cache_clear()."""
    return Settings()
