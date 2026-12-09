"""Тесты загрузки Settings из env."""

import pytest
from pydantic import ValidationError
from shared_config import get_settings

_DB = "postgresql+asyncpg://u:p@h:5432/d"
_KAFKA = "kafka:9092"
_REDIS = "redis://r:6379/0"


def _set_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORDERFLOW_DB_URL", _DB)
    monkeypatch.setenv("ORDERFLOW_KAFKA_BROKERS", _KAFKA)
    monkeypatch.setenv("ORDERFLOW_REDIS_URL", _REDIS)


def test_loads_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required(monkeypatch)
    get_settings.cache_clear()

    s = get_settings()

    assert str(s.db_url).startswith("postgresql")
    assert s.kafka_brokers == _KAFKA
    assert s.log_level == "INFO"
    assert s.env == "dev"


def test_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required(monkeypatch)
    monkeypatch.setenv("ORDERFLOW_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("ORDERFLOW_ENV", "staging")
    get_settings.cache_clear()

    s = get_settings()

    assert s.log_level == "DEBUG"
    assert s.env == "staging"


def test_cache_returns_same_instance(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required(monkeypatch)
    get_settings.cache_clear()

    assert get_settings() is get_settings()


def test_missing_field_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORDERFLOW_DB_URL", _DB)
    monkeypatch.setenv("ORDERFLOW_KAFKA_BROKERS", _KAFKA)
    # redis_url намеренно не задан
    get_settings.cache_clear()

    with pytest.raises(ValidationError):
        get_settings()
