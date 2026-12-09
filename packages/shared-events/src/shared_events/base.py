"""Базовый конверт для всех доменных событий.

EventEnvelope инкапсулирует транспортные поля (id, тип, версия схемы,
время) и параметризуется типом payload'а. Наследники фиксируют
event_type и aggregate_type через Literal — это ловит опечатки
на этапе mypy, а не в проде.
"""

from datetime import UTC, datetime
from typing import Generic, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T", bound=BaseModel)


class EventEnvelope(BaseModel, Generic[T]):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    aggregate_type: str = "unknown"
    aggregate_id: UUID
    schema_version: str = "1.0"
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    payload: T
