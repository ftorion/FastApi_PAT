"""Модель «ядовитого» сообщения, которое уходит в dead_letter_queue.

Admin-service (Фаза 4) читает эти записи и даёт оператору replay/discard.
Поэтому формат стабилен и версионируется через schema_version.
"""

from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class DlqMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dlq_id: UUID = Field(default_factory=uuid4)
    schema_version: Literal["1.0"] = "1.0"
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    original_topic: str
    original_key: str | None
    original_value: str = Field(
        description="payload как UTF-8 строка (или repr, если не декодируется)"
    )
    original_partition: int
    original_offset: int

    error_type: str
    error_message: str = Field(max_length=2000)
    attempts: int
