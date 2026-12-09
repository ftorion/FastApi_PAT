"""События, связанные со складом."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from shared_events.base import EventEnvelope


class ReservedItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0)


class InventoryReservedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reservation_id: UUID
    items: list[ReservedItem] = Field(min_length=1)


class InventoryFailedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = Field(min_length=1, description="machine-readable код")
    details: str | None = None


class InventoryReserved(EventEnvelope[InventoryReservedPayload]):
    """Товар успешно зарезервирован. Consume: order-service."""

    event_type: Literal["inventory.reserved"] = "inventory.reserved"
    aggregate_type: Literal["order"] = "order"


class InventoryFailed(EventEnvelope[InventoryFailedPayload]):
    """Резерв не удался. Consume: order-service."""

    event_type: Literal["inventory.failed"] = "inventory.failed"
    aggregate_type: Literal["order"] = "order"
