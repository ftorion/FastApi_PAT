"""События, связанные с заказами."""

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from shared_events.base import EventEnvelope


class OrderItemPayload(BaseModel):
    """Позиция заказа. Цена фиксируется на момент заказа."""

    model_config = ConfigDict(extra="forbid")

    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0)
    price: Decimal = Field(gt=0, description="Цена за единицу на момент заказа")


class OrderCreatedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: int = Field(gt=0)
    items: list[OrderItemPayload] = Field(min_length=1)
    total_amount: Decimal = Field(gt=0)


class OrderCreated(EventEnvelope[OrderCreatedPayload]):
    """Событие: пользователь создал заказ.

    Публикуется outbox-relay. Consume: inventory-service.
    """

    event_type: Literal["order.created"] = "order.created"
    aggregate_type: Literal["order"] = "order"
