"""Тесты конверта событий и конкретных payload'ов."""

from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from shared_events import (
    InventoryFailed,
    InventoryFailedPayload,
    InventoryReserved,
    InventoryReservedPayload,
    OrderCreated,
    OrderCreatedPayload,
    OrderItemPayload,
    ReservedItem,
)


def _order_payload() -> OrderCreatedPayload:
    return OrderCreatedPayload(
        user_id=42,
        items=[OrderItemPayload(product_id=1, quantity=2, price=Decimal("99.90"))],
        total_amount=Decimal("199.80"),
    )


class TestOrderCreated:
    def test_defaults(self) -> None:
        order_id = uuid4()
        event = OrderCreated(aggregate_id=order_id, payload=_order_payload())

        assert event.event_type == "order.created"
        assert event.aggregate_type == "order"
        assert event.schema_version == "1.0"
        assert event.aggregate_id == order_id
        assert isinstance(event.event_id, UUID)
        assert event.occurred_at.tzinfo is not None

    def test_roundtrip_json(self) -> None:
        event = OrderCreated(aggregate_id=uuid4(), payload=_order_payload())

        raw = event.model_dump_json()
        parsed = OrderCreated.model_validate_json(raw)

        assert parsed == event
        assert parsed.payload.total_amount == Decimal("199.80")
        # Decimal в JSON — строкой, чтобы не потерять точность
        assert '"199.80"' in raw

    def test_extra_field_forbidden(self) -> None:
        payload = _order_payload().model_dump()
        payload["unexpected"] = "nope"

        with pytest.raises(ValidationError):
            OrderCreated.model_validate(
                {
                    "aggregate_id": str(uuid4()),
                    "payload": payload,
                }
            )

    def test_wrong_event_type_rejected(self) -> None:
        with pytest.raises(ValidationError):
            OrderCreated.model_validate(
                {
                    "aggregate_id": str(uuid4()),
                    "event_type": "order.deleted",
                    "payload": _order_payload().model_dump(),
                }
            )

    def test_empty_items_rejected(self) -> None:
        with pytest.raises(ValidationError):
            OrderCreatedPayload(user_id=1, items=[], total_amount=Decimal("10"))

    def test_negative_amount_rejected(self) -> None:
        with pytest.raises(ValidationError):
            OrderCreatedPayload(
                user_id=1,
                items=[OrderItemPayload(product_id=1, quantity=1, price=Decimal("10"))],
                total_amount=Decimal("-1"),
            )


class TestInventoryEvents:
    def test_reserved_roundtrip(self) -> None:
        order_id = uuid4()
        event = InventoryReserved(
            aggregate_id=order_id,
            payload=InventoryReservedPayload(
                reservation_id=uuid4(),
                items=[ReservedItem(product_id=1, quantity=2)],
            ),
        )

        parsed = InventoryReserved.model_validate_json(event.model_dump_json())

        assert parsed == event
        assert parsed.event_type == "inventory.reserved"

    def test_failed_roundtrip(self) -> None:
        event = InventoryFailed(
            aggregate_id=uuid4(),
            payload=InventoryFailedPayload(reason="out_of_stock"),
        )

        parsed = InventoryFailed.model_validate_json(event.model_dump_json())

        assert parsed == event
        assert parsed.event_type == "inventory.failed"
        assert parsed.payload.reason == "out_of_stock"
        assert parsed.payload.details is None
