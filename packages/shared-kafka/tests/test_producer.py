"""Unit-тесты KafkaProducer через mock AIOKafkaProducer."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import BaseModel
from shared_kafka import KafkaProducer


class _Event(BaseModel):
    id: int
    name: str


@pytest.fixture
def fake_aioproducer(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    fake = AsyncMock()
    fake.start = AsyncMock()
    fake.stop = AsyncMock()
    fake.send_and_wait = AsyncMock()
    monkeypatch.setattr(
        "shared_kafka.producer.AIOKafkaProducer",
        MagicMock(return_value=fake),
    )
    return fake


async def test_start_stop(fake_aioproducer: AsyncMock) -> None:
    p = KafkaProducer("kafka:9092")
    await p.start()
    await p.start()  # повторный start идемпотентен
    await p.stop()
    fake_aioproducer.start.assert_awaited_once()
    fake_aioproducer.stop.assert_awaited_once()


async def test_publish_serializes_pydantic(fake_aioproducer: AsyncMock) -> None:
    p = KafkaProducer("kafka:9092")
    await p.start()

    await p.publish("orders", _Event(id=1, name="x"), key="order-1")

    fake_aioproducer.send_and_wait.assert_awaited_once()
    args, kwargs = fake_aioproducer.send_and_wait.call_args
    assert args[0] == "orders"
    assert kwargs["key"] == b"order-1"
    assert b'"id":1' in kwargs["value"]
    assert b'"name":"x"' in kwargs["value"]

    await p.stop()


async def test_publish_without_start_raises() -> None:
    p = KafkaProducer("kafka:9092")
    with pytest.raises(RuntimeError, match="not started"):
        await p.publish("t", _Event(id=1, name="x"), key="k")
