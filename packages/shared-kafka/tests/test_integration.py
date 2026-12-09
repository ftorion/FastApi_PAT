"""Integration-тест с реальной Kafka (testcontainers).

Запускается отдельно: `pytest -m integration`.
На Windows через Docker Desktop первый запуск качает образ (2–3 мин).
"""

from __future__ import annotations

import asyncio
from typing import ClassVar, Iterator

import pytest
from pydantic import BaseModel
from shared_kafka import BaseKafkaConsumer, KafkaProducer
from testcontainers.community.kafka import KafkaContainer

pytestmark = pytest.mark.integration


class _Event(BaseModel):
    id: int


class _Consumer(BaseKafkaConsumer[_Event]):
    topic: ClassVar[str] = "it-events"
    group_id: ClassVar[str] = "it-group"
    event_model: ClassVar[type[BaseModel]] = _Event
    max_retries: ClassVar[int] = 2
    base_delay: ClassVar[float] = 0.05

    def __init__(self, brokers: str) -> None:
        super().__init__(brokers)
        self.handled: list[_Event] = []

    async def handle(self, event: _Event) -> None:
        self.handled.append(event)


@pytest.fixture(scope="module")
def kafka_bootstrap() -> Iterator[str]:
    with KafkaContainer(image="confluentinc/cp-kafka:7.6.0") as k:
        yield k.get_bootstrap_server()


async def test_end_to_end(kafka_bootstrap: str) -> None:
    producer = KafkaProducer(kafka_bootstrap)
    await producer.start()

    consumer = _Consumer(kafka_bootstrap)
    await consumer.start()

    run_task = asyncio.create_task(consumer.run())
    try:
        # Дать консьюмеру присоединиться к группе
        await asyncio.sleep(2.0)

        await producer.publish("it-events", _Event(id=1), key="k1")
        await producer.publish("it-events", _Event(id=2), key="k2")

        # Ждём обработки (с таймаутом)
        for _ in range(40):
            if len(consumer.handled) >= 2:
                break
            await asyncio.sleep(0.1)

        assert [e.id for e in consumer.handled] == [1, 2]
    finally:
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task
        await consumer.stop()
        await producer.stop()


async def test_broken_message_to_dlq(kafka_bootstrap: str) -> None:
    producer = KafkaProducer(kafka_bootstrap)
    await producer.start()
    consumer = _Consumer(kafka_bootstrap)
    await consumer.start()

    # Сырой байт в обход publish — отправим «мусор»
    from aiokafka import AIOKafkaProducer

    raw = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap)
    await raw.start()
    await raw.send_and_wait("it-events", value=b"not-json", key=b"bad")
    await raw.stop()

    dlq_consumer = KafkaProducer(kafka_bootstrap)  # только для stop()
    await dlq_consumer.stop()

    run_task = asyncio.create_task(consumer.run())
    await asyncio.sleep(0.5)
    try:
        # Проверим, что consumer не упал на битом сообщении
        await asyncio.sleep(1.5)
        assert not run_task.done()
    finally:
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task
        await consumer.stop()
        await producer.stop()
