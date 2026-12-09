"""Unit-тесты BaseKafkaConsumer._handle_one через mock consumer/producer."""

from typing import ClassVar
from unittest.mock import AsyncMock

import pytest
from aiokafka import ConsumerRecord
from pydantic import BaseModel
from shared_kafka import BaseKafkaConsumer, DlqMessage
from shared_kafka.errors import DlpPublishError


class _Event(BaseModel):
    id: int


class _Consumer(BaseKafkaConsumer[_Event]):
    topic: ClassVar[str] = "events"
    group_id: ClassVar[str] = "test-group"
    event_model: ClassVar[type[BaseModel]] = _Event
    max_retries: ClassVar[int] = 3
    base_delay: ClassVar[float] = 0.0  # без задержек в тестах

    def __init__(self, *, fail_times: int = 0) -> None:
        super().__init__("kafka:9092")
        self.fail_times = fail_times
        self.calls = 0

    async def handle(self, event: _Event) -> None:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("temporary failure")


def _make_msg(value: bytes, offset: int = 0) -> ConsumerRecord:
    return ConsumerRecord(
        topic="events",
        partition=0,
        offset=offset,
        timestamp=0,
        timestamp_type=0,
        key=b"key-1",
        value=value,
        headers=[],
        checksum=None,
        serialized_key_size=len(b"key-1"),
        serialized_value_size=len(value),
    )


def _wire_mocks(c: _Consumer) -> tuple[AsyncMock, AsyncMock]:
    consumer = AsyncMock()
    consumer.commit = AsyncMock()
    producer = AsyncMock()
    producer.publish = AsyncMock()
    c._consumer = consumer
    c._producer = producer
    return consumer, producer


async def test_success_commits() -> None:
    c = _Consumer()
    consumer, producer = _wire_mocks(c)

    await c._handle_one(_make_msg(b'{"id":1}'))

    assert c.calls == 1
    consumer.commit.assert_awaited_once()
    producer.publish.assert_not_awaited()


async def test_invalid_payload_goes_to_dlq_immediately() -> None:
    c = _Consumer()
    consumer, producer = _wire_mocks(c)

    await c._handle_one(_make_msg(b"not-json"))

    assert c.calls == 0
    consumer.commit.assert_awaited_once()
    producer.publish.assert_awaited_once()
    dlq: DlqMessage = producer.publish.await_args.args[1]
    assert dlq.original_topic == "events"
    assert dlq.attempts == 0
    assert "validation" in dlq.error_type.lower() or "Validation" in dlq.error_type


async def test_retry_then_success() -> None:
    c = _Consumer(fail_times=2)
    consumer, producer = _wire_mocks(c)

    await c._handle_one(_make_msg(b'{"id":1}'))

    assert c.calls == 3
    consumer.commit.assert_awaited_once()
    producer.publish.assert_not_awaited()


async def test_exhausted_retries_goes_to_dlq() -> None:
    c = _Consumer(fail_times=99)
    consumer, producer = _wire_mocks(c)

    await c._handle_one(_make_msg(b'{"id":1}'))

    assert c.calls == c.max_retries
    consumer.commit.assert_awaited_once()
    producer.publish.assert_awaited_once()
    dlq: DlqMessage = producer.publish.await_args.args[1]
    assert dlq.attempts == c.max_retries
    assert dlq.error_type == "RuntimeError"


async def test_dlq_failure_raises_and_does_not_commit() -> None:
    c = _Consumer(fail_times=99)
    consumer, producer = _wire_mocks(c)
    producer.publish.side_effect = RuntimeError("kafka down")

    with pytest.raises(DlpPublishError):
        await c._handle_one(_make_msg(b'{"id":1}'))

    consumer.commit.assert_not_awaited()
