"""Базовый consumer. Наследники реализуют `handle(event)`.

Гарантии:
  - manual commit: offset коммитится только после успешной обработки
    (at-least-once — событие может прийти повторно при сбое после
    handle, но до commit; поэтому handle должен быть идемпотентным);
  - retry с экспоненциальной задержкой, затем — в DLQ;
  - битый JSON — сразу в DLQ, без retry (бесполезно);
  - фейл отправки в DLQ — критическая ошибка: offset не коммитится,
    consumer падает (пусть k8s/compose перезапустит).
"""

import asyncio
from abc import ABC, abstractmethod
from typing import ClassVar, Generic, TypeVar

import structlog
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from aiokafka.errors import KafkaError as AioKafkaError
from pydantic import BaseModel, ValidationError

from shared_kafka.dlq import DlqMessage
from shared_kafka.errors import DlpPublishError
from shared_kafka.producer import KafkaProducer

TEvent = TypeVar("TEvent", bound=BaseModel)

logger = structlog.get_logger(__name__)


class BaseKafkaConsumer(ABC, Generic[TEvent]):
    # Наследник обязан определить:
    topic: ClassVar[str]
    group_id: ClassVar[str]
    event_model: ClassVar[type[BaseModel]]

    # Настраиваемое поведение:
    dlq_topic: ClassVar[str] = "dead_letter_queue"
    max_retries: ClassVar[int] = 5
    base_delay: ClassVar[float] = 0.1  # секунды; в проде лучше 1.0

    def __init__(self, brokers: str) -> None:
        self._brokers = brokers
        self._consumer: AIOKafkaConsumer | None = None
        self._producer: KafkaProducer | None = None

    # ── жизненный цикл ─────────────────────────────────────────
    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self._brokers,
            group_id=self.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await self._consumer.start()
        self._producer = KafkaProducer(self._brokers)
        await self._producer.start()
        logger.info(
            "kafka.consumer.started",
            topic=self.topic,
            group_id=self.group_id,
        )

    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
        logger.info("kafka.consumer.stopped", topic=self.topic)

    # ── основной цикл ─────────────────────────────────────────
    async def run(self) -> None:
        """Бесконечный цикл. Останавливается через task.cancel()."""
        if self._consumer is None:
            raise RuntimeError("call start() before run()")
        try:
            async for msg in self._consumer:
                await self._handle_one(msg)
        finally:
            await self.stop()

    # ── обработка одного сообщения ────────────────────────────
    async def _handle_one(self, msg: ConsumerRecord) -> None:
        assert self._consumer is not None
        assert self._producer is not None

        # 1. Десериализация. Битый payload — сразу в DLQ, без retry.
        try:
            event = self.event_model.model_validate_json(msg.value)
        except ValidationError as e:
            logger.warning(
                "kafka.message.invalid",
                topic=self.topic,
                offset=msg.offset,
                error=str(e),
            )
            await self._to_dlq(msg, e, attempts=0)
            await self._consumer.commit()
            return

        # 2. Retry + handle.
        last_error: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                await self.handle(event)  # type: ignore[arg-type]
                await self._consumer.commit()
                logger.debug(
                    "kafka.message.processed",
                    topic=self.topic,
                    offset=msg.offset,
                    attempts=attempt,
                )
                return
            except asyncio.CancelledError:
                raise  # shutdown — не retry
            except Exception as e:
                last_error = e
                logger.warning(
                    "kafka.message.handle_failed",
                    topic=self.topic,
                    offset=msg.offset,
                    attempt=attempt,
                    max_retries=self.max_retries,
                    error=str(e),
                )
                if attempt < self.max_retries:
                    await asyncio.sleep(self.base_delay * (2 ** (attempt - 1)))

        # 3. Исчерпали retry — в DLQ. Фейл DLQ = критическая ошибка.
        assert last_error is not None
        await self._to_dlq(msg, last_error, attempts=self.max_retries)
        await self._consumer.commit()

    async def _to_dlq(
        self,
        msg: ConsumerRecord,
        error: Exception,
        attempts: int,
    ) -> None:
        assert self._producer is not None

        try:
            original_value = msg.value.decode("utf-8")
        except UnicodeDecodeError:
            original_value = repr(msg.value)

        dlq = DlqMessage(
            original_topic=self.topic,
            original_key=msg.key.decode("utf-8") if msg.key else None,
            original_value=original_value,
            original_partition=msg.partition,
            original_offset=msg.offset,
            error_type=type(error).__name__,
            error_message=str(error)[:2000],
            attempts=attempts,
        )

        key = dlq.original_key or "unknown"
        try:
            await self._producer.publish(self.dlq_topic, dlq, key=key)
        except (AioKafkaError, Exception) as e:
            # Не коммитим offset — consumer упадёт, перезапустится,
            # сообщение не потеряется. Лучше «залипнуть» на одном
            # сообщении, чем молча потерять заказ.
            logger.critical(
                "kafka.dlq.publish_failed",
                topic=self.topic,
                offset=msg.offset,
                error=str(e),
            )
            raise DlpPublishError(f"failed to publish to DLQ: {e}") from e

        logger.warning(
            "kafka.message.to_dlq",
            topic=self.topic,
            offset=msg.offset,
            attempts=attempts,
            error_type=type(error).__name__,
        )

    # ── точка расширения ──────────────────────────────────────
    @abstractmethod
    async def handle(self, event: TEvent) -> None:
        """Обработать событие. Должен быть идемпотентным.

        Может бросить исключение — тогда consumer сделает retry.
        Если после всех retry исключение не ушло — событие попадёт в DLQ.
        """
        ...
