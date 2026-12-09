"""Тонкая обёртка над AIOKafkaProducer.

Задачи:
  - гарантировать acks=all и enable_idempotence (at-least-once без дублей
    на уровне брокера);
  - сериализовать Pydantic-модели в JSON;
  - жить в lifespan-менеджере сервиса (start/stop).
"""

import structlog
from aiokafka import AIOKafkaProducer
from pydantic import BaseModel

logger = structlog.get_logger(__name__)


class KafkaProducer:
    def __init__(self, brokers: str) -> None:
        self._brokers = brokers
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        if self._producer is not None:
            return
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._brokers,
            acks="all",
            enable_idempotence=True,
            linger_ms=10,  # небольшая задержка — лучше батчинг
            compression_type="gzip",
        )
        await self._producer.start()
        logger.info("kafka.producer.started", brokers=self._brokers)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
            logger.info("kafka.producer.stopped")

    async def publish(self, topic: str, event: BaseModel, key: str) -> None:
        """Опубликовать событие и дождаться подтверждения от брокера.

        send_and_wait (а не send) — потому что нам важна гарантия:
        если брокер не подтвердил, вызывающий код должен узнать об этом.
        Для outbox-relay это значит «не помечать published_at».
        """
        if self._producer is None:
            raise RuntimeError("KafkaProducer not started")
        await self._producer.send_and_wait(
            topic,
            value=event.model_dump_json().encode("utf-8"),
            key=key.encode("utf-8"),
        )
        logger.debug("kafka.produced", topic=topic, key=key, event_type=type(event).__name__)

    async def __aenter__(self) -> "KafkaProducer":
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()
