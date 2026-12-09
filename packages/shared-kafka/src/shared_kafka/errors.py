"""Исключения библиотеки."""


class KafkaError(Exception):
    """Базовая ошибка shared-kafka."""


class PoisonMessage(KafkaError):
    """Сообщение не удалось обработать после всех retry."""


class DlpPublishError(KafkaError):
    """Не удалось опубликовать сообщение в DLQ. Считаем это критическим —
    consumer не коммитит offset и падает, чтобы не потерять данные.
    """
