"""Доменная модель события сигнала и асинхронная шина подписчиков."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

from loguru import logger

from app.detector.models import DetectionMode, DetectionResult

# Асинхронный обработчик доменного события обнаружения BUY-робота
SignalSubscriber = Callable[["RobotSignalEvent"], Awaitable[None]]


@dataclass(slots=True, frozen=True)
class RobotSignalEvent:
    """Доменное событие обнаружения BUY-робота на Bitget Spot, публикуемое после сохранения в БД."""

    signal_id: int
    detection: DetectionResult
    created_at: datetime

    @property
    def symbol(self) -> str:
        """Возвращает тикер пары, по которой сработал детектор (например, `MTXUSDT`)."""
        return self.detection.symbol

    @property
    def detector_mode(self) -> DetectionMode:
        """Возвращает режим детекции, сформировавший сигнал (`"periodic"`)."""
        return self.detection.detector_mode


class SignalPublisher:
    """Асинхронная шина событий для доставки `RobotSignalEvent` всем подписчикам."""

    def __init__(self) -> None:
        """Инициализирует пустой реестр асинхронных подписчиков."""
        self._subscribers: list[tuple[str, SignalSubscriber]] = []

    @property
    def subscriber_count(self) -> int:
        """Возвращает число зарегистрированных подписчиков."""
        return len(self._subscribers)

    @property
    def subscriber_names(self) -> list[str]:
        """Возвращает имена зарегистрированных подписчиков в порядке подписки."""
        return [name for name, _ in self._subscribers]

    def subscribe(self, subscriber: SignalSubscriber, *, name: str | None = None) -> None:
        """Регистрирует асинхронный обработчик событий `RobotSignalEvent`."""
        if any(existing is subscriber for _, existing in self._subscribers):
            return

        resolved_name = name or getattr(subscriber, "__qualname__", None) or repr(subscriber)
        self._subscribers.append((resolved_name, subscriber))

    def unsubscribe(self, subscriber: SignalSubscriber) -> bool:
        """Удаляет ранее зарегистрированного подписчика из шины."""
        for idx, (_, existing) in enumerate(self._subscribers):
            if existing is subscriber:
                self._subscribers.pop(idx)
                return True
        return False

    async def publish(self, event: RobotSignalEvent) -> dict[str, Exception | None]:
        """Параллельно уведомляет всех подписчиков о новом сигнале с изоляцией ошибок."""
        if not self._subscribers:
            return {}

        snapshot = list(self._subscribers)
        raw_results = await asyncio.gather(
            *(self._invoke_subscriber(name, handler, event) for name, handler in snapshot),
            return_exceptions=False,
        )
        return dict(raw_results)

    @staticmethod
    async def _invoke_subscriber(
        name: str,
        handler: SignalSubscriber,
        event: RobotSignalEvent,
    ) -> tuple[str, Exception | None]:
        """Безопасно вызывает одного подписчика, перехватывая любые прикладные исключения."""
        try:
            await handler(event)
            return name, None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "Ошибка в подписчике событий '{name}' для сигнала #{signal_id} ({symbol}): {err}",
                name=name,
                signal_id=event.signal_id,
                symbol=event.symbol,
                err=exc,
            )
            return name, exc
