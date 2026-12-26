"""Пакет уведомлений и доменных событий (Telegram + событийный хук под Этап 2)."""

from app.notifications.events import RobotSignalEvent, SignalPublisher, SignalSubscriber
from app.notifications.telegram import (
    TELEGRAM_API_BASE_URL,
    TelegramDeliveryCallback,
    TelegramNotifier,
    TelegramSendResult,
    build_signal_inline_keyboard,
    format_signal_html,
)

__all__ = [
    "TELEGRAM_API_BASE_URL",
    "RobotSignalEvent",
    "SignalPublisher",
    "SignalSubscriber",
    "TelegramDeliveryCallback",
    "TelegramNotifier",
    "TelegramSendResult",
    "build_signal_inline_keyboard",
    "format_signal_html",
]
