"""Telegram-уведомления: HTML-карточка сигнала Bitget Spot, inline-кнопки и троттлинг."""

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from html import escape as html_escape
from typing import Any

import aiohttp
from loguru import logger

from app.core.formatting import (
    build_bitget_spot_url,
    format_datetime,
    format_duration,
    format_percent,
    format_price,
    format_timestamp_ms,
    format_usd,
)
from app.db.models import DetectorSettingsSchema
from app.detector.models import DetectionResult
from app.detector.sessions import ActiveRobotSession
from app.notifications.events import RobotSignalEvent

TELEGRAM_API_BASE_URL = "https://api.telegram.org"

_MODE_LABELS: dict[str, str] = {
    "periodic": "Periodic",
}

TelegramDeliveryCallback = Callable[[int, bool, str | None], Awaitable[None]]
TelegramMessageRefCallback = Callable[[int, int, str], Awaitable[None]]


@dataclass(slots=True, frozen=True)
class TelegramSendResult:
    """Результат одной попытки доставки или редактирования сообщения через Telegram Bot API."""

    ok: bool
    error: str | None = None
    status_code: int | None = None
    message_id: int | None = None
    chat_id: str | None = None
    edit_permanent_failure: bool = False


def format_signal_html(
    detection: DetectionResult,
    *,
    tz_name: str = "Europe/Moscow",
) -> str:
    """Форматирует HTML-карточку сигнала обнаруженного BUY-робота на Bitget Spot.

    Args:
        detection: Итоговый результат детектора `DetectionResult`.
        tz_name: IANA-имя часового пояса для отображения времени обнаружения.

    Returns:
        Готовый HTML-текст для отправки с `parse_mode="HTML"`.
    """
    symbol_safe = html_escape(detection.symbol.upper())
    mode_label = _MODE_LABELS.get(detection.detector_mode, "Periodic")

    if detection.period_sec is not None:
        period_str = f"~{detection.period_sec:.2f}s"
        if detection.period_std_sec is not None:
            period_str = f"{period_str} (±{detection.period_std_sec:.2f}s)"
        rhythm_line = f"⏱ Период: <code>{period_str}</code>"
    else:
        rhythm_line = "⏱ Период: <code>—</code>"

    duration_str = format_duration(detection.duration_sec, decimals=1)
    slice_min_str = format_usd(detection.slice_min_usd)
    slice_max_str = format_usd(detection.slice_max_usd)
    slice_avg_str = format_usd(detection.slice_avg_usd)
    total_str = format_usd(detection.total_usd)
    buy_ratio_str = format_percent(detection.buy_ratio_pct, decimals=0)
    price_str = format_price(detection.price_detect)
    price_change_str = format_percent(detection.price_change_pct, signed=True, decimals=2)

    vol_24h_str = (
        format_usd(detection.volume_24h_usd, compact=True) if detection.volume_24h_usd > 0 else "—"
    )
    baseline_str = f"{detection.baseline_tpm:.1f} сд/мин"
    detected_time_str = format_timestamp_ms(
        detection.detected_at_ms,
        tz_name=tz_name,
        include_date=False,
        include_ms=False,
        include_tz_label=True,
    )

    lines = [
        f"🤖 <b>BUY ROBOT · {symbol_safe}</b> [{mode_label}] · Bitget Spot",
        "",
        rhythm_line,
        f"🎯 Удары: <code>{detection.ticks_count} шт. за {duration_str}</code>",
        f"💵 Размер: <code>{slice_min_str} – {slice_max_str} (ср. {slice_avg_str})</code>",
        f"💰 Серия: <code>{total_str} (BUY {buy_ratio_str})</code>",
        f"📈 Цена: <code>{price_str} ({price_change_str} за серию)</code>",
        f"📊 24h объём: <code>{vol_24h_str}</code>  |  Фон: <code>{baseline_str}</code>",
        f"🕒 Время: <code>{html_escape(detected_time_str)}</code>",
    ]
    return "\n".join(lines)


def format_session_html(
    session: ActiveRobotSession,
    *,
    tz_name: str = "Europe/Moscow",
) -> str:
    """Форматирует обновляемую HTML-карточку активной или завершённой сессии BUY-робота."""
    symbol_safe = html_escape(session.symbol.upper())
    mode_label = _MODE_LABELS.get(session.detector_mode, "Periodic")
    duration_str = format_duration(session.session_duration_sec, decimals=0)

    if session.status == "active":
        header = (
            f"🟢 <b>BUY ROBOT · {symbol_safe}</b> [{mode_label}] · <b>АКТИВЕН ({duration_str})</b>"
        )
    else:
        header = (
            f"🏁 <b>BUY ROBOT · {symbol_safe}</b> [{mode_label}] · <b>ЗАВЕРШЁН ({duration_str})</b>"
        )

    if session.period_sec is not None:
        period_str = f"~{session.period_sec:.2f}s"
        if session.period_std_sec is not None:
            period_str = f"{period_str} (±{session.period_std_sec:.2f}s)"
        rhythm_line = f"⏱ Период: <code>{period_str}</code>"
    else:
        rhythm_line = "⏱ Период: <code>—</code>"

    start_dur_str = format_duration(session.start_duration_sec, decimals=1)
    start_total_str = format_usd(session.start_total_usd)
    sess_total_str = format_usd(session.session_total_usd)
    sess_avg_str = format_usd(session.session_slice_avg_usd)
    buy_ratio_str = format_percent(session.session_buy_ratio_pct, decimals=0)

    price_start_str = format_price(session.price_start)
    price_last_str = format_price(session.price_last)
    price_chg_str = format_percent(session.session_price_change_pct, signed=True, decimals=2)
    peak_chg_str = format_percent(session.price_max_change_pct, signed=True, decimals=2)

    vol_24h_str = (
        format_usd(session.volume_24h_usd, compact=True) if session.volume_24h_usd > 0 else "—"
    )
    baseline_str = f"{session.baseline_tpm:.1f} сд/мин"

    start_time_str = format_timestamp_ms(
        session.started_at_ms,
        tz_name=tz_name,
        include_date=False,
        include_ms=False,
        include_tz_label=False,
    )
    last_time_str = format_timestamp_ms(
        session.last_hit_at_ms,
        tz_name=tz_name,
        include_date=False,
        include_ms=False,
        include_tz_label=True,
    )
    time_line = (
        f"🕒 Старт: <code>{html_escape(start_time_str)}</code> · "
        f"посл. удар: <code>{html_escape(last_time_str)}</code>"
    )

    lines = [
        header,
        "🏦 Рынок: <b>Bitget Spot</b>",
        "",
        rhythm_line,
        (
            f"📊 Сессия: <code>{session.session_ticks_count} уд. · {sess_total_str} "
            f"(ср. {sess_avg_str}, BUY {buy_ratio_str})</code>"
        ),
        (
            f"🎯 Старт: <code>{session.start_ticks_count} уд. за {start_dur_str} "
            f"({start_total_str})</code>"
        ),
        (
            f"📈 Цена: <code>{price_start_str} → {price_last_str} "
            f"({price_chg_str}, пик {peak_chg_str})</code>"
        ),
        f"📊 24h объём: <code>{vol_24h_str}</code>  |  Фон: <code>{baseline_str}</code>",
        time_line,
    ]
    return "\n".join(lines)


def build_signal_inline_keyboard(
    symbol: str,
    *,
    signal_id: int | None = None,
    public_base_url: str = "",
) -> dict[str, Any]:
    """Собирает inline-клавиатуру Telegram со ссылками на Bitget Spot и веб-интерфейс."""
    rows: list[list[dict[str, str]]] = [
        [{"text": "Bitget Spot", "url": build_bitget_spot_url(symbol)}],
    ]
    clean_base_url = public_base_url.strip().rstrip("/")
    if clean_base_url:
        screener_url = (
            f"{clean_base_url}/signals/{signal_id}"
            if signal_id is not None
            else f"{clean_base_url}/"
        )
        rows.append([{"text": "Открыть в скринере", "url": screener_url}])

    return {"inline_keyboard": rows}


def _sanitize_error_text(raw_text: str, *, bot_token: str) -> str:
    """Удаляет токен бота из текста ошибки перед записью в БД или логи."""
    cleaned = raw_text.replace(bot_token, "***") if bot_token else raw_text
    cleaned = cleaned.strip()
    if len(cleaned) > 500:
        return f"{cleaned[:497]}..."
    return cleaned


class TelegramNotifier:
    """Асинхронный отправитель уведомлений в Telegram с очередью, троттлингом и 429-ретраями."""

    def __init__(
        self,
        *,
        settings: DetectorSettingsSchema | None = None,
        tz_name: str = "Europe/Moscow",
        public_base_url: str = "",
        on_delivery_status: TelegramDeliveryCallback | None = None,
        on_message_sent: TelegramMessageRefCallback | None = None,
        api_base_url: str = TELEGRAM_API_BASE_URL,
        session: aiohttp.ClientSession | None = None,
        min_interval_sec: float = 1.05,
        max_queue_size: int = 200,
        max_retries: int = 3,
        max_retry_after_sec: float = 60.0,
        timeout_sec: float = 15.0,
    ) -> None:
        """Инициализирует сервис отправки Telegram-уведомлений."""
        self._settings = settings or DetectorSettingsSchema()
        self._tz_name = tz_name
        self._public_base_url = public_base_url.strip().rstrip("/")
        self._on_delivery_status = on_delivery_status
        self._on_message_sent = on_message_sent
        self._api_base_url = api_base_url.rstrip("/")
        self._session = session
        self._owns_session = session is None
        self._min_interval_sec = max(0.0, min_interval_sec)
        self._max_retries = max(1, max_retries)
        self._max_retry_after_sec = max(0.0, max_retry_after_sec)
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)

        self._queue: asyncio.Queue[RobotSignalEvent] = asyncio.Queue(maxsize=max(1, max_queue_size))
        self._pending_edits: dict[int, ActiveRobotSession] = {}
        self._work_event = asyncio.Event()
        self._consumer_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._last_send_monotonic: float = 0.0
        self._send_lock = asyncio.Lock()

    @property
    def queue_size(self) -> int:
        """Возвращает текущее число событий в очереди на отправку и редактирование."""
        return self._queue.qsize() + len(self._pending_edits)

    @property
    def is_running(self) -> bool:
        """Показывает, запущен ли фоновый обработчик очереди Telegram."""
        return self._consumer_task is not None and not self._consumer_task.done()

    def update_settings(self, new_settings: DetectorSettingsSchema) -> None:
        """Обновляет настройки Telegram на лету (токен, chat_id, thread_id, флаг включения)."""
        self._settings = new_settings

    def start(self) -> None:
        """Запускает фоновую задачу последовательной отправки уведомлений из очереди."""
        if self.is_running:
            return
        self._stop_event.clear()
        self._consumer_task = asyncio.create_task(
            self._consumer_loop(),
            name="telegram-notifier-consumer",
        )

    async def stop(self, *, drain_timeout_sec: float = 5.0) -> None:
        """Останавливает фоновую отправку, дожидаясь обработки очереди, и закрывает HTTP-сессию."""
        self._stop_event.set()
        task = self._consumer_task
        if task is not None and not task.done():
            self._work_event.set()
            try:
                await asyncio.wait_for(self._queue.join(), timeout=max(0.0, drain_timeout_sec))
            except TimeoutError:
                logger.warning(
                    "TelegramNotifier: не успели доотправить {count} сообщений за {timeout:.1f}с.",
                    count=self._queue.qsize(),
                    timeout=drain_timeout_sec,
                )

            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._consumer_task = None
        self._pending_edits.clear()

        await self.close()

    async def close(self) -> None:
        """Закрывает внутреннюю HTTP-сессию, если она была создана самим экземпляром."""
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    async def handle_event(self, event: RobotSignalEvent) -> None:
        """Принимает событие от `SignalPublisher` и ставит его в очередь отправки Telegram."""
        settings = self._settings
        if not settings.telegram_enabled:
            return

        if not settings.telegram_bot_token or not settings.telegram_chat_id:
            await self._report_delivery(
                event.signal_id,
                sent=False,
                error="Telegram включён, но не задан bot_token или chat_id.",
            )
            return

        if not self.is_running:
            await self._deliver_event(event)
            return

        try:
            self._queue.put_nowait(event)
            self._work_event.set()
        except asyncio.QueueFull:
            err = "Очередь отправки Telegram переполнена — уведомление пропущено."
            logger.warning(
                "TelegramNotifier: очередь переполнена, пропускаем сигнал #{signal_id} ({symbol}).",
                signal_id=event.signal_id,
                symbol=event.symbol,
            )
            await self._report_delivery(event.signal_id, sent=False, error=err)

    async def enqueue_session_edit(self, session: ActiveRobotSession) -> None:
        """Ставит тихое редактирование карточки сессии в коалесцирующую очередь."""
        cfg = self._settings
        if not cfg.telegram_enabled or not cfg.session_telegram_edit_enabled:
            return
        if not cfg.telegram_bot_token or session.telegram_edit_disabled:
            return
        if session.telegram_message_id is None or not session.telegram_chat_id:
            return

        if not self.is_running:
            await self.edit_session_message(session)
            return

        self._pending_edits[session.signal_id] = session
        self._work_event.set()

    async def edit_session_message(self, session: ActiveRobotSession) -> TelegramSendResult:
        """Выполняет тихое обновление карточки сессии в Telegram через `editMessageText`."""
        cfg = self._settings
        if (
            not cfg.telegram_bot_token
            or session.telegram_message_id is None
            or not session.telegram_chat_id
        ):
            return TelegramSendResult(ok=False, error="Нет message_id или bot_token для edit.")

        html_text = format_session_html(session, tz_name=self._tz_name)
        reply_markup = build_signal_inline_keyboard(
            session.symbol,
            signal_id=session.signal_id,
            public_base_url=self._public_base_url,
        )
        result = await self._edit_html_message(
            bot_token=cfg.telegram_bot_token,
            chat_id=session.telegram_chat_id,
            message_id=session.telegram_message_id,
            text=html_text,
            reply_markup=reply_markup,
        )
        if result.edit_permanent_failure:
            session.telegram_edit_disabled = True
        if not result.ok:
            logger.debug(
                "Telegram editMessageText для сигнала #{signal_id} ({symbol}): {err}",
                signal_id=session.signal_id,
                symbol=session.symbol,
                err=result.error,
            )
        return result

    async def send_test_message(
        self,
        settings: DetectorSettingsSchema | None = None,
    ) -> TelegramSendResult:
        """Отправляет тестовое HTML-сообщение для проверки токена, чата и топика."""
        cfg = settings or self._settings
        if not cfg.telegram_bot_token or not cfg.telegram_chat_id:
            return TelegramSendResult(
                ok=False,
                error="Укажите Bot Token и Chat ID перед отправкой тестового сообщения.",
            )

        now_str = format_datetime(
            datetime.now(UTC),
            tz_name=self._tz_name,
            include_date=True,
            include_ms=False,
            include_tz_label=True,
        )
        modes_label = "Periodic" if cfg.periodic_enabled else "Выключен"

        text = "\n".join(
            [
                "✅ <b>Bitget Spot Robot Detector — тестовое сообщение</b>",
                "",
                "🏦 Рынок: <code>Bitget Spot (USDT)</code>",
                f"📡 Режим детекции: <code>{modes_label}</code>",
                f"🕒 Время сервера: <code>{html_escape(now_str)}</code>",
                "",
                "Связь с Telegram Bot API работает штатно.",
            ]
        )

        reply_markup: dict[str, Any] | None = None
        if self._public_base_url:
            reply_markup = {
                "inline_keyboard": [
                    [{"text": "Открыть скринер", "url": f"{self._public_base_url}/"}]
                ]
            }

        return await self._send_html_message(
            bot_token=cfg.telegram_bot_token,
            chat_id=cfg.telegram_chat_id,
            thread_id=cfg.telegram_thread_id,
            text=text,
            reply_markup=reply_markup,
        )

    async def send_raw_html(self, text: str) -> TelegramSendResult:
        """Отправляет произвольное HTML-уведомление (например, о сделке автоторговли)."""
        cfg = self._settings
        if not cfg.telegram_enabled or not cfg.telegram_bot_token or not cfg.telegram_chat_id:
            return TelegramSendResult(ok=False, error="Telegram отключён или не настроен.")
        return await self._send_html_message(
            bot_token=cfg.telegram_bot_token,
            chat_id=cfg.telegram_chat_id,
            thread_id=cfg.telegram_thread_id,
            text=text,
            reply_markup=None,
        )

    async def _consumer_loop(self) -> None:
        """Фоновый цикл отправки стартовых сигналов (приоритет 1) и тихих правок (приоритет 2)."""
        while True:
            if not self._queue.empty():
                event = self._queue.get_nowait()
                try:
                    await self._deliver_event(event)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    logger.exception(
                        "TelegramNotifier: непредвиденная ошибка обработки сигнала #{sid}: {err}",
                        sid=event.signal_id,
                        err=exc,
                    )
                finally:
                    self._queue.task_done()
                continue

            if self._pending_edits:
                next_signal_id = next(iter(self._pending_edits))
                session = self._pending_edits.pop(next_signal_id)
                try:
                    await self.edit_session_message(session)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "TelegramNotifier: сбой editMessageText для сигнала #{sid}: {err}",
                        sid=session.signal_id,
                        err=exc,
                    )
                continue

            self._work_event.clear()
            if self._queue.empty() and not self._pending_edits:
                await self._work_event.wait()

    async def _deliver_event(self, event: RobotSignalEvent) -> None:
        """Форматирует карточку, отправляет её в Telegram и фиксирует статус доставки."""
        cfg = self._settings
        if not cfg.telegram_enabled:
            return

        if not cfg.telegram_bot_token or not cfg.telegram_chat_id:
            await self._report_delivery(
                event.signal_id,
                sent=False,
                error="Telegram включён, но не задан bot_token или chat_id.",
            )
            return

        html_text = format_signal_html(event.detection, tz_name=self._tz_name)
        reply_markup = build_signal_inline_keyboard(
            event.symbol,
            signal_id=event.signal_id,
            public_base_url=self._public_base_url,
        )

        result = await self._send_html_message(
            bot_token=cfg.telegram_bot_token,
            chat_id=cfg.telegram_chat_id,
            thread_id=cfg.telegram_thread_id,
            text=html_text,
            reply_markup=reply_markup,
        )

        if result.ok:
            logger.info(
                "Telegram: отправлен сигнал #{signal_id} {symbol} [{mode}].",
                signal_id=event.signal_id,
                symbol=event.symbol,
                mode=event.detector_mode,
            )
            await self._report_delivery(event.signal_id, sent=True, error=None)
            if result.message_id is not None and result.chat_id:
                await self._report_message_ref(
                    event.signal_id,
                    message_id=result.message_id,
                    chat_id=result.chat_id,
                )
        else:
            logger.warning(
                "Telegram: ошибка отправки сигнала #{signal_id} ({symbol}): {err}",
                signal_id=event.signal_id,
                symbol=event.symbol,
                err=result.error,
            )
            await self._report_delivery(
                event.signal_id,
                sent=False,
                error=result.error or "Неизвестная ошибка Telegram API.",
            )

    async def _report_delivery(
        self,
        signal_id: int,
        *,
        sent: bool,
        error: str | None,
    ) -> None:
        """Передаёт результат доставки в коллбэк обновления БД."""
        if self._on_delivery_status is None:
            return
        try:
            await self._on_delivery_status(signal_id, sent, error)
        except Exception:  # noqa: BLE001
            logger.exception(
                "TelegramNotifier: не удалось сохранить статус доставки для сигнала #{signal_id}.",
                signal_id=signal_id,
            )

    async def _report_message_ref(
        self,
        signal_id: int,
        *,
        message_id: int,
        chat_id: str,
    ) -> None:
        """Передаёт ID отправленного сообщения Telegram в коллбэк воркера/БД."""
        if self._on_message_sent is None:
            return
        try:
            await self._on_message_sent(signal_id, message_id, chat_id)
        except Exception:  # noqa: BLE001
            logger.exception(
                "TelegramNotifier: не удалось сохранить message_id для сигнала #{signal_id}.",
                signal_id=signal_id,
            )

    async def _ensure_session(self) -> aiohttp.ClientSession:
        """Возвращает активную HTTP-сессию, лениво создавая её при первом запросе."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)
            self._owns_session = True
        return self._session

    async def _throttle(self) -> None:
        """Выдерживает минимальную паузу между исходящими запросами к Telegram API."""
        if self._min_interval_sec <= 0.0:
            return
        now = time.monotonic()
        elapsed = now - self._last_send_monotonic
        if self._last_send_monotonic > 0.0 and elapsed < self._min_interval_sec:
            await asyncio.sleep(self._min_interval_sec - elapsed)

    async def _send_html_message(
        self,
        *,
        bot_token: str,
        chat_id: str,
        thread_id: int | None,
        text: str,
        reply_markup: dict[str, Any] | None = None,
    ) -> TelegramSendResult:
        """Отправляет сообщение через `sendMessage` с троттлингом и ретраями `429`/`5xx`."""
        url = f"{self._api_base_url}/bot{bot_token}/sendMessage"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        session = await self._ensure_session()
        last_error = "Неизвестная ошибка Telegram API."
        last_status: int | None = None

        async with self._send_lock:
            for attempt in range(1, self._max_retries + 1):
                await self._throttle()
                try:
                    async with session.post(url, json=payload) as response:
                        self._last_send_monotonic = time.monotonic()
                        last_status = response.status
                        body_json = await self._try_read_json(response)

                        if response.status == 200 and body_json.get("ok") is True:
                            result_obj = body_json.get("result")
                            raw_msg_id = (
                                result_obj.get("message_id")
                                if isinstance(result_obj, dict)
                                else None
                            )
                            parsed_msg_id: int | None = None
                            if raw_msg_id is not None:
                                with contextlib.suppress(TypeError, ValueError):
                                    parsed_msg_id = int(raw_msg_id)
                            return TelegramSendResult(
                                ok=True,
                                status_code=200,
                                message_id=parsed_msg_id,
                                chat_id=chat_id,
                            )

                        description = str(body_json.get("description") or f"HTTP {response.status}")
                        last_error = _sanitize_error_text(
                            f"Telegram API ({response.status}): {description}",
                            bot_token=bot_token,
                        )

                        if response.status == 429 and attempt < self._max_retries:
                            retry_after = self._extract_retry_after(body_json, response.headers)
                            logger.warning(
                                "Telegram 429 rate-limit: пауза {delay:.1f}с "
                                "(попытка {attempt}/{total}).",
                                delay=retry_after,
                                attempt=attempt,
                                total=self._max_retries,
                            )
                            await asyncio.sleep(retry_after)
                            continue

                        if response.status >= 500 and attempt < self._max_retries:
                            delay = min(1.0 * (2 ** (attempt - 1)), 10.0)
                            logger.warning(
                                "Telegram HTTP {status}: повтор через {delay:.1f}с "
                                "(попытка {attempt}/{total}).",
                                status=response.status,
                                delay=delay,
                                attempt=attempt,
                                total=self._max_retries,
                            )
                            await asyncio.sleep(delay)
                            continue

                        return TelegramSendResult(
                            ok=False,
                            error=last_error,
                            status_code=response.status,
                        )

                except (aiohttp.ClientError, TimeoutError) as exc:
                    self._last_send_monotonic = time.monotonic()
                    last_error = _sanitize_error_text(
                        f"Сетевая ошибка Telegram API: {exc}",
                        bot_token=bot_token,
                    )
                    if attempt < self._max_retries:
                        delay = min(1.0 * (2 ** (attempt - 1)), 10.0)
                        logger.warning(
                            "Сетевой сбой Telegram ({err}): повтор через {delay:.1f}с "
                            "(попытка {attempt}/{total}).",
                            err=last_error,
                            delay=delay,
                            attempt=attempt,
                            total=self._max_retries,
                        )
                        await asyncio.sleep(delay)
                        continue
                    return TelegramSendResult(ok=False, error=last_error, status_code=last_status)

        return TelegramSendResult(ok=False, error=last_error, status_code=last_status)

    async def _edit_html_message(
        self,
        *,
        bot_token: str,
        chat_id: str,
        message_id: int,
        text: str,
        reply_markup: dict[str, Any] | None = None,
    ) -> TelegramSendResult:
        """Редактирует ранее отправленное HTML-сообщение через `editMessageText`."""
        url = f"{self._api_base_url}/bot{bot_token}/editMessageText"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        session = await self._ensure_session()
        async with self._send_lock:
            await self._throttle()
            try:
                async with session.post(url, json=payload) as response:
                    self._last_send_monotonic = time.monotonic()
                    body_json = await self._try_read_json(response)

                    if response.status == 200 and body_json.get("ok") is True:
                        return TelegramSendResult(
                            ok=True,
                            status_code=200,
                            message_id=message_id,
                            chat_id=chat_id,
                        )

                    description = str(body_json.get("description") or f"HTTP {response.status}")
                    desc_lower = description.lower()
                    if response.status == 400 and "message is not modified" in desc_lower:
                        return TelegramSendResult(
                            ok=True,
                            status_code=200,
                            message_id=message_id,
                            chat_id=chat_id,
                        )

                    permanent = response.status == 400 and (
                        "message to edit not found" in desc_lower
                        or "message can't be edited" in desc_lower
                        or "chat not found" in desc_lower
                    )
                    cleaned_err = _sanitize_error_text(
                        f"Telegram editMessageText ({response.status}): {description}",
                        bot_token=bot_token,
                    )
                    return TelegramSendResult(
                        ok=False,
                        error=cleaned_err,
                        status_code=response.status,
                        edit_permanent_failure=permanent,
                    )
            except (aiohttp.ClientError, TimeoutError) as exc:
                self._last_send_monotonic = time.monotonic()
                cleaned_err = _sanitize_error_text(
                    f"Сетевая ошибка Telegram editMessageText: {exc}",
                    bot_token=bot_token,
                )
                return TelegramSendResult(ok=False, error=cleaned_err)

    @staticmethod
    async def _try_read_json(response: aiohttp.ClientResponse) -> dict[str, Any]:
        """Безопасно пытается декодировать JSON-тело ответа Telegram API."""
        try:
            data = await response.json(content_type=None)
            if isinstance(data, dict):
                return data
        except (ValueError, aiohttp.ContentTypeError):
            pass
        return {}

    def _extract_retry_after(
        self,
        body_json: dict[str, Any],
        headers: Any,
    ) -> float:
        """Извлекает задержку `Retry-After` из тела ответа Telegram или HTTP-заголовков."""
        retry_after: float | None = None
        params = body_json.get("parameters")
        if isinstance(params, dict) and "retry_after" in params:
            with contextlib.suppress(TypeError, ValueError):
                retry_after = float(params["retry_after"])

        if retry_after is None:
            header_val = headers.get("Retry-After")
            if header_val is not None:
                with contextlib.suppress(TypeError, ValueError):
                    retry_after = float(header_val)

        if retry_after is None or retry_after < 0.0:
            retry_after = 1.0

        return min(retry_after, self._max_retry_after_sec)
