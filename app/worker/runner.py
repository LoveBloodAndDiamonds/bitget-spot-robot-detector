"""Фоновый воркер реального времени: WS-поток Bitget Spot, детектор, БД, Telegram и автоторговля."""

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from loguru import logger

from app.core.db import DatabaseManager
from app.core.env import EnvSettings, get_env_settings
from app.db.models import DetectorSettingsSchema
from app.db.repositories import HeartbeatRepository, SettingsRepository, SignalRepository
from app.detector.engine import DetectorEngine
from app.detector.models import DetectionResult, RawTrade, SymbolContext
from app.detector.sessions import SessionTracker
from app.exchanges.bitget_rest import BitgetSpotRestClient
from app.exchanges.bitget_ws import BitgetStreamPool
from app.exchanges.models import ExchangeAPIError, WsPoolMetrics, has_bitget_futures_contract
from app.notifications.events import RobotSignalEvent, SignalPublisher
from app.notifications.telegram import TelegramNotifier
from app.trading.trader import BitgetSpotAutoTrader

SyncState = Literal["pending", "ok", "error"]


@dataclass(slots=True)
class _SyncTracker:
    """Хранит состояние последней синхронизации одного биржевого справочника."""

    status: SyncState = "pending"
    last_ok_at: datetime | None = None
    last_error: str | None = None
    count: int = 0

    def mark_ok(self, count: int, *, at: datetime | None = None) -> None:
        """Фиксирует успешное обновление справочника."""
        self.status = "ok"
        self.last_ok_at = at or datetime.now(UTC)
        self.last_error = None
        self.count = count

    def mark_error(self, error: str, *, fallback_count: int | None = None) -> None:
        """Фиксирует сбой обновления справочника, сохраняя время последнего успеха."""
        self.status = "error"
        self.last_error = error[:400]
        if fallback_count is not None:
            self.count = fallback_count

    def to_dict(self) -> dict[str, Any]:
        """Сериализует состояние справочника в JSON-совместимый словарь для heartbeat."""
        return {
            "status": self.status,
            "last_ok_at": self.last_ok_at.isoformat() if self.last_ok_at is not None else None,
            "last_error": self.last_error,
            "count": self.count,
        }


class ScreenerWorker:
    """Оркестратор фонового процесса скринера Bitget Spot Robot Detector."""

    def __init__(
        self,
        *,
        env: EnvSettings | None = None,
        db: DatabaseManager | None = None,
        bitget_rest: BitgetSpotRestClient | None = None,
        detector: DetectorEngine | None = None,
        publisher: SignalPublisher | None = None,
        telegram: TelegramNotifier | None = None,
        trader: BitgetSpotAutoTrader | None = None,
        stream_pool: BitgetStreamPool | None = None,
        session_tracker: SessionTracker | None = None,
        settings_poll_interval_sec: float = 3.0,
        session_sync_interval_sec: float = 3.0,
        trading_sync_interval_sec: float = 5.0,
        exchange_info_sync_interval_sec: float = 1800.0,
        tickers_sync_interval_sec: float = 20.0,
        heartbeat_interval_sec: float = 5.0,
        cleanup_interval_sec: float = 86_400.0,
        cleanup_initial_delay_sec: float = 30.0,
        ws_shard_size: int = 35,
        ws_stagger_delay_sec: float = 0.35,
        signal_queue_size: int = 500,
    ) -> None:
        """Инициализирует воркер и его зависимости (все компоненты инъектируемы для тестов)."""
        self._env = env or get_env_settings()
        self._db = db or DatabaseManager.from_env(self._env)
        self._owns_db = db is None

        self._bitget_rest = bitget_rest or BitgetSpotRestClient()
        self._owns_bitget_rest = bitget_rest is None

        self._settings = DetectorSettingsSchema()
        self._settings_updated_at: datetime | None = None

        self._detector = detector or DetectorEngine(self._settings)
        self._sessions = session_tracker or SessionTracker()
        self._publisher = publisher or SignalPublisher()
        self._telegram = telegram or TelegramNotifier(
            settings=self._settings,
            tz_name=self._env.display_tz,
            public_base_url=self._env.normalized_public_base_url,
            on_delivery_status=self._handle_telegram_delivery_status,
            on_message_sent=self._handle_telegram_message_ref,
        )
        self._owns_telegram = telegram is None

        self._trader = trader or BitgetSpotAutoTrader(
            db=self._db,
            env=self._env,
            settings=self._settings,
            is_session_active_fn=self._sessions.has_active,
            on_trade_notify=self._send_trade_telegram_notice,
        )
        self._owns_trader = trader is None

        # Подписываем Telegram и модуль автоторговли Bitget Spot на единую шину событий
        self._publisher.subscribe(self._telegram.handle_event, name="telegram_notifier")
        self._publisher.subscribe(self._trader.handle_signal_event, name="bitget_spot_auto_trader")

        self._stream_pool = stream_pool or BitgetStreamPool(
            on_trade=self._on_ws_trade,
            shard_size=ws_shard_size,
            stagger_delay_sec=ws_stagger_delay_sec,
        )

        self._settings_poll_interval_sec = max(0.2, settings_poll_interval_sec)
        self._session_sync_interval_sec = max(0.5, session_sync_interval_sec)
        self._trading_sync_interval_sec = max(1.0, trading_sync_interval_sec)
        self._exchange_info_sync_interval_sec = max(10.0, exchange_info_sync_interval_sec)
        self._tickers_sync_interval_sec = max(1.0, tickers_sync_interval_sec)
        self._heartbeat_interval_sec = max(1.0, heartbeat_interval_sec)
        self._cleanup_interval_sec = max(60.0, cleanup_interval_sec)
        self._cleanup_initial_delay_sec = max(0.0, cleanup_initial_delay_sec)

        # Актуальное состояние биржевых справочников в памяти
        self._spot_symbols: list[str] = []
        self._futures_base_coins: set[str] = set()
        self._volumes_24h: dict[str, float] = {}

        self._sync_bitget_symbols = _SyncTracker()
        self._sync_bitget_futures = _SyncTracker()
        self._sync_bitget_tickers = _SyncTracker()

        self._signal_queue: asyncio.Queue[DetectionResult] = asyncio.Queue(
            maxsize=max(1, signal_queue_size)
        )
        self._signals_emitted_session = 0
        self._started_at: datetime = datetime.now(UTC)

        self._stop_event = asyncio.Event()
        self._background_tasks: list[asyncio.Task[None]] = []
        self._signal_dispatch_task: asyncio.Task[None] | None = None
        self._pending_eval_handles: dict[str, asyncio.TimerHandle] = {}
        self._pending_eval_ts_ms: dict[str, int] = {}
        self._pending_start_symbols: set[str] = set()
        self._session_cursor_ms: dict[str, int] = {}
        self._trader_check_tasks: set[asyncio.Task[None]] = set()
        self._stopped = False

    @property
    def sessions(self) -> SessionTracker:
        """Возвращает трекер активных сессий роботов."""
        return self._sessions

    @property
    def trader(self) -> BitgetSpotAutoTrader:
        """Возвращает модуль автоторговли на Bitget Spot."""
        return self._trader

    @property
    def publisher(self) -> SignalPublisher:
        """Возвращает шину событий для подписчиков."""
        return self._publisher

    @property
    def settings(self) -> DetectorSettingsSchema:
        """Возвращает текущие активные настройки воркера."""
        return self._settings

    @property
    def detector(self) -> DetectorEngine:
        """Возвращает экземпляр движка детекции."""
        return self._detector

    def request_stop(self) -> None:
        """Сигнализирует воркеру о необходимости плавного завершения работы."""
        if not self._stop_event.is_set():
            logger.info("Получен сигнал остановки воркера, начинаем graceful shutdown...")
            self._stop_event.set()

    async def run(self) -> None:
        """Запускает полный жизненный цикл воркера и работает до вызова `request_stop()`."""
        self._started_at = datetime.now(UTC)
        self._stop_event.clear()
        self._stopped = False

        logger.info(
            "Запуск Bitget Spot ScreenerWorker (DISPLAY_TZ={tz})...", tz=self._env.display_tz
        )

        try:
            await self._load_initial_settings()
            await self._close_stale_sessions()

            await self._bootstrap_references()
            if self._stop_event.is_set():
                return

            self._telegram.start()
            self._signal_dispatch_task = asyncio.create_task(
                self._signal_dispatch_loop(),
                name="worker-signal-dispatch",
            )

            await self._stream_pool.start(self._spot_symbols)
            await self.write_heartbeat()

            self._background_tasks = [
                asyncio.create_task(
                    self._settings_reload_loop(),
                    name="worker-settings-reload",
                ),
                asyncio.create_task(
                    self._session_sync_loop(),
                    name="worker-session-sync",
                ),
                asyncio.create_task(
                    self._trading_sync_loop(),
                    name="worker-trading-sync",
                ),
                asyncio.create_task(
                    self._tickers_sync_loop(),
                    name="worker-tickers-sync",
                ),
                asyncio.create_task(
                    self._exchange_info_sync_loop(),
                    name="worker-exchange-info-sync",
                ),
                asyncio.create_task(
                    self._heartbeat_loop(),
                    name="worker-heartbeat",
                ),
                asyncio.create_task(
                    self._cleanup_loop(),
                    name="worker-signals-cleanup",
                ),
            ]

            logger.info(
                "ScreenerWorker запущен: {count} USDT Spot пар на Bitget.",
                count=len(self._spot_symbols),
            )
            await self._stop_event.wait()
        finally:
            await self.stop()

    async def stop(self) -> None:
        """Корректно останавливает WS-поток, фоновые задачи, очереди и сетевые ресурсы."""
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()

        with contextlib.suppress(Exception):
            await self._stream_pool.stop()

        for handle in self._pending_eval_handles.values():
            handle.cancel()
        self._pending_eval_handles.clear()
        self._pending_eval_ts_ms.clear()

        for task in list(self._trader_check_tasks):
            if not task.done():
                task.cancel()
        if self._trader_check_tasks:
            await asyncio.gather(*self._trader_check_tasks, return_exceptions=True)
        self._trader_check_tasks.clear()

        for task in self._background_tasks:
            if not task.done():
                task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)
        self._background_tasks.clear()

        dispatch_task = self._signal_dispatch_task
        if dispatch_task is not None and not dispatch_task.done():
            try:
                await asyncio.wait_for(self._signal_queue.join(), timeout=5.0)
            except TimeoutError:
                logger.warning(
                    "ScreenerWorker: в очереди осталось {count} необработанных сигналов.",
                    count=self._signal_queue.qsize(),
                )
            dispatch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await dispatch_task
        self._signal_dispatch_task = None

        with contextlib.suppress(Exception):
            await self._flush_dirty_sessions_to_db()

        if self._owns_trader:
            with contextlib.suppress(Exception):
                await self._trader.stop()

        if self._owns_telegram:
            with contextlib.suppress(Exception):
                await self._telegram.stop(drain_timeout_sec=5.0)

        if self._owns_bitget_rest:
            with contextlib.suppress(Exception):
                await self._bitget_rest.close()

        if self._owns_db:
            with contextlib.suppress(Exception):
                await self._db.dispose()

        logger.info("ScreenerWorker полностью остановлен.")

    def _on_ws_trade(self, trade: RawTrade) -> None:
        """Принимает сделку из WS-шарда и оценивает символ после закрытия окна склейки удара."""
        merge_ms = self._settings.slice_merge_ms
        if merge_ms <= 0:
            self.handle_trade(trade)
            return

        current_slice = self._detector.ingest_trade(trade)
        if current_slice is None:
            return

        symbol = trade.symbol.upper()
        has_active_session = self._sessions.has_active(symbol)
        if not has_active_session and trade.side != "BUY":
            return

        prev_ts = self._pending_eval_ts_ms.get(symbol, 0)
        if trade.ts_ms > prev_ts:
            self._pending_eval_ts_ms[symbol] = trade.ts_ms

        if symbol in self._pending_eval_handles:
            return

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._run_deferred_evaluation(symbol)
            return

        self._pending_eval_handles[symbol] = loop.call_later(
            merge_ms / 1000.0,
            self._run_deferred_evaluation,
            symbol,
        )

    def _run_deferred_evaluation(self, symbol: str) -> None:
        """Выполняет отложенную проверку детектора или обновление активной сессии символа."""
        self._pending_eval_handles.pop(symbol, None)
        now_ms = self._pending_eval_ts_ms.pop(symbol, 0)
        if self._stopped or now_ms <= 0:
            return

        if self._sessions.has_active(symbol):
            self._feed_active_session_slices(symbol)
            return

        if symbol in self._pending_start_symbols:
            return

        context = SymbolContext(
            volume_24h_usd=self._volumes_24h.get(symbol, 0.0),
            has_bitget_futures=self._has_bitget_futures(symbol),
        )
        detection = self._detector.evaluate_symbol(symbol, now_ms=now_ms, context=context)
        if detection is not None:
            self._pending_start_symbols.add(symbol)
            self._enqueue_detection(detection)

    def _feed_active_session_slices(self, symbol: str) -> None:
        """Передаёт в `SessionTracker` новые завершённые удары по активной сессии символа."""
        cursor_ms = self._session_cursor_ms.get(symbol, 0)
        slices = self._detector.aggregator.get_slices(symbol, since_ms=cursor_ms + 1)
        for item in slices:
            self._sessions.record_slice(item, self._settings)
            if item.ts_ms > cursor_ms:
                cursor_ms = item.ts_ms
        self._session_cursor_ms[symbol] = cursor_ms
        if slices:
            self._schedule_trader_session_check(symbol)

    def _schedule_trader_session_check(self, symbol: str) -> None:
        """Неблокирующе проверяет пороги подтверждения входа для ожидающей сессии символа."""
        clean = symbol.upper()
        if self._stopped or clean not in self._trader.pending_session_symbols:
            return
        active = self._sessions.get_active(clean)
        if active is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _run() -> None:
            try:
                await self._trader.on_robot_session_updated(active)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Ошибка проверки подтверждения сессии {sym}: {err}",
                    sym=clean,
                    err=exc,
                )

        task = loop.create_task(_run(), name=f"trader-gate-{clean}-{active.signal_id}")
        self._trader_check_tasks.add(task)
        task.add_done_callback(self._trader_check_tasks.discard)

    def _enqueue_detection(self, detection: DetectionResult) -> None:
        """Помещает найденный сигнал в асинхронную очередь сохранения и рассылки."""
        self._signals_emitted_session += 1
        try:
            self._signal_queue.put_nowait(detection)
        except asyncio.QueueFull:
            self._pending_start_symbols.discard(detection.symbol.upper())
            logger.error(
                "ScreenerWorker: очередь сохранения сигналов переполнена, потерян сигнал {symbol}.",
                symbol=detection.symbol,
            )

    def handle_trade(self, trade: RawTrade) -> DetectionResult | None:
        """Синхронно прогоняет входящую сделку через детектор или активную сессию."""
        symbol = trade.symbol.upper()
        if self._sessions.has_active(symbol):
            current_slice = self._detector.ingest_trade(trade)
            if current_slice is not None:
                self._sessions.record_slice(current_slice, self._settings)
                prev_cursor = self._session_cursor_ms.get(symbol, 0)
                if current_slice.ts_ms > prev_cursor:
                    self._session_cursor_ms[symbol] = current_slice.ts_ms
                self._schedule_trader_session_check(symbol)
            return None

        if symbol in self._pending_start_symbols:
            self._detector.ingest_trade(trade)
            return None

        context = SymbolContext(
            volume_24h_usd=self._volumes_24h.get(symbol, 0.0),
            has_bitget_futures=self._has_bitget_futures(symbol),
        )
        detection = self._detector.process_trade(trade, context=context)
        if detection is None:
            return None

        self._pending_start_symbols.add(symbol)
        self._enqueue_detection(detection)
        return detection

    async def persist_and_publish_detection(
        self,
        detection: DetectionResult,
    ) -> RobotSignalEvent:
        """Сохраняет новую сессию в PostgreSQL, регистрирует её в трекере и публикует событие."""
        symbol = detection.symbol.upper()
        try:
            async with self._db.session() as session:
                record = await SignalRepository.create(session, detection.to_signal_dto())

            signal_id = int(record.id)
            self._sessions.start_session(signal_id=signal_id, detection=detection)
            self._session_cursor_ms[symbol] = detection.detected_at_ms
        finally:
            self._pending_start_symbols.discard(symbol)

        self._feed_active_session_slices(symbol)

        event = RobotSignalEvent(
            signal_id=signal_id,
            detection=detection,
            created_at=record.created_at,
        )

        period_part = (
            f"T={detection.period_sec:.2f}s" if detection.period_sec is not None else "T=—"
        )
        logger.info(
            "Сигнал #{signal_id}: {symbol} [{mode}] {period}, ударов={ticks}, "
            "сумма=${total:.0f}, BUY={buy_ratio:.0f}%",
            signal_id=event.signal_id,
            symbol=event.symbol,
            mode=event.detector_mode,
            period=period_part,
            ticks=detection.ticks_count,
            total=detection.total_usd,
            buy_ratio=detection.buy_ratio_pct,
        )

        await self._publisher.publish(event)
        if symbol in self._trader.pending_session_symbols:
            active_now = self._sessions.get_active(symbol)
            if active_now is not None:
                await self._trader.on_robot_session_updated(active_now)
        return event

    async def reload_settings_if_changed(self) -> bool:
        """Проверяет `app_settings.updated_at` и при изменении горячо применяет новые настройки."""
        async with self._db.session() as session:
            current_updated_at = await SettingsRepository.get_updated_at(session)
            if (
                current_updated_at is not None
                and self._settings_updated_at is not None
                and current_updated_at == self._settings_updated_at
            ):
                return False

            new_settings, updated_at = await SettingsRepository.get_settings(session)

        self._apply_settings(new_settings, updated_at=updated_at)
        logger.info(
            "Настройки обновлены на лету (updated_at={ts}, periodic={per}, "
            "pure_spot={pure_spot}, telegram={tg}).",
            ts=updated_at.isoformat(),
            per=new_settings.periodic_enabled,
            pure_spot=new_settings.exclude_futures_symbols,
            tg=new_settings.telegram_enabled,
        )
        return True

    def build_heartbeat_metrics(self) -> dict[str, Any]:
        """Собирает единый словарь телеметрии воркера для записи в `worker_heartbeat`."""
        ws_metrics: WsPoolMetrics = self._stream_pool.get_metrics()
        payload = ws_metrics.to_dict()
        payload.update(
            {
                "spot_symbols_count": len(self._spot_symbols),
                "pure_spot_symbols_count": self._count_pure_spot_symbols(),
                "futures_bases_count": len(self._futures_base_coins),
                "exclude_futures_symbols": self._settings.exclude_futures_symbols,
                "signals_emitted_session": self._signals_emitted_session,
                "active_sessions_count": self._sessions.active_count,
                "signal_queue_size": self._signal_queue.qsize(),
                "telegram_queue_size": self._telegram.queue_size,
                "telegram_enabled": self._settings.telegram_enabled,
                "periodic_enabled": self._settings.periodic_enabled,
                "trading_enabled": self._settings.trading_enabled,
                "trading_mode": self._settings.trading_mode,
                "sync": {
                    "bitget_spot_symbols": self._sync_bitget_symbols.to_dict(),
                    "bitget_futures_contracts": self._sync_bitget_futures.to_dict(),
                    "bitget_tickers_24h": self._sync_bitget_tickers.to_dict(),
                },
            }
        )
        return payload

    async def write_heartbeat(self) -> None:
        """Сохраняет актуальный снимок телеметрии в таблицу `worker_heartbeat` (id=1)."""
        metrics = self.build_heartbeat_metrics()
        async with self._db.session() as session:
            await HeartbeatRepository.upsert(
                session,
                started_at=self._started_at,
                metrics=metrics,
            )

    async def cleanup_old_signals(self) -> int:
        """Удаляет из PostgreSQL сигналы старше `settings.retention_days` дней."""
        retention_days = self._settings.retention_days
        async with self._db.session() as session:
            deleted = await SignalRepository.delete_older_than(
                session,
                retention_days=retention_days,
            )
        if deleted > 0:
            logger.info(
                "Очистка БД: удалено {deleted} сигналов старше {days} дн.",
                deleted=deleted,
                days=retention_days,
            )
        return deleted

    async def _load_initial_settings(self) -> None:
        """Загружает начальные настройки детектора из PostgreSQL."""
        async with self._db.session() as session:
            loaded, updated_at = await SettingsRepository.get_settings(session)
        self._apply_settings(loaded, updated_at=updated_at)
        logger.info(
            "Загружены настройки из БД (periodic={per}, telegram={tg}, max_24h_vol=${vol:,.0f}).",
            per=loaded.periodic_enabled,
            tg=loaded.telegram_enabled,
            vol=loaded.max_24h_volume_usd,
        )

    def _apply_settings(
        self,
        new_settings: DetectorSettingsSchema,
        *,
        updated_at: datetime,
    ) -> None:
        """Применяет новый экземпляр настроек ко всем подсистемам воркера."""
        self._settings = new_settings
        self._settings_updated_at = updated_at
        self._detector.update_settings(new_settings)
        self._telegram.update_settings(new_settings)
        self._trader.update_settings(new_settings)

    async def _bootstrap_references(self) -> None:
        """Выполняет первичную загрузку списка пар и 24h тикеров Bitget Spot перед стартом WS."""
        while not self._stop_event.is_set():
            ok = await self._sync_bitget_spot_symbols(update_stream_pool=False)
            if ok and self._spot_symbols:
                break
            logger.warning("Повторяем загрузку Bitget Spot symbols через 5.0с...")
            await self._wait_or_stop(5.0)

        if self._stop_event.is_set():
            return

        await asyncio.gather(
            self._sync_bitget_futures_symbols(),
            self._sync_bitget_tickers_24h(),
        )

    async def _sync_bitget_futures_symbols(self) -> bool:
        """Обновляет список базовых монет с фьючерсами Bitget (graceful fallback на кэш)."""
        try:
            bases = await self._bitget_rest.fetch_futures_base_coins()
            if not bases:
                raise ExchangeAPIError("Bitget Futures contracts вернул пустой список.")
            self._futures_base_coins = bases
            self._sync_bitget_futures.mark_ok(len(bases))
            return True
        except Exception as exc:  # noqa: BLE001
            self._sync_bitget_futures.mark_error(
                str(exc),
                fallback_count=len(self._futures_base_coins),
            )
            logger.warning("Ошибка синхронизации Bitget Futures contracts: {err}", err=exc)
            return False

    def _has_bitget_futures(self, spot_symbol: str) -> bool:
        """Проверяет, есть ли у спотовой пары Bitget Spot фьючерсный контракт на Bitget."""
        return has_bitget_futures_contract(spot_symbol, self._futures_base_coins)

    def _count_pure_spot_symbols(self) -> int:
        """Считает количество чисто спотовых пар Bitget Spot (без фьючерсов Bitget)."""
        if not self._spot_symbols:
            return 0
        if not self._futures_base_coins:
            return len(self._spot_symbols)
        return sum(1 for sym in self._spot_symbols if not self._has_bitget_futures(sym))

    async def _sync_bitget_spot_symbols(self, *, update_stream_pool: bool) -> bool:
        """Обновляет список активных USDT Spot пар Bitget и ребалансирует WS-шарды."""
        try:
            symbols = await self._bitget_rest.fetch_spot_symbols()
            if not symbols:
                raise ExchangeAPIError("Bitget Spot symbols вернул пустой список USDT-пар.")
            self._spot_symbols = symbols
            self._sync_bitget_symbols.mark_ok(len(symbols))

            if update_stream_pool and self._stream_pool.is_running:
                added, removed = await self._stream_pool.update_symbols(symbols)
                if added or removed:
                    logger.info(
                        "Состав пар Bitget Spot обновлён: +{added} / -{removed} (всего {total}).",
                        added=len(added),
                        removed=len(removed),
                        total=len(symbols),
                    )
            return True
        except Exception as exc:  # noqa: BLE001
            self._sync_bitget_symbols.mark_error(str(exc), fallback_count=len(self._spot_symbols))
            logger.warning("Ошибка синхронизации Bitget Spot symbols: {err}", err=exc)
            return False

    async def _sync_bitget_tickers_24h(self) -> bool:
        """Обновляет кэш 24h объёмов торгов по всем спотовым парам Bitget."""
        try:
            tickers = await self._bitget_rest.fetch_tickers_24h()
            self._volumes_24h = {
                symbol: ticker.quote_volume_usd for symbol, ticker in tickers.items()
            }
            self._sync_bitget_tickers.mark_ok(len(tickers))
            return True
        except Exception as exc:  # noqa: BLE001
            self._sync_bitget_tickers.mark_error(
                str(exc),
                fallback_count=len(self._volumes_24h),
            )
            logger.warning("Ошибка синхронизации Bitget Spot 24h тикеров: {err}", err=exc)
            return False

    async def _signal_dispatch_loop(self) -> None:
        """Фоновый цикл сохранения сигналов из очереди в БД и публикации событий."""
        while True:
            detection = await self._signal_queue.get()
            try:
                await self.persist_and_publish_detection(detection)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception(
                    "ScreenerWorker: ошибка сохранения/публикации сигнала для {symbol}.",
                    symbol=detection.symbol,
                )
            finally:
                self._signal_queue.task_done()

    async def _settings_reload_loop(self) -> None:
        """Периодически опрашивает `app_settings.updated_at` для горячего применения настроек."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._settings_poll_interval_sec)
            if self._stop_event.is_set():
                break
            try:
                await self.reload_settings_if_changed()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ошибка проверки обновления настроек в БД: {err}", err=exc)

    async def _tickers_sync_loop(self) -> None:
        """Периодически обновляет 24h объёмы пар Bitget Spot (раз в 20 с)."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._tickers_sync_interval_sec)
            if self._stop_event.is_set():
                break
            await self._sync_bitget_tickers_24h()

    async def _exchange_info_sync_loop(self) -> None:
        """Периодически обновляет список спотовых пар Bitget (раз в 30 мин)."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._exchange_info_sync_interval_sec)
            if self._stop_event.is_set():
                break
            await self._sync_bitget_spot_symbols(update_stream_pool=True)
            await self._sync_bitget_futures_symbols()

    async def _heartbeat_loop(self) -> None:
        """Периодически обновляет запись `worker_heartbeat` в PostgreSQL (раз в 5 с)."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._heartbeat_interval_sec)
            if self._stop_event.is_set():
                break
            try:
                await self.write_heartbeat()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ошибка записи worker_heartbeat в БД: {err}", err=exc)

    async def _cleanup_loop(self) -> None:
        """Выполняет суточную ротацию таблицы `signals` согласно `retention_days`."""
        if self._cleanup_initial_delay_sec > 0.0:
            await self._wait_or_stop(self._cleanup_initial_delay_sec)

        while not self._stop_event.is_set():
            try:
                await self.cleanup_old_signals()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ошибка очистки старых сигналов в БД: {err}", err=exc)

            await self._wait_or_stop(self._cleanup_interval_sec)

    async def sync_active_sessions(
        self,
        *,
        now_ms: int | None = None,
        now_mono: float | None = None,
    ) -> tuple[int, int]:
        """Синхронизирует активные сессии с БД, закрывает истекшие и шлёт тихие правки Telegram."""
        resolved_now_ms = (
            now_ms if now_ms is not None else int(datetime.now(UTC).timestamp() * 1000)
        )

        expired = self._sessions.collect_expired(
            now_ms=resolved_now_ms,
            idle_timeout_sec=self._settings.session_idle_timeout_sec,
        )
        for sess in expired:
            self._session_cursor_ms.pop(sess.symbol, None)
            ended_ms = sess.ended_at_ms or sess.last_hit_at_ms
            self._detector.set_cooldown(sess.symbol, at_ms=ended_ms)
            try:
                async with self._db.session() as db_session:
                    await SignalRepository.finish_session(
                        db_session,
                        sess.signal_id,
                        sess.to_update_dto(),
                        ended_at_ms=ended_ms,
                    )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Не удалось финализировать сессию #{sid} ({sym}) в БД: {err}",
                    sid=sess.signal_id,
                    sym=sess.symbol,
                    err=exc,
                )

            logger.info(
                "Сессия #{sid} завершена: {sym} — {ticks} уд., ${total:.0f}, "
                "длит. {dur:.0f}с, цена {chg:+.2f}%",
                sid=sess.signal_id,
                sym=sess.symbol,
                ticks=sess.session_ticks_count,
                total=sess.session_total_usd,
                dur=sess.session_duration_sec,
                chg=sess.session_price_change_pct,
            )
            await self._telegram.enqueue_session_edit(sess)
            await self._trader.on_robot_session_finished(sess.symbol, session=sess)

        for pending_sym in list(self._trader.pending_session_symbols):
            active_sess = self._sessions.get_active(pending_sym)
            if active_sess is not None:
                await self._trader.on_robot_session_updated(active_sess)

        updated_count = await self._flush_dirty_sessions_to_db()

        due_edits = self._sessions.collect_due_telegram_edits(
            edit_interval_sec=self._settings.session_telegram_edit_interval_sec,
            now_mono=now_mono,
        )
        for sess in due_edits:
            await self._telegram.enqueue_session_edit(sess)

        return updated_count, len(expired)

    async def _flush_dirty_sessions_to_db(self) -> int:
        """Записывает в PostgreSQL все изменённые активные сессии."""
        dirty_sessions = self._sessions.collect_dirty_db()
        if not dirty_sessions:
            return 0

        updated = 0
        for sess in dirty_sessions:
            try:
                async with self._db.session() as db_session:
                    await SignalRepository.update_session(
                        db_session,
                        sess.signal_id,
                        sess.to_update_dto(),
                    )
                updated += 1
            except Exception as exc:  # noqa: BLE001
                sess.dirty_db = True
                logger.warning(
                    "Не удалось обновить активную сессию #{sid} ({sym}) в БД: {err}",
                    sid=sess.signal_id,
                    sym=sess.symbol,
                    err=exc,
                )
        return updated

    async def _close_stale_sessions(self) -> None:
        """Закрывает незавершённые `active`-сессии в БД, оставшиеся после прошлого запуска."""
        try:
            async with self._db.session() as db_session:
                closed = await SignalRepository.close_stale_active_sessions(db_session)
            if closed:
                logger.info(
                    "Закрыто {count} незавершённых сессий после предыдущего запуска воркера.",
                    count=len(closed),
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось закрыть зависшие сессии при старте: {err}", err=exc)

    async def _session_sync_loop(self) -> None:
        """Периодически обновляет активные сессии в БД и проверяет таймаут тишины."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._session_sync_interval_sec)
            if self._stop_event.is_set():
                break
            try:
                await self.sync_active_sessions()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ошибка цикла синхронизации активных сессий: {err}", err=exc)

    async def _trading_sync_loop(self) -> None:
        """Периодически сверяет открытые спотовые позиции автоторговли с Bitget (раз в 5 с)."""
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._trading_sync_interval_sec)
            if self._stop_event.is_set():
                break
            try:
                await self._trader.sync_open_positions()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ошибка цикла синхронизации позиций Bitget Spot: {err}", err=exc)

    async def _send_trade_telegram_notice(self, html_text: str) -> None:
        """Отправляет уведомление о сделке автоторговли через общий `TelegramNotifier`."""
        await self._telegram.send_raw_html(html_text)

    async def _handle_telegram_message_ref(
        self,
        signal_id: int,
        message_id: int,
        chat_id: str,
    ) -> None:
        """Сохраняет ID сообщения Telegram в трекер активных сессий и в таблицу `signals`."""
        self._sessions.set_telegram_ref(signal_id, message_id=message_id, chat_id=chat_id)
        async with self._db.session() as session:
            await SignalRepository.mark_telegram_status(
                session,
                signal_id,
                sent=True,
                error=None,
                message_id=message_id,
                chat_id=chat_id,
            )

    async def _handle_telegram_delivery_status(
        self,
        signal_id: int,
        sent: bool,
        error: str | None,
    ) -> None:
        """Сохраняет результат доставки уведомления Telegram в таблицу `signals`."""
        async with self._db.session() as session:
            await SignalRepository.mark_telegram_status(
                session,
                signal_id,
                sent=sent,
                error=error,
            )

    async def _wait_or_stop(self, seconds: float) -> None:
        """Ожидает заданный интервал, мгновенно пробуждаясь при остановке воркера."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.0, seconds))
