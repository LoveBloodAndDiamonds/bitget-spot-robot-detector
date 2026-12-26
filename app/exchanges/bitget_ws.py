"""Шардированный WebSocket-клиент Bitget Spot v2 для подписки на канал `trade`."""

import asyncio
import contextlib
import inspect
import json
import math
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

import websockets
from loguru import logger
from websockets.exceptions import ConnectionClosed, WebSocketException

from app.detector.models import RawTrade
from app.exchanges.models import WsPoolMetrics, parse_bitget_trade_messages

BITGET_WS_PUBLIC_URL = "wss://ws.bitget.com/v2/ws/public"

TradeCallback = Callable[[RawTrade], Awaitable[None] | None]


@dataclass(slots=True, frozen=True)
class ShardRebalancePlan:
    """План минимально-разрушительного обновления шардов при листинге/делистинге монет."""

    added_symbols: frozenset[str]
    removed_symbols: frozenset[str]
    remove_shard_ids: tuple[int, ...]
    replace_shards: dict[int, tuple[str, ...]]
    new_shard_groups: tuple[tuple[str, ...], ...]
    full_rebalance: bool = False

    @property
    def has_changes(self) -> bool:
        """Возвращает `True`, если план требует добавления, замены или удаления шардов.

        Returns:
            Булев флаг наличия изменений в составе шардов.
        """
        return bool(self.remove_shard_ids or self.replace_shards or self.new_shard_groups)


def partition_symbols(symbols: Sequence[str], shard_size: int = 35) -> list[tuple[str, ...]]:
    """Нормализует, сортирует и разбивает список тикеров на чанки для WS-шардов.

    Bitget рекомендует держать менее 50 подписок на одно соединение, поэтому оптимальный
    размер шарда — 30–35 монет (~14 шардов на весь спотовый рынок Bitget USDT).

    Args:
        symbols: Исходная коллекция символов.
        shard_size: Максимальное количество символов в одном WebSocket-соединении.

    Returns:
        Список кортежей символов фиксированного (кроме последнего) размера.

    Raises:
        ValueError: Если `shard_size <= 0`.
    """
    if shard_size <= 0:
        raise ValueError(f"shard_size должен быть > 0, получено {shard_size}.")

    normalized = sorted({item.strip().upper() for item in symbols if item and item.strip()})
    return [
        tuple(normalized[idx : idx + shard_size]) for idx in range(0, len(normalized), shard_size)
    ]


def plan_shard_rebalance(
    current_shards: dict[int, tuple[str, ...]],
    new_symbols: Sequence[str],
    *,
    shard_size: int = 35,
    max_extra_shards: int = 3,
) -> ShardRebalancePlan:
    """Строит план обновления шардов при изменении списка активных спотовых пар.

    Args:
        current_shards: Текущее отображение `{shard_id: symbols_tuple}`.
        new_symbols: Новый актуальный список активных символов.
        shard_size: Целевой размер одного шарда.
        max_extra_shards: Допустимый запас лишних шардов до полной перебалансировки.

    Returns:
        Детерминированный объект `ShardRebalancePlan`.
    """
    if shard_size <= 0:
        raise ValueError(f"shard_size должен быть > 0, получено {shard_size}.")

    target_set = {item.strip().upper() for item in new_symbols if item and item.strip()}
    current_set = {symbol for group in current_shards.values() for symbol in group}

    added = frozenset(target_set - current_set)
    removed = frozenset(current_set - target_set)

    if not added and not removed:
        return ShardRebalancePlan(
            added_symbols=added,
            removed_symbols=removed,
            remove_shard_ids=(),
            replace_shards={},
            new_shard_groups=(),
            full_rebalance=False,
        )

    remove_ids: list[int] = []
    replace_map: dict[int, tuple[str, ...]] = {}
    surviving_count = 0

    for shard_id in sorted(current_shards):
        old_group = current_shards[shard_id]
        kept = tuple(sym for sym in old_group if sym in target_set)
        if not kept:
            remove_ids.append(shard_id)
        elif kept != old_group:
            replace_map[shard_id] = kept
            surviving_count += 1
        else:
            surviving_count += 1

    new_groups = tuple(partition_symbols(sorted(added), shard_size=shard_size)) if added else ()
    projected_total = surviving_count + len(new_groups)
    optimal_total = math.ceil(len(target_set) / shard_size) if target_set else 0

    if target_set and projected_total > optimal_total + max(0, max_extra_shards):
        return ShardRebalancePlan(
            added_symbols=added,
            removed_symbols=removed,
            remove_shard_ids=tuple(sorted(current_shards)),
            replace_shards={},
            new_shard_groups=tuple(partition_symbols(sorted(target_set), shard_size=shard_size)),
            full_rebalance=True,
        )

    return ShardRebalancePlan(
        added_symbols=added,
        removed_symbols=removed,
        remove_shard_ids=tuple(remove_ids),
        replace_shards=replace_map,
        new_shard_groups=new_groups,
        full_rebalance=False,
    )


class _RollingRateCounter:
    """Счётчик интенсивности потока (сделок/с) за скользящее окно без лишних аллокаций."""

    def __init__(self, *, window_sec: int = 10) -> None:
        """Инициализирует скользящий счётчик.

        Args:
            window_sec: Длительность окна расчёта скорости в секундах.
        """
        self._window_sec = max(1, window_sec)
        self._buckets: deque[list[int]] = deque()
        self._started_mono: float | None = None

    def record(self, now_mono: float | None = None) -> None:
        """Регистрирует одно событие в текущем секундном бакете.

        Args:
            now_mono: Опциональное значение `time.monotonic()` (удобно для тестов).
        """
        ts = time.monotonic() if now_mono is None else now_mono
        if self._started_mono is None:
            self._started_mono = ts

        sec_bucket = int(ts)
        if self._buckets and self._buckets[-1][0] == sec_bucket:
            self._buckets[-1][1] += 1
        else:
            self._buckets.append([sec_bucket, 1])
            self._prune(sec_bucket)

    def rate(self, now_mono: float | None = None) -> float:
        """Возвращает текущую среднюю скорость событий в секунду за окно.

        Args:
            now_mono: Опциональное значение `time.monotonic()`.

        Returns:
            Количество событий в секунду (`>= 0.0`).
        """
        if self._started_mono is None:
            return 0.0

        ts = time.monotonic() if now_mono is None else now_mono
        self._prune(int(ts))
        if not self._buckets:
            return 0.0

        total_in_window = sum(bucket[1] for bucket in self._buckets)
        elapsed = max(1.0, min(float(self._window_sec), ts - self._started_mono))
        return total_in_window / elapsed

    def _prune(self, current_sec: int) -> None:
        """Удаляет секундные бакеты, вышедшие за границу окна.

        Args:
            current_sec: Текущая секунда монотонных часов.
        """
        cutoff = current_sec - self._window_sec + 1
        while self._buckets and self._buckets[0][0] < cutoff:
            self._buckets.popleft()


class BitgetShardConnection:
    """Управляет одним WebSocket-соединением Bitget Spot v2 для группы символов (`trade`)."""

    def __init__(
        self,
        *,
        shard_id: int,
        symbols: tuple[str, ...],
        on_trade: TradeCallback,
        ws_url: str = BITGET_WS_PUBLIC_URL,
        ping_interval: float = 25.0,
        silence_timeout_sec: float = 90.0,
        backoff_min_sec: float = 1.0,
        backoff_max_sec: float = 60.0,
        on_trade_recorded: Callable[[int], None] | None = None,
    ) -> None:
        """Инициализирует WebSocket-шард Bitget Spot.

        Args:
            shard_id: Числовой идентификатор шарда для логов и управления пулом.
            symbols: Кортеж тикеров в верхнем регистре, обслуживаемых шардом.
            on_trade: Синхронный или асинхронный обработчик каждой полученной `RawTrade`.
            ws_url: URL публичного WebSocket Bitget API v2.
            ping_interval: Интервал текстового heartbeat `"ping"` в секундах (Bitget требует <120с).
            silence_timeout_sec: Порог тишины в `recv()`, после которого шард переподключается.
            backoff_min_sec: Начальная пауза перед реконнектом в секундах.
            backoff_max_sec: Максимальная пауза экспоненциального backoff в секундах.
            on_trade_recorded: Внутренний хук пула для учёта метрик скорости потока.
        """
        self._shard_id = shard_id
        self._symbols = symbols
        self._on_trade = on_trade
        self._on_trade_is_async = inspect.iscoroutinefunction(on_trade)
        self._ws_url = ws_url
        self._ping_interval = max(5.0, ping_interval)
        self._silence_timeout_sec = max(15.0, silence_timeout_sec)
        self._backoff_min_sec = max(0.2, backoff_min_sec)
        self._backoff_max_sec = max(self._backoff_min_sec, backoff_max_sec)
        self._on_trade_recorded = on_trade_recorded

        self._stop_event = asyncio.Event()
        self._active_ws: Any | None = None
        self._is_connected = False
        self._has_connected_once = False
        self._reconnects = 0
        self._trades_received = 0
        self._parse_errors = 0
        self._last_trade_ts_ms: int | None = None

    @property
    def shard_id(self) -> int:
        """Возвращает идентификатор шарда."""
        return self._shard_id

    @property
    def symbols(self) -> tuple[str, ...]:
        """Возвращает кортеж тикеров, закреплённых за этим шардом."""
        return self._symbols

    @property
    def is_connected(self) -> bool:
        """Возвращает `True`, если WebSocket-соединение шарда сейчас активно."""
        return self._is_connected

    @property
    def reconnects(self) -> int:
        """Возвращает количество переподключений этого шарда."""
        return self._reconnects

    @property
    def trades_received(self) -> int:
        """Возвращает общее количество обработанных сделок в этом шарде."""
        return self._trades_received

    @property
    def parse_errors(self) -> int:
        """Возвращает количество ошибок парсинга JSON-фреймов в этом шарде."""
        return self._parse_errors

    @property
    def last_trade_ts_ms(self) -> int | None:
        """Возвращает биржевой timestamp последней сделки в миллисекундах."""
        return self._last_trade_ts_ms

    def build_subscribe_payload(self) -> dict[str, Any]:
        """Формирует JSON-запрос подписки Bitget v2 на канал `trade` для всех монет шарда.

        Returns:
            Словарь вида `{"op": "subscribe", "args": [...]}`.
        """
        return {
            "op": "subscribe",
            "args": [
                {"instType": "SPOT", "channel": "trade", "instId": symbol}
                for symbol in self._symbols
            ],
        }

    async def run(self) -> None:
        """Запускает бесконечный цикл подключения, подписки и чтения сделок до вызова `stop()`."""
        if not self._symbols:
            return

        backoff = self._backoff_min_sec

        while not self._stop_event.is_set():
            connected_at: float | None = None
            heartbeat_task: asyncio.Task[None] | None = None
            try:
                # Bitget использует прикладной текстовый ping/pong; отключаем протокольный ping
                async with websockets.connect(
                    self._ws_url,
                    ping_interval=None,
                    close_timeout=5.0,
                    max_queue=2048,
                ) as ws:
                    self._active_ws = ws
                    await ws.send(json.dumps(self.build_subscribe_payload()))

                    self._is_connected = True
                    connected_at = time.monotonic()

                    if self._has_connected_once:
                        logger.info(
                            "WS шард #{shard_id} переподключён ({count} монет).",
                            shard_id=self._shard_id,
                            count=len(self._symbols),
                        )
                    else:
                        self._has_connected_once = True
                        logger.debug(
                            "WS шард #{shard_id} подключён ({count} монет).",
                            shard_id=self._shard_id,
                            count=len(self._symbols),
                        )

                    heartbeat_task = asyncio.create_task(
                        self._heartbeat_loop(ws),
                        name=f"bitget-ws-ping-{self._shard_id}",
                    )
                    await self._read_loop(ws)

            except asyncio.CancelledError:
                raise
            except (ConnectionClosed, WebSocketException, OSError, TimeoutError) as exc:
                if self._stop_event.is_set():
                    break

                self._reconnects += 1
                if connected_at is not None and (time.monotonic() - connected_at) >= 10.0:
                    backoff = self._backoff_min_sec

                sleep_sec = backoff * random.uniform(0.9, 1.1)
                logger.warning(
                    "WS шард #{shard_id} разорван ({err}); реконнект #{attempt} через {delay:.1f}с",
                    shard_id=self._shard_id,
                    err=exc,
                    attempt=self._reconnects,
                    delay=sleep_sec,
                )
                await self._wait_or_stop(sleep_sec)
                backoff = min(backoff * 2.0, self._backoff_max_sec)
            except Exception as exc:  # noqa: BLE001
                if self._stop_event.is_set():
                    break

                self._reconnects += 1
                sleep_sec = backoff * random.uniform(0.9, 1.1)
                logger.exception(
                    "WS шард #{shard_id} неожиданная ошибка ({err}); реконнект через {delay:.1f}с",
                    shard_id=self._shard_id,
                    err=exc,
                    delay=sleep_sec,
                )
                await self._wait_or_stop(sleep_sec)
                backoff = min(backoff * 2.0, self._backoff_max_sec)
            finally:
                if heartbeat_task is not None and not heartbeat_task.done():
                    heartbeat_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await heartbeat_task
                self._is_connected = False
                self._active_ws = None

    async def stop(self) -> None:
        """Сигнализирует шарду о плановой остановке и закрывает активный сокет."""
        self._stop_event.set()
        ws = self._active_ws
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()

    async def _heartbeat_loop(self, ws: Any) -> None:
        """Отправляет текстовый `"ping"` каждые `ping_interval` секунд по протоколу Bitget v2.

        Args:
            ws: Активное клиентское WebSocket-соединение.
        """
        while not self._stop_event.is_set():
            await self._wait_or_stop(self._ping_interval)
            if self._stop_event.is_set():
                return
            await ws.send("ping")

    async def _read_loop(self, ws: Any) -> None:
        """Читает сообщения из открытого WebSocket с watchdog-проверкой тишины.

        Поскольку сервер отвечает `"pong"` каждые 25 с, полное отсутствие фреймов дольше
        `silence_timeout_sec` гарантированно указывает на зависшее TCP-соединение.

        Args:
            ws: Активное клиентское WebSocket-соединение.
        """
        while not self._stop_event.is_set():
            raw_message = await asyncio.wait_for(
                ws.recv(),
                timeout=self._silence_timeout_sec,
            )
            await self._handle_raw_message(raw_message)

    async def _handle_raw_message(self, raw_message: str | bytes) -> None:
        """Декодирует фрейм Bitget, парсит сделки и передаёт их в коллбэк `on_trade`.

        Args:
            raw_message: Сырой текстовый или бинарный фрейм из WebSocket.
        """
        text = (
            raw_message.decode("utf-8", errors="replace")
            if isinstance(raw_message, bytes)
            else raw_message
        )
        stripped = text.strip()
        if not stripped or stripped == "pong":
            return

        try:
            payload = json.loads(stripped)
        except (ValueError, TypeError) as exc:
            self._parse_errors += 1
            logger.warning(
                "WS шард #{shard_id} получил битый JSON: {err}",
                shard_id=self._shard_id,
                err=exc,
            )
            return

        # Логируем ошибки подписки от Bitget, если такие пришли
        if isinstance(payload, dict) and payload.get("event") == "error":
            logger.warning(
                "WS шард #{shard_id} ошибка от Bitget: code={code}, msg={msg}",
                shard_id=self._shard_id,
                code=payload.get("code"),
                msg=payload.get("msg"),
            )
            return

        trades = parse_bitget_trade_messages(payload)
        if not trades:
            return

        for trade in trades:
            self._trades_received += 1
            self._last_trade_ts_ms = trade.ts_ms
            if self._on_trade_recorded is not None:
                self._on_trade_recorded(trade.ts_ms)

            try:
                if self._on_trade_is_async:
                    await self._on_trade(trade)  # type: ignore[misc]
                else:
                    result = self._on_trade(trade)
                    if inspect.isawaitable(result):
                        await result
            except Exception:  # noqa: BLE001
                logger.exception(
                    "WS шард #{shard_id}: ошибка в обработчике сделки для {symbol}",
                    shard_id=self._shard_id,
                    symbol=trade.symbol,
                )

    async def _wait_or_stop(self, seconds: float) -> None:
        """Ожидает заданное время, мгновенно прерываясь при получении сигнала остановки.

        Args:
            seconds: Длительность ожидания в секундах.
        """
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.0, seconds))


class BitgetStreamPool:
    """Пул WebSocket-шардов Bitget Spot с плавным стартом, динамическим обновлением и метриками."""

    def __init__(
        self,
        *,
        on_trade: TradeCallback,
        shard_size: int = 35,
        stagger_delay_sec: float = 0.35,
        ws_url: str = BITGET_WS_PUBLIC_URL,
        ping_interval: float = 25.0,
        silence_timeout_sec: float = 90.0,
        backoff_min_sec: float = 1.0,
        backoff_max_sec: float = 60.0,
    ) -> None:
        """Инициализирует пул WebSocket-шардов Bitget Spot.

        Args:
            on_trade: Обработчик каждой входящей сделки `RawTrade`.
            shard_size: Целевое количество символов на одно WS-соединение (рекомендуется 30–35).
            stagger_delay_sec: Пауза между запуском соседних шардов для мягкого старта.
            ws_url: URL публичного WebSocket Bitget API v2.
            ping_interval: Интервал текстового ping в секундах.
            silence_timeout_sec: Таймаут тишины перед переподключением.
            backoff_min_sec: Минимальная задержка переподключения.
            backoff_max_sec: Максимальная задержка переподключения.
        """
        if shard_size <= 0:
            raise ValueError(f"shard_size должен быть > 0, получено {shard_size}.")

        self._on_trade = on_trade
        self._shard_size = shard_size
        self._stagger_delay_sec = max(0.0, stagger_delay_sec)
        self._ws_url = ws_url
        self._ping_interval = ping_interval
        self._silence_timeout_sec = silence_timeout_sec
        self._backoff_min_sec = backoff_min_sec
        self._backoff_max_sec = backoff_max_sec

        self._shards: dict[int, BitgetShardConnection] = {}
        self._tasks: dict[int, asyncio.Task[None]] = {}
        self._next_shard_id = 1
        self._running = False
        self._stop_event = asyncio.Event()
        self._update_lock = asyncio.Lock()

        # Агрегированные счётчики, сохраняющие историю после пересоздания шардов
        self._archived_reconnects = 0
        self._archived_trades = 0
        self._archived_parse_errors = 0
        self._last_trade_ts_ms: int | None = None
        self._rate_counter = _RollingRateCounter(window_sec=10)

    @property
    def is_running(self) -> bool:
        """Возвращает `True`, если пул запущен и обслуживает подписки."""
        return self._running

    @property
    def subscribed_symbols(self) -> set[str]:
        """Возвращает множество всех символов, на которые сейчас подписан пул."""
        return {sym for shard in self._shards.values() for sym in shard.symbols}

    async def start(self, symbols: Sequence[str]) -> None:
        """Запускает пул и плавно поднимает WS-шарды для всех переданных символов.

        Args:
            symbols: Список активных USDT Spot символов Bitget.
        """
        async with self._update_lock:
            if self._running:
                return

            self._stop_event.clear()
            self._running = True
            groups = partition_symbols(symbols, shard_size=self._shard_size)

            logger.info(
                "Запуск BitgetStreamPool: {symbols_count} монет в {shards_count} шардах "
                "(по ~{shard_size} монет/шард).",
                symbols_count=sum(len(group) for group in groups),
                shards_count=len(groups),
                shard_size=self._shard_size,
            )

            await self._spawn_groups_staggered(groups)

    async def update_symbols(self, new_symbols: Sequence[str]) -> tuple[set[str], set[str]]:
        """Динамически обновляет подписки при листинге или делистинге монет.

        Args:
            new_symbols: Актуальный список активных USDT Spot символов.

        Returns:
            Кортеж `(added_symbols, removed_symbols)`.
        """
        async with self._update_lock:
            current_map = {shard_id: shard.symbols for shard_id, shard in self._shards.items()}
            plan = plan_shard_rebalance(
                current_map,
                new_symbols,
                shard_size=self._shard_size,
            )

            if not plan.has_changes:
                return set(), set()

            logger.info(
                "Обновление подписок BitgetStreamPool: +{added} / -{removed} монет "
                "(удалить шардов={rm}, заменить={rep}, новых={new}, full={full}).",
                added=len(plan.added_symbols),
                removed=len(plan.removed_symbols),
                rm=len(plan.remove_shard_ids),
                rep=len(plan.replace_shards),
                new=len(plan.new_shard_groups),
                full=plan.full_rebalance,
            )

            ids_to_stop = [*plan.remove_shard_ids, *plan.replace_shards.keys()]
            if ids_to_stop:
                await asyncio.gather(
                    *(self._stop_and_remove_shard(shard_id) for shard_id in ids_to_stop),
                    return_exceptions=True,
                )

            if self._running and not self._stop_event.is_set():
                groups_to_start = [
                    *plan.replace_shards.values(),
                    *plan.new_shard_groups,
                ]
                await self._spawn_groups_staggered(groups_to_start)

            return set(plan.added_symbols), set(plan.removed_symbols)

    async def stop(self) -> None:
        """Корректно останавливает все шарды и дожидается завершения фоновых задач."""
        async with self._update_lock:
            self._stop_event.set()
            self._running = False
            shard_ids = list(self._shards.keys())
            if shard_ids:
                await asyncio.gather(
                    *(self._stop_and_remove_shard(shard_id) for shard_id in shard_ids),
                    return_exceptions=True,
                )
            logger.info("BitgetStreamPool остановлен.")

    def get_metrics(self) -> WsPoolMetrics:
        """Собирает агрегированную телеметрию по всем шардам пула.

        Returns:
            Экземпляр `WsPoolMetrics` для диагностики и `worker_heartbeat`.
        """
        shards_total = len(self._shards)
        shards_active = sum(1 for shard in self._shards.values() if shard.is_connected)
        symbols_total = sum(len(shard.symbols) for shard in self._shards.values())
        reconnects_total = self._archived_reconnects + sum(
            shard.reconnects for shard in self._shards.values()
        )
        trades_total = self._archived_trades + sum(
            shard.trades_received for shard in self._shards.values()
        )
        parse_errors_total = self._archived_parse_errors + sum(
            shard.parse_errors for shard in self._shards.values()
        )

        return WsPoolMetrics(
            shards_total=shards_total,
            shards_active=shards_active,
            symbols_total=symbols_total,
            reconnects_total=reconnects_total,
            trades_total=trades_total,
            trades_per_sec=round(self._rate_counter.rate(), 2),
            last_trade_ts_ms=self._last_trade_ts_ms,
            parse_errors_total=parse_errors_total,
        )

    def _on_trade_recorded(self, trade_ts_ms: int) -> None:
        """Обновляет глобальный счётчик скорости и время последнего тика пула."""
        self._rate_counter.record()
        if self._last_trade_ts_ms is None or trade_ts_ms > self._last_trade_ts_ms:
            self._last_trade_ts_ms = trade_ts_ms

    async def _spawn_groups_staggered(self, groups: Sequence[tuple[str, ...]]) -> None:
        """Создаёт и запускает шарды с небольшой паузой между стартами."""
        for idx, group in enumerate(groups):
            if self._stop_event.is_set() or not group:
                break

            shard_id = self._next_shard_id
            self._next_shard_id += 1

            shard = BitgetShardConnection(
                shard_id=shard_id,
                symbols=group,
                on_trade=self._on_trade,
                ws_url=self._ws_url,
                ping_interval=self._ping_interval,
                silence_timeout_sec=self._silence_timeout_sec,
                backoff_min_sec=self._backoff_min_sec,
                backoff_max_sec=self._backoff_max_sec,
                on_trade_recorded=self._on_trade_recorded,
            )
            self._shards[shard_id] = shard
            self._tasks[shard_id] = asyncio.create_task(
                shard.run(),
                name=f"bitget-ws-shard-{shard_id}",
            )

            if idx + 1 < len(groups) and self._stagger_delay_sec > 0.0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self._stagger_delay_sec,
                    )

    async def _stop_and_remove_shard(self, shard_id: int) -> None:
        """Останавливает один шард, сохраняет его накопленные счётчики и удаляет из реестра."""
        shard = self._shards.pop(shard_id, None)
        task = self._tasks.pop(shard_id, None)

        if shard is not None:
            await shard.stop()

        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:  # noqa: BLE001
                pass

        if shard is not None:
            self._archived_reconnects += shard.reconnects
            self._archived_trades += shard.trades_received
            self._archived_parse_errors += shard.parse_errors
