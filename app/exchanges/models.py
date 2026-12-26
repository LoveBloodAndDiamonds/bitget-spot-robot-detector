"""Общие модели данных, TTL-кэш свечей и парсеры сообщений Bitget Spot API v2."""

import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

from app.detector.models import RawTrade

# Маппинг унифицированных таймфреймов приложения в параметр `granularity` Bitget Spot v2
BITGET_KLINE_GRANULARITY_MAP: dict[str, str] = {
    "1m": "1min",
    "3m": "3min",
    "5m": "5min",
    "15m": "15min",
    "30m": "30min",
    "1h": "1h",
    "4h": "4h",
    "6h": "6h",
    "12h": "12h",
    "1d": "1day",
}

BITGET_INTERVAL_SECONDS: dict[str, int] = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
    "6h": 21600,
    "12h": 43200,
    "1d": 86400,
}

VALID_KLINE_INTERVALS = frozenset(BITGET_KLINE_GRANULARITY_MAP.keys())


@dataclass(slots=True, frozen=True)
class Ticker24h:
    """Суточная статистика спотовой пары из `GET /api/v2/spot/market/tickers`."""

    symbol: str
    quote_volume_usd: float
    last_price: float
    price_change_pct: float
    trades_count: int = 0


@dataclass(slots=True, frozen=True)
class Candle:
    """Историческая OHLCV-свеча спотовой пары."""

    open_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time_ms: int
    quote_volume: float

    def to_chart_dict(self) -> dict[str, Any]:
        """Преобразует свечу в словарь для графика TradingView Lightweight Charts.

        Returns:
            Словарь с временем в секундах (`time`), ценами OHLC и объёмом в USDT/базе.
        """
        return {
            "time": self.open_time_ms // 1000,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "quote_volume": self.quote_volume,
        }


@dataclass(slots=True, frozen=True)
class WsPoolMetrics:
    """Агрегированная телеметрия пула WebSocket-шардов Bitget Spot для диагностики."""

    shards_total: int
    shards_active: int
    symbols_total: int
    reconnects_total: int
    trades_total: int
    trades_per_sec: float
    last_trade_ts_ms: int | None
    parse_errors_total: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Сериализует телеметрию пула в JSON-совместимый словарь.

        Returns:
            Словарь метрик для сохранения в `worker_heartbeat.metrics`.
        """
        return {
            "shards_total": self.shards_total,
            "shards_active": self.shards_active,
            "symbols_total": self.symbols_total,
            "reconnects_total": self.reconnects_total,
            "trades_total": self.trades_total,
            "trades_per_sec": round(self.trades_per_sec, 2),
            "last_trade_ts_ms": self.last_trade_ts_ms,
            "parse_errors_total": self.parse_errors_total,
        }


class ExchangeAPIError(RuntimeError):
    """Ошибка взаимодействия с REST API биржи (сеть, HTTP-статус или невалидный ответ)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        """Инициализирует исключение биржевого клиента.

        Args:
            message: Текстовое описание ошибки.
            status_code: HTTP-код ответа, если ошибка получена на уровне HTTP.
        """
        super().__init__(message)
        self.status_code = status_code


class KlineTTLCache:
    """Ограниченный по размеру in-memory TTL-кэш для свечных запросов веб-интерфейса."""

    def __init__(self, *, ttl_sec: float = 8.0, max_entries: int = 256) -> None:
        """Инициализирует кэш с заданным временем жизни и лимитом записей.

        Args:
            ttl_sec: Время актуальности записи в секундах.
            max_entries: Максимальное количество хранимых ключей (LRU-вытеснение).
        """
        self._ttl_sec = max(0.0, ttl_sec)
        self._max_entries = max(1, max_entries)
        self._storage: OrderedDict[tuple[Any, ...], tuple[float, list[Candle]]] = OrderedDict()

    def get(self, key: tuple[Any, ...]) -> list[Candle] | None:
        """Возвращает свечи из кэша, если запись существует и не протухла.

        Args:
            key: Кортеж параметров запроса свечей.

        Returns:
            Копия списка свечей или `None`, если кэш-промах.
        """
        if self._ttl_sec <= 0.0:
            return None

        entry = self._storage.get(key)
        if entry is None:
            return None

        expires_at, candles = entry
        if time.monotonic() > expires_at:
            self._storage.pop(key, None)
            return None

        # Обновляем позицию ключа для корректного LRU-вытеснения
        self._storage.move_to_end(key)
        return list(candles)

    def set(self, key: tuple[Any, ...], candles: list[Candle]) -> None:
        """Сохраняет список свечей в кэш с вытеснением самой старой записи при переполнении.

        Args:
            key: Кортеж параметров запроса свечей.
            candles: Список свечей для кэширования.
        """
        if self._ttl_sec <= 0.0:
            return

        expires_at = time.monotonic() + self._ttl_sec
        self._storage[key] = (expires_at, list(candles))
        self._storage.move_to_end(key)

        while len(self._storage) > self._max_entries:
            self._storage.popitem(last=False)

    def clear(self) -> None:
        """Полностью очищает кэш свечей."""
        self._storage.clear()


def _safe_float(value: Any, default: float = 0.0) -> float:
    """Безопасно преобразует произвольное значение JSON к `float`.

    Args:
        value: Значение из JSON-ответа биржи.
        default: Значение по умолчанию при ошибке преобразования.

    Returns:
        Вещественное число или `default`.
    """
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    """Безопасно преобразует произвольное значение JSON к `int`.

    Args:
        value: Значение из JSON-ответа биржи.
        default: Значение по умолчанию при ошибке преобразования.

    Returns:
        Целое число или `default`.
    """
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _extract_bitget_data(payload: Any) -> Any:
    """Проверяет обёртку ответа Bitget API v2 (`code == "00000"`) и возвращает `data`.

    Args:
        payload: Распарсенный JSON-ответ от Bitget REST API.

    Returns:
        Значение поля `data` при успешном ответе.

    Raises:
        ExchangeAPIError: Если Bitget вернул ненулевой код ошибки или некорректный формат.
    """
    if not isinstance(payload, dict):
        raise ExchangeAPIError(
            "Bitget API вернул некорректный формат ответа (ожидался JSON-объект)."
        )
    code = str(payload.get("code", ""))
    if code != "00000":
        msg = str(payload.get("msg", "unknown error"))
        raise ExchangeAPIError(f"Bitget API error code={code}: {msg}")
    return payload.get("data")


def parse_bitget_spot_symbols(
    payload: dict[str, Any],
    *,
    exclude_tokenized_stocks: bool = True,
) -> list[str]:
    """Извлекает отсортированный список активных USDT Spot пар из `GET /api/v2/spot/public/symbols`.

    По умолчанию отфильтровывает токенизированные акции/RWA (`areaSymbol == "yes"` с базовой
    монетой вида `rNVDA`, `rMTX`), чтобы не перегружать пул WebSocket тысячами некриптовых пар.

    Args:
        payload: Распарсенный JSON-словарь ответа Bitget `/api/v2/spot/public/symbols`.
        exclude_tokenized_stocks: Исключать ли RWA/токенизированные акции (`areaSymbol=yes` и `r*`).

    Returns:
        Отсортированный список уникальных тикеров в верхнем регистре (например, `["MTXUSDT", ...]`).
    """
    raw_data = _extract_bitget_data(payload)
    if not isinstance(raw_data, list):
        return []

    active: set[str] = set()
    for item in raw_data:
        if not isinstance(item, dict):
            continue

        status = str(item.get("status", "")).strip().lower()
        quote_coin = str(item.get("quoteCoin", "")).strip().upper()
        base_coin = str(item.get("baseCoin", "")).strip()
        symbol = str(item.get("symbol", "")).strip().upper()
        area_symbol = str(item.get("areaSymbol", "no")).strip().lower()

        if not (symbol and status == "online" and quote_coin == "USDT"):
            continue

        # Отсекаем ~3000 токенизированных акций (rCVCO, rMTX и т.п.) в зоне areaSymbol=yes
        if exclude_tokenized_stocks and area_symbol == "yes" and base_coin.startswith("r"):
            continue

        active.add(symbol)

    return sorted(active)


# Префиксы множителей на Bitget Futures (например, 1000BONKUSDT, 1MBABYDOGEUSDT)
_BITGET_FUTURES_MULTIPLIER_PREFIXES: tuple[str, ...] = (
    "1000000",
    "100000",
    "10000",
    "1000",
    "1M",
)


def parse_bitget_futures_base_coins(payload: Any) -> set[str]:
    """Извлекает базовые монеты активных контрактов из `GET /api/v2/mix/market/contracts`.

    Нормализует контракты с множителем (например, `1000BONK` -> `BONK`, `1MBABYDOGE` -> `BABYDOGE`),
    чтобы точно определять, есть ли у спотовой пары Bitget Spot фьючерс на Bitget.

    Args:
        payload: Распарсенный JSON-ответ Bitget `/api/v2/mix/market/contracts`.

    Returns:
        Множество базовых монет в верхнем регистре (например, `{"BTC", "BONK", "BABYDOGE"}`).
    """
    raw_data = _extract_bitget_data(payload) if isinstance(payload, dict) else payload
    if not isinstance(raw_data, list):
        return set()

    bases: set[str] = set()
    for item in raw_data:
        if not isinstance(item, dict):
            continue
        status = str(item.get("symbolStatus", "")).strip().lower()
        if status and status not in {"normal", "listed"}:
            continue

        base = str(item.get("baseCoin", "")).strip().upper()
        if not base:
            symbol = str(item.get("symbol", "")).strip().upper()
            if len(symbol) > 4 and symbol.endswith(("USDT", "PERP")):
                base = symbol[:-4]
        if not base:
            continue

        bases.add(base)
        for prefix in _BITGET_FUTURES_MULTIPLIER_PREFIXES:
            if base.startswith(prefix) and len(base) > len(prefix):
                bases.add(base[len(prefix) :])

    return bases


def has_bitget_futures_contract(
    spot_symbol: str,
    futures_base_coins: set[str] | frozenset[str],
) -> bool:
    """Проверяет, существует ли для спотового тикера Bitget Spot фьючерсный контракт на Bitget.

    Args:
        spot_symbol: Спотовый тикер Bitget (например, `BONKUSDT` или `MTXUSDT`).
        futures_base_coins: Множество нормализованных базовых монет Bitget Futures.

    Returns:
        `True`, если у монеты есть фьючерс на Bitget, иначе `False` (чисто спотовая монета).
    """
    if not futures_base_coins:
        return False
    clean = spot_symbol.strip().upper()
    if not clean:
        return False
    base = clean[:-4] if clean.endswith("USDT") and len(clean) > 4 else clean
    return base in futures_base_coins


def parse_bitget_tickers_24h(payload: Any) -> dict[str, Ticker24h]:
    """Парсит ответ `GET /api/v2/spot/market/tickers` в словарь суточной статистики по символам.

    Args:
        payload: Распарсенный JSON-ответ Bitget v2 (`{"code": "00000", "data": [...]}`).

    Returns:
        Словарь `{SYMBOL: Ticker24h}`.
    """
    raw_data = _extract_bitget_data(payload) if isinstance(payload, dict) else payload
    if not isinstance(raw_data, list):
        return {}

    result: dict[str, Ticker24h] = {}
    for item in raw_data:
        if not isinstance(item, dict):
            continue
        symbol = str(item.get("symbol", "")).strip().upper()
        if not symbol:
            continue

        # Bitget отдаёт usdtVolume (приоритетно) и quoteVolume, а change24h — долей (0.05 = 5%)
        usdt_vol = _safe_float(item.get("usdtVolume"), default=-1.0)
        if usdt_vol < 0.0:
            usdt_vol = _safe_float(item.get("quoteVolume"), default=0.0)
        last_price = max(0.0, _safe_float(item.get("lastPr")))
        change_ratio = _safe_float(item.get("change24h"))

        result[symbol] = Ticker24h(
            symbol=symbol,
            quote_volume_usd=max(0.0, usdt_vol),
            last_price=last_price,
            price_change_pct=round(change_ratio * 100.0, 4),
            trades_count=0,
        )

    return result


def parse_bitget_candles(payload: Any, *, interval_sec: int = 60) -> list[Candle]:
    """Парсит ответ `GET /api/v2/spot/market/candles` в упорядоченный список свечей `Candle`.

    Формат строки Bitget Spot v2:
    `[ts, open, high, low, close, baseVol, quoteVol, usdtVol]`.

    Args:
        payload: Распарсенный JSON-ответ Bitget v2.
        interval_sec: Длительность одной свечи в секундах (для расчёта `close_time_ms`).

    Returns:
        Список валидных свечей `Candle`, отсортированных по `open_time_ms`.
    """
    raw_data = _extract_bitget_data(payload) if isinstance(payload, dict) else payload
    if not isinstance(raw_data, list):
        return []

    interval_ms = max(1, interval_sec) * 1000
    candles: list[Candle] = []
    for row in raw_data:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue

        open_time_ms = _safe_int(row[0], default=-1)
        open_price = _safe_float(row[1], default=-1.0)
        high_price = _safe_float(row[2], default=-1.0)
        low_price = _safe_float(row[3], default=-1.0)
        close_price = _safe_float(row[4], default=-1.0)
        base_volume = max(0.0, _safe_float(row[5]))
        raw_quote = row[7] if len(row) >= 8 else (row[6] if len(row) >= 7 else 0.0)
        quote_volume = max(0.0, _safe_float(raw_quote))

        if open_time_ms <= 0 or open_price <= 0.0 or close_price <= 0.0:
            continue

        candles.append(
            Candle(
                open_time_ms=open_time_ms,
                open=open_price,
                high=max(high_price, open_price, close_price),
                low=min(low_price, open_price, close_price) if low_price > 0.0 else close_price,
                close=close_price,
                volume=base_volume,
                close_time_ms=open_time_ms + interval_ms - 1,
                quote_volume=quote_volume,
            )
        )

    candles.sort(key=lambda item: item.open_time_ms)
    return candles


def parse_bitget_rest_fills(payload: Any) -> list[RawTrade]:
    """Парсит ответ `GET /api/v2/spot/market/fills` в хронологический список `RawTrade`.

    Args:
        payload: Распарсенный JSON-ответ Bitget `/api/v2/spot/market/fills`.

    Returns:
        Список сделок `RawTrade`, отсортированных по возрастанию `(ts_ms, trade_id)`.
    """
    raw_data = _extract_bitget_data(payload) if isinstance(payload, dict) else payload
    if not isinstance(raw_data, list):
        return []

    trades: list[RawTrade] = []
    for item in raw_data:
        if not isinstance(item, dict):
            continue
        symbol = str(item.get("symbol", "")).strip().upper()
        parsed = _parse_trade_dict(symbol, item)
        if parsed is not None:
            trades.append(parsed)

    trades.sort(key=lambda t: (t.ts_ms, t.trade_id))
    return trades


def parse_bitget_trade_messages(
    payload: Any,
    *,
    include_snapshots: bool = False,
) -> list[RawTrade]:
    """Парсит сообщение WebSocket канала `trade` Bitget Spot v2 в список `RawTrade`.

    Игнорирует служебные подтверждения (`event: "subscribe"` / `"error"`) и по умолчанию
    пропускает стартовые исторические срезы (`action: "snapshot"`), чтобы при реконнекте
    в детектор попадали только живые сделки (`action: "update"`).

    Args:
        payload: Распарсенный JSON-объект WS-фрейма Bitget v2.
        include_snapshots: Включать ли фреймы с `action == "snapshot"` (обычно `False`).

    Returns:
        Список валидных `RawTrade`, отсортированных по `(ts_ms, trade_id)`.
    """
    if not isinstance(payload, dict):
        return []

    # Служебные сообщения подписки / ошибок
    if "event" in payload:
        return []

    action = str(payload.get("action", "")).strip().lower()
    if action == "snapshot" and not include_snapshots:
        return []
    if action not in ("update", "snapshot"):
        return []

    arg = payload.get("arg")
    if not isinstance(arg, dict):
        return []
    if str(arg.get("channel", "")).strip().lower() != "trade":
        return []

    symbol = str(arg.get("instId", "")).strip().upper()
    if not symbol:
        return []

    raw_items = payload.get("data")
    if not isinstance(raw_items, list):
        return []

    trades: list[RawTrade] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        parsed = _parse_trade_dict(symbol, item)
        if parsed is not None:
            trades.append(parsed)

    if len(trades) > 1:
        trades.sort(key=lambda t: (t.ts_ms, t.trade_id))
    return trades


def _parse_trade_dict(symbol: str, item: dict[str, Any]) -> RawTrade | None:
    """Преобразует один объект сделки Bitget (`ws` или `rest fills`) в `RawTrade`.

    Args:
        symbol: Тикер пары в верхнем регистре.
        item: Словарь сделки с полями `ts`, `price`, `size`, `side`, `tradeId`.

    Returns:
        Экземпляр `RawTrade` или `None`, если поля невалидны.
    """
    if not symbol:
        return None

    price = _safe_float(item.get("price"), default=-1.0)
    qty = _safe_float(item.get("size"), default=-1.0)
    ts_ms = _safe_int(item.get("ts"), default=-1)
    if price <= 0.0 or qty <= 0.0 or ts_ms <= 0:
        return None

    raw_side = str(item.get("side", "")).strip().lower()
    if raw_side not in ("buy", "sell"):
        return None

    # В Bitget side="buy" означает агрессивную покупку (тейкер — покупатель, is_buyer_maker=False)
    is_buyer_maker = raw_side == "sell"
    trade_id = max(0, _safe_int(item.get("tradeId"), default=0))

    return RawTrade(
        symbol=symbol,
        ts_ms=ts_ms,
        price=price,
        qty=qty,
        is_buyer_maker=is_buyer_maker,
        trade_id=trade_id,
    )
