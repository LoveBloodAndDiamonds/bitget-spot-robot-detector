"""REST-клиент Bitget Spot API v2 (список USDT-пар, 24h тикеры, свечи с кэшем и лента сделок)."""

from typing import Any

import aiohttp

from app.detector.models import RawTrade
from app.exchanges._http import _BaseRestClient
from app.exchanges.models import (
    BITGET_INTERVAL_SECONDS,
    BITGET_KLINE_GRANULARITY_MAP,
    VALID_KLINE_INTERVALS,
    Candle,
    KlineTTLCache,
    Ticker24h,
    parse_bitget_candles,
    parse_bitget_futures_base_coins,
    parse_bitget_rest_fills,
    parse_bitget_spot_symbols,
    parse_bitget_tickers_24h,
)

BITGET_REST_BASE_URL = "https://api.bitget.com"


class BitgetSpotRestClient(_BaseRestClient):
    """Асинхронный REST-клиент для публичных эндпоинтов Bitget Spot API v2."""

    def __init__(
        self,
        *,
        base_url: str = BITGET_REST_BASE_URL,
        session: aiohttp.ClientSession | None = None,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
        klines_cache_ttl_sec: float = 8.0,
    ) -> None:
        """Инициализирует REST-клиент Bitget Spot.

        Args:
            base_url: Базовый URL Bitget API v2.
            session: Опциональная внешняя `aiohttp.ClientSession`.
            timeout_sec: Таймаут одного HTTP-запроса в секундах.
            max_retries: Количество повторных попыток при сетевых/серверных ошибках.
            klines_cache_ttl_sec: Время жизни кэша свечей в секундах (для веб-графиков).
        """
        super().__init__(
            base_url=base_url,
            exchange_name="Bitget Spot",
            session=session,
            timeout_sec=timeout_sec,
            max_retries=max_retries,
        )
        self._klines_cache = KlineTTLCache(ttl_sec=klines_cache_ttl_sec)

    async def fetch_spot_symbols(self, *, exclude_tokenized_stocks: bool = True) -> list[str]:
        """Загружает список всех активных USDT Spot пар на Bitget.

        Args:
            exclude_tokenized_stocks: Исключать ли RWA/токенизированные акции (`r*` в areaSymbol).

        Returns:
            Отсортированный список тикеров (например, `["AAVEUSDT", "MTXUSDT", ...]`).
        """
        payload = await self._get_json("/api/v2/spot/public/symbols")
        if not isinstance(payload, dict):
            return []
        return parse_bitget_spot_symbols(
            payload,
            exclude_tokenized_stocks=exclude_tokenized_stocks,
        )

    async def fetch_futures_base_coins(self) -> set[str]:
        """Загружает базовые монеты всех активных фьючерсов Bitget (USDT/USDC-FUTURES).

        Returns:
            Множество базовых монет в верхнем регистре (включая снятые множители `1000*`/`1M*`).
        """
        bases: set[str] = set()
        for product_type in ("USDT-FUTURES", "USDC-FUTURES"):
            payload = await self._get_json(
                "/api/v2/mix/market/contracts",
                params={"productType": product_type},
            )
            bases.update(parse_bitget_futures_base_coins(payload))
        return bases

    async def fetch_tickers_24h(self) -> dict[str, Ticker24h]:
        """Загружает суточную статистику (объём USDT, цену, изменение) по всем спотовым парам.

        Returns:
            Словарь `{SYMBOL: Ticker24h}`.
        """
        payload = await self._get_json("/api/v2/spot/market/tickers")
        return parse_bitget_tickers_24h(payload)

    async def fetch_klines(
        self,
        symbol: str,
        interval: str = "1m",
        limit: int = 300,
        *,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
        use_cache: bool = True,
    ) -> list[Candle]:
        """Загружает исторические OHLCV-свечи Bitget Spot с коротким in-memory кэшем.

        Args:
            symbol: Тикер пары (например, `MTXUSDT`).
            interval: Таймфрейм свечей (`1m`, `5m`, `15m` и др.).
            limit: Количество свечей (от 1 до 1000).
            start_time_ms: Опциональная нижняя граница времени открытия (в мс).
            end_time_ms: Опциональная верхняя граница времени открытия (в мс).
            use_cache: Использовать ли встроенный TTL-кэш свечей.

        Returns:
            Список свечей `Candle`, отсортированных по времени открытия.

        Raises:
            ValueError: Если передан пустой тикер, неподдерживаемый интервал или невалидный лимит.
        """
        normalized_symbol = symbol.strip().upper()
        if not normalized_symbol:
            raise ValueError("Тикер symbol не может быть пустым.")
        if interval not in VALID_KLINE_INTERVALS:
            raise ValueError(f"Неподдерживаемый интервал свечей: {interval!r}")
        if not (1 <= limit <= 1000):
            raise ValueError(f"Параметр limit должен быть в диапазоне 1..1000, получено {limit}.")

        cache_key = (normalized_symbol, interval, limit, start_time_ms, end_time_ms)
        if use_cache:
            cached = self._klines_cache.get(cache_key)
            if cached is not None:
                return cached

        granularity = BITGET_KLINE_GRANULARITY_MAP[interval]
        params: dict[str, Any] = {
            "symbol": normalized_symbol,
            "granularity": granularity,
            "limit": str(limit),
        }
        if start_time_ms is not None:
            params["startTime"] = str(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = str(end_time_ms)

        payload = await self._get_json("/api/v2/spot/market/candles", params=params)
        candles = parse_bitget_candles(
            payload,
            interval_sec=BITGET_INTERVAL_SECONDS[interval],
        )
        if use_cache and candles:
            self._klines_cache.set(cache_key, candles)
        return candles

    async def fetch_recent_fills(self, symbol: str, *, limit: int = 100) -> list[RawTrade]:
        """Загружает последние публичные сделки по паре (`GET /api/v2/spot/market/fills`).

        Args:
            symbol: Тикер пары (например, `MTXUSDT`).
            limit: Количество сделок (от 1 до 500).

        Returns:
            Хронологический список `RawTrade`.
        """
        normalized_symbol = symbol.strip().upper()
        if not normalized_symbol:
            raise ValueError("Тикер symbol не может быть пустым.")
        clamped = max(1, min(500, int(limit)))
        payload = await self._get_json(
            "/api/v2/spot/market/fills",
            params={"symbol": normalized_symbol, "limit": str(clamped)},
        )
        return parse_bitget_rest_fills(payload)

    def clear_klines_cache(self) -> None:
        """Сбрасывает in-memory кэш свечей."""
        self._klines_cache.clear()
