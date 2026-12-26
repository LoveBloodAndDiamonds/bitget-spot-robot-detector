"""Подписанный асинхронный REST-клиент Bitget Spot API v2 (Live и Demo Trading)."""

import base64
import contextlib
import hashlib
import hmac
import json
import time
from dataclasses import dataclass
from decimal import ROUND_DOWN, ROUND_UP, Decimal, InvalidOperation
from typing import Any, Literal
from urllib.parse import urlencode

import aiohttp
from loguru import logger

from app.core.env import EnvSettings
from app.db.models import DetectorSettingsSchema
from app.exchanges.models import ExchangeAPIError, parse_bitget_candles, parse_bitget_tickers_24h

BITGET_API_BASE_URL = "https://api.bitget.com"

TradingMode = Literal["paper", "demo", "live"]

# Коды ошибок Bitget v2 для идемпотентной отмены и синхронизации времени
_BITGET_TIMESTAMP_CODES = frozenset({"40005", "40006", "40007"})
_BITGET_ORDER_NOT_FOUND_CODES = frozenset({"43001", "43002", "43025", "40768"})


@dataclass(slots=True, frozen=True)
class BitgetSpotSymbolRules:
    """Биржевые фильтры точности и лимитов ордера для спотовой пары Bitget."""

    symbol: str
    base_coin: str
    quote_coin: str
    price_precision: int
    quantity_precision: int
    quote_precision: int
    tick_size: Decimal
    step_size: Decimal
    quote_step: Decimal
    min_qty: Decimal
    max_qty: Decimal
    min_notional: Decimal
    taker_fee_rate: Decimal


@dataclass(slots=True, frozen=True)
class SpotOrderPlan:
    """Рассчитанный план входа в спотовую BUY-позицию с точными биржевыми значениями."""

    symbol: str
    base_coin: str
    order_usdt: Decimal
    estimated_quantity: Decimal
    entry_price: Decimal
    stop_loss_price: Decimal
    take_profit_price: Decimal


@dataclass(slots=True, frozen=True)
class SpotOrderExecutionResult:
    """Результат исполнения рыночного или условного plan-ордера на Bitget Spot."""

    order_id: str
    client_order_id: str
    status: str
    avg_price: float
    executed_base_qty: float
    executed_quote_usd: float
    fee_base_qty: float = 0.0


@dataclass(slots=True, frozen=True)
class SpotAssetBalance:
    """Баланс одного актива на спотовом аккаунте Bitget."""

    coin: str
    available: float
    frozen: float
    locked: float

    @property
    def total(self) -> float:
        """Возвращает полный баланс актива (доступный + замороженный + заблокированный)."""
        return self.available + self.frozen + self.locked


@dataclass(slots=True, frozen=True)
class AccountBalanceResult:
    """Результат проверки подключения API-ключей и USDT-баланса на Bitget Spot."""

    ok: bool
    mode: TradingMode
    wallet_balance_usdt: float = 0.0
    available_balance_usdt: float = 0.0
    error: str | None = None


def resolve_bitget_credentials(
    env: EnvSettings,
    settings: DetectorSettingsSchema,
) -> tuple[str, str, str, Literal["env", "db", "none"]]:
    """Определяет активные API-ключи Bitget Spot (приоритет у переменных `.env`).

    Args:
        env: Настройки окружения из `.env`.
        settings: Динамические настройки из таблицы `app_settings`.

    Returns:
        Кортеж `(api_key, api_secret, api_passphrase, source)`.
    """
    env_key = env.bitget_api_key.strip()
    env_secret = env.bitget_api_secret.strip()
    env_pass = env.bitget_api_passphrase.strip()
    if env_key and env_secret and env_pass:
        return env_key, env_secret, env_pass, "env"

    db_key = settings.bitget_api_key.strip()
    db_secret = settings.bitget_api_secret.strip()
    db_pass = settings.bitget_api_passphrase.strip()
    if db_key and db_secret and db_pass:
        return db_key, db_secret, db_pass, "db"

    return "", "", "", "none"


def format_decimal(value: Decimal) -> str:
    """Форматирует `Decimal` без научной нотации и лишних хвостовых нулей для Bitget API."""
    normalized = value.normalize()
    text = format(normalized, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def round_to_step(value: Decimal, step: Decimal, *, rounding: str = ROUND_DOWN) -> Decimal:
    """Округляет `Decimal` к ближайшему кратному шагу `step` в заданном направлении."""
    if step <= Decimal("0"):
        return value
    units = (value / step).to_integral_value(rounding=rounding)
    return units * step


def _precision_to_step(precision: int) -> Decimal:
    """Преобразует количество знаков после запятой в шаг `Decimal` (например, `4 -> 0.0001`)."""
    safe_prec = max(0, min(12, int(precision)))
    if safe_prec == 0:
        return Decimal("1")
    return Decimal("10") ** (-safe_prec)


def _to_decimal(raw: Any, default: str) -> Decimal:
    """Безопасно конвертирует значение JSON-поля в положительный `Decimal`."""
    try:
        val = Decimal(str(raw))
        return val if val >= Decimal("0") else Decimal(default)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(default)


def _to_int(raw: Any, default: int) -> int:
    """Безопасно конвертирует значение JSON-поля в `int`."""
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return default


def _to_float(raw: Any, default: float = 0.0) -> float:
    """Безопасно конвертирует значение JSON-поля в `float`."""
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


def parse_bitget_symbol_rules(payload: dict[str, Any]) -> dict[str, BitgetSpotSymbolRules]:
    """Парсит `GET /api/v2/spot/public/symbols` в словарь торговых фильтров по USDT Spot парам.

    Args:
        payload: JSON-словарь ответа Bitget `/api/v2/spot/public/symbols`.

    Returns:
        Словарь `{SYMBOL: BitgetSpotSymbolRules}`.
    """
    if str(payload.get("code", "")) != "00000":
        return {}
    raw_symbols = payload.get("data")
    if not isinstance(raw_symbols, list):
        return {}

    rules_map: dict[str, BitgetSpotSymbolRules] = {}
    for item in raw_symbols:
        if not isinstance(item, dict):
            continue
        symbol = str(item.get("symbol", "")).strip().upper()
        status = str(item.get("status", "")).strip().lower()
        quote_coin = str(item.get("quoteCoin", "")).strip().upper()
        base_coin = str(item.get("baseCoin", "")).strip().upper()
        if not (symbol and base_coin and status == "online" and quote_coin == "USDT"):
            continue

        price_prec = _to_int(item.get("pricePrecision"), 4)
        qty_prec = _to_int(item.get("quantityPrecision"), 2)
        quote_prec = _to_int(item.get("quotePrecision"), 4)
        tick_size = _precision_to_step(price_prec)
        step_size = _precision_to_step(qty_prec)
        quote_step = _precision_to_step(quote_prec)

        min_qty = _to_decimal(item.get("minTradeAmount"), "0")
        if min_qty <= Decimal("0"):
            min_qty = step_size
        max_qty = _to_decimal(item.get("maxTradeAmount"), "1000000000")
        if max_qty <= Decimal("0"):
            max_qty = Decimal("1000000000")
        min_usdt = _to_decimal(item.get("minTradeUSDT"), "1")
        if min_usdt <= Decimal("0"):
            min_usdt = Decimal("1")
        taker_fee = _to_decimal(item.get("takerFeeRate"), "0.001")

        rules_map[symbol] = BitgetSpotSymbolRules(
            symbol=symbol,
            base_coin=base_coin,
            quote_coin=quote_coin,
            price_precision=price_prec,
            quantity_precision=qty_prec,
            quote_precision=quote_prec,
            tick_size=tick_size,
            step_size=step_size,
            quote_step=quote_step,
            min_qty=min_qty,
            max_qty=max_qty,
            min_notional=min_usdt,
            taker_fee_rate=taker_fee,
        )

    return rules_map


def compute_spot_order_plan(
    *,
    entry_price: float,
    order_usdt: float,
    stop_loss_pct: float,
    take_profit_pct: float,
    rules: BitgetSpotSymbolRules,
) -> SpotOrderPlan:
    """Рассчитывает точный объём и уровни SL/TP для спотовой покупки на Bitget Spot.

    Args:
        entry_price: Текущая рыночная цена актива.
        order_usdt: Желаемая сумма покупки в USDT.
        stop_loss_pct: Процент Stop-Loss ниже входа.
        take_profit_pct: Процент Take-Profit выше входа.
        rules: Биржевые фильтры `BitgetSpotSymbolRules`.

    Returns:
        Готовый `SpotOrderPlan` с округлёнными значениями `Decimal`.

    Raises:
        ValueError: Если цена/сумма некорректны или меньше лимитов биржи.
    """
    if entry_price <= 0.0 or order_usdt <= 0.0:
        raise ValueError("Некорректные параметры входа (цена или сумма ордера в USDT).")

    price_dec = Decimal(str(entry_price))
    target_usdt = round_to_step(Decimal(str(order_usdt)), rules.quote_step, rounding=ROUND_DOWN)
    if target_usdt <= Decimal("0"):
        target_usdt = Decimal(str(order_usdt))

    if target_usdt < rules.min_notional:
        # Допускаем поднятие до минимального ордера биржи только если превышение <= 25%
        if rules.min_notional > target_usdt * Decimal("1.25"):
            raise ValueError(
                f"Сумма ${float(target_usdt):.2f} меньше минимума биржи "
                f"${float(rules.min_notional):.2f} для {rules.symbol}."
            )
        target_usdt = round_to_step(rules.min_notional, rules.quote_step, rounding=ROUND_UP)

    est_qty = round_to_step(target_usdt / price_dec, rules.step_size, rounding=ROUND_DOWN)
    if est_qty < rules.min_qty:
        needed_usdt = round_to_step(
            rules.min_qty * price_dec,
            rules.quote_step,
            rounding=ROUND_UP,
        )
        if needed_usdt > target_usdt * Decimal("1.25"):
            raise ValueError(
                f"Расчётный объём {format_decimal(est_qty)} {rules.base_coin} "
                f"меньше минимума {format_decimal(rules.min_qty)} для {rules.symbol}."
            )
        est_qty = rules.min_qty
        target_usdt = needed_usdt

    if est_qty > rules.max_qty:
        est_qty = round_to_step(rules.max_qty, rules.step_size, rounding=ROUND_DOWN)
        target_usdt = round_to_step(est_qty * price_dec, rules.quote_step, rounding=ROUND_DOWN)

    if est_qty <= Decimal("0"):
        raise ValueError(f"Рассчитанный объём ордера для {rules.symbol} равен 0.")

    sl_raw = price_dec * (Decimal("1") - Decimal(str(stop_loss_pct)) / Decimal("100"))
    tp_raw = price_dec * (Decimal("1") + Decimal(str(take_profit_pct)) / Decimal("100"))

    sl_price = round_to_step(sl_raw, rules.tick_size, rounding=ROUND_DOWN)
    tp_price = round_to_step(tp_raw, rules.tick_size, rounding=ROUND_UP)

    if sl_price <= Decimal("0") or sl_price >= price_dec:
        sl_price = max(rules.tick_size, round_to_step(price_dec - rules.tick_size, rules.tick_size))
    if tp_price <= price_dec:
        tp_price = round_to_step(price_dec + rules.tick_size, rules.tick_size, rounding=ROUND_UP)

    return SpotOrderPlan(
        symbol=rules.symbol,
        base_coin=rules.base_coin,
        order_usdt=target_usdt,
        estimated_quantity=est_qty,
        entry_price=price_dec,
        stop_loss_price=sl_price,
        take_profit_price=tp_price,
    )


def sign_bitget_v2_request(
    *,
    timestamp_ms: str,
    method: str,
    request_path: str,
    query_string: str = "",
    body: str = "",
    api_secret: str,
) -> str:
    """Формирует Base64(HMAC-SHA256) подпись `ACCESS-SIGN` для Bitget API v2.

    Args:
        timestamp_ms: Unix timestamp в миллисекундах (строка).
        method: HTTP-метод (`GET`, `POST`).
        request_path: Путь эндпоинта (например, `/api/v2/spot/trade/place-order`).
        query_string: Закодированные query-параметры без `?`.
        body: Сырая JSON-строка тела POST-запроса (или `""`).
        api_secret: API Secret Bitget.

    Returns:
        Base64-кодированная строка подписи.
    """
    if query_string:
        prehash = f"{timestamp_ms}{method.upper()}{request_path}?{query_string}{body}"
    else:
        prehash = f"{timestamp_ms}{method.upper()}{request_path}{body}"
    digest = hmac.new(
        api_secret.encode("utf-8"),
        prehash.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return base64.b64encode(digest).decode("utf-8")


def _extract_base_fee_from_detail(fee_detail: Any, base_coin: str) -> float:
    """Извлекает сумму комиссии в базовой монете из поля `feeDetail` ответа Bitget `orderInfo`.

    Bitget может возвращать `feeDetail` как JSON-строку или словарь вида
    `{"newFees": {"c": 0, "d": 0, ...}, "MTX": {"totalFee": "-0.185"}}`.

    Args:
        fee_detail: Сырое значение поля `feeDetail`.
        base_coin: Код базовой монеты в верхнем регистре (например, `MTX`).

    Returns:
        Положительное число комиссии, удержанной в `base_coin` (или `0.0`).
    """
    parsed = fee_detail
    if isinstance(fee_detail, str) and fee_detail.strip():
        with contextlib.suppress(ValueError, TypeError):
            parsed = json.loads(fee_detail)

    if not isinstance(parsed, dict):
        return 0.0

    coin_upper = base_coin.upper()
    for key, val in parsed.items():
        if str(key).upper() != coin_upper:
            continue
        if isinstance(val, dict):
            raw_fee = val.get("totalFee") or val.get("fee") or 0.0
            return abs(_to_float(raw_fee, 0.0))
        return abs(_to_float(val, 0.0))
    return 0.0


def _sanitize_secret(
    text: str,
    *,
    api_key: str,
    api_secret: str,
    api_passphrase: str,
) -> str:
    """Удаляет API-ключ, секрет и passphrase из текста ошибки перед записью в БД или логи."""
    cleaned = text
    for secret in (api_secret, api_passphrase, api_key):
        if secret:
            cleaned = cleaned.replace(secret, "***")
    cleaned = cleaned.strip()
    return f"{cleaned[:497]}..." if len(cleaned) > 500 else cleaned


class BitgetSpotTradingClient:
    """Асинхронный клиент Bitget Spot API v2 для цен, балансов, покупок и SL/TP plan-ордеров."""

    def __init__(
        self,
        *,
        api_key: str = "",
        api_secret: str = "",
        api_passphrase: str = "",
        mode: TradingMode = "paper",
        base_url: str = BITGET_API_BASE_URL,
        session: aiohttp.ClientSession | None = None,
        timeout_sec: float = 15.0,
    ) -> None:
        """Инициализирует торговый клиент Bitget Spot.

        Args:
            api_key: API Key Bitget Spot.
            api_secret: API Secret Bitget Spot.
            api_passphrase: API Passphrase Bitget Spot.
            mode: Режим торговли (`paper`, `demo`, `live`). В `demo` шлёт `paptrading: 1`.
            base_url: Базовый URL Bitget API (переопределяется в тестах).
            session: Внешняя `aiohttp.ClientSession` (если не передана, создаётся внутри).
            timeout_sec: Таймаут HTTP-запросов в секундах.
        """
        self._api_key = api_key.strip()
        self._api_secret = api_secret.strip()
        self._api_passphrase = api_passphrase.strip()
        self._mode: TradingMode = mode
        self._base_url = base_url.rstrip("/")
        self._session = session
        self._owns_session = session is None
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec, connect=min(5.0, timeout_sec))

        self._time_offset_ms: int = 0
        self._time_synced: bool = False
        self._rules_cache: dict[str, BitgetSpotSymbolRules] = {}
        self._rules_loaded_mono: float = 0.0

    @property
    def mode(self) -> TradingMode:
        """Возвращает режим торговли клиента."""
        return self._mode

    @property
    def has_credentials(self) -> bool:
        """Показывает, заданы ли все 3 реквизита Bitget (Key, Secret, Passphrase)."""
        return bool(self._api_key and self._api_secret and self._api_passphrase)

    async def close(self) -> None:
        """Закрывает собственную HTTP-сессию, если она была создана внутри клиента."""
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    def _ensure_session(self) -> aiohttp.ClientSession:
        """Лениво создаёт `aiohttp.ClientSession`."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=self._timeout,
                headers={"User-Agent": "bitget-spot-robot-detector/0.1"},
            )
            self._owns_session = True
        return self._session

    async def sync_server_time(self) -> int:
        """Синхронизирует смещение локальных часов относительно сервера Bitget (`public/time`)."""
        payload = await self._public_get("/api/v2/public/time")
        if isinstance(payload, dict) and str(payload.get("code", "")) == "00000":
            data = payload.get("data")
            if isinstance(data, dict) and "serverTime" in data:
                local_ms = int(time.time() * 1000)
                self._time_offset_ms = int(data["serverTime"]) - local_ms
                self._time_synced = True
        return self._time_offset_ms

    async def fetch_symbol_rules(
        self,
        symbol: str,
        *,
        refresh: bool = False,
    ) -> BitgetSpotSymbolRules:
        """Возвращает биржевые фильтры `BitgetSpotSymbolRules` для указанной спотовой пары."""
        clean = symbol.strip().upper()
        now_mono = time.monotonic()
        if refresh or not self._rules_cache or (now_mono - self._rules_loaded_mono) > 1800.0:
            payload = await self._public_get("/api/v2/spot/public/symbols")
            if not isinstance(payload, dict):
                raise ExchangeAPIError("Bitget symbols вернул некорректный ответ.")
            self._rules_cache = parse_bitget_symbol_rules(payload)
            self._rules_loaded_mono = now_mono

        rules = self._rules_cache.get(clean)
        if rules is None:
            raise ExchangeAPIError(f"Пара {clean} не найдена среди активных USDT Spot на Bitget.")
        return rules

    async def fetch_ticker_price(self, symbol: str) -> float:
        """Возвращает текущую последнюю цену пары на Bitget Spot."""
        clean = symbol.strip().upper()
        payload = await self._public_get("/api/v2/spot/market/tickers", params={"symbol": clean})
        tickers = parse_bitget_tickers_24h(payload)
        ticker = tickers.get(clean)
        if ticker is None or ticker.last_price <= 0.0:
            raise ExchangeAPIError(f"Bitget tickers не вернул цену для {clean}.")
        return ticker.last_price

    async def fetch_last_prices(self, symbols: set[str] | None = None) -> dict[str, float]:
        """Загружает актуальные цены `lastPr` для указанного набора пар на Bitget Spot."""
        payload = await self._public_get("/api/v2/spot/market/tickers")
        tickers = parse_bitget_tickers_24h(payload)
        target = {s.upper() for s in symbols} if symbols else None

        result: dict[str, float] = {}
        for sym, ticker in tickers.items():
            if target is not None and sym not in target:
                continue
            if ticker.last_price > 0.0:
                result[sym] = ticker.last_price
        return result

    async def fetch_recent_high(self, symbol: str, *, window_min: int = 30) -> float | None:
        """Возвращает максимальную цену (`high`) за последние `window_min` минут на Bitget Spot."""
        clean = symbol.strip().upper()
        limit = max(1, min(240, int(window_min)))
        payload = await self._public_get(
            "/api/v2/spot/market/candles",
            params={"symbol": clean, "granularity": "1min", "limit": str(limit)},
        )
        candles = parse_bitget_candles(payload, interval_sec=60)
        if not candles:
            return None
        max_high = max(c.high for c in candles)
        return max_high if max_high > 0.0 else None

    async def fetch_asset_balance(self, coin: str) -> SpotAssetBalance:
        """Загружает спотовый баланс указанной монеты (`GET /api/v2/spot/account/assets`)."""
        clean_coin = coin.strip().upper()
        data = await self._signed_request(
            "GET",
            "/api/v2/spot/account/assets",
            params={"coin": clean_coin},
        )
        if isinstance(data, list):
            for row in data:
                if isinstance(row, dict) and str(row.get("coin", "")).upper() == clean_coin:
                    return SpotAssetBalance(
                        coin=clean_coin,
                        available=max(0.0, _to_float(row.get("available"), 0.0)),
                        frozen=max(0.0, _to_float(row.get("frozen"), 0.0)),
                        locked=max(0.0, _to_float(row.get("locked"), 0.0)),
                    )
        return SpotAssetBalance(coin=clean_coin, available=0.0, frozen=0.0, locked=0.0)

    async def test_connection_and_balance(self) -> AccountBalanceResult:
        """Проверяет валидность API-ключей Bitget Spot и баланс USDT (Live или Demo)."""
        if not self.has_credentials:
            return AccountBalanceResult(
                ok=False,
                mode=self._mode,
                error="Укажите API Key, API Secret и API Passphrase Bitget Spot.",
            )

        try:
            await self.sync_server_time()
            usdt = await self.fetch_asset_balance("USDT")
            return AccountBalanceResult(
                ok=True,
                mode=self._mode,
                wallet_balance_usdt=round(usdt.total, 2),
                available_balance_usdt=round(usdt.available, 2),
            )
        except Exception as exc:  # noqa: BLE001
            return AccountBalanceResult(
                ok=False,
                mode=self._mode,
                error=_sanitize_secret(
                    str(exc),
                    api_key=self._api_key,
                    api_secret=self._api_secret,
                    api_passphrase=self._api_passphrase,
                ),
            )

    async def place_market_buy(
        self,
        *,
        symbol: str,
        quote_usdt: Decimal,
        client_order_id: str,
    ) -> SpotOrderExecutionResult:
        """Покупает монету на споте рыночным ордером на сумму `quote_usdt` USDT.

        На Bitget Spot v2 для `side="buy"` и `orderType="market"` параметр `size`
        задаётся в котируемой валюте (USDT).
        """
        body = {
            "symbol": symbol.upper(),
            "side": "buy",
            "orderType": "market",
            "size": format_decimal(quote_usdt),
            "clientOid": client_order_id[:40],
        }
        data = await self._signed_request("POST", "/api/v2/spot/trade/place-order", body=body)
        order_id = str(data.get("orderId", "")) if isinstance(data, dict) else ""
        cid = (
            str(data.get("clientOid", client_order_id))
            if isinstance(data, dict)
            else client_order_id
        )
        return SpotOrderExecutionResult(
            order_id=order_id,
            client_order_id=cid,
            status="submitted",
            avg_price=0.0,
            executed_base_qty=0.0,
            executed_quote_usd=float(quote_usdt),
        )

    async def place_market_sell(
        self,
        *,
        symbol: str,
        base_quantity: Decimal,
        client_order_id: str = "",
    ) -> SpotOrderExecutionResult:
        """Продаёт монету на споте рыночным ордером (`size` в базовой монете)."""
        body: dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": "sell",
            "orderType": "market",
            "size": format_decimal(base_quantity),
        }
        if client_order_id:
            body["clientOid"] = client_order_id[:40]
        data = await self._signed_request("POST", "/api/v2/spot/trade/place-order", body=body)
        order_id = str(data.get("orderId", "")) if isinstance(data, dict) else ""
        cid = (
            str(data.get("clientOid", client_order_id))
            if isinstance(data, dict)
            else client_order_id
        )
        return SpotOrderExecutionResult(
            order_id=order_id,
            client_order_id=cid,
            status="submitted",
            avg_price=0.0,
            executed_base_qty=float(base_quantity),
            executed_quote_usd=0.0,
        )

    async def fetch_order_info(
        self,
        *,
        order_id: str,
        base_coin: str = "",
    ) -> SpotOrderExecutionResult | None:
        """Загружает фактические детали исполнения спотового ордера (`orderInfo`)."""
        if not order_id:
            return None
        data = await self._signed_request(
            "GET",
            "/api/v2/spot/trade/orderInfo",
            params={"orderId": order_id},
        )
        row: dict[str, Any] | None = None
        if isinstance(data, list) and data and isinstance(data[0], dict):
            row = data[0]
        elif isinstance(data, dict):
            row = data
        if row is None:
            return None

        base_vol = _to_float(row.get("baseVolume"), 0.0)
        quote_vol = _to_float(row.get("quoteVolume"), 0.0)
        avg_price = _to_float(row.get("priceAvg"), 0.0)
        if avg_price <= 0.0 and base_vol > 0.0 and quote_vol > 0.0:
            avg_price = quote_vol / base_vol
        fee_base = (
            _extract_base_fee_from_detail(row.get("feeDetail"), base_coin) if base_coin else 0.0
        )

        return SpotOrderExecutionResult(
            order_id=str(row.get("orderId", order_id)),
            client_order_id=str(row.get("clientOid", "")),
            status=str(row.get("status", "")).lower(),
            avg_price=avg_price,
            executed_base_qty=base_vol,
            executed_quote_usd=quote_vol,
            fee_base_qty=fee_base,
        )

    async def place_plan_sell(
        self,
        *,
        symbol: str,
        trigger_price: Decimal,
        base_quantity: Decimal,
        client_order_id: str,
    ) -> SpotOrderExecutionResult:
        """Выставляет рыночный условный ордер продажи (SL или TP) через `place-plan-order`.

        Использует `orderType="market"` и `triggerType="fill_price"`, чтобы на тонком
        спотовом стакане ордер гарантированно исполнился при касании триггерной цены.
        """
        body = {
            "symbol": symbol.upper(),
            "side": "sell",
            "triggerPrice": format_decimal(trigger_price),
            "triggerType": "fill_price",
            "orderType": "market",
            "planType": "amount",
            "size": format_decimal(base_quantity),
            "clientOid": client_order_id[:40],
        }
        data = await self._signed_request("POST", "/api/v2/spot/trade/place-plan-order", body=body)
        order_id = str(data.get("orderId", "")) if isinstance(data, dict) else ""
        cid = (
            str(data.get("clientOid", client_order_id))
            if isinstance(data, dict)
            else client_order_id
        )
        return SpotOrderExecutionResult(
            order_id=order_id,
            client_order_id=cid,
            status="live",
            avg_price=0.0,
            executed_base_qty=float(base_quantity),
            executed_quote_usd=0.0,
        )

    async def cancel_plan_order(self, symbol: str, order_id: str) -> None:
        """Отменяет активный plan-ордер Bitget Spot, игнорируя ошибку уже закрытого ордера."""
        if not order_id:
            return
        try:
            await self._signed_request(
                "POST",
                "/api/v2/spot/trade/cancel-plan-order",
                body={"symbol": symbol.upper(), "orderId": order_id},
            )
        except ExchangeAPIError as exc:
            if any(f"code={code}" in str(exc) for code in _BITGET_ORDER_NOT_FOUND_CODES):
                return
            logger.warning(
                "Не удалось отменить plan-ордер {oid} по {sym}: {err}",
                oid=order_id,
                sym=symbol,
                err=exc,
            )

    async def fetch_current_plan_orders(self, symbol: str) -> list[dict[str, Any]]:
        """Возвращает список текущих активных (не сработавших) plan-ордеров по символу."""
        data = await self._signed_request(
            "GET",
            "/api/v2/spot/trade/current-plan-order",
            params={"symbol": symbol.upper(), "limit": "50"},
        )
        return self._unwrap_plan_order_list(data)

    async def fetch_history_plan_orders(
        self,
        symbol: str,
        *,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Возвращает историю сработавших/отменённых plan-ордеров по символу."""
        now_ms = int(time.time() * 1000)
        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "startTime": str(start_time_ms if start_time_ms is not None else now_ms - 86_400_000),
            "endTime": str(end_time_ms if end_time_ms is not None else now_ms + 60_000),
            "limit": "50",
        }
        data = await self._signed_request(
            "GET",
            "/api/v2/spot/trade/history-plan-order",
            params=params,
        )
        return self._unwrap_plan_order_list(data)

    @staticmethod
    def _unwrap_plan_order_list(data: Any) -> list[dict[str, Any]]:
        """Извлекает список словарей plan-ордеров из ответа Bitget (`orderList` или список)."""
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        if isinstance(data, dict):
            raw_list = data.get("orderList") or data.get("list") or []
            if isinstance(raw_list, list):
                return [item for item in raw_list if isinstance(item, dict)]
        return []

    async def _public_get(self, path: str, *, params: dict[str, Any] | None = None) -> Any:
        """Выполняет публичный GET-запрос к Bitget API v2."""
        url = f"{self._base_url}{path}"
        session = self._ensure_session()
        try:
            async with session.get(url, params=params) as resp:
                body_text = await resp.text()
                if resp.status != 200:
                    raise ExchangeAPIError(
                        f"Bitget HTTP {resp.status} on {path}: {body_text[:250]}",
                        status_code=resp.status,
                    )
                return json.loads(body_text)
        except ExchangeAPIError:
            raise
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            raise ExchangeAPIError(f"Bitget network error on {path}: {exc}") from exc

    async def _signed_request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        retry_on_timestamp: bool = True,
    ) -> Any:
        """Выполняет подписанный запрос к Bitget API v2 с автосинхронизацией времени."""
        if not self.has_credentials:
            raise ExchangeAPIError("Не заданы BITGET_API_KEY, BITGET_API_SECRET или PASSPHRASE.")

        if not self._time_synced:
            with contextlib.suppress(Exception):
                await self.sync_server_time()

        upper_method = method.upper()
        query_string = ""
        if params:
            ordered = [(k, str(v)) for k, v in sorted(params.items()) if v is not None]
            query_string = urlencode(ordered)

        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        ts_str = str(int(time.time() * 1000) + self._time_offset_ms)
        signature = sign_bitget_v2_request(
            timestamp_ms=ts_str,
            method=upper_method,
            request_path=path,
            query_string=query_string,
            body=body_str,
            api_secret=self._api_secret,
        )

        headers: dict[str, str] = {
            "ACCESS-KEY": self._api_key,
            "ACCESS-SIGN": signature,
            "ACCESS-TIMESTAMP": ts_str,
            "ACCESS-PASSPHRASE": self._api_passphrase,
            "Content-Type": "application/json",
            "locale": "en-US",
        }
        # Режим Demo Trading Bitget включается заголовком paptrading: 1
        if self._mode == "demo":
            headers["paptrading"] = "1"

        url = f"{self._base_url}{path}"
        if query_string:
            url = f"{url}?{query_string}"

        session = self._ensure_session()
        try:
            async with session.request(
                upper_method,
                url,
                data=body_str if body_str else None,
                headers=headers,
            ) as resp:
                raw_text = await resp.text()
                parsed: dict[str, Any] | None = None
                with contextlib.suppress(ValueError, TypeError):
                    obj = json.loads(raw_text)
                    if isinstance(obj, dict):
                        parsed = obj

                if parsed is not None:
                    code = str(parsed.get("code", ""))
                    if resp.status == 200 and code == "00000":
                        return parsed.get("data")

                    if code in _BITGET_TIMESTAMP_CODES and retry_on_timestamp:
                        logger.warning(
                            "Bitget timestamp error ({code}), синхронизируем время...", code=code
                        )
                        await self.sync_server_time()
                        return await self._signed_request(
                            method,
                            path,
                            params=params,
                            body=body,
                            retry_on_timestamp=False,
                        )

                    msg = str(parsed.get("msg") or raw_text[:250])
                    raise ExchangeAPIError(
                        _sanitize_secret(
                            f"Bitget API error on {path} (HTTP {resp.status}, code={code}): {msg}",
                            api_key=self._api_key,
                            api_secret=self._api_secret,
                            api_passphrase=self._api_passphrase,
                        ),
                        status_code=resp.status,
                    )

                raise ExchangeAPIError(
                    _sanitize_secret(
                        f"Bitget HTTP {resp.status} on {path}: {raw_text[:250]}",
                        api_key=self._api_key,
                        api_secret=self._api_secret,
                        api_passphrase=self._api_passphrase,
                    ),
                    status_code=resp.status,
                )
        except ExchangeAPIError:
            raise
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise ExchangeAPIError(
                _sanitize_secret(
                    f"Bitget network error on {path}: {exc}",
                    api_key=self._api_key,
                    api_secret=self._api_secret,
                    api_passphrase=self._api_passphrase,
                )
            ) from exc
