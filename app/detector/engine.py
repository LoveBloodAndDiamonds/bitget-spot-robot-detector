"""Движок детекции, объединяющий агрегатор, префильтры и периодический детектор `Periodic`."""

from collections.abc import Sequence
from typing import Any

from app.db.models import DetectorSettingsSchema
from app.detector.aggregator import SliceAggregator
from app.detector.models import (
    DetectionResult,
    PeriodicMatch,
    RawTrade,
    SymbolContext,
    TradeSlice,
)
from app.detector.periodic import detect_periodic

# Максимальное число ударов в JSON-снапшоте сигнала (для Proof of Robot и графика)
_MAX_SNAPSHOT_SLICES = 50
# Минимальная глубина хранения буфера ударов (15 минут)
_MIN_BUFFER_RETENTION_SEC = 900
# Длительность фонового окна для расчёта справочной активности монеты (сд/мин)
_BASELINE_WINDOW_MIN = 10


def compute_baseline_metrics(
    slices: Sequence[TradeSlice],
    *,
    until_ms: int,
    baseline_min: int = _BASELINE_WINDOW_MIN,
    observed_since_ms: int | None = None,
) -> tuple[float, float]:
    """Рассчитывает фоновую активность монеты (ударов/мин и USD/мин) до указанного момента.

    Args:
        slices: Хронологический список ударов символа.
        until_ms: Верхняя граница фонового окна (не включительно, `ts_ms < until_ms`).
        baseline_min: Целевая длительность фонового окна в минутах.
        observed_since_ms: Опциональное время старта наблюдения.

    Returns:
        Кортеж `(baseline_tpm, baseline_usd_per_min)`.
    """
    window_ms = max(1, baseline_min) * 60_000
    start_ms = until_ms - window_ms

    effective_minutes = float(max(1, baseline_min))
    if observed_since_ms is not None and observed_since_ms > start_ms:
        start_ms = observed_since_ms
        observed_sec = max(1.0, (until_ms - start_ms) / 1000.0)
        effective_minutes = max(observed_sec / 60.0, 1.0 / 60.0)

    if until_ms <= start_ms:
        return 0.0, 0.0

    count = 0
    total_usd = 0.0
    for item in slices:
        if item.ts_ms < start_ms:
            continue
        if item.ts_ms >= until_ms:
            break
        count += 1
        total_usd += item.notional_usd

    tpm = round(count / effective_minutes, 3)
    usd_per_min = round(total_usd / effective_minutes, 2)
    return tpm, usd_per_min


class DetectorEngine:
    """Координатор real-time детекции BUY-роботов по всем отслеживаемым парам Bitget Spot."""

    def __init__(
        self,
        settings: DetectorSettingsSchema | None = None,
        *,
        started_at_ms: int | None = None,
    ) -> None:
        """Инициализирует движок детекции с заданными настройками."""
        self._settings = settings or DetectorSettingsSchema()
        self._started_at_ms = started_at_ms
        self._aggregator = SliceAggregator()
        self._last_signal_ms: dict[str, int] = {}

        self._whitelist_set: set[str] = set(self._settings.whitelist)
        self._blacklist_set: set[str] = set(self._settings.blacklist)

    @property
    def settings(self) -> DetectorSettingsSchema:
        """Возвращает текущие активные настройки движка."""
        return self._settings

    @property
    def aggregator(self) -> SliceAggregator:
        """Возвращает внутренний агрегатор ударов (для диагностики и тестов)."""
        return self._aggregator

    def update_settings(self, new_settings: DetectorSettingsSchema) -> None:
        """Обновляет настройки детектора на лету без потери накопленных буферов."""
        self._settings = new_settings
        self._whitelist_set = set(new_settings.whitelist)
        self._blacklist_set = set(new_settings.blacklist)

    def set_cooldown(self, symbol: str, *, at_ms: int) -> None:
        """Явно задаёт точку отсчёта `cooldown_sec` для символа (например, после конца сессии)."""
        self._last_signal_ms[symbol.upper()] = at_ms

    def reset(self) -> None:
        """Полностью сбрасывает буферы, таймеры cooldown и время старта наблюдения."""
        self._aggregator.clear()
        self._last_signal_ms.clear()
        self._started_at_ms = None

    def ingest_trade(self, trade: RawTrade) -> TradeSlice | None:
        """Добавляет входящую сделку в буфер склейки без запуска детекторов."""
        if trade.price <= 0.0 or trade.qty <= 0.0 or trade.ts_ms <= 0:
            return None

        if self._started_at_ms is None or trade.ts_ms < self._started_at_ms:
            self._started_at_ms = trade.ts_ms

        symbol = trade.symbol.upper()
        if not self._is_symbol_allowed_by_lists(symbol):
            return None

        retention_sec = self._buffer_retention_sec()
        current_slice, _ = self._aggregator.add_trade(
            trade,
            slice_merge_ms=self._settings.slice_merge_ms,
            retention_sec=retention_sec,
        )
        return current_slice

    def evaluate_symbol(
        self,
        symbol: str,
        *,
        now_ms: int,
        context: SymbolContext | None = None,
    ) -> DetectionResult | None:
        """Запускает периодический детектор `Periodic` по накопленному буферу символа."""
        clean_symbol = symbol.upper()
        if not self._is_symbol_allowed_by_lists(clean_symbol):
            return None

        ctx = context or SymbolContext()
        if not self._passes_market_prefilters(symbol=clean_symbol, now_ms=now_ms, context=ctx):
            return None

        slices = self._aggregator.get_slices(clean_symbol)
        if not slices:
            return None

        periodic_match = detect_periodic(slices, now_ms=now_ms, settings=self._settings)
        if periodic_match is None:
            return None

        result = self._build_detection_result(
            symbol=clean_symbol,
            now_ms=now_ms,
            all_slices=slices,
            context=ctx,
            periodic_match=periodic_match,
        )
        self._last_signal_ms[clean_symbol] = now_ms
        return result

    def process_trade(
        self,
        trade: RawTrade,
        context: SymbolContext | None = None,
    ) -> DetectionResult | None:
        """Обрабатывает входящую сделку и возвращает сигнал при обнаружении BUY-робота."""
        current_slice = self.ingest_trade(trade)
        if current_slice is None:
            return None

        # Детектируем исключительно включение BUY-роботов
        if trade.side != "BUY":
            return None

        return self.evaluate_symbol(trade.symbol, now_ms=trade.ts_ms, context=context)

    def _buffer_retention_sec(self) -> int:
        """Вычисляет необходимую глубину буфера ударов в секундах."""
        return max(_MIN_BUFFER_RETENTION_SEC, self._settings.periodic_window_sec + 60)

    def _is_symbol_allowed_by_lists(self, symbol: str) -> bool:
        """Проверяет прохождение тикером списков `whitelist` и `blacklist`."""
        if symbol in self._blacklist_set:
            return False
        return not (self._whitelist_set and symbol not in self._whitelist_set)

    def _passes_market_prefilters(
        self,
        *,
        symbol: str,
        now_ms: int,
        context: SymbolContext,
    ) -> bool:
        """Проверяет рыночные префильтры (чисто спотовые монеты, 24h объём и cooldown)."""
        if self._settings.exclude_futures_symbols and context.has_bitget_futures:
            return False

        max_vol = self._settings.max_24h_volume_usd
        if max_vol > 0.0 and context.volume_24h_usd > max_vol:
            return False

        cooldown_sec = self._settings.cooldown_sec
        if cooldown_sec > 0:
            prev_ts = self._last_signal_ms.get(symbol)
            if prev_ts is not None and (now_ms - prev_ts) < cooldown_sec * 1000:
                return False

        return True

    def _build_detection_result(
        self,
        *,
        symbol: str,
        now_ms: int,
        all_slices: Sequence[TradeSlice],
        context: SymbolContext,
        periodic_match: PeriodicMatch,
    ) -> DetectionResult:
        """Собирает итоговый `DetectionResult` по результатам периодического детектора."""
        hit_slices = periodic_match.chain
        baseline_tpm, baseline_usd_per_min = compute_baseline_metrics(
            all_slices,
            until_ms=hit_slices[0].ts_ms,
            baseline_min=_BASELINE_WINDOW_MIN,
            observed_since_ms=self._started_at_ms,
        )

        notionals = [item.notional_usd for item in hit_slices]
        slice_min_usd = round(min(notionals), 2)
        slice_max_usd = round(max(notionals), 2)
        slice_avg_usd = round(sum(notionals) / len(notionals), 2)

        price_start = hit_slices[0].vwap_price
        price_detect = hit_slices[-1].vwap_price
        price_max = max(item.vwap_price for item in hit_slices)
        price_change_pct = (
            round(((price_detect - price_start) / price_start) * 100.0, 4)
            if price_start > 0.0
            else 0.0
        )

        slices_json = _build_slices_snapshot(
            all_slices=all_slices,
            hit_slices=hit_slices,
            now_ms=now_ms,
            window_sec=self._settings.periodic_window_sec,
        )

        return DetectionResult(
            detected_at_ms=now_ms,
            started_at_ms=hit_slices[0].ts_ms,
            symbol=symbol,
            detector_mode="periodic",
            period_sec=periodic_match.period_sec,
            period_std_sec=periodic_match.period_std_sec,
            ticks_count=periodic_match.ticks_count,
            duration_sec=periodic_match.duration_sec,
            slice_min_usd=slice_min_usd,
            slice_max_usd=slice_max_usd,
            slice_avg_usd=slice_avg_usd,
            total_usd=periodic_match.total_usd,
            buy_ratio_pct=periodic_match.buy_ratio_pct,
            price_start=price_start,
            price_detect=price_detect,
            price_max=price_max,
            price_change_pct=price_change_pct,
            volume_24h_usd=round(context.volume_24h_usd, 2),
            baseline_tpm=baseline_tpm,
            baseline_usd_per_min=baseline_usd_per_min,
            confidence_score=periodic_match.confidence_score,
            slices_json=slices_json,
        )


def _build_slices_snapshot(
    *,
    all_slices: Sequence[TradeSlice],
    hit_slices: Sequence[TradeSlice],
    now_ms: int,
    window_sec: int,
) -> list[dict[str, Any]]:
    """Формирует JSON-снапшот до 50 ударов вокруг серии для таблицы Proof of Robot и графика."""
    hit_ids = {id(item) for item in hit_slices}
    start_ms = min(hit_slices[0].ts_ms, now_ms - window_sec * 1000)

    window_items = [item for item in all_slices if start_ms <= item.ts_ms <= now_ms]
    if len(window_items) > _MAX_SNAPSHOT_SLICES:
        tail_items = window_items[-_MAX_SNAPSHOT_SLICES:]
        tail_ids = {id(item) for item in tail_items}
        missing_hits = [item for item in hit_slices if id(item) not in tail_ids]
        selected = sorted(
            [*missing_hits, *tail_items[len(missing_hits) :]],
            key=lambda item: item.ts_ms,
        )
    else:
        selected = window_items

    snapshot: list[dict[str, Any]] = []
    prev_hit_ts_ms: int | None = None
    for item in selected:
        is_hit = id(item) in hit_ids
        dt_prev_sec: float | None = None
        if is_hit:
            if prev_hit_ts_ms is not None:
                dt_prev_sec = round((item.ts_ms - prev_hit_ts_ms) / 1000.0, 3)
            prev_hit_ts_ms = item.ts_ms

        snapshot.append(
            {
                "ts_ms": item.ts_ms,
                "side": item.side,
                "qty": round(item.qty, 6),
                "notional_usd": round(item.notional_usd, 2),
                "vwap_price": item.vwap_price,
                "raw_trades_count": item.raw_trades_count,
                "is_chain_hit": is_hit,
                "dt_prev_sec": dt_prev_sec,
            }
        )

    return snapshot
