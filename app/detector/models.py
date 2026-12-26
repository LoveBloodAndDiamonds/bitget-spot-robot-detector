"""Доменные модели ядра детектора алгоритмических BUY-роботов на Bitget Spot."""

from dataclasses import dataclass, field
from typing import Any, Literal

from app.db.repositories import SignalCreateDTO

TradeSide = Literal["BUY", "SELL"]
DetectionMode = Literal["periodic"]


@dataclass(slots=True, frozen=True)
class RawTrade:
    """Сырая сделка из потока Bitget Spot (`trade` WS или REST `fills`)."""

    symbol: str
    ts_ms: int
    price: float
    qty: float
    is_buyer_maker: bool
    trade_id: int = 0

    @property
    def side(self) -> TradeSide:
        """Возвращает агрессивную (taker) сторону сделки.

        Returns:
            `"BUY"` если покупатель был тейкером (`is_buyer_maker=False`), иначе `"SELL"`.
        """
        return "SELL" if self.is_buyer_maker else "BUY"

    @property
    def notional_usd(self) -> float:
        """Возвращает номинальный объём сделки в USDT.

        Returns:
            Произведение цены на объём базовой монеты.
        """
        return self.price * self.qty


@dataclass(slots=True)
class TradeSlice:
    """Агрегированный рыночный удар одной стороны, склеенный в пределах `slice_merge_ms`."""

    symbol: str
    side: TradeSide
    ts_ms: int
    last_ts_ms: int
    qty: float
    notional_usd: float
    vwap_price: float
    raw_trades_count: int = 1

    def merge_trade(self, trade: RawTrade) -> None:
        """Добавляет ещё одну сырую сделку той же стороны к текущему удару.

        Args:
            trade: Сырая сделка, попавшая в окно склейки удара.
        """
        self.qty += trade.qty
        self.notional_usd += trade.notional_usd
        self.raw_trades_count += 1
        if trade.ts_ms < self.ts_ms:
            self.ts_ms = trade.ts_ms
        if trade.ts_ms > self.last_ts_ms:
            self.last_ts_ms = trade.ts_ms
        if self.qty > 0.0:
            self.vwap_price = self.notional_usd / self.qty


@dataclass(slots=True, frozen=True)
class SymbolContext:
    """Рыночный контекст спотовой пары из справочников Bitget (24h объём и наличие фьючерса)."""

    volume_24h_usd: float = 0.0
    has_bitget_futures: bool = False


@dataclass(slots=True, frozen=True)
class PeriodicMatch:
    """Результат срабатывания периодического детектора (`Periodic`)."""

    chain: tuple[TradeSlice, ...]
    period_sec: float
    period_std_sec: float
    ticks_count: int
    duration_sec: float
    total_usd: float
    buy_ratio_pct: float
    confidence_score: float


@dataclass(slots=True, frozen=True)
class DetectionResult:
    """Итоговый сигнал обнаружения BUY-робота, готовый к сохранению в БД и отправке."""

    detected_at_ms: int
    symbol: str
    detector_mode: DetectionMode
    period_sec: float | None
    period_std_sec: float | None
    ticks_count: int
    duration_sec: float
    slice_min_usd: float
    slice_max_usd: float
    slice_avg_usd: float
    total_usd: float
    buy_ratio_pct: float
    price_start: float
    price_detect: float
    price_change_pct: float
    volume_24h_usd: float
    baseline_tpm: float
    baseline_usd_per_min: float
    confidence_score: float
    slices_json: list[dict[str, Any]] = field(default_factory=list)
    started_at_ms: int = 0
    price_max: float = 0.0

    def to_signal_dto(self) -> SignalCreateDTO:
        """Преобразует результат детекции в транспортную модель для `SignalRepository.create`.

        Returns:
            Экземпляр `SignalCreateDTO` с заполненными стартовыми и сессионными полями.
        """
        resolved_start_ms = (
            self.started_at_ms
            if self.started_at_ms > 0
            else max(0, self.detected_at_ms - int(round(self.duration_sec * 1000)))
        )
        resolved_price_max = (
            self.price_max if self.price_max > 0.0 else max(self.price_start, self.price_detect)
        )
        return SignalCreateDTO(
            detected_at_ms=self.detected_at_ms,
            started_at_ms=resolved_start_ms,
            last_hit_at_ms=self.detected_at_ms,
            status="active",
            symbol=self.symbol,
            detector_mode=self.detector_mode,
            period_sec=self.period_sec,
            period_std_sec=self.period_std_sec,
            ticks_count=self.ticks_count,
            duration_sec=self.duration_sec,
            slice_min_usd=self.slice_min_usd,
            slice_max_usd=self.slice_max_usd,
            slice_avg_usd=self.slice_avg_usd,
            total_usd=self.total_usd,
            buy_ratio_pct=self.buy_ratio_pct,
            price_start=self.price_start,
            price_detect=self.price_detect,
            price_last=self.price_detect,
            price_max=resolved_price_max,
            price_change_pct=self.price_change_pct,
            session_price_change_pct=self.price_change_pct,
            volume_24h_usd=self.volume_24h_usd,
            baseline_tpm=self.baseline_tpm,
            baseline_usd_per_min=self.baseline_usd_per_min,
            confidence_score=self.confidence_score,
            slices_json=self.slices_json,
            recent_slices_json=list(self.slices_json),
        )
