"""Публичный интерфейс пакета ядра детектора `app.detector`."""

from app.detector.aggregator import SliceAggregator
from app.detector.engine import DetectorEngine, compute_baseline_metrics
from app.detector.models import (
    DetectionMode,
    DetectionResult,
    PeriodicMatch,
    RawTrade,
    SymbolContext,
    TradeSide,
    TradeSlice,
)
from app.detector.periodic import detect_periodic

__all__ = [
    "DetectionMode",
    "DetectionResult",
    "DetectorEngine",
    "PeriodicMatch",
    "RawTrade",
    "SliceAggregator",
    "SymbolContext",
    "TradeSide",
    "TradeSlice",
    "compute_baseline_metrics",
    "detect_periodic",
]
