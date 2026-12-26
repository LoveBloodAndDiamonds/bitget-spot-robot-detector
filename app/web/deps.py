"""Общие зависимости, ресурсы приложения и Jinja2-фильтры веб-интерфейса."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import Request
from fastapi.templating import Jinja2Templates
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import DatabaseManager
from app.core.env import EnvSettings
from app.core.formatting import (
    build_bitget_spot_url,
    format_datetime,
    format_duration,
    format_percent,
    format_price,
    format_timestamp_ms,
    format_usd,
)
from app.db.models import Signal, WorkerHeartbeat
from app.exchanges.bitget_rest import BitgetSpotRestClient

WEB_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = WEB_DIR / "templates"
STATIC_DIR = WEB_DIR / "static"

# Порог актуальности heartbeat воркера (воркер обновляет запись раз в 5 секунд)
WORKER_ONLINE_THRESHOLD_SEC = 30.0

_MODE_LABELS: dict[str, str] = {
    "periodic": "Periodic",
}


@dataclass(slots=True)
class WebResources:
    """Контейнер разделяемых ресурсов веб-приложения, хранимый в `app.state`."""

    env: EnvSettings
    db: DatabaseManager
    bitget_rest: BitgetSpotRestClient
    templates: Jinja2Templates


@dataclass(frozen=True, slots=True)
class LiveStatus:
    """Краткий статус воркера для бейджа `LIVE · N монет` в панели ленты."""

    is_online: bool
    symbols_count: int
    label: str
    updated_ago_sec: int | None


@dataclass(frozen=True, slots=True)
class SessionSummary:
    """Безопасная сводка метрик живой или завершённой сессии робота для шаблонов Jinja2."""

    is_active: bool
    status: str
    started_at_ms: int
    last_hit_at_ms: int
    ticks_count: int
    total_usd: float
    avg_slice_usd: float
    duration_sec: float
    buy_ratio_pct: float
    price_start: float
    price_last: float
    price_max: float
    price_change_pct: float
    price_max_change_pct: float


def build_session_summary(signal: Signal) -> SessionSummary:
    """Извлекает согласованные метрики сессии из `Signal` с fallback на стартовый снимок."""
    status = str(getattr(signal, "status", None) or "finished")
    is_active = status == "active"

    raw_ticks = getattr(signal, "session_ticks_count", None)
    ticks_count = int(raw_ticks) if raw_ticks and int(raw_ticks) > 0 else int(signal.ticks_count)

    raw_total = getattr(signal, "session_total_usd", None)
    total_usd = (
        float(raw_total) if raw_total and float(raw_total) > 0.0 else float(signal.total_usd)
    )
    avg_slice_usd = round(total_usd / max(1, ticks_count), 2)

    raw_dur = getattr(signal, "session_duration_sec", None)
    duration_sec = (
        float(raw_dur)
        if raw_dur is not None and float(raw_dur) > 0.0
        else float(signal.duration_sec)
    )

    raw_buy_ratio = getattr(signal, "session_buy_ratio_pct", None)
    buy_ratio_pct = (
        float(raw_buy_ratio)
        if raw_buy_ratio is not None and float(raw_buy_ratio) > 0.0
        else float(signal.buy_ratio_pct)
    )

    price_start = float(signal.price_start)
    raw_price_last = getattr(signal, "price_last", None)
    price_last = (
        float(raw_price_last)
        if raw_price_last is not None and float(raw_price_last) > 0.0
        else float(signal.price_detect)
    )
    raw_price_max = getattr(signal, "price_max", None)
    price_max = (
        float(raw_price_max)
        if raw_price_max is not None and float(raw_price_max) > 0.0
        else max(price_start, price_last)
    )

    raw_chg = getattr(signal, "session_price_change_pct", None)
    if raw_chg is not None and (raw_price_last is not None and float(raw_price_last) > 0.0):
        price_change_pct = float(raw_chg)
    else:
        price_change_pct = float(signal.price_change_pct)

    price_max_change_pct = (
        round(((price_max - price_start) / price_start) * 100.0, 2) if price_start > 0.0 else 0.0
    )

    raw_started = getattr(signal, "started_at_ms", None)
    started_at_ms = (
        int(raw_started)
        if raw_started and int(raw_started) > 0
        else max(0, int(signal.detected_at_ms) - int(round(signal.duration_sec * 1000)))
    )
    raw_last_hit = getattr(signal, "last_hit_at_ms", None)
    last_hit_at_ms = (
        int(raw_last_hit) if raw_last_hit and int(raw_last_hit) > 0 else int(signal.detected_at_ms)
    )

    return SessionSummary(
        is_active=is_active,
        status=status,
        started_at_ms=started_at_ms,
        last_hit_at_ms=last_hit_at_ms,
        ticks_count=ticks_count,
        total_usd=total_usd,
        avg_slice_usd=avg_slice_usd,
        duration_sec=duration_sec,
        buy_ratio_pct=buy_ratio_pct,
        price_start=price_start,
        price_last=price_last,
        price_max=price_max,
        price_change_pct=price_change_pct,
        price_max_change_pct=price_max_change_pct,
    )


def _plural_ru(number: int, one: str, few: str, many: str) -> str:
    """Склоняет русское существительное в зависимости от целого числа."""
    n = abs(int(number)) % 100
    n1 = n % 10
    if 10 < n < 20:
        return many
    if n1 == 1:
        return one
    if 2 <= n1 <= 4:
        return few
    return many


def plural_hits(count: int) -> str:
    """Форматирует число ударов робота со склонением (`4 удара`, `5 ударов`)."""
    return f"{count} {_plural_ru(count, 'удар', 'удара', 'ударов')}"


def plural_coins(count: int) -> str:
    """Форматирует число отслеживаемых монет со склонением (`487 монет`)."""
    return f"{count} {_plural_ru(count, 'монета', 'монеты', 'монет')}"


def plural_signals(count: int) -> str:
    """Форматирует число сигналов со склонением (`1 сигнал`, `2 сигнала`, `5 сигналов`)."""
    return f"{count} {_plural_ru(count, 'сигнал', 'сигнала', 'сигналов')}"


def format_mode_label(mode: str) -> str:
    """Возвращает человекочитаемое название режима детекции."""
    return _MODE_LABELS.get(mode, "Periodic")


def build_live_status(
    heartbeat: WorkerHeartbeat | None,
    *,
    now: datetime | None = None,
) -> LiveStatus:
    """Вычисляет статус бейджа `LIVE · N монет` по последней записи `WorkerHeartbeat`."""
    if heartbeat is None:
        return LiveStatus(
            is_online=False,
            symbols_count=0,
            label="OFFLINE · воркер не запущен",
            updated_ago_sec=None,
        )

    current_now = now or datetime.now(UTC)
    updated_at = (
        heartbeat.updated_at.replace(tzinfo=UTC)
        if heartbeat.updated_at.tzinfo is None
        else heartbeat.updated_at
    )
    age_sec = max(0.0, (current_now - updated_at).total_seconds())
    is_online = age_sec <= WORKER_ONLINE_THRESHOLD_SEC

    metrics: dict[str, Any] = heartbeat.metrics if isinstance(heartbeat.metrics, dict) else {}
    raw_symbols = metrics.get("symbols_total") or metrics.get("spot_symbols_count") or 0
    try:
        symbols_count = max(0, int(raw_symbols))
    except (TypeError, ValueError):
        symbols_count = 0

    if is_online:
        label = (
            f"LIVE · {plural_coins(symbols_count)}" if symbols_count > 0 else "LIVE · подключение"
        )
    else:
        label = f"OFFLINE · {format_duration(age_sec, decimals=0)} назад"

    return LiveStatus(
        is_online=is_online,
        symbols_count=symbols_count,
        label=label,
        updated_ago_sec=int(age_sec),
    )


def create_templates(env: EnvSettings) -> Jinja2Templates:
    """Создаёт и настраивает объект `Jinja2Templates` с фильтрами форматирования."""
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    tz_name = env.display_tz

    filters = templates.env.filters
    filters["usd"] = lambda amount, compact=False, decimals=None: format_usd(
        amount,
        compact=compact,
        decimals=decimals,
    )
    filters["price"] = lambda value, with_dollar=True: format_price(
        value,
        with_dollar=with_dollar,
    )
    filters["pct"] = lambda value, signed=False, decimals=2: format_percent(
        value,
        signed=signed,
        decimals=decimals,
    )
    filters["duration"] = lambda seconds, decimals=1: format_duration(
        seconds,
        decimals=decimals,
    )
    filters["dt_time"] = lambda dt: format_datetime(dt, tz_name=tz_name, include_date=False)
    filters["dt_full"] = lambda dt: format_datetime(dt, tz_name=tz_name, include_date=True)
    filters["ts_ms_time"] = lambda ts_ms, include_ms=False: format_timestamp_ms(
        ts_ms,
        tz_name=tz_name,
        include_date=False,
        include_ms=include_ms,
    )
    filters["bitget_url"] = build_bitget_spot_url
    filters["plural_hits"] = plural_hits
    filters["plural_signals"] = plural_signals
    filters["mode_label"] = format_mode_label
    filters["session_info"] = build_session_summary

    templates.env.globals["display_tz"] = tz_name

    return templates


def get_resources(request: Request) -> WebResources:
    """Извлекает типизированный контейнер ресурсов из `request.app.state`."""
    resources: WebResources = request.app.state.resources
    return resources


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """FastAPI-зависимость, предоставляющая асинхронную сессию PostgreSQL на время запроса."""
    resources = get_resources(request)
    async with resources.db.session() as session:
        yield session
