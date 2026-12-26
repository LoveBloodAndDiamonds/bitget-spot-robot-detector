"""Роуты страницы «Диагностика» с автообновлением каждые 5 секунд."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.formatting import format_datetime, format_timestamp_ms
from app.db.models import WorkerHeartbeat
from app.db.repositories import HeartbeatRepository, SignalRepository, SignalStats
from app.web.auth import require_page_auth
from app.web.deps import (
    WORKER_ONLINE_THRESHOLD_SEC,
    get_db_session,
    get_resources,
)

diagnostics_router = APIRouter(tags=["diagnostics"])


@dataclass(frozen=True, slots=True)
class SyncItemView:
    """Модель отображения состояния синхронизации одного биржевого справочника."""

    title: str
    subtitle: str
    status: str
    status_label: str
    count: int
    last_ok_label: str
    last_error: str | None


@dataclass(frozen=True, slots=True)
class DiagnosticsSnapshot:
    """Агрегированная модель данных для отображения вкладки «Диагностика»."""

    has_heartbeat: bool
    is_online: bool
    uptime_label: str
    heartbeat_age_label: str
    heartbeat_time_label: str

    shards_active: int
    shards_total: int
    reconnects_total: int
    parse_errors_total: int

    spot_symbols_count: int
    pure_spot_symbols_count: int
    exclude_futures_symbols: bool

    trades_per_sec: float
    trades_total: int
    last_trade_label: str

    signals_emitted_session: int
    active_sessions_count: int
    signal_queue_size: int
    telegram_queue_size: int
    telegram_enabled: bool
    periodic_enabled: bool
    trading_enabled: bool
    trading_mode: str

    sync_items: list[SyncItemView]
    stats_1h: SignalStats
    stats_24h: SignalStats


def _safe_int(value: Any, default: int = 0) -> int:
    """Безопасно приводит значение метрики к целому числу."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    """Безопасно приводит значение метрики к `float`."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _format_uptime(seconds: float) -> str:
    """Форматирует длительность работы воркера в компактную русскую строку."""
    total = max(0, int(seconds))
    days, rem = divmod(total, 86_400)
    hours, rem = divmod(rem, 3_600)
    minutes, secs = divmod(rem, 60)

    if days > 0:
        return f"{days}д {hours}ч {minutes}м"
    if hours > 0:
        return f"{hours}ч {minutes}м"
    if minutes > 0:
        return f"{minutes}м {secs}с"
    return f"{secs}с"


def _parse_iso_to_label(raw_iso: Any, *, tz_name: str) -> str:
    """Преобразует ISO-8601 строку времени в отображаемую метку в `tz_name`."""
    if not isinstance(raw_iso, str) or not raw_iso.strip():
        return "—"
    try:
        dt = datetime.fromisoformat(raw_iso.replace("Z", "+00:00"))
    except ValueError:
        return raw_iso
    return format_datetime(dt, tz_name=tz_name, include_date=True)


def _build_sync_item(
    *,
    title: str,
    subtitle: str,
    raw: Any,
    tz_name: str,
) -> SyncItemView:
    """Формирует `SyncItemView` для одного справочника из `metrics["sync"]`."""
    data = raw if isinstance(raw, dict) else {}
    status_code = str(data.get("status") or "pending").lower()
    if status_code == "ok":
        status_label = "OK"
    elif status_code == "error":
        status_label = "Ошибка"
    else:
        status_code = "pending"
        status_label = "Ожидание"

    raw_error = data.get("last_error")
    last_error = str(raw_error).strip() if raw_error else None

    return SyncItemView(
        title=title,
        subtitle=subtitle,
        status=status_code,
        status_label=status_label,
        count=max(0, _safe_int(data.get("count"), 0)),
        last_ok_label=_parse_iso_to_label(data.get("last_ok_at"), tz_name=tz_name),
        last_error=last_error,
    )


def build_diagnostics_snapshot(
    *,
    heartbeat: WorkerHeartbeat | None,
    stats_1h: SignalStats,
    stats_24h: SignalStats,
    tz_name: str,
    now: datetime | None = None,
) -> DiagnosticsSnapshot:
    """Собирает единый объект `DiagnosticsSnapshot` из `WorkerHeartbeat` и статистики БД."""
    current_now = now or datetime.now(UTC)
    metrics: dict[str, Any] = (
        heartbeat.metrics if heartbeat is not None and isinstance(heartbeat.metrics, dict) else {}
    )
    raw_sync = metrics.get("sync")
    sync_map: dict[str, Any] = raw_sync if isinstance(raw_sync, dict) else {}

    if heartbeat is not None:
        updated_at = (
            heartbeat.updated_at.replace(tzinfo=UTC)
            if heartbeat.updated_at.tzinfo is None
            else heartbeat.updated_at
        )
        started_at = (
            heartbeat.started_at.replace(tzinfo=UTC)
            if heartbeat.started_at.tzinfo is None
            else heartbeat.started_at
        )
        age_sec = max(0.0, (current_now - updated_at).total_seconds())
        is_online = age_sec <= WORKER_ONLINE_THRESHOLD_SEC
        uptime_label = _format_uptime((current_now - started_at).total_seconds())
        heartbeat_age_label = f"{int(age_sec)}с назад"
        heartbeat_time_label = format_datetime(updated_at, tz_name=tz_name, include_date=False)
    else:
        is_online = False
        uptime_label = "—"
        heartbeat_age_label = "нет данных"
        heartbeat_time_label = "—"

    raw_last_trade_ms = metrics.get("last_trade_ts_ms")
    last_trade_ms = _safe_int(raw_last_trade_ms, 0)
    last_trade_label = (
        format_timestamp_ms(last_trade_ms, tz_name=tz_name, include_date=False, include_ms=False)
        if last_trade_ms > 0
        else "—"
    )

    spot_symbols = max(
        0,
        _safe_int(metrics.get("spot_symbols_count"), _safe_int(metrics.get("symbols_total"), 0)),
    )
    pure_spot_symbols = max(
        0,
        _safe_int(metrics.get("pure_spot_symbols_count"), 0),
    )

    sync_items = [
        _build_sync_item(
            title="Bitget Spot Symbols",
            subtitle="Список активных USDT-пар (раз в 30 мин)",
            raw=sync_map.get("bitget_spot_symbols"),
            tz_name=tz_name,
        ),
        _build_sync_item(
            title="Bitget Futures Contracts",
            subtitle="Справочник фьючерсов Bitget для фильтра «чистый спот» (раз в 30 мин)",
            raw=sync_map.get("bitget_futures_contracts"),
            tz_name=tz_name,
        ),
        _build_sync_item(
            title="Bitget Spot 24h Tickers",
            subtitle="Суточные объёмы торгов в USDT (раз в 20 с)",
            raw=sync_map.get("bitget_tickers_24h"),
            tz_name=tz_name,
        ),
    ]

    return DiagnosticsSnapshot(
        has_heartbeat=heartbeat is not None,
        is_online=is_online,
        uptime_label=uptime_label,
        heartbeat_age_label=heartbeat_age_label,
        heartbeat_time_label=heartbeat_time_label,
        shards_active=max(0, _safe_int(metrics.get("shards_active"), 0)),
        shards_total=max(0, _safe_int(metrics.get("shards_total"), 0)),
        reconnects_total=max(0, _safe_int(metrics.get("reconnects_total"), 0)),
        parse_errors_total=max(0, _safe_int(metrics.get("parse_errors_total"), 0)),
        spot_symbols_count=spot_symbols,
        pure_spot_symbols_count=pure_spot_symbols,
        exclude_futures_symbols=bool(metrics.get("exclude_futures_symbols", False)),
        trades_per_sec=max(0.0, _safe_float(metrics.get("trades_per_sec"), 0.0)),
        trades_total=max(0, _safe_int(metrics.get("trades_total"), 0)),
        last_trade_label=last_trade_label,
        signals_emitted_session=max(0, _safe_int(metrics.get("signals_emitted_session"), 0)),
        active_sessions_count=max(0, _safe_int(metrics.get("active_sessions_count"), 0)),
        signal_queue_size=max(0, _safe_int(metrics.get("signal_queue_size"), 0)),
        telegram_queue_size=max(0, _safe_int(metrics.get("telegram_queue_size"), 0)),
        telegram_enabled=bool(metrics.get("telegram_enabled", False)),
        periodic_enabled=bool(metrics.get("periodic_enabled", False)),
        trading_enabled=bool(metrics.get("trading_enabled", False)),
        trading_mode=str(metrics.get("trading_mode") or "paper"),
        sync_items=sync_items,
        stats_1h=stats_1h,
        stats_24h=stats_24h,
    )


async def _load_diagnostics_snapshot(
    request: Request,
    session: AsyncSession,
) -> DiagnosticsSnapshot:
    """Загружает `WorkerHeartbeat` и статистику сигналов за 1ч и 24ч из БД."""
    resources = get_resources(request)
    now = datetime.now(UTC)

    heartbeat = await HeartbeatRepository.get(session)
    stats_1h = await SignalRepository.get_stats(session, since=now - timedelta(hours=1))
    stats_24h = await SignalRepository.get_stats(session, since=now - timedelta(hours=24))

    return build_diagnostics_snapshot(
        heartbeat=heartbeat,
        stats_1h=stats_1h,
        stats_24h=stats_24h,
        tz_name=resources.env.display_tz,
        now=now,
    )


@diagnostics_router.get("/diagnostics", response_class=HTMLResponse)
async def diagnostics_page(
    request: Request,
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отображает страницу «Диагностика» с автообновлением раз в 5 секунд."""
    resources = get_resources(request)
    snapshot = await _load_diagnostics_snapshot(request, session)

    return resources.templates.TemplateResponse(
        request=request,
        name="diagnostics.html",
        context={
            "page_title": "Диагностика — Bitget Spot Robot Detector",
            "active_nav": "diagnostics",
            "current_user": user,
            "diag": snapshot,
        },
    )


@diagnostics_router.get("/partials/diagnostics", response_class=HTMLResponse)
async def diagnostics_partial(
    request: Request,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Возвращает HTMX-фрагмент тела диагностики для автообновления каждые 5 секунд."""
    resources = get_resources(request)
    snapshot = await _load_diagnostics_snapshot(request, session)

    return resources.templates.TemplateResponse(
        request=request,
        name="partials/diagnostics_body.html",
        context={"diag": snapshot},
    )
