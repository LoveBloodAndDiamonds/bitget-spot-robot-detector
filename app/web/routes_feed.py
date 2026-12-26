"""Роуты главной ленты сигналов, HTMX-обновлений и API уведомлений."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, cast

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.formatting import format_duration, format_price, format_usd
from app.db.repositories import HeartbeatRepository, SignalFilter, SignalRepository
from app.web.auth import require_api_auth, require_page_auth
from app.web.deps import (
    build_live_status,
    format_mode_label,
    get_db_session,
    get_resources,
)

feed_router = APIRouter(tags=["feed"])

DEFAULT_FEED_LIMIT = 30
FEED_LIMIT_STEP = 30
MAX_FEED_LIMIT = 200

PeriodParam = Literal["1h", "6h", "24h", "all"]

_PERIOD_DELTAS: dict[str, timedelta | None] = {
    "1h": timedelta(hours=1),
    "6h": timedelta(hours=6),
    "24h": timedelta(hours=24),
    "all": None,
}


@dataclass(frozen=True, slots=True)
class FeedQueryState:
    """Нормализованные параметры фильтрации и пагинации ленты сигналов."""

    q: str
    period: PeriodParam
    limit: int
    next_limit: int


def _normalize_feed_query(
    *,
    q: str,
    period: str,
    limit: int,
) -> tuple[FeedQueryState, SignalFilter]:
    """Валидирует query-параметры ленты и строит `SignalFilter` для репозитория."""
    clean_q = q.strip().upper()[:32]
    clean_period = cast(PeriodParam, period if period in _PERIOD_DELTAS else "24h")
    clean_limit = max(10, min(MAX_FEED_LIMIT, int(limit)))
    next_limit = min(MAX_FEED_LIMIT, clean_limit + FEED_LIMIT_STEP)

    delta = _PERIOD_DELTAS[clean_period]
    since = datetime.now(UTC) - delta if delta is not None else None

    state = FeedQueryState(
        q=clean_q,
        period=clean_period,
        limit=clean_limit,
        next_limit=next_limit,
    )
    repo_filter = SignalFilter(
        symbol_query=clean_q,
        since=since,
        limit=clean_limit,
        offset=0,
    )
    return state, repo_filter


@feed_router.get("/", response_class=HTMLResponse)
async def feed_page(
    request: Request,
    q: str = Query(default=""),
    period: str = Query(default="24h"),
    limit: int = Query(default=DEFAULT_FEED_LIMIT),
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отображает главную страницу «Лента сигналов» с панелью фильтров и живой таблицей."""
    resources = get_resources(request)
    query_state, repo_filter = _normalize_feed_query(q=q, period=period, limit=limit)

    signals, has_more = await SignalRepository.list_signals(session, repo_filter)
    active_signals = await SignalRepository.list_active(session, repo_filter)
    latest_id = await SignalRepository.get_latest_id(session)
    heartbeat = await HeartbeatRepository.get(session)
    live_status = build_live_status(heartbeat)

    return resources.templates.TemplateResponse(
        request=request,
        name="feed.html",
        context={
            "page_title": "Сигналы — Bitget Spot Robot Detector",
            "active_nav": "feed",
            "current_user": user,
            "query": query_state,
            "active_signals": active_signals,
            "signals": signals,
            "has_more": has_more and query_state.limit < MAX_FEED_LIMIT,
            "latest_id": latest_id,
            "live_status": live_status,
            "include_live_oob": False,
        },
    )


@feed_router.get("/partials/signals", response_class=HTMLResponse)
async def feed_signals_partial(
    request: Request,
    q: str = Query(default=""),
    period: str = Query(default="24h"),
    limit: int = Query(default=DEFAULT_FEED_LIMIT),
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Возвращает HTMX-фрагмент таблицы сигналов и OOB-обновление бейджа `LIVE`."""
    resources = get_resources(request)
    query_state, repo_filter = _normalize_feed_query(q=q, period=period, limit=limit)

    signals, has_more = await SignalRepository.list_signals(session, repo_filter)
    active_signals = await SignalRepository.list_active(session, repo_filter)
    latest_id = await SignalRepository.get_latest_id(session)
    heartbeat = await HeartbeatRepository.get(session)
    live_status = build_live_status(heartbeat)

    return resources.templates.TemplateResponse(
        request=request,
        name="partials/signals_table.html",
        context={
            "query": query_state,
            "active_signals": active_signals,
            "signals": signals,
            "has_more": has_more and query_state.limit < MAX_FEED_LIMIT,
            "latest_id": latest_id,
            "live_status": live_status,
            "include_live_oob": True,
        },
    )


@feed_router.get("/api/signals/latest-id", response_class=JSONResponse)
async def api_latest_signal_id(
    _user: str = Depends(require_api_auth),
    session: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    """Возвращает последний ID сигнала и краткую сводку для звука и браузерных пушей."""
    latest_id = await SignalRepository.get_latest_id(session)
    latest_payload: dict[str, object] | None = None

    if latest_id > 0:
        signal = await SignalRepository.get_by_id(session, latest_id)
        if signal is not None:
            period_text = (
                f"~{format_duration(signal.period_sec, decimals=2)}"
                if signal.period_sec is not None
                else "—"
            )
            latest_payload = {
                "id": signal.id,
                "symbol": signal.symbol,
                "detector_mode": signal.detector_mode,
                "mode_label": format_mode_label(signal.detector_mode),
                "period_sec": signal.period_sec,
                "period_text": period_text,
                "total_usd": signal.total_usd,
                "total_usd_text": format_usd(signal.total_usd),
                "price_detect": signal.price_detect,
                "price_text": format_price(signal.price_detect),
            }

    return JSONResponse(
        content={
            "latest_id": latest_id,
            "latest_signal": latest_payload,
        }
    )
