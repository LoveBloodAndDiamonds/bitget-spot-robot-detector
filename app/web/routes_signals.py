"""Роуты карточки сигнала, прокси свечей Bitget Spot и добавления в чёрный список."""

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.formatting import format_price, format_usd
from app.db.models import Signal, TradePosition
from app.db.repositories import SettingsRepository, SignalRepository, TradeRepository
from app.exchanges.models import Candle, ExchangeAPIError
from app.web.auth import require_api_auth, require_page_auth
from app.web.deps import build_session_summary, get_db_session, get_resources

signals_router = APIRouter(tags=["signals"])

_INTERVAL_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
}

# Сколько свечей до и после момента детекции запрашивать для контекста графика
_CANDLES_BEFORE_DETECT = 90
_CANDLES_AFTER_DETECT = 150
_CANDLES_LIMIT = 300

_TRADE_REASON_LABELS: dict[str, str] = {
    "tp_hit": "Take-Profit ✓",
    "sl_hit": "Stop-Loss",
    "manual": "Вручную",
    "manual_all": "Проданы все",
    "session_end": "Конец сессии",
    "exchange_closed": "Продано на бирже",
    "emergency_no_sl": "Аварийно (нет SL)",
}

_TRADE_EXIT_TAGS: dict[str, str] = {
    "tp_hit": "TP",
    "sl_hit": "SL",
    "manual": "ВЫХОД",
    "manual_all": "ВЫХОД",
    "session_end": "ВЫХОД",
    "exchange_closed": "ВЫХОД",
    "emergency_no_sl": "АВАР.",
}


def _dt_to_ms(value: datetime | None) -> int | None:
    """Преобразует `datetime` в Unix timestamp в миллисекундах (UTC)."""
    if value is None:
        return None
    aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value
    return int(aware.timestamp() * 1000)


def _is_executed_trade(trade: TradePosition | None) -> bool:
    """Возвращает `True`, если сделка реально открывалась (open/closed) и имеет цену входа."""
    return trade is not None and trade.status in {"open", "closed"} and trade.entry_price > 0.0


def _serialize_trade_for_chart(trade: TradePosition | None) -> dict[str, Any] | None:
    """Готовит компактный JSON-словарь уровней сделки для отрисовки линий на графике."""
    if not _is_executed_trade(trade):
        return None
    assert trade is not None
    return {
        "id": trade.id,
        "status": trade.status,
        "trading_mode": trade.trading_mode,
        "entry_price": trade.entry_price,
        "exit_price": trade.exit_price,
        "stop_loss_price": trade.stop_loss_price,
        "take_profit_price": trade.take_profit_price,
        "opened_at_ms": _dt_to_ms(trade.created_at),
        "closed_at_ms": _dt_to_ms(trade.closed_at),
        "close_reason": trade.close_reason,
        "realized_pnl_usd": trade.realized_pnl_usd,
        "realized_pnl_pct": trade.realized_pnl_pct,
    }


@dataclass(frozen=True, slots=True)
class ProofSliceRow:
    """Нормализованная строка таблицы «Удары робота (Proof of Robot)»."""

    ts_ms: int
    side: str
    dt_prev_sec: float | None
    qty: float
    notional_usd: float
    vwap_price: float
    raw_trades_count: int
    is_chain_hit: bool


def _infer_price_precision(price: float, candles: list[Candle]) -> tuple[int, float]:
    """Определяет число знаков после запятой и шаг цены `minMove` для шкалы графика."""
    sample = price
    if sample <= 0.0 and candles:
        sample = candles[-1].close

    if sample <= 0.0:
        return 4, 0.0001
    if sample >= 1000.0:
        precision = 2
    elif sample >= 10.0:
        precision = 3
    elif sample >= 1.0:
        precision = 4
    elif sample >= 0.05:
        precision = 5
    elif sample >= 0.001:
        precision = 6
    else:
        magnitude = abs(math.floor(math.log10(sample)))
        precision = min(8, magnitude + 4)

    min_move = round(10.0 ** (-precision), precision)
    return precision, min_move


def _compute_kline_window(
    *,
    detected_at_ms: int,
    interval_sec: int,
    now_ms: int | None = None,
    started_at_ms: int | None = None,
    last_hit_at_ms: int | None = None,
    extra_end_ms: int | None = None,
    is_active: bool = False,
) -> tuple[int, int | None]:
    """Рассчитывает диапазон `start_time_ms` и `end_time_ms` вокруг сессии робота и сделки."""
    interval_ms = interval_sec * 1000
    current_ms = now_ms if now_ms is not None else int(datetime.now(UTC).timestamp() * 1000)

    anchor_start_ms = started_at_ms if started_at_ms and started_at_ms > 0 else detected_at_ms
    anchor_end_ms = max(
        detected_at_ms,
        last_hit_at_ms or detected_at_ms,
        extra_end_ms or detected_at_ms,
    )

    start_time_ms = max(0, anchor_start_ms - _CANDLES_BEFORE_DETECT * interval_ms)
    projected_end_ms = anchor_end_ms + _CANDLES_AFTER_DETECT * interval_ms

    if is_active or current_ms <= projected_end_ms:
        return start_time_ms, None

    return start_time_ms, projected_end_ms


def _prepare_proof_rows(slices_json: list[dict[str, Any]] | None) -> list[ProofSliceRow]:
    """Преобразует JSONB-массив `slices_json` в типизированный список строк таблицы."""
    if not slices_json:
        return []

    rows: list[ProofSliceRow] = []
    for raw in slices_json:
        if not isinstance(raw, dict):
            continue
        try:
            ts_ms = int(raw.get("ts_ms", 0))
            if ts_ms <= 0:
                continue
            side = str(raw.get("side", "BUY")).upper()
            raw_dt = raw.get("dt_prev_sec")
            dt_prev_sec = float(raw_dt) if raw_dt is not None else None
            qty = max(0.0, float(raw.get("qty", 0.0)))
            notional_usd = max(0.0, float(raw.get("notional_usd", 0.0)))
            vwap_price = max(0.0, float(raw.get("vwap_price", 0.0)))
            raw_trades_count = max(1, int(raw.get("raw_trades_count", 1)))
            is_chain_hit = bool(raw.get("is_chain_hit", False))
        except (TypeError, ValueError):
            continue

        rows.append(
            ProofSliceRow(
                ts_ms=ts_ms,
                side=side,
                dt_prev_sec=dt_prev_sec,
                qty=qty,
                notional_usd=notional_usd,
                vwap_price=vwap_price,
                raw_trades_count=raw_trades_count,
                is_chain_hit=is_chain_hit,
            )
        )

    rows.sort(key=lambda item: item.ts_ms)
    return rows


def _build_chart_markers(
    signal: Signal,
    *,
    candles: list[Candle],
    interval_sec: int,
    trade: TradePosition | None = None,
) -> list[dict[str, Any]]:
    """Строит отсортированный список маркеров ударов робота и точек сделки для графика."""
    if not candles:
        return []

    min_bar_time = candles[0].open_time_ms // 1000
    max_bar_time = candles[-1].open_time_ms // 1000
    interval_ms = interval_sec * 1000

    start_rows = _prepare_proof_rows(signal.slices_json)
    recent_raw = getattr(signal, "recent_slices_json", None)
    recent_rows = _prepare_proof_rows(recent_raw) if recent_raw else []

    hit_by_ts: dict[int, ProofSliceRow] = {}
    for row in (*start_rows, *recent_rows):
        if row.is_chain_hit:
            hit_by_ts[row.ts_ms] = row
    hit_rows = [hit_by_ts[ts] for ts in sorted(hit_by_ts)]

    grouped: dict[int, tuple[int, float]] = {}
    for row in hit_rows:
        bar_time = (row.ts_ms // interval_ms) * interval_sec
        if bar_time < min_bar_time or bar_time > max_bar_time:
            continue
        prev_count, prev_usd = grouped.get(bar_time, (0, 0.0))
        grouped[bar_time] = (prev_count + 1, prev_usd + row.notional_usd)

    markers: list[dict[str, Any]] = []
    for bar_time in sorted(grouped):
        count, total_usd = grouped[bar_time]
        usd_label = format_usd(total_usd, decimals=0)
        text = f"BUY ×{count} ({usd_label})" if count > 1 else f"BUY {usd_label}"
        markers.append(
            {
                "time": bar_time,
                "position": "belowBar",
                "color": "#00C896",
                "shape": "arrowUp",
                "text": text,
            }
        )

    if not markers:
        detect_bar = (signal.detected_at_ms // interval_ms) * interval_sec
        if min_bar_time <= detect_bar <= max_bar_time:
            markers.append(
                {
                    "time": detect_bar,
                    "position": "belowBar",
                    "color": "#00F0FF",
                    "shape": "arrowUp",
                    "text": f"DETECT ({format_usd(signal.total_usd, decimals=0)})",
                }
            )

    # Добавляем маркеры входа и выхода торгового робота (если сделка открывалась)
    if _is_executed_trade(trade):
        assert trade is not None
        opened_ms = _dt_to_ms(trade.created_at)
        if opened_ms is not None:
            entry_bar = (opened_ms // interval_ms) * interval_sec
            if min_bar_time <= entry_bar <= max_bar_time:
                markers.append(
                    {
                        "time": entry_bar,
                        "position": "belowBar",
                        "color": "#F5B841",
                        "shape": "arrowUp",
                        "text": f"ВХОД {format_price(trade.entry_price)}",
                    }
                )

        if trade.status == "closed":
            closed_ms = _dt_to_ms(trade.closed_at)
            if closed_ms is not None:
                exit_bar = (closed_ms // interval_ms) * interval_sec
                if min_bar_time <= exit_bar <= max_bar_time:
                    pnl = float(trade.realized_pnl_usd)
                    tag = _TRADE_EXIT_TAGS.get(trade.close_reason or "", "ВЫХОД")
                    pnl_sign = "+" if pnl > 0 else ""
                    exit_color = (
                        "#00C896" if pnl > 0 else ("#F6465D" if pnl < 0 else "#98A2B3")
                    )
                    markers.append(
                        {
                            "time": exit_bar,
                            "position": "aboveBar",
                            "color": exit_color,
                            "shape": "arrowDown",
                            "text": f"{tag} {pnl_sign}{format_usd(pnl)}",
                        }
                    )

    # Lightweight Charts v4 требует строгой сортировки маркеров по возрастанию времени
    markers.sort(key=lambda item: int(item["time"]))
    return markers


def _format_candles_payload(
    signal: Signal,
    *,
    interval: str,
    candles: list[Candle],
    trade: TradePosition | None = None,
) -> dict[str, Any]:
    """Собирает JSON-ответ для клиентского графика TradingView Lightweight Charts."""
    interval_sec = _INTERVAL_SECONDS[interval]
    precision, min_move = _infer_price_precision(signal.price_detect, candles)

    candle_points: list[dict[str, Any]] = []
    volume_points: list[dict[str, Any]] = []
    for item in candles:
        chart_dict = item.to_chart_dict()
        bar_time = chart_dict["time"]
        candle_points.append(
            {
                "time": bar_time,
                "open": chart_dict["open"],
                "high": chart_dict["high"],
                "low": chart_dict["low"],
                "close": chart_dict["close"],
            }
        )
        is_bull = item.close >= item.open
        vol_value = item.quote_volume if item.quote_volume > 0.0 else item.volume
        volume_points.append(
            {
                "time": bar_time,
                "value": round(vol_value, 2),
                "color": "rgba(0, 200, 150, 0.32)" if is_bull else "rgba(246, 70, 93, 0.32)",
            }
        )

    markers = _build_chart_markers(
        signal,
        candles=candles,
        interval_sec=interval_sec,
        trade=trade,
    )

    return {
        "signal_id": signal.id,
        "symbol": signal.symbol,
        "exchange": "bitget_spot",
        "interval": interval,
        "detect_price": signal.price_detect,
        "detect_time_sec": signal.detected_at_ms // 1000,
        "price_precision": precision,
        "price_min_move": min_move,
        "candles": candle_points,
        "volume": volume_points,
        "markers": markers,
        "trade": _serialize_trade_for_chart(trade),
    }


@signals_router.get("/signals/{signal_id}", response_class=HTMLResponse)
async def signal_detail_page(
    request: Request,
    signal_id: int,
    blacklisted: int = Query(default=0),
    trade_id: int | None = Query(default=None),
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отображает карточку сигнала с графиком TradingView Lightweight Charts и таблицей ударов."""
    resources = get_resources(request)
    signal = await SignalRepository.get_by_id(session, signal_id)
    if signal is None:
        return resources.templates.TemplateResponse(
            request=request,
            name="signal_detail.html",
            context={
                "page_title": f"Сигнал #{signal_id} не найден — Bitget Spot Robot Detector",
                "active_nav": "trading" if trade_id is not None else "feed",
                "current_user": user,
                "signal": None,
                "signal_id": signal_id,
                "proof_rows": [],
                "hits_in_snapshot": 0,
                "noise_in_snapshot": 0,
                "is_blacklisted": False,
                "just_blacklisted": False,
                "linked_trade": None,
                "from_trading": trade_id is not None,
                "trade_reason_labels": _TRADE_REASON_LABELS,
            },
            status_code=status.HTTP_404_NOT_FOUND,
        )

    settings, _ = await SettingsRepository.get_settings(session)
    is_blacklisted = signal.symbol.upper() in settings.blacklist
    raw_trade = await TradeRepository.get_for_signal(session, signal.id, trade_id=trade_id)
    linked_trade = raw_trade if _is_executed_trade(raw_trade) else None
    from_trading = trade_id is not None

    start_proof_rows = _prepare_proof_rows(signal.slices_json)
    recent_raw = getattr(signal, "recent_slices_json", None)
    recent_proof_rows = _prepare_proof_rows(recent_raw) if recent_raw else list(start_proof_rows)
    sess = build_session_summary(signal)
    has_distinct_recent = sess.ticks_count > signal.ticks_count and bool(recent_proof_rows)

    hits_in_start = sum(1 for row in start_proof_rows if row.is_chain_hit)
    noise_in_start = len(start_proof_rows) - hits_in_start
    hits_in_recent = sum(1 for row in recent_proof_rows if row.is_chain_hit)
    noise_in_recent = len(recent_proof_rows) - hits_in_recent

    return resources.templates.TemplateResponse(
        request=request,
        name="signal_detail.html",
        context={
            "page_title": f"{signal.symbol} · Сигнал #{signal.id} — Bitget Spot Robot Detector",
            "active_nav": "trading" if from_trading else "feed",
            "current_user": user,
            "signal": signal,
            "sess": sess,
            "signal_id": signal.id,
            "proof_rows": start_proof_rows,
            "recent_proof_rows": recent_proof_rows,
            "has_distinct_recent": has_distinct_recent,
            "hits_in_snapshot": hits_in_start,
            "noise_in_snapshot": noise_in_start,
            "hits_in_recent": hits_in_recent,
            "noise_in_recent": noise_in_recent,
            "is_blacklisted": is_blacklisted,
            "just_blacklisted": blacklisted == 1,
            "linked_trade": linked_trade,
            "from_trading": from_trading,
            "trade_reason_labels": _TRADE_REASON_LABELS,
        },
    )


@signals_router.get("/partials/signals/{signal_id}/live", response_class=HTMLResponse)
async def signal_live_partial(
    request: Request,
    signal_id: int,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Возвращает обновляемый HTMX-фрагмент статуса, KPI и Proof of Robot для активной сессии."""
    signal = await SignalRepository.get_by_id(session, signal_id)
    if signal is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Сигнал #{signal_id} не найден.",
        )

    resources = get_resources(request)
    sess = build_session_summary(signal)
    recent_raw = getattr(signal, "recent_slices_json", None)
    recent_proof_rows = (
        _prepare_proof_rows(recent_raw) if recent_raw else _prepare_proof_rows(signal.slices_json)
    )
    hits_in_recent = sum(1 for row in recent_proof_rows if row.is_chain_hit)
    noise_in_recent = len(recent_proof_rows) - hits_in_recent

    return resources.templates.TemplateResponse(
        request=request,
        name="partials/signal_live_strip.html",
        context={
            "signal": signal,
            "sess": sess,
            "recent_proof_rows": recent_proof_rows,
            "hits_in_recent": hits_in_recent,
            "noise_in_recent": noise_in_recent,
            "include_oob": True,
        },
    )


@signals_router.get("/api/signals/{signal_id}/candles", response_class=JSONResponse)
async def api_signal_candles(
    request: Request,
    signal_id: int,
    interval: str = Query(default="1m"),
    trade_id: int | None = Query(default=None),
    _user: str = Depends(require_api_auth),
    session: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    """Возвращает свечи, объёмы, маркеры ударов и уровни сделки для графика (Bitget Spot)."""
    clean_interval = interval.strip().lower()
    if clean_interval not in _INTERVAL_SECONDS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Недопустимый таймфрейм. Доступны: 1m, 5m, 15m.",
        )

    signal = await SignalRepository.get_by_id(session, signal_id)
    if signal is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Сигнал #{signal_id} не найден.",
        )

    raw_trade = await TradeRepository.get_for_signal(session, signal.id, trade_id=trade_id)
    linked_trade = raw_trade if _is_executed_trade(raw_trade) else None

    resources = get_resources(request)
    interval_sec = _INTERVAL_SECONDS[clean_interval]
    sess = build_session_summary(signal)
    trade_end_ms: int | None = None
    if linked_trade is not None:
        trade_end_ms = _dt_to_ms(linked_trade.closed_at) or _dt_to_ms(linked_trade.created_at)

    start_time_ms, end_time_ms = _compute_kline_window(
        detected_at_ms=signal.detected_at_ms,
        interval_sec=interval_sec,
        started_at_ms=sess.started_at_ms,
        last_hit_at_ms=sess.last_hit_at_ms,
        extra_end_ms=trade_end_ms,
        is_active=sess.is_active or (linked_trade is not None and linked_trade.status == "open"),
    )

    try:
        candles = await resources.bitget_rest.fetch_klines(
            signal.symbol,
            interval=clean_interval,
            limit=_CANDLES_LIMIT,
            start_time_ms=start_time_ms,
            end_time_ms=end_time_ms,
        )
    except ExchangeAPIError as exc:
        logger.warning(
            "Не удалось загрузить свечи Bitget Spot {sym} {tf}: {err}",
            sym=signal.symbol,
            tf=clean_interval,
            err=exc,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Ошибка загрузки свечей с Bitget Spot: {exc}",
        ) from exc

    payload = _format_candles_payload(
        signal,
        interval=clean_interval,
        candles=candles,
        trade=linked_trade,
    )
    return JSONResponse(content=payload)


@signals_router.post("/signals/{signal_id}/blacklist", response_class=HTMLResponse)
async def blacklist_signal_symbol(
    request: Request,
    signal_id: int,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> Response:
    """Мгновенно добавляет тикер сигнала в `blacklist` в таблице `app_settings`."""
    signal = await SignalRepository.get_by_id(session, signal_id)
    if signal is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Сигнал #{signal_id} не найден.",
        )

    await SettingsRepository.add_to_blacklist(session, signal.symbol)

    if request.headers.get("HX-Request") == "true":
        resources = get_resources(request)
        return resources.templates.TemplateResponse(
            request=request,
            name="partials/blacklist_action.html",
            context={
                "signal": signal,
                "is_blacklisted": True,
                "just_blacklisted": True,
            },
        )

    return RedirectResponse(
        url=f"/signals/{signal_id}?blacklisted=1",
        status_code=status.HTTP_303_SEE_OTHER,
    )
