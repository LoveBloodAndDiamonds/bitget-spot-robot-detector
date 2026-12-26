"""Роуты раздела «Торговля»: спотовые позиции Bitget Spot, настройки риска и ручное закрытие."""

from typing import Any, Literal, cast
from urllib.parse import quote_plus

from fastapi import APIRouter, Depends, Query, Request, Response, status
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DetectorSettingsSchema
from app.db.repositories import SettingsRepository, TradeRepository
from app.notifications.telegram import TelegramNotifier
from app.trading.bitget_client import (
    AccountBalanceResult,
    BitgetSpotTradingClient,
    TradingMode,
    resolve_bitget_credentials,
)
from app.trading.trader import BitgetSpotAutoTrader
from app.web.auth import require_page_auth
from app.web.deps import get_db_session, get_resources
from app.web.routes_settings import _format_number_for_input, _is_checked, _translate_pydantic_error

trading_router = APIRouter(tags=["trading"])

_TRADING_BOOL_FIELDS: tuple[str, ...] = (
    "trading_enabled",
    "trading_reentry_block_enabled",
    "trading_close_on_session_end",
    "trading_notify_telegram",
)

_TRADING_VALUE_FIELDS: tuple[str, ...] = (
    "trading_mode",
    "bitget_api_key",
    "trading_order_usdt",
    "trading_stop_loss_pct",
    "trading_take_profit_pct",
    "trading_max_open_positions",
    "trading_daily_loss_limit_usd",
    "trading_entry_delay_sec",
    "trading_min_session_ticks",
    "trading_min_session_duration_sec",
    "trading_min_session_usd",
    "trading_min_entry_buy_ratio_pct",
    "trading_anti_dump_window_min",
    "trading_anti_dump_drop_pct",
    "trading_max_chase_pct",
    "trading_min_confidence",
    "trading_symbol_cooldown_sec",
    "trading_reentry_block_scope",
    "trading_reentry_block_hours",
)

_TRADING_FIELD_LABELS: dict[str, str] = {
    "trading_enabled": "Включить автоторговлю",
    "trading_mode": "Режим исполнения",
    "bitget_api_key": "Bitget API Key",
    "bitget_api_secret": "Bitget API Secret",
    "bitget_api_passphrase": "Bitget API Passphrase",
    "trading_order_usdt": "Сумма покупки на сделку (USDT)",
    "trading_stop_loss_pct": "Stop-Loss (%)",
    "trading_take_profit_pct": "Take-Profit (%)",
    "trading_max_open_positions": "Макс. открытых позиций",
    "trading_daily_loss_limit_usd": "Дневной лимит убытка ($)",
    "trading_entry_delay_sec": "Задержка входа (с)",
    "trading_min_session_ticks": "Мин. ударов сессии",
    "trading_min_session_duration_sec": "Мин. время работы (с)",
    "trading_min_session_usd": "Мин. объём сессии ($)",
    "trading_min_entry_buy_ratio_pct": "Мин. доля BUY при входе (%)",
    "trading_anti_dump_window_min": "Анти-дамп: окно (мин)",
    "trading_anti_dump_drop_pct": "Анти-дамп: макс. слив (%)",
    "trading_max_chase_pct": "Макс. уход цены вверх (%)",
    "trading_min_confidence": "Мин. уверенность сигнала (%)",
    "trading_symbol_cooldown_sec": "Cooldown по тикеру (с)",
    "trading_reentry_block_enabled": "Блокировка повторного входа",
    "trading_reentry_block_scope": "Условие блокировки повторного входа",
    "trading_reentry_block_hours": "Длительность блокировки (ч)",
}

_REASON_TITLES: dict[str, str] = {
    "tp_hit": "Take-Profit ✓",
    "sl_hit": "Stop-Loss",
    "manual": "Вручную",
    "manual_all": "Закрыты все",
    "session_end": "Конец сессии",
    "exchange_closed": "Продано на бирже",
    "emergency_no_sl": "Аварийно (нет SL)",
    "already_open": "Уже открыта",
    "reentry_blocked": "Блок повторного входа",
    "symbol_cooldown": "Cooldown тикера",
    "max_open_positions": "Лимит позиций",
    "daily_loss_limit": "Дневной лимит",
    "chase_limit": "Цена ушла",
    "anti_dump": "Слив монеты",
    "session_ended": "Робот уже стих",
    "session_unconfirmed": "Не дотянул до порога",
    "min_confidence": "Низкая уверенность",
    "no_credentials": "Нет API-ключей",
    "min_notional": "Меньше мин. ордера",
    "exchange_position_exists": "Уже есть баланс",
    "error": "Ошибка API",
}


def _trading_settings_to_form(settings: DetectorSettingsSchema) -> dict[str, Any]:
    """Преобразует блок торговых настроек в значения HTML-формы (без вывода Secret/Passphrase)."""
    return {
        "trading_enabled": settings.trading_enabled,
        "trading_mode": settings.trading_mode,
        "bitget_api_key": settings.bitget_api_key,
        "has_db_secret": bool(settings.bitget_api_secret),
        "has_db_passphrase": bool(settings.bitget_api_passphrase),
        "trading_order_usdt": _format_number_for_input(settings.trading_order_usdt),
        "trading_stop_loss_pct": _format_number_for_input(settings.trading_stop_loss_pct),
        "trading_take_profit_pct": _format_number_for_input(settings.trading_take_profit_pct),
        "trading_max_open_positions": str(settings.trading_max_open_positions),
        "trading_daily_loss_limit_usd": _format_number_for_input(
            settings.trading_daily_loss_limit_usd
        ),
        "trading_entry_delay_sec": str(settings.trading_entry_delay_sec),
        "trading_min_session_ticks": str(settings.trading_min_session_ticks),
        "trading_min_session_duration_sec": str(settings.trading_min_session_duration_sec),
        "trading_min_session_usd": _format_number_for_input(settings.trading_min_session_usd),
        "trading_min_entry_buy_ratio_pct": _format_number_for_input(
            settings.trading_min_entry_buy_ratio_pct
        ),
        "trading_anti_dump_window_min": str(settings.trading_anti_dump_window_min),
        "trading_anti_dump_drop_pct": _format_number_for_input(settings.trading_anti_dump_drop_pct),
        "trading_max_chase_pct": _format_number_for_input(settings.trading_max_chase_pct),
        "trading_min_confidence": _format_number_for_input(settings.trading_min_confidence),
        "trading_symbol_cooldown_sec": str(settings.trading_symbol_cooldown_sec),
        "trading_reentry_block_enabled": settings.trading_reentry_block_enabled,
        "trading_reentry_block_scope": settings.trading_reentry_block_scope,
        "trading_reentry_block_hours": str(settings.trading_reentry_block_hours),
        "trading_close_on_session_end": settings.trading_close_on_session_end,
        "trading_notify_telegram": settings.trading_notify_telegram,
    }


def _parse_trading_errors(exc: ValidationError) -> tuple[dict[str, str], list[str]]:
    """Разбирает ошибки валидации Pydantic для формы настроек торговли."""
    field_errors: dict[str, str] = {}
    summary: list[str] = []
    for err in exc.errors():
        loc = err.get("loc") or ()
        msg = _translate_pydantic_error(dict(err))
        if loc:
            name = str(loc[0])
            field_errors.setdefault(name, msg)
            label = _TRADING_FIELD_LABELS.get(name, name)
            summary.append(f"{label}: {msg}")
        else:
            summary.append(msg)
    return field_errors, summary


async def _test_bitget_connection(
    *,
    mode: TradingMode,
    api_key: str,
    api_secret: str,
    api_passphrase: str,
) -> AccountBalanceResult:
    """Проверяет подключение и баланс USDT на Bitget Spot (вынесено для подмены в тестах)."""
    client = BitgetSpotTradingClient(
        api_key=api_key,
        api_secret=api_secret,
        api_passphrase=api_passphrase,
        mode=mode,
    )
    try:
        return await client.test_connection_and_balance()
    finally:
        await client.close()


async def _build_manual_trader(
    request: Request,
    settings: DetectorSettingsSchema,
) -> tuple[BitgetSpotAutoTrader, TelegramNotifier]:
    """Создаёт временный `BitgetSpotAutoTrader` для ручной продажи позиции из Web UI."""
    resources = get_resources(request)
    tg = TelegramNotifier(
        settings=settings,
        tz_name=resources.env.display_tz,
        public_base_url=resources.env.public_base_url,
        min_interval_sec=0.0,
        max_retries=1,
    )

    async def _notify(text: str) -> None:
        await tg.send_raw_html(text)

    trader = BitgetSpotAutoTrader(
        db=resources.db,
        env=resources.env,
        settings=settings,
        on_trade_notify=_notify,
    )
    return trader, tg


@trading_router.get("/trading", response_class=HTMLResponse)
async def trading_page(
    request: Request,
    saved: int = Query(default=0),
    closed: int = Query(default=0),
    closed_all: int = Query(default=-1),
    close_err: str = Query(default=""),
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отображает главную страницу раздела автоторговли на Bitget Spot (`/trading`)."""
    resources = get_resources(request)
    current, updated_at = await SettingsRepository.get_settings(session)
    open_trades = await TradeRepository.list_open(session)
    history_trades = await TradeRepository.list_history(session, limit=50, include_skipped=True)
    summary = await TradeRepository.get_summary_stats(session, trading_mode=current.trading_mode)
    _, _, _, cred_source = resolve_bitget_credentials(resources.env, current)

    flash_success: str | None = None
    if saved == 1:
        flash_success = (
            "Настройки автоторговли сохранены. Воркер применит изменения в течение 3 секунд."
        )
    elif closed == 1:
        flash_success = "Спотовая позиция продана по рынку."
    elif closed_all >= 0:
        flash_success = f"Закрыто открытых позиций: {closed_all}."

    flash_error = close_err.strip()[:300] or None

    return resources.templates.TemplateResponse(
        request=request,
        name="trading.html",
        context={
            "page_title": "Торговля Bitget Spot — Bitget Spot Robot Detector",
            "active_nav": "trading",
            "current_user": user,
            "settings": current,
            "form_values": _trading_settings_to_form(current),
            "updated_at": updated_at,
            "cred_source": cred_source,
            "open_trades": open_trades,
            "history_trades": history_trades,
            "summary": summary,
            "reason_titles": _REASON_TITLES,
            "flash_success": flash_success,
            "flash_error": flash_error,
            "field_errors": {},
            "error_summary": [],
        },
    )


@trading_router.get("/partials/trading", response_class=HTMLResponse)
async def trading_live_partial(
    request: Request,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Возвращает HTMX-фрагмент статистики, открытых позиций и истории сделок."""
    resources = get_resources(request)
    current, _ = await SettingsRepository.get_settings(session)
    open_trades = await TradeRepository.list_open(session)
    history_trades = await TradeRepository.list_history(session, limit=50, include_skipped=True)
    summary = await TradeRepository.get_summary_stats(session, trading_mode=current.trading_mode)

    return resources.templates.TemplateResponse(
        request=request,
        name="partials/trading_live.html",
        context={
            "settings": current,
            "open_trades": open_trades,
            "history_trades": history_trades,
            "summary": summary,
            "reason_titles": _REASON_TITLES,
        },
    )


@trading_router.post("/trading/settings", response_class=HTMLResponse)
async def trading_settings_save(
    request: Request,
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> Response:
    """Валидирует и сохраняет параметры автоторговли и API-ключи Bitget Spot в PostgreSQL."""
    resources = get_resources(request)
    current, updated_at = await SettingsRepository.get_settings(session)
    raw_form = await request.form()

    form_patch: dict[str, Any] = {}
    for field_name in _TRADING_BOOL_FIELDS:
        form_patch[field_name] = _is_checked(raw_form.get(field_name))
    for field_name in _TRADING_VALUE_FIELDS:
        raw_val = raw_form.get(field_name)
        if raw_val is not None:
            form_patch[field_name] = str(raw_val).strip()

    clear_keys = _is_checked(raw_form.get("clear_bitget_keys"))
    raw_secret = str(raw_form.get("bitget_api_secret") or "").strip()
    raw_pass = str(raw_form.get("bitget_api_passphrase") or "").strip()
    if clear_keys:
        form_patch["bitget_api_key"] = ""
        form_patch["bitget_api_secret"] = ""
        form_patch["bitget_api_passphrase"] = ""
    else:
        form_patch["bitget_api_secret"] = raw_secret or current.bitget_api_secret
        form_patch["bitget_api_passphrase"] = raw_pass or current.bitget_api_passphrase

    merged = current.model_dump()
    merged.update(form_patch)

    try:
        validated = DetectorSettingsSchema.model_validate(merged)
    except ValidationError as exc:
        field_errors, error_summary = _parse_trading_errors(exc)
        open_trades = await TradeRepository.list_open(session)
        history_trades = await TradeRepository.list_history(session, limit=50, include_skipped=True)
        summary = await TradeRepository.get_summary_stats(
            session,
            trading_mode=current.trading_mode,
        )
        _, _, _, cred_source = resolve_bitget_credentials(resources.env, current)
        display_values = _trading_settings_to_form(current)
        display_values.update(
            {
                k: v
                for k, v in form_patch.items()
                if k not in {"bitget_api_secret", "bitget_api_passphrase"}
            }
        )
        return resources.templates.TemplateResponse(
            request=request,
            name="trading.html",
            context={
                "page_title": "Торговля Bitget Spot — Bitget Spot Robot Detector",
                "active_nav": "trading",
                "current_user": user,
                "settings": current,
                "form_values": display_values,
                "updated_at": updated_at,
                "cred_source": cred_source,
                "open_trades": open_trades,
                "history_trades": history_trades,
                "summary": summary,
                "reason_titles": _REASON_TITLES,
                "flash_success": None,
                "flash_error": None,
                "field_errors": field_errors,
                "error_summary": error_summary,
            },
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        )

    await SettingsRepository.save_settings(session, validated)
    return RedirectResponse(url="/trading?saved=1", status_code=status.HTTP_303_SEE_OTHER)


@trading_router.post("/trading/test-connection", response_class=HTMLResponse)
async def trading_test_connection(
    request: Request,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Проверяет API-ключи Bitget Spot (из формы, БД или `.env`) и показывает баланс USDT."""
    resources = get_resources(request)
    current, _ = await SettingsRepository.get_settings(session)
    raw_form = await request.form()

    raw_mode = str(raw_form.get("trading_mode") or current.trading_mode).strip().lower()
    mode: TradingMode = cast(
        Literal["paper", "demo", "live"],
        raw_mode if raw_mode in {"paper", "demo", "live"} else current.trading_mode,
    )

    env_key, env_secret, env_pass, source = resolve_bitget_credentials(resources.env, current)
    form_key = str(raw_form.get("bitget_api_key") or "").strip()
    form_secret = str(raw_form.get("bitget_api_secret") or "").strip()
    form_pass = str(raw_form.get("bitget_api_passphrase") or "").strip()

    if form_key:
        api_key = form_key
        api_secret = form_secret or current.bitget_api_secret or env_secret
        api_pass = form_pass or current.bitget_api_passphrase or env_pass
    else:
        api_key, api_secret, api_pass = env_key, env_secret, env_pass

    result = await _test_bitget_connection(
        mode=mode,
        api_key=api_key,
        api_secret=api_secret,
        api_passphrase=api_pass,
    )
    return resources.templates.TemplateResponse(
        request=request,
        name="partials/bitget_test_result.html",
        context={"result": result, "cred_source": source},
    )


@trading_router.post("/trading/positions/{trade_id}/close")
async def trading_close_position(
    request: Request,
    trade_id: int,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> RedirectResponse:
    """Продаёт одну открытую спотовую позицию по рынку из веб-интерфейса."""
    current, _ = await SettingsRepository.get_settings(session)
    trader, tg = await _build_manual_trader(request, current)
    try:
        await trader.manual_close_position(trade_id, reason="manual")
    except Exception as exc:  # noqa: BLE001
        err_param = quote_plus(f"Не удалось закрыть позицию #{trade_id}: {exc}"[:250])
        return RedirectResponse(
            url=f"/trading?close_err={err_param}",
            status_code=status.HTTP_303_SEE_OTHER,
        )
    finally:
        await trader.stop()
        await tg.close()
    return RedirectResponse(url="/trading?closed=1", status_code=status.HTTP_303_SEE_OTHER)


@trading_router.post("/trading/positions/close-all")
async def trading_close_all_positions(
    request: Request,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> RedirectResponse:
    """Аварийно продаёт все открытые спотовые позиции по рынку (Panic Close)."""
    current, _ = await SettingsRepository.get_settings(session)
    trader, tg = await _build_manual_trader(request, current)
    try:
        closed_cnt = await trader.close_all_open_positions(reason="manual_all")
    finally:
        await trader.stop()
        await tg.close()
    return RedirectResponse(
        url=f"/trading?closed_all={closed_cnt}",
        status_code=status.HTTP_303_SEE_OTHER,
    )
