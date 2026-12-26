"""Роуты страницы динамических настроек детектора, сброса и теста Telegram."""

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response, status
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DetectorSettingsSchema
from app.db.repositories import SettingsRepository
from app.notifications.telegram import TelegramNotifier, TelegramSendResult
from app.web.auth import require_page_auth
from app.web.deps import get_db_session, get_resources

settings_router = APIRouter(tags=["settings"])

_BOOL_FIELDS: tuple[str, ...] = (
    "telegram_enabled",
    "session_telegram_edit_enabled",
    "exclude_futures_symbols",
    "periodic_enabled",
)

_VALUE_FIELDS: tuple[str, ...] = (
    "telegram_bot_token",
    "telegram_chat_id",
    "telegram_thread_id",
    "session_telegram_edit_interval_sec",
    "max_24h_volume_usd",
    "cooldown_sec",
    "session_idle_timeout_sec",
    "slice_merge_ms",
    "retention_days",
    "whitelist",
    "blacklist",
    "periodic_window_sec",
    "periodic_min_ticks",
    "periodic_min_interval_sec",
    "periodic_max_interval_sec",
    "periodic_jitter_abs_sec",
    "periodic_jitter_pct",
    "periodic_max_noise_between",
    "periodic_max_missed_ticks",
    "periodic_min_slice_usd",
    "periodic_max_slice_usd",
    "periodic_max_size_ratio",
    "periodic_min_total_usd",
    "periodic_min_buy_ratio_pct",
)

_FIELD_LABELS: dict[str, str] = {
    "telegram_enabled": "Включить Telegram",
    "telegram_bot_token": "Bot Token",
    "telegram_chat_id": "Chat ID",
    "telegram_thread_id": "Thread ID (топик)",
    "session_telegram_edit_enabled": "Тихое обновление карточки в Telegram",
    "session_telegram_edit_interval_sec": "Интервал обновления Telegram (с)",
    "max_24h_volume_usd": "Макс. 24h объём ($)",
    "cooldown_sec": "Cooldown по монете (с)",
    "session_idle_timeout_sec": "Таймаут тишины сессии (с)",
    "exclude_futures_symbols": "Только чисто спотовые монеты (без фьючерсов Bitget)",
    "slice_merge_ms": "Окно склейки ударов (мс)",
    "retention_days": "Хранение истории (дней)",
    "whitelist": "Белый список (Whitelist)",
    "blacklist": "Чёрный список (Blacklist)",
    "periodic_enabled": "Включить режим Periodic",
    "periodic_window_sec": "Periodic: глубина окна (с)",
    "periodic_min_ticks": "Periodic: мин. число ударов",
    "periodic_min_interval_sec": "Periodic: мин. интервал (с)",
    "periodic_max_interval_sec": "Periodic: макс. интервал (с)",
    "periodic_jitter_abs_sec": "Periodic: допуск абсолютный (с)",
    "periodic_jitter_pct": "Periodic: допуск относительный (%)",
    "periodic_max_noise_between": "Periodic: макс. шума между тиками",
    "periodic_max_missed_ticks": "Periodic: макс. пропущенных тактов",
    "periodic_min_slice_usd": "Periodic: мин. размер удара ($)",
    "periodic_max_slice_usd": "Periodic: макс. размер удара ($)",
    "periodic_max_size_ratio": "Periodic: макс. разброс размеров (кратн.)",
    "periodic_min_total_usd": "Periodic: мин. сумма серии ($)",
    "periodic_min_buy_ratio_pct": "Periodic: мин. доля BUY (%)",
}


def _is_checked(raw_value: Any) -> bool:
    """Интерпретирует строковое значение HTML-чекбокса как булев флаг."""
    if isinstance(raw_value, bool):
        return raw_value
    if raw_value is None:
        return False
    return str(raw_value).strip().lower() in {"on", "true", "1", "yes"}


def _format_number_for_input(value: float | int | None) -> str:
    """Форматирует числовое поле для отображения в HTML `<input>` без лишних нулей."""
    if value is None:
        return ""
    if isinstance(value, int):
        return str(value)
    if float(value).is_integer():
        return str(int(value))
    return f"{value:g}"


def _settings_to_form_values(settings: DetectorSettingsSchema) -> dict[str, Any]:
    """Преобразует `DetectorSettingsSchema` в словарь значений для рендера формы."""
    return {
        "telegram_enabled": settings.telegram_enabled,
        "telegram_bot_token": settings.telegram_bot_token,
        "telegram_chat_id": settings.telegram_chat_id,
        "telegram_thread_id": (
            "" if settings.telegram_thread_id is None else str(settings.telegram_thread_id)
        ),
        "session_telegram_edit_enabled": settings.session_telegram_edit_enabled,
        "session_telegram_edit_interval_sec": str(settings.session_telegram_edit_interval_sec),
        "max_24h_volume_usd": _format_number_for_input(settings.max_24h_volume_usd),
        "cooldown_sec": str(settings.cooldown_sec),
        "session_idle_timeout_sec": str(settings.session_idle_timeout_sec),
        "exclude_futures_symbols": settings.exclude_futures_symbols,
        "slice_merge_ms": str(settings.slice_merge_ms),
        "retention_days": str(settings.retention_days),
        "whitelist": ", ".join(settings.whitelist),
        "blacklist": ", ".join(settings.blacklist),
        "periodic_enabled": settings.periodic_enabled,
        "periodic_window_sec": str(settings.periodic_window_sec),
        "periodic_min_ticks": str(settings.periodic_min_ticks),
        "periodic_min_interval_sec": _format_number_for_input(settings.periodic_min_interval_sec),
        "periodic_max_interval_sec": _format_number_for_input(settings.periodic_max_interval_sec),
        "periodic_jitter_abs_sec": _format_number_for_input(settings.periodic_jitter_abs_sec),
        "periodic_jitter_pct": _format_number_for_input(settings.periodic_jitter_pct),
        "periodic_max_noise_between": str(settings.periodic_max_noise_between),
        "periodic_max_missed_ticks": str(settings.periodic_max_missed_ticks),
        "periodic_min_slice_usd": _format_number_for_input(settings.periodic_min_slice_usd),
        "periodic_max_slice_usd": _format_number_for_input(settings.periodic_max_slice_usd),
        "periodic_max_size_ratio": _format_number_for_input(settings.periodic_max_size_ratio),
        "periodic_min_total_usd": _format_number_for_input(settings.periodic_min_total_usd),
        "periodic_min_buy_ratio_pct": _format_number_for_input(settings.periodic_min_buy_ratio_pct),
    }


def _extract_form_payload(raw_form: Any) -> dict[str, Any]:
    """Извлекает все поля настроек из `FormData` с корректной обработкой чекбоксов."""
    payload: dict[str, Any] = {}
    for field_name in _BOOL_FIELDS:
        payload[field_name] = _is_checked(raw_form.get(field_name))

    for field_name in _VALUE_FIELDS:
        raw_val = raw_form.get(field_name)
        if raw_val is None:
            continue
        payload[field_name] = str(raw_val).strip()

    return payload


def _translate_pydantic_error(err: dict[str, Any]) -> str:
    """Переводит типовое сообщение об ошибке Pydantic v2 на понятный русский язык."""
    err_type = str(err.get("type", ""))
    raw_ctx = err.get("ctx")
    ctx: dict[str, Any] = raw_ctx if isinstance(raw_ctx, dict) else {}
    raw_msg = str(err.get("msg", "Некорректное значение."))

    if err_type in {"int_parsing", "int_type"}:
        return "Введите целое число."
    if err_type in {"float_parsing", "float_type"}:
        return "Введите корректное число (используйте точку для дробной части)."
    if err_type == "greater_than_equal" and "ge" in ctx:
        return f"Значение должно быть не меньше {ctx['ge']}."
    if err_type == "greater_than" and "gt" in ctx:
        return f"Значение должно быть строго больше {ctx['gt']}."
    if err_type == "less_than_equal" and "le" in ctx:
        return f"Значение должно быть не больше {ctx['le']}."
    if err_type == "less_than" and "lt" in ctx:
        return f"Значение должно быть строго меньше {ctx['lt']}."

    return raw_msg.removeprefix("Value error, ").strip()


def _parse_validation_errors(
    exc: ValidationError,
) -> tuple[dict[str, str], list[str]]:
    """Разбирает `ValidationError` на ошибки конкретных полей и общую сводку."""
    field_errors: dict[str, str] = {}
    summary: list[str] = []

    for err in exc.errors():
        loc = err.get("loc") or ()
        message = _translate_pydantic_error(dict(err))
        if loc:
            field_name = str(loc[0])
            field_errors.setdefault(field_name, message)
            label = _FIELD_LABELS.get(field_name, field_name)
            summary.append(f"{label}: {message}")
        else:
            summary.append(message)

    return field_errors, summary


async def _send_telegram_test(
    request: Request,
    settings: DetectorSettingsSchema,
) -> TelegramSendResult:
    """Создаёт временный `TelegramNotifier` и отправляет тестовое сообщение."""
    resources = get_resources(request)
    notifier = TelegramNotifier(
        settings=settings,
        tz_name=resources.env.display_tz,
        public_base_url=resources.env.public_base_url,
        min_interval_sec=0.0,
        max_retries=1,
        timeout_sec=10.0,
    )
    try:
        return await notifier.send_test_message(settings)
    finally:
        await notifier.close()


@settings_router.get("/settings", response_class=HTMLResponse)
async def settings_page(
    request: Request,
    saved: int = Query(default=0),
    reset: int = Query(default=0),
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отображает страницу динамических настроек детектора, префильтров и Telegram."""
    resources = get_resources(request)
    current, updated_at = await SettingsRepository.get_settings(session)

    flash_success: str | None = None
    if saved == 1:
        flash_success = (
            "Настройки сохранены. Воркер автоматически применит изменения в течение 3 секунд."
        )
    elif reset == 1:
        flash_success = (
            "Пороги детектора и префильтры сброшены к рекомендованным значениям "
            "(настройки Telegram и автоторговли сохранены)."
        )

    return resources.templates.TemplateResponse(
        request=request,
        name="settings.html",
        context={
            "page_title": "Настройки — Bitget Spot Robot Detector",
            "active_nav": "settings",
            "current_user": user,
            "form_values": _settings_to_form_values(current),
            "updated_at": updated_at,
            "flash_success": flash_success,
            "field_errors": {},
            "error_summary": [],
        },
    )


@settings_router.post("/settings", response_class=HTMLResponse)
async def settings_save(
    request: Request,
    user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> Response:
    """Валидирует и сохраняет настройки детектора из веб-формы в PostgreSQL."""
    resources = get_resources(request)
    current_settings, updated_at = await SettingsRepository.get_settings(session)
    raw_form = await request.form()
    form_values = _extract_form_payload(raw_form)

    # Сохраняем текущие настройки автоторговли и API-ключи Bitget (они редактируются в /trading)
    merged_payload = current_settings.model_dump()
    merged_payload.update(form_values)

    try:
        validated = DetectorSettingsSchema.model_validate(merged_payload)
    except ValidationError as exc:
        field_errors, error_summary = _parse_validation_errors(exc)
        return resources.templates.TemplateResponse(
            request=request,
            name="settings.html",
            context={
                "page_title": "Настройки — Bitget Spot Robot Detector",
                "active_nav": "settings",
                "current_user": user,
                "form_values": form_values,
                "updated_at": updated_at,
                "flash_success": None,
                "field_errors": field_errors,
                "error_summary": error_summary,
            },
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        )

    await SettingsRepository.save_settings(session, validated)
    return RedirectResponse(url="/settings?saved=1", status_code=status.HTTP_303_SEE_OTHER)


@settings_router.post("/settings/reset")
async def settings_reset(
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> RedirectResponse:
    """Сбрасывает настройки детектора к рекомендованным значениям, сохраняя Telegram и торговлю."""
    await SettingsRepository.reset_to_defaults(session, preserve_telegram=True)
    return RedirectResponse(url="/settings?reset=1", status_code=status.HTTP_303_SEE_OTHER)


@settings_router.post("/settings/test-telegram", response_class=HTMLResponse)
async def settings_test_telegram(
    request: Request,
    _user: str = Depends(require_page_auth),
    session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    """Отправляет тестовое сообщение в Telegram с текущими или введёнными в форме параметрами."""
    resources = get_resources(request)
    saved_settings, _ = await SettingsRepository.get_settings(session)
    raw_form = await request.form()

    if "telegram_bot_token" in raw_form or "telegram_chat_id" in raw_form:
        token = str(raw_form.get("telegram_bot_token") or "").strip()
        chat_id = str(raw_form.get("telegram_chat_id") or "").strip()
        raw_thread = str(raw_form.get("telegram_thread_id") or "").strip()

        thread_id: int | None = None
        if raw_thread:
            try:
                thread_id = int(raw_thread)
                if thread_id < 1:
                    raise ValueError
            except ValueError:
                return resources.templates.TemplateResponse(
                    request=request,
                    name="partials/telegram_test_result.html",
                    context={
                        "result": TelegramSendResult(
                            ok=False,
                            error="Thread ID должен быть целым положительным числом.",
                        ),
                    },
                )

        test_settings = saved_settings.model_copy(
            update={
                "telegram_bot_token": token,
                "telegram_chat_id": chat_id,
                "telegram_thread_id": thread_id,
                "periodic_enabled": _is_checked(raw_form.get("periodic_enabled"))
                if "periodic_window_sec" in raw_form
                else saved_settings.periodic_enabled,
            }
        )
    else:
        test_settings = saved_settings

    result = await _send_telegram_test(request, test_settings)
    return resources.templates.TemplateResponse(
        request=request,
        name="partials/telegram_test_result.html",
        context={"result": result},
    )
