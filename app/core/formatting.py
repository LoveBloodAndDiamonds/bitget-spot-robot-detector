"""Утилиты форматирования чисел, цен, процентов, времени и ссылок на Bitget Spot."""

from datetime import UTC, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_TZ_SHORT_LABELS: dict[str, str] = {
    "Europe/Moscow": "МСК",
    "UTC": "UTC",
}


def get_timezone(tz_name: str) -> ZoneInfo:
    """Возвращает объект ZoneInfo по имени часового пояса с безопасным откатом на UTC.

    Args:
        tz_name: IANA-имя часового пояса (например, `Europe/Moscow`).

    Returns:
        Экземпляр `ZoneInfo`.
    """
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        return ZoneInfo("UTC")


def _to_float(value: float | Decimal | int | None) -> float | None:
    """Преобразует числовое значение в float, сохраняя None.

    Args:
        value: Исходное число или `None`.

    Returns:
        Значение типа `float` или `None`.
    """
    if value is None:
        return None
    return float(value)


def format_usd(
    amount: float | Decimal | int | None,
    *,
    compact: bool = False,
    decimals: int | None = None,
) -> str:
    """Форматирует денежную сумму в долларах США для Telegram и веб-интерфейса.

    Args:
        amount: Сумма в USD или `None`.
        compact: Использовать ли компактную запись с суффиксами `K` / `M` / `B`.
        decimals: Явное количество знаков после запятой (если `None` — подбирается автоматически).

    Returns:
        Отформатированная строка вида `$1,227`, `$25.40`, `$209.7K` или `—`.
    """
    value = _to_float(amount)
    if value is None:
        return "—"

    sign = "-" if value < 0 else ""
    abs_val = abs(value)

    if compact:
        if abs_val >= 1_000_000_000:
            return f"{sign}${abs_val / 1_000_000_000:.2f}B"
        if abs_val >= 1_000_000:
            return f"{sign}${abs_val / 1_000_000:.2f}M"
        if abs_val >= 1_000:
            return f"{sign}${abs_val / 1_000:.1f}K"
        return f"{sign}${abs_val:.0f}"

    if decimals is not None:
        return f"{sign}${abs_val:,.{decimals}f}"

    # Для сумм от $100 не показываем центы, для мелких сумм сохраняем точность до 2 знаков
    if abs_val >= 100:
        return f"{sign}${abs_val:,.0f}"
    if abs_val == 0:
        return "$0"
    if abs_val >= 1:
        formatted = f"{abs_val:,.2f}".rstrip("0").rstrip(".")
        return f"{sign}${formatted}"
    return f"{sign}${abs_val:.2f}"


def format_price(price: float | Decimal | int | None, *, with_dollar: bool = True) -> str:
    """Форматирует цену спотовой пары с адаптивной точностью.

    Args:
        price: Цена актива или `None`.
        with_dollar: Добавлять ли префикс `$`.

    Returns:
        Отформатированная строка цены (например, `$0.1078`) или `—`.
    """
    value = _to_float(price)
    if value is None:
        return "—"

    prefix = "$" if with_dollar else ""
    abs_val = abs(value)

    if abs_val == 0:
        return f"{prefix}0"
    if abs_val >= 1000:
        rendered = f"{value:,.2f}"
    elif abs_val >= 1:
        rendered = f"{value:,.4f}".rstrip("0").rstrip(".")
        if "." not in rendered:
            rendered = f"{value:,.2f}"
    elif abs_val >= 0.01:
        rendered = f"{value:.5f}".rstrip("0").rstrip(".")
    elif abs_val >= 0.0001:
        rendered = f"{value:.6f}".rstrip("0").rstrip(".")
    else:
        rendered = f"{value:.8f}".rstrip("0").rstrip(".")

    return f"{prefix}{rendered}"


def format_percent(
    value: float | Decimal | int | None,
    *,
    signed: bool = False,
    decimals: int = 2,
) -> str:
    """Форматирует процентное значение.

    Args:
        value: Значение в процентах (например, `0.14` для `0.14%`) или `None`.
        signed: Добавлять ли явный знак `+` для положительных чисел.
        decimals: Максимальное число знаков после запятой.

    Returns:
        Отформатированная строка с символом `%` или `—`.
    """
    num = _to_float(value)
    if num is None:
        return "—"

    if decimals == 0:
        sign_spec = "+" if signed and num > 0 else ""
        return f"{sign_spec}{num:.0f}%"

    formatted = f"{abs(num):.{decimals}f}"
    if num > 0 and signed:
        return f"+{formatted}%"
    if num < 0:
        return f"-{formatted}%"
    return f"{formatted}%"


def format_duration(seconds: float | None, *, decimals: int = 1) -> str:
    """Форматирует длительность в секундах в компактный человекочитаемый вид.

    Args:
        seconds: Длительность в секундах или `None`.
        decimals: Число знаков после запятой для интервалов короче минуты.

    Returns:
        Строка вида `5.10s`, `15.3s`, `4m 12s`, `2h 15m` или `—`.
    """
    if seconds is None:
        return "—"

    safe_sec = max(0.0, float(seconds))
    if safe_sec < 60:
        return f"{safe_sec:.{decimals}f}s"

    total_int = int(safe_sec)
    days, rem = divmod(total_int, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)

    if days > 0:
        return f"{days}d {hours}h"
    if hours > 0:
        return f"{hours}h {minutes}m"
    return f"{minutes}m {secs}s"


def _resolve_tz_label(dt: datetime, tz_name: str) -> str:
    """Возвращает короткую подпись часового пояса для локализованного datetime.

    Args:
        dt: Дата и время с установленным tzinfo.
        tz_name: Исходное IANA-имя часового пояса.

    Returns:
        Короткая метка часового пояса (например, `МСК` или `UTC`).
    """
    if tz_name in _TZ_SHORT_LABELS:
        return _TZ_SHORT_LABELS[tz_name]
    return dt.tzname() or tz_name


def format_datetime(
    dt: datetime | None,
    tz_name: str = "Europe/Moscow",
    *,
    include_date: bool = True,
    include_ms: bool = False,
    include_tz_label: bool = False,
) -> str:
    """Форматирует объект datetime в заданном часовом поясе.

    Args:
        dt: Дата и время (naive трактуется как UTC) или `None`.
        tz_name: IANA-имя целевого часового пояса.
        include_date: Включать ли дату `DD.MM`.
        include_ms: Включать ли миллисекунды `.SSS`.
        include_tz_label: Добавлять ли короткую метку часового пояса в конце.

    Returns:
        Отформатированная строка времени или `—`.
    """
    if dt is None:
        return "—"

    aware_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt
    local_dt = aware_dt.astimezone(get_timezone(tz_name))

    time_part = local_dt.strftime("%H:%M:%S")
    if include_ms:
        ms = local_dt.microsecond // 1000
        time_part = f"{time_part}.{ms:03d}"

    result = f"{local_dt.strftime('%d.%m')} {time_part}" if include_date else time_part
    if include_tz_label:
        result = f"{result} {_resolve_tz_label(local_dt, tz_name)}"
    return result


def format_timestamp_ms(
    ts_ms: int | None,
    tz_name: str = "Europe/Moscow",
    *,
    include_date: bool = False,
    include_ms: bool = False,
    include_tz_label: bool = False,
) -> str:
    """Форматирует Unix timestamp в миллисекундах в заданном часовом поясе.

    Args:
        ts_ms: Метка времени в миллисекундах (UTC) или `None`.
        tz_name: IANA-имя целевого часового пояса.
        include_date: Включать ли дату `DD.MM`.
        include_ms: Включать ли миллисекунды `.SSS`.
        include_tz_label: Добавлять ли короткую метку часового пояса в конце.

    Returns:
        Отформатированная строка времени или `—`.
    """
    if ts_ms is None:
        return "—"

    dt_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
    return format_datetime(
        dt_utc,
        tz_name=tz_name,
        include_date=include_date,
        include_ms=include_ms,
        include_tz_label=include_tz_label,
    )


def build_bitget_spot_url(symbol: str) -> str:
    """Формирует ссылку на страницу спотовой пары на Bitget Spot.

    Args:
        symbol: Тикер пары (например, `MTXUSDT`).

    Returns:
        URL графика на Bitget Spot.
    """
    clean_symbol = symbol.strip().upper()
    return f"https://www.bitget.com/spot/{clean_symbol}"
