"""ORM-модели PostgreSQL и Pydantic-схема динамических настроек детектора Bitget Spot."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db import Base


def _normalize_symbol_list(raw_value: Any) -> list[str]:
    """Нормализует список тикеров из строки или коллекции в список уникальных UPPER-строк.

    Args:
        raw_value: Список строк или одна строка с разделителями (запятая, пробел, перенос строки).

    Returns:
        Очищенный список тикеров в верхнем регистре без дубликатов.

    Raises:
        ValueError: Если передан неподдерживаемый тип данных.
    """
    if raw_value is None:
        return []

    if isinstance(raw_value, str):
        tokens = raw_value.replace("\n", ",").replace(";", ",").replace(" ", ",").split(",")
    elif isinstance(raw_value, (list, tuple, set)):
        tokens = [str(item) for item in raw_value]
    else:
        raise ValueError("Список тикеров должен быть строкой или списком строк.")

    seen: set[str] = set()
    result: list[str] = []
    for token in tokens:
        cleaned = token.strip().upper()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            result.append(cleaned)
    return result


class DetectorSettingsSchema(BaseModel):
    """Pydantic-схема всех динамических настроек, хранящихся в таблице `app_settings`."""

    model_config = ConfigDict(extra="ignore")

    # --- Уведомления Telegram ---
    telegram_enabled: bool = Field(
        default=False,
        description="Включить отправку уведомлений о сигналах в Telegram.",
    )
    telegram_bot_token: str = Field(
        default="",
        description="Токен Telegram-бота от @BotFather.",
    )
    telegram_chat_id: str = Field(
        default="",
        description="ID чата, группы или канала Telegram.",
    )
    telegram_thread_id: int | None = Field(
        default=None,
        ge=1,
        description="Опциональный ID топика в супергруппе Telegram (message_thread_id).",
    )
    session_telegram_edit_enabled: bool = Field(
        default=True,
        description="Тихо обновлять карточку в Telegram по мере работы и при завершении.",
    )
    session_telegram_edit_interval_sec: int = Field(
        default=30,
        ge=15,
        le=300,
        description="Минимальный интервал тихого редактирования карточки сессии в Telegram.",
    )

    # --- Общие префильтры рынка, сессии и агрегация ---
    max_24h_volume_usd: float = Field(
        default=3_000_000.0,
        ge=0.0,
        description="Максимальный 24h объём монеты на Bitget Spot в USD (0 = фильтр выключен).",
    )
    cooldown_sec: int = Field(
        default=600,
        ge=0,
        le=86_400,
        description="Пауза в секундах после завершения сессии до нового сигнала по монете.",
    )
    session_idle_timeout_sec: int = Field(
        default=150,
        ge=30,
        le=1_800,
        description="Таймаут тишины без ударов робота (с), после которого сессия закрывается.",
    )
    exclude_futures_symbols: bool = Field(
        default=False,
        description=(
            "Смотреть только чисто спотовые монеты Bitget "
            "(исключать пары, у которых есть фьючерсы на Bitget)."
        ),
    )
    slice_merge_ms: int = Field(
        default=150,
        ge=0,
        le=5_000,
        description="Окно склейки дробных рыночных ударов одной стороны в миллисекундах.",
    )
    whitelist: list[str] = Field(
        default_factory=list,
        description="Если не пуст, анализируются только указанные символы (например, MTXUSDT).",
    )
    blacklist: list[str] = Field(
        default_factory=list,
        description="Список игнорируемых символов.",
    )
    retention_days: int = Field(
        default=30,
        ge=1,
        le=365,
        description="Срок хранения истории сигналов в PostgreSQL (в днях).",
    )

    # --- Периодический робот (Periodic) ---
    periodic_enabled: bool = Field(
        default=True,
        description="Включить поиск ритмичных BUY-роботов с постоянным интервалом.",
    )
    periodic_window_sec: int = Field(
        default=90,
        ge=10,
        le=600,
        description="Глубина окна поиска периодической цепочки в секундах.",
    )
    periodic_min_ticks: int = Field(
        default=5,
        ge=3,
        le=30,
        description="Минимальное число BUY-ударов в периодической цепочке.",
    )
    periodic_min_interval_sec: float = Field(
        default=1.0,
        ge=0.2,
        le=120.0,
        description="Минимальный допустимый период робота в секундах.",
    )
    periodic_max_interval_sec: float = Field(
        default=15.0,
        ge=1.0,
        le=300.0,
        description="Максимальный допустимый период робота в секундах.",
    )
    periodic_jitter_abs_sec: float = Field(
        default=0.35,
        ge=0.05,
        le=10.0,
        description="Абсолютный допуск отклонения интервала (в секундах).",
    )
    periodic_jitter_pct: float = Field(
        default=7.0,
        ge=1.0,
        le=50.0,
        description="Относительный допуск отклонения интервала (в процентах от периода).",
    )
    periodic_max_noise_between: int = Field(
        default=1,
        ge=0,
        le=10,
        description="Максимум чужих BUY-ударов между соседними тиками цепочки робота.",
    )
    periodic_max_missed_ticks: int = Field(
        default=1,
        ge=0,
        le=2,
        description="Максимум пропущенных тактов (~2×T) внутри цепочки Periodic без её разрыва.",
    )
    periodic_min_slice_usd: float = Field(
        default=80.0,
        ge=0.0,
        description="Минимальный объём одного BUY-удара в USD для режима Periodic.",
    )
    periodic_max_slice_usd: float | None = Field(
        default=None,
        gt=0.0,
        description="Максимальный объём одного BUY-удара в USD (None = без ограничения).",
    )
    periodic_max_size_ratio: float | None = Field(
        default=3.0,
        ge=1.0,
        le=100.0,
        description=(
            "Максимальное отношение наибольшего удара к наименьшему внутри цепочки Periodic "
            "(None/0 = без ограничения разброса размеров)."
        ),
    )
    periodic_min_total_usd: float = Field(
        default=500.0,
        ge=0.0,
        description="Минимальный суммарный объём ударов цепочки в USD.",
    )
    periodic_min_buy_ratio_pct: float = Field(
        default=80.0,
        ge=0.0,
        le=100.0,
        description="Минимальная доля BUY-объёма в окне цепочки (в процентах).",
    )

    # --- Автоторговля на Bitget Spot ---
    trading_enabled: bool = Field(
        default=False,
        description="Главный рубильник автоторговли на Bitget Spot (по умолчанию выключен).",
    )
    trading_mode: Literal["paper", "demo", "live"] = Field(
        default="paper",
        description="Режим исполнения: paper (симуляция), demo (Bitget Demo) или live (реальный).",
    )
    bitget_api_key: str = Field(
        default="",
        description="API Key Bitget Spot (используется, если BITGET_API_KEY не задан в .env).",
    )
    bitget_api_secret: str = Field(
        default="",
        description="API Secret Bitget Spot (никогда не отдаётся обратно в HTML-форму).",
    )
    bitget_api_passphrase: str = Field(
        default="",
        description="API Passphrase Bitget Spot (никогда не отдаётся обратно в HTML-форму).",
    )
    trading_order_usdt: float = Field(
        default=20.0,
        ge=1.0,
        le=100_000.0,
        description="Сумма покупки на одну спотовую сделку в USDT.",
    )
    trading_stop_loss_pct: float = Field(
        default=2.0,
        ge=0.2,
        le=50.0,
        description="Дистанция Stop-Loss ниже цены входа в процентах.",
    )
    trading_take_profit_pct: float = Field(
        default=4.0,
        ge=0.2,
        le=200.0,
        description="Дистанция Take-Profit выше цены входа в процентах.",
    )
    trading_max_open_positions: int = Field(
        default=3,
        ge=1,
        le=20,
        description="Максимальное число одновременно открытых спотовых позиций.",
    )
    trading_daily_loss_limit_usd: float = Field(
        default=50.0,
        ge=0.0,
        le=1_000_000.0,
        description="Дневной лимит реализованного убытка в USDT (0 = без лимита).",
    )
    trading_entry_delay_sec: int = Field(
        default=0,
        ge=0,
        le=60,
        description="Задержка подтверждения перед входом в позицию (в секундах).",
    )
    trading_min_session_ticks: int = Field(
        default=0,
        ge=0,
        le=500,
        description=(
            "Минимальное число BUY-ударов в активной сессии робота перед входом "
            "(0 = не ждать накопления ударов, входить при детекте)."
        ),
    )
    trading_min_session_duration_sec: int = Field(
        default=0,
        ge=0,
        le=600,
        description=(
            "Минимальная длительность работы активной сессии робота в секундах перед входом "
            "(0 = выкл)."
        ),
    )
    trading_min_session_usd: float = Field(
        default=0.0,
        ge=0.0,
        le=10_000_000.0,
        description=(
            "Минимальный накопленный объём покупок активной сессии робота в USD перед входом "
            "(0 = выкл)."
        ),
    )
    trading_min_entry_buy_ratio_pct: float = Field(
        default=0.0,
        ge=0.0,
        le=100.0,
        description=(
            "Минимальная живая доля BUY в сессии в момент подтверждения входа "
            "(0 = выкл; защищает от входа под встречный слив)."
        ),
    )
    trading_anti_dump_window_min: int = Field(
        default=30,
        ge=1,
        le=240,
        description="Окно проверки предшествующего слива (анти-дамп) на Bitget Spot в минутах.",
    )
    trading_anti_dump_drop_pct: float = Field(
        default=0.0,
        ge=0.0,
        le=90.0,
        description=(
            "Максимально допустимое падение цены от локального хая за окно анти-дамп в % "
            "(0 = фильтр выключен)."
        ),
    )
    trading_max_chase_pct: float = Field(
        default=2.0,
        ge=0.0,
        le=25.0,
        description="Макс. допустимый уход цены на Bitget Spot вверх от цены детекта (0 = выкл).",
    )
    trading_min_confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=100.0,
        description="Минимальная уверенность сигнала детектора для входа в сделку.",
    )
    trading_symbol_cooldown_sec: int = Field(
        default=600,
        ge=0,
        le=86_400,
        description="Минимальная пауза в секундах между сделками по одной и той же монете.",
    )
    trading_reentry_block_enabled: bool = Field(
        default=False,
        description=(
            "Включить длительную блокировку повторного входа по монете (например, на сутки)."
        ),
    )
    trading_reentry_block_scope: Literal["loss_only", "any_trade"] = Field(
        default="loss_only",
        description=(
            "Когда блокировать повторный вход: после убытка/SL (`loss_only`) или "
            "после любой закрытой сделки (`any_trade`)."
        ),
    )
    trading_reentry_block_hours: int = Field(
        default=24,
        ge=1,
        le=168,
        description="Длительность блокировки повторного входа по монете в часах (24 = сутки).",
    )
    trading_close_on_session_end: bool = Field(
        default=False,
        description="Продавать позицию по рынку при завершении сессии робота.",
    )
    trading_notify_telegram: bool = Field(
        default=True,
        description="Отправлять уведомления об открытии и закрытии позиций в Telegram.",
    )

    @field_validator(
        "telegram_bot_token",
        "telegram_chat_id",
        "bitget_api_key",
        "bitget_api_secret",
        "bitget_api_passphrase",
        mode="before",
    )
    @classmethod
    def _strip_text_fields(cls, value: Any) -> str:
        """Очищает строковые параметры от лишних пробелов.

        Args:
            value: Исходное значение поля.

        Returns:
            Обрезанная строка.
        """
        if value is None:
            return ""
        return str(value).strip()

    @field_validator("trading_mode", mode="before")
    @classmethod
    def _normalize_trading_mode(cls, value: Any) -> Any:
        """Приводит режим торговли к нижнему регистру и поддерживает алиас `testnet -> demo`."""
        if isinstance(value, str):
            clean = value.strip().lower()
            if clean == "testnet":
                return "demo"
            return clean
        return value

    @field_validator("trading_reentry_block_scope", mode="before")
    @classmethod
    def _normalize_reentry_scope(cls, value: Any) -> Any:
        """Приводит режим блокировки повторного входа к нижнему регистру."""
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("telegram_thread_id", mode="before")
    @classmethod
    def _parse_optional_int(cls, value: Any) -> Any:
        """Преобразует пустую строку из веб-формы в None для `telegram_thread_id`."""
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("periodic_max_slice_usd", "periodic_max_size_ratio", mode="before")
    @classmethod
    def _parse_optional_max_slice(cls, value: Any) -> Any:
        """Интерпретирует пустую строку или 0 как отсутствие верхнего порога/кратности."""
        if value is None:
            return None
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped or stripped == "0" or stripped == "0.0":
                return None
            return stripped
        if isinstance(value, (int, float)) and value == 0:
            return None
        return value

    @field_validator("whitelist", "blacklist", mode="before")
    @classmethod
    def _validate_symbol_lists(cls, value: Any) -> list[str]:
        """Нормализует списки тикеров whitelist и blacklist."""
        return _normalize_symbol_list(value)

    @model_validator(mode="after")
    def _validate_cross_field_bounds(self) -> "DetectorSettingsSchema":
        """Проверяет согласованность парных нижних и верхних границ настроек.

        Returns:
            Провалидированный экземпляр `DetectorSettingsSchema`.

        Raises:
            ValueError: При нарушении соотношений между min и max границами.
        """
        if self.periodic_min_interval_sec >= self.periodic_max_interval_sec:
            raise ValueError(
                "periodic_min_interval_sec должен быть строго меньше periodic_max_interval_sec."
            )

        if (
            self.periodic_max_slice_usd is not None
            and self.periodic_max_slice_usd < self.periodic_min_slice_usd
        ):
            raise ValueError("periodic_max_slice_usd не может быть меньше periodic_min_slice_usd.")

        return self


class AppSettings(Base):
    """Единая запись настроек детектора и уведомлений (id=1) с версией `updated_at`."""

    __tablename__ = "app_settings"

    id: Mapped[int] = mapped_column(
        SmallInteger,
        primary_key=True,
        autoincrement=False,
        default=1,
    )
    config: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class Signal(Base):
    """История обнаруженных алгоритмических BUY-роботов на Bitget Spot."""

    __tablename__ = "signals"
    __table_args__ = (
        Index("ix_signals_created_at", "created_at"),
        Index("ix_signals_symbol_created_at", "symbol", "created_at"),
        Index("ix_signals_status_created_at", "status", "created_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    detected_at_ms: Mapped[int] = mapped_column(BigInteger, nullable=False)

    # Статус и временные границы живой сессии робота
    status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="active",
        server_default="finished",
    )
    started_at_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    last_hit_at_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    ended_at_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    detector_mode: Mapped[str] = mapped_column(String(24), nullable=False)

    # Метрики периодичности
    period_sec: Mapped[float | None] = mapped_column(Float, nullable=True)
    period_std_sec: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Стартовые параметры обнаруженной серии ударов (снимок момента детекции)
    ticks_count: Mapped[int] = mapped_column(Integer, nullable=False)
    duration_sec: Mapped[float] = mapped_column(Float, nullable=False)
    slice_min_usd: Mapped[float] = mapped_column(Float, nullable=False)
    slice_max_usd: Mapped[float] = mapped_column(Float, nullable=False)
    slice_avg_usd: Mapped[float] = mapped_column(Float, nullable=False)
    total_usd: Mapped[float] = mapped_column(Float, nullable=False)

    # Накопительные метрики всей сессии робота (растут, пока status == "active")
    session_ticks_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    session_total_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    session_buy_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    session_sell_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    session_buy_ratio_pct: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    session_duration_sec: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Ценовые и фоновые показатели
    buy_ratio_pct: Mapped[float] = mapped_column(Float, nullable=False)
    price_start: Mapped[float] = mapped_column(Float, nullable=False)
    price_detect: Mapped[float] = mapped_column(Float, nullable=False)
    price_last: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    price_max: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    price_change_pct: Mapped[float] = mapped_column(Float, nullable=False)
    session_price_change_pct: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    volume_24h_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    baseline_tpm: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    baseline_usd_per_min: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Снапшоты ударов: стартовый Proof of Robot и кольцевой буфер последних ударов сессии
    slices_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    recent_slices_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
    )

    # Статус доставки и координаты сообщения в Telegram (для тихого editMessageText)
    telegram_sent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    telegram_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    telegram_message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    telegram_chat_id: Mapped[str | None] = mapped_column(String(64), nullable=True)


class WorkerHeartbeat(Base):
    """Единая строка телеметрии воркера (id=1) для вкладки «Диагностика»."""

    __tablename__ = "worker_heartbeat"

    id: Mapped[int] = mapped_column(
        SmallInteger,
        primary_key=True,
        autoincrement=False,
        default=1,
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    metrics: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)


class TradePosition(Base):
    """Журнал открытых, закрытых и пропущенных спотовых сделок на Bitget Spot."""

    __tablename__ = "trade_positions"
    __table_args__ = (
        Index("ix_trade_positions_status_created_at", "status", "created_at"),
        Index("ix_trade_positions_symbol_status", "symbol", "status"),
        Index("ix_trade_positions_signal_id", "signal_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    signal_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    trading_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="paper")
    side: Mapped[str] = mapped_column(String(8), nullable=False, default="BUY")
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="opening")

    # Параметры спотовой позиции
    order_usdt: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    quantity: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    notional_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Цены и уровни SL/TP
    entry_price: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    mark_price: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    exit_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    stop_loss_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    take_profit_price: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Финансовый результат
    unrealized_pnl_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    realized_pnl_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    realized_pnl_pct: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Идентификаторы ордеров на Bitget Spot (entry — обычный ордер, SL/TP — plan-ордера)
    client_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    entry_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    sl_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tp_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    # Причина закрытия / пропуска и текст ошибки
    close_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
