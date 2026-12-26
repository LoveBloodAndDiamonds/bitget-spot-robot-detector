"""Репозитории для работы с настройками, историей сигналов, сделками и телеметрией воркера."""

from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator
from sqlalchemy import case, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AppSettings,
    DetectorSettingsSchema,
    Signal,
    TradePosition,
    WorkerHeartbeat,
)

_SINGLETON_ROW_ID = 1


class SignalCreateDTO(BaseModel):
    """Транспортная модель для сохранения нового сигнала/сессии в таблицу `signals`."""

    detected_at_ms: int
    symbol: str
    detector_mode: Literal["periodic"] = "periodic"
    period_sec: float | None = None
    period_std_sec: float | None = None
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
    volume_24h_usd: float = 0.0
    baseline_tpm: float = 0.0
    baseline_usd_per_min: float = 0.0
    confidence_score: float = 0.0
    slices_json: list[dict[str, Any]] = Field(default_factory=list)
    telegram_sent: bool = False
    telegram_error: str | None = None

    # Поля живой сессии (при отсутствии заполняются автоматически из стартовых метрик)
    status: Literal["active", "finished"] = "active"
    started_at_ms: int | None = None
    last_hit_at_ms: int | None = None
    ended_at_ms: int | None = None
    session_ticks_count: int | None = None
    session_total_usd: float | None = None
    session_buy_usd: float | None = None
    session_sell_usd: float | None = None
    session_buy_ratio_pct: float | None = None
    session_duration_sec: float | None = None
    price_last: float | None = None
    price_max: float | None = None
    session_price_change_pct: float | None = None
    recent_slices_json: list[dict[str, Any]] | None = None
    telegram_message_id: int | None = None
    telegram_chat_id: str | None = None

    @model_validator(mode="after")
    def _fill_session_defaults(self) -> "SignalCreateDTO":
        """Заполняет начальные метрики сессии из стартового снимка, если они не заданы явно."""
        if self.started_at_ms is None:
            self.started_at_ms = max(0, self.detected_at_ms - int(round(self.duration_sec * 1000)))
        if self.last_hit_at_ms is None:
            self.last_hit_at_ms = self.detected_at_ms
        if self.status == "finished" and self.ended_at_ms is None:
            self.ended_at_ms = self.last_hit_at_ms
        if self.session_ticks_count is None:
            self.session_ticks_count = self.ticks_count
        if self.session_total_usd is None:
            self.session_total_usd = self.total_usd
        if self.session_buy_usd is None:
            self.session_buy_usd = self.total_usd
        if self.session_sell_usd is None:
            if 0.0 < self.buy_ratio_pct < 100.0:
                ratio = (100.0 - self.buy_ratio_pct) / self.buy_ratio_pct
                self.session_sell_usd = round(self.session_buy_usd * ratio, 2)
            else:
                self.session_sell_usd = 0.0
        if self.session_buy_ratio_pct is None:
            self.session_buy_ratio_pct = self.buy_ratio_pct
        if self.session_duration_sec is None:
            self.session_duration_sec = self.duration_sec
        if self.price_last is None:
            self.price_last = self.price_detect
        if self.price_max is None:
            self.price_max = max(self.price_start, self.price_detect)
        if self.session_price_change_pct is None:
            self.session_price_change_pct = self.price_change_pct
        if self.recent_slices_json is None:
            self.recent_slices_json = list(self.slices_json)
        return self


class SessionUpdateDTO(BaseModel):
    """Транспортная модель для обновления накопительных метрик активной сессии в БД."""

    last_hit_at_ms: int
    period_sec: float | None = None
    session_ticks_count: int
    session_total_usd: float
    session_buy_usd: float
    session_sell_usd: float
    session_buy_ratio_pct: float
    session_duration_sec: float
    price_last: float
    price_max: float
    session_price_change_pct: float
    recent_slices_json: list[dict[str, Any]] = Field(default_factory=list)


class SignalFilter(BaseModel):
    """Параметры фильтрации и пагинации при выборке ленты сигналов."""

    symbol_query: str = ""
    since: datetime | None = None
    limit: int = Field(default=30, ge=1, le=200)
    offset: int = Field(default=0, ge=0)


class SignalStats(BaseModel):
    """Агрегированная статистика сигналов и доставки Telegram за выбранный период."""

    total_signals: int = 0
    telegram_sent_count: int = 0
    telegram_error_count: int = 0


class TradeCreateDTO(BaseModel):
    """Транспортная модель для создания записи спотовой сделки в `trade_positions`."""

    signal_id: int | None = None
    symbol: str
    trading_mode: Literal["paper", "demo", "live"] = "paper"
    side: Literal["BUY"] = "BUY"
    status: Literal["opening", "open", "closed", "error", "skipped"] = "opening"
    order_usdt: float = 0.0
    quantity: float = 0.0
    notional_usd: float = 0.0
    entry_price: float = 0.0
    mark_price: float = 0.0
    exit_price: float | None = None
    stop_loss_price: float | None = None
    take_profit_price: float | None = None
    unrealized_pnl_usd: float = 0.0
    realized_pnl_usd: float = 0.0
    realized_pnl_pct: float = 0.0
    client_order_id: str | None = None
    entry_order_id: str | None = None
    sl_order_id: str | None = None
    tp_order_id: str | None = None
    close_reason: str | None = None
    error_message: str | None = None


class TradeSummaryStats(BaseModel):
    """Сводная статистика автоторговли: открытые, закрытые, winrate и PnL."""

    open_count: int = 0
    closed_count: int = 0
    wins_count: int = 0
    losses_count: int = 0
    winrate_pct: float = 0.0
    total_realized_pnl_usd: float = 0.0
    total_unrealized_pnl_usd: float = 0.0
    daily_realized_pnl_usd: float = 0.0


class SettingsRepository:
    """Репозиторий для чтения и обновления динамических настроек детектора."""

    @staticmethod
    async def get_settings(session: AsyncSession) -> tuple[DetectorSettingsSchema, datetime]:
        """Возвращает текущие настройки детектора, создавая запись с дефолтами при старте."""
        row = await session.get(AppSettings, _SINGLETON_ROW_ID, populate_existing=True)
        if row is None:
            defaults = DetectorSettingsSchema()
            now = datetime.now(UTC)

            stmt = (
                pg_insert(AppSettings)
                .values(
                    id=_SINGLETON_ROW_ID,
                    config=defaults.model_dump(mode="json"),
                    updated_at=now,
                )
                .on_conflict_do_nothing(index_elements=[AppSettings.id])
            )
            await session.execute(stmt)
            await session.commit()

            row = await session.get(AppSettings, _SINGLETON_ROW_ID, populate_existing=True)
            if row is None:
                return defaults, now

        parsed = DetectorSettingsSchema.model_validate(row.config or {})
        return parsed, row.updated_at

    @staticmethod
    async def get_updated_at(session: AsyncSession) -> datetime | None:
        """Возвращает только метку последнего обновления настроек без загрузки JSONB."""
        stmt = select(AppSettings.updated_at).where(AppSettings.id == _SINGLETON_ROW_ID)
        return await session.scalar(stmt)

    @staticmethod
    async def save_settings(
        session: AsyncSession,
        settings: DetectorSettingsSchema,
    ) -> tuple[DetectorSettingsSchema, datetime]:
        """Сохраняет обновлённые настройки в БД и обновляет метку `updated_at`."""
        now = datetime.now(UTC)
        payload = settings.model_dump(mode="json")

        stmt = (
            pg_insert(AppSettings)
            .values(id=_SINGLETON_ROW_ID, config=payload, updated_at=now)
            .on_conflict_do_update(
                index_elements=[AppSettings.id],
                set_={"config": payload, "updated_at": now},
            )
        )
        await session.execute(stmt)
        await session.commit()
        return settings, now

    @classmethod
    async def reset_to_defaults(
        cls,
        session: AsyncSession,
        *,
        preserve_telegram: bool = True,
    ) -> tuple[DetectorSettingsSchema, datetime]:
        """Сбрасывает настройки детектора к рекомендованным значениям по умолчанию.

        Args:
            session: Активная асинхронная сессия SQLAlchemy.
            preserve_telegram: Сохранять ли текущие настройки Telegram и автоторговли.

        Returns:
            Кортеж из нового `DetectorSettingsSchema` и метки `updated_at`.
        """
        defaults = DetectorSettingsSchema()
        if preserve_telegram:
            current, _ = await cls.get_settings(session)
            defaults = defaults.model_copy(
                update={
                    "telegram_enabled": current.telegram_enabled,
                    "telegram_bot_token": current.telegram_bot_token,
                    "telegram_chat_id": current.telegram_chat_id,
                    "telegram_thread_id": current.telegram_thread_id,
                    "session_telegram_edit_enabled": current.session_telegram_edit_enabled,
                    "session_telegram_edit_interval_sec": (
                        current.session_telegram_edit_interval_sec
                    ),
                    # Сохраняем блок автоторговли и API-ключи Bitget при сбросе фильтров скринера
                    "trading_enabled": current.trading_enabled,
                    "trading_mode": current.trading_mode,
                    "bitget_api_key": current.bitget_api_key,
                    "bitget_api_secret": current.bitget_api_secret,
                    "bitget_api_passphrase": current.bitget_api_passphrase,
                    "trading_order_usdt": current.trading_order_usdt,
                    "trading_stop_loss_pct": current.trading_stop_loss_pct,
                    "trading_take_profit_pct": current.trading_take_profit_pct,
                    "trading_max_open_positions": current.trading_max_open_positions,
                    "trading_daily_loss_limit_usd": current.trading_daily_loss_limit_usd,
                    "trading_entry_delay_sec": current.trading_entry_delay_sec,
                    "trading_min_session_ticks": current.trading_min_session_ticks,
                    "trading_min_session_duration_sec": current.trading_min_session_duration_sec,
                    "trading_min_session_usd": current.trading_min_session_usd,
                    "trading_min_entry_buy_ratio_pct": current.trading_min_entry_buy_ratio_pct,
                    "trading_anti_dump_window_min": current.trading_anti_dump_window_min,
                    "trading_anti_dump_drop_pct": current.trading_anti_dump_drop_pct,
                    "trading_max_chase_pct": current.trading_max_chase_pct,
                    "trading_min_confidence": current.trading_min_confidence,
                    "trading_symbol_cooldown_sec": current.trading_symbol_cooldown_sec,
                    "trading_reentry_block_enabled": current.trading_reentry_block_enabled,
                    "trading_reentry_block_scope": current.trading_reentry_block_scope,
                    "trading_reentry_block_hours": current.trading_reentry_block_hours,
                    "trading_close_on_session_end": current.trading_close_on_session_end,
                    "trading_notify_telegram": current.trading_notify_telegram,
                }
            )
        return await cls.save_settings(session, defaults)

    @classmethod
    async def add_to_blacklist(
        cls,
        session: AsyncSession,
        symbol: str,
    ) -> DetectorSettingsSchema:
        """Добавляет указанный тикер в чёрный список в `app_settings`."""
        cleaned = symbol.strip().upper()
        current, _ = await cls.get_settings(session)
        if not cleaned or cleaned in current.blacklist:
            return current

        updated = current.model_copy(update={"blacklist": [*current.blacklist, cleaned]})
        saved, _ = await cls.save_settings(session, updated)
        return saved


class SignalRepository:
    """Репозиторий для записи, чтения, фильтрации и ротации истории сигналов."""

    @staticmethod
    async def create(session: AsyncSession, payload: SignalCreateDTO) -> Signal:
        """Создаёт новую запись сигнала в PostgreSQL."""
        record = Signal(**payload.model_dump())
        session.add(record)
        await session.commit()
        await session.refresh(record)
        return record

    @staticmethod
    async def mark_telegram_status(
        session: AsyncSession,
        signal_id: int,
        *,
        sent: bool,
        error: str | None = None,
        message_id: int | None = None,
        chat_id: str | None = None,
    ) -> None:
        """Обновляет статус отправки уведомления в Telegram и опционально ID сообщения."""
        values: dict[str, Any] = {"telegram_sent": sent, "telegram_error": error}
        if message_id is not None:
            values["telegram_message_id"] = message_id
        if chat_id is not None:
            values["telegram_chat_id"] = chat_id

        stmt = update(Signal).where(Signal.id == signal_id).values(**values)
        await session.execute(stmt)
        await session.commit()

    @staticmethod
    async def update_session(
        session: AsyncSession,
        signal_id: int,
        payload: SessionUpdateDTO,
    ) -> None:
        """Обновляет живые накопительные метрики активной сессии робота в PostgreSQL."""
        values: dict[str, Any] = {
            "updated_at": datetime.now(UTC),
            "last_hit_at_ms": payload.last_hit_at_ms,
            "session_ticks_count": payload.session_ticks_count,
            "session_total_usd": payload.session_total_usd,
            "session_buy_usd": payload.session_buy_usd,
            "session_sell_usd": payload.session_sell_usd,
            "session_buy_ratio_pct": payload.session_buy_ratio_pct,
            "session_duration_sec": payload.session_duration_sec,
            "price_last": payload.price_last,
            "price_max": payload.price_max,
            "session_price_change_pct": payload.session_price_change_pct,
            "recent_slices_json": payload.recent_slices_json,
        }
        if payload.period_sec is not None:
            values["period_sec"] = payload.period_sec

        stmt = update(Signal).where(Signal.id == signal_id).values(**values)
        await session.execute(stmt)
        await session.commit()

    @staticmethod
    async def finish_session(
        session: AsyncSession,
        signal_id: int,
        payload: SessionUpdateDTO,
        *,
        ended_at_ms: int,
    ) -> None:
        """Переводит сессию робота в статус `'finished'` и фиксирует финальные итоги."""
        values: dict[str, Any] = {
            "status": "finished",
            "ended_at_ms": ended_at_ms,
            "updated_at": datetime.now(UTC),
            "last_hit_at_ms": payload.last_hit_at_ms,
            "session_ticks_count": payload.session_ticks_count,
            "session_total_usd": payload.session_total_usd,
            "session_buy_usd": payload.session_buy_usd,
            "session_sell_usd": payload.session_sell_usd,
            "session_buy_ratio_pct": payload.session_buy_ratio_pct,
            "session_duration_sec": payload.session_duration_sec,
            "price_last": payload.price_last,
            "price_max": payload.price_max,
            "session_price_change_pct": payload.session_price_change_pct,
            "recent_slices_json": payload.recent_slices_json,
        }
        if payload.period_sec is not None:
            values["period_sec"] = payload.period_sec

        stmt = update(Signal).where(Signal.id == signal_id).values(**values)
        await session.execute(stmt)
        await session.commit()

    @staticmethod
    async def close_stale_active_sessions(session: AsyncSession) -> list[Signal]:
        """Закрывает все незавершённые `active`-сессии после рестарта воркера."""
        stmt = select(Signal).where(Signal.status == "active").order_by(Signal.id.asc())
        active_rows = list((await session.scalars(stmt)).all())
        if not active_rows:
            return []

        now = datetime.now(UTC)
        for row in active_rows:
            row.status = "finished"
            row.ended_at_ms = row.last_hit_at_ms or row.detected_at_ms
            row.updated_at = now

        await session.commit()
        return active_rows

    @staticmethod
    async def list_active(
        session: AsyncSession,
        filters: SignalFilter | None = None,
    ) -> list[Signal]:
        """Возвращает текущие активные сессии роботов (`status == 'active'`)."""
        stmt = select(Signal).where(Signal.status == "active")

        if filters is not None:
            symbol_query = filters.symbol_query.strip().upper()
            if symbol_query:
                stmt = stmt.where(Signal.symbol.ilike(f"%{symbol_query}%"))

        stmt = stmt.order_by(Signal.last_hit_at_ms.desc(), Signal.id.desc()).limit(50)
        return list((await session.scalars(stmt)).all())

    @staticmethod
    async def get_by_id(session: AsyncSession, signal_id: int) -> Signal | None:
        """Возвращает сигнал по его идентификатору."""
        return await session.get(Signal, signal_id)

    @staticmethod
    async def get_latest_id(session: AsyncSession) -> int:
        """Возвращает максимальный ID сигнала в базе (или 0, если таблица пуста)."""
        latest = await session.scalar(select(func.max(Signal.id)))
        return int(latest or 0)

    @staticmethod
    async def list_signals(
        session: AsyncSession,
        filters: SignalFilter,
    ) -> tuple[list[Signal], bool]:
        """Возвращает отфильтрованный список сигналов и флаг наличия следующей страницы."""
        stmt = select(Signal)

        symbol_query = filters.symbol_query.strip().upper()
        if symbol_query:
            stmt = stmt.where(Signal.symbol.ilike(f"%{symbol_query}%"))

        if filters.since is not None:
            stmt = stmt.where(Signal.created_at >= filters.since)

        stmt = (
            stmt.order_by(Signal.created_at.desc(), Signal.id.desc())
            .offset(filters.offset)
            .limit(filters.limit + 1)
        )
        rows = list((await session.scalars(stmt)).all())
        has_more = len(rows) > filters.limit
        return rows[: filters.limit], has_more

    @staticmethod
    async def get_stats(session: AsyncSession, *, since: datetime) -> SignalStats:
        """Собирает агрегированную статистику сигналов за указанный период времени."""
        stmt = select(
            func.count(Signal.id).label("total"),
            func.coalesce(
                func.sum(case((Signal.telegram_sent.is_(True), 1), else_=0)),
                0,
            ).label("tg_sent"),
            func.coalesce(
                func.sum(case((Signal.telegram_error.is_not(None), 1), else_=0)),
                0,
            ).label("tg_err"),
        ).where(Signal.created_at >= since)

        row = (await session.execute(stmt)).one()
        return SignalStats(
            total_signals=int(row.total or 0),
            telegram_sent_count=int(row.tg_sent or 0),
            telegram_error_count=int(row.tg_err or 0),
        )

    @staticmethod
    async def delete_older_than(session: AsyncSession, *, retention_days: int) -> int:
        """Удаляет сигналы старше заданного числа дней для ограничения роста БД."""
        cutoff = datetime.now(UTC) - timedelta(days=max(1, retention_days))
        stmt = delete(Signal).where(Signal.created_at < cutoff).returning(Signal.id)
        deleted_ids = list((await session.scalars(stmt)).all())
        await session.commit()
        return len(deleted_ids)


class HeartbeatRepository:
    """Репозиторий для обновления и чтения единой записи телеметрии воркера."""

    @staticmethod
    async def upsert(
        session: AsyncSession,
        *,
        started_at: datetime,
        metrics: dict[str, Any],
    ) -> WorkerHeartbeat:
        """Создаёт или обновляет запись `worker_heartbeat` (id=1)."""
        now = datetime.now(UTC)
        stmt = (
            pg_insert(WorkerHeartbeat)
            .values(
                id=_SINGLETON_ROW_ID,
                started_at=started_at,
                updated_at=now,
                metrics=metrics,
            )
            .on_conflict_do_update(
                index_elements=[WorkerHeartbeat.id],
                set_={
                    "started_at": started_at,
                    "updated_at": now,
                    "metrics": metrics,
                },
            )
        )
        await session.execute(stmt)
        await session.commit()

        row = await session.get(WorkerHeartbeat, _SINGLETON_ROW_ID, populate_existing=True)
        assert row is not None
        return row

    @staticmethod
    async def get(session: AsyncSession) -> WorkerHeartbeat | None:
        """Возвращает текущую запись телеметрии воркера."""
        return await session.get(WorkerHeartbeat, _SINGLETON_ROW_ID, populate_existing=True)


class TradeRepository:
    """Репозиторий для журнала открытых, закрытых и пропущенных сделок на Bitget Spot."""

    @staticmethod
    async def create(session: AsyncSession, payload: TradeCreateDTO) -> TradePosition:
        """Создаёт запись сделки в таблице `trade_positions`."""
        now = datetime.now(UTC)
        record = TradePosition(
            **payload.model_dump(),
            closed_at=now if payload.status in {"closed", "error", "skipped"} else None,
        )
        session.add(record)
        await session.commit()
        await session.refresh(record)
        return record

    @staticmethod
    async def get_by_id(session: AsyncSession, trade_id: int) -> TradePosition | None:
        """Возвращает сделку по её идентификатору."""
        return await session.get(TradePosition, trade_id)

    @staticmethod
    async def get_for_signal(
        session: AsyncSession,
        signal_id: int,
        *,
        trade_id: int | None = None,
    ) -> TradePosition | None:
        """Возвращает связанную со сработавшим сигналом сделку (приоритет — открытой/закрытой).

        Args:
            session: Активная асинхронная сессия SQLAlchemy.
            signal_id: Идентификатор сигнала из таблицы `signals`.
            trade_id: Опциональный явный ID сделки (при переходе из `/trading`).

        Returns:
            Экземпляр `TradePosition` или `None`, если по сигналу сделок нет.
        """
        if trade_id is not None:
            direct = await session.get(TradePosition, trade_id)
            if direct is not None and direct.signal_id == signal_id:
                return direct

        priority = case(
            (TradePosition.status == "open", 0),
            (TradePosition.status == "closed", 1),
            (TradePosition.status == "opening", 2),
            else_=3,
        )
        stmt = (
            select(TradePosition)
            .where(TradePosition.signal_id == signal_id)
            .order_by(priority.asc(), TradePosition.id.desc())
            .limit(1)
        )
        return await session.scalar(stmt)

    @staticmethod
    async def mark_open(
        session: AsyncSession,
        trade_id: int,
        *,
        quantity: float,
        notional_usd: float,
        entry_price: float,
        stop_loss_price: float | None,
        take_profit_price: float | None,
        entry_order_id: str | None = None,
        sl_order_id: str | None = None,
        tp_order_id: str | None = None,
        error_message: str | None = None,
    ) -> TradePosition | None:
        """Переводит сделку из `opening` в `open` после исполнения покупки и SL/TP."""
        stmt = (
            update(TradePosition)
            .where(TradePosition.id == trade_id)
            .values(
                status="open",
                updated_at=datetime.now(UTC),
                quantity=quantity,
                notional_usd=notional_usd,
                entry_price=entry_price,
                mark_price=entry_price,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
                entry_order_id=entry_order_id,
                sl_order_id=sl_order_id,
                tp_order_id=tp_order_id,
                error_message=error_message[:500] if error_message else None,
            )
        )
        await session.execute(stmt)
        await session.commit()
        return await session.get(TradePosition, trade_id, populate_existing=True)

    @staticmethod
    async def update_open_metrics(
        session: AsyncSession,
        trade_id: int,
        *,
        mark_price: float,
        unrealized_pnl_usd: float,
    ) -> None:
        """Обновляет текущую рыночную цену и нереализованный PnL открытой позиции."""
        stmt = (
            update(TradePosition)
            .where(TradePosition.id == trade_id)
            .values(
                updated_at=datetime.now(UTC),
                mark_price=mark_price,
                unrealized_pnl_usd=round(unrealized_pnl_usd, 4),
            )
        )
        await session.execute(stmt)
        await session.commit()

    @staticmethod
    async def mark_closed(
        session: AsyncSession,
        trade_id: int,
        *,
        exit_price: float,
        realized_pnl_usd: float,
        realized_pnl_pct: float,
        close_reason: str,
        error_message: str | None = None,
    ) -> TradePosition | None:
        """Переводит позицию в статус `closed` с фиксацией цены выхода и PnL."""
        now = datetime.now(UTC)
        stmt = (
            update(TradePosition)
            .where(
                TradePosition.id == trade_id,
                TradePosition.status.in_(["opening", "open"]),
            )
            .values(
                status="closed",
                updated_at=now,
                closed_at=now,
                mark_price=exit_price,
                exit_price=exit_price,
                unrealized_pnl_usd=0.0,
                realized_pnl_usd=round(realized_pnl_usd, 4),
                realized_pnl_pct=round(realized_pnl_pct, 2),
                close_reason=close_reason,
                error_message=error_message[:500] if error_message else None,
            )
            .returning(TradePosition.id)
        )
        updated_id = await session.scalar(stmt)
        await session.commit()
        if updated_id is None:
            return None
        return await session.get(TradePosition, trade_id, populate_existing=True)

    @staticmethod
    async def mark_error(
        session: AsyncSession,
        trade_id: int,
        *,
        error_message: str,
        close_reason: str = "error",
    ) -> TradePosition | None:
        """Фиксирует ошибку открытия позиции."""
        now = datetime.now(UTC)
        stmt = (
            update(TradePosition)
            .where(TradePosition.id == trade_id)
            .values(
                status="error",
                updated_at=now,
                closed_at=now,
                close_reason=close_reason,
                error_message=error_message[:500],
            )
        )
        await session.execute(stmt)
        await session.commit()
        return await session.get(TradePosition, trade_id, populate_existing=True)

    @staticmethod
    async def list_open(
        session: AsyncSession,
        *,
        trading_mode: str | None = None,
    ) -> list[TradePosition]:
        """Возвращает текущие открытые позиции (`status == 'open'`)."""
        stmt = (
            select(TradePosition)
            .where(TradePosition.status == "open")
            .order_by(TradePosition.created_at.desc(), TradePosition.id.desc())
        )
        if trading_mode:
            stmt = stmt.where(TradePosition.trading_mode == trading_mode)
        return list((await session.scalars(stmt)).all())

    @staticmethod
    async def list_stale_opening(
        session: AsyncSession,
        *,
        older_than_sec: int = 60,
    ) -> list[TradePosition]:
        """Возвращает зависшие в статусе `opening` сделки старше `older_than_sec` секунд."""
        cutoff = datetime.now(UTC) - timedelta(seconds=max(1, older_than_sec))
        stmt = (
            select(TradePosition)
            .where(
                TradePosition.status == "opening",
                TradePosition.created_at < cutoff,
            )
            .order_by(TradePosition.created_at.asc())
        )
        return list((await session.scalars(stmt)).all())

    @staticmethod
    async def list_history(
        session: AsyncSession,
        *,
        limit: int = 50,
        include_skipped: bool = True,
    ) -> list[TradePosition]:
        """Возвращает историю закрытых, ошибочных и опционально пропущенных сделок."""
        statuses = ["closed", "error", "skipped"] if include_skipped else ["closed", "error"]
        stmt = (
            select(TradePosition)
            .where(TradePosition.status.in_(statuses))
            .order_by(TradePosition.created_at.desc(), TradePosition.id.desc())
            .limit(max(1, min(200, limit)))
        )
        return list((await session.scalars(stmt)).all())

    @staticmethod
    async def has_open_for_symbol(
        session: AsyncSession,
        symbol: str,
        *,
        trading_mode: str | None = None,
    ) -> bool:
        """Проверяет, есть ли уже открытая или открывающаяся позиция по указанному тикеру."""
        stmt = select(func.count(TradePosition.id)).where(
            TradePosition.symbol == symbol.strip().upper(),
            TradePosition.status.in_(["opening", "open"]),
        )
        if trading_mode:
            stmt = stmt.where(TradePosition.trading_mode == trading_mode)
        count = await session.scalar(stmt)
        return int(count or 0) > 0

    @staticmethod
    async def get_last_trade_time(
        session: AsyncSession,
        symbol: str,
        *,
        trading_mode: str | None = None,
    ) -> datetime | None:
        """Возвращает время последней открытой/закрытой сделки по тикеру для проверки cooldown."""
        stmt = select(func.max(TradePosition.created_at)).where(
            TradePosition.symbol == symbol.strip().upper(),
            TradePosition.status.in_(["opening", "open", "closed"]),
        )
        if trading_mode:
            stmt = stmt.where(TradePosition.trading_mode == trading_mode)
        return await session.scalar(stmt)

    @staticmethod
    async def get_last_closed_trade_time(
        session: AsyncSession,
        symbol: str,
        *,
        trading_mode: str | None = None,
        loss_only: bool = False,
    ) -> datetime | None:
        """Возвращает время закрытия последней сделки по монете (всех или только убыточных/SL).

        Args:
            session: Активная асинхронная сессия SQLAlchemy.
            symbol: Тикер монеты (например, `MTXUSDT`).
            trading_mode: Изоляция по режиму (`paper`, `demo`, `live`).
            loss_only: Если True — учитывать только закрытые сделки в минус или по Stop-Loss.

        Returns:
            UTC-время закрытия последней подходящей сделки или `None`.
        """
        ts_expr = func.coalesce(TradePosition.closed_at, TradePosition.created_at)
        stmt = select(func.max(ts_expr)).where(
            TradePosition.symbol == symbol.strip().upper(),
            TradePosition.status == "closed",
        )
        if trading_mode:
            stmt = stmt.where(TradePosition.trading_mode == trading_mode)
        if loss_only:
            stmt = stmt.where(
                or_(
                    TradePosition.realized_pnl_usd < 0.0,
                    TradePosition.close_reason.in_(["sl_hit", "emergency_no_sl"]),
                )
            )
        return await session.scalar(stmt)

    @staticmethod
    async def get_daily_realized_pnl(
        session: AsyncSession,
        *,
        trading_mode: str | None = None,
        now: datetime | None = None,
    ) -> float:
        """Возвращает суммарный реализованный PnL (USDT) за текущие UTC-сутки."""
        current = now or datetime.now(UTC)
        day_start = current.replace(hour=0, minute=0, second=0, microsecond=0)
        stmt = select(func.coalesce(func.sum(TradePosition.realized_pnl_usd), 0.0)).where(
            TradePosition.status == "closed",
            TradePosition.closed_at >= day_start,
        )
        if trading_mode:
            stmt = stmt.where(TradePosition.trading_mode == trading_mode)
        total = await session.scalar(stmt)
        return round(float(total or 0.0), 4)

    @staticmethod
    async def get_summary_stats(
        session: AsyncSession,
        *,
        trading_mode: str | None = None,
    ) -> TradeSummaryStats:
        """Собирает сводную статистику автоторговли (открытые, закрытые, winrate, PnL)."""
        open_stmt = select(
            func.count(TradePosition.id).label("cnt"),
            func.coalesce(func.sum(TradePosition.unrealized_pnl_usd), 0.0).label("upnl"),
        ).where(TradePosition.status == "open")
        closed_stmt = select(
            func.count(TradePosition.id).label("cnt"),
            func.coalesce(
                func.sum(case((TradePosition.realized_pnl_usd > 0.0, 1), else_=0)),
                0,
            ).label("wins"),
            func.coalesce(
                func.sum(case((TradePosition.realized_pnl_usd <= 0.0, 1), else_=0)),
                0,
            ).label("losses"),
            func.coalesce(func.sum(TradePosition.realized_pnl_usd), 0.0).label("rpnl"),
        ).where(TradePosition.status == "closed")

        if trading_mode:
            open_stmt = open_stmt.where(TradePosition.trading_mode == trading_mode)
            closed_stmt = closed_stmt.where(TradePosition.trading_mode == trading_mode)

        open_row = (await session.execute(open_stmt)).one()
        closed_row = (await session.execute(closed_stmt)).one()
        daily_pnl = await TradeRepository.get_daily_realized_pnl(
            session,
            trading_mode=trading_mode,
        )

        closed_count = int(closed_row.cnt or 0)
        wins_count = int(closed_row.wins or 0)
        losses_count = int(closed_row.losses or 0)
        winrate = round((wins_count / closed_count) * 100.0, 1) if closed_count > 0 else 0.0

        return TradeSummaryStats(
            open_count=int(open_row.cnt or 0),
            closed_count=closed_count,
            wins_count=wins_count,
            losses_count=losses_count,
            winrate_pct=winrate,
            total_realized_pnl_usd=round(float(closed_row.rpnl or 0.0), 2),
            total_unrealized_pnl_usd=round(float(open_row.upnl or 0.0), 2),
            daily_realized_pnl_usd=round(daily_pnl, 2),
        )
