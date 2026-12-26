"""Торговый движок спотовой автоторговли на Bitget Spot (`BitgetSpotAutoTrader`)."""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_DOWN, ROUND_UP, Decimal
from html import escape as html_escape

from loguru import logger

from app.core.db import DatabaseManager
from app.core.env import EnvSettings
from app.core.formatting import format_percent, format_price, format_usd
from app.db.models import DetectorSettingsSchema, TradePosition
from app.db.repositories import TradeCreateDTO, TradeRepository
from app.detector.sessions import ActiveRobotSession, count_hit_clusters
from app.exchanges.models import ExchangeAPIError
from app.notifications.events import RobotSignalEvent
from app.trading.bitget_client import (
    BitgetSpotSymbolRules,
    BitgetSpotTradingClient,
    SpotOrderExecutionResult,
    SpotOrderPlan,
    TradingMode,
    compute_spot_order_plan,
    resolve_bitget_credentials,
    round_to_step,
)

TradeNotifyCallback = Callable[[str], Awaitable[None]]
IsSessionActiveCallback = Callable[[str], bool]
TradingClientFactory = Callable[[TradingMode, str, str, str], BitgetSpotTradingClient]

_MODE_BADGES: dict[str, str] = {
    "paper": "PAPER",
    "demo": "DEMO",
    "live": "LIVE",
}

_REASON_LABELS: dict[str, str] = {
    "tp_hit": "Take-Profit ✅",
    "sl_hit": "Stop-Loss 🛑",
    "manual": "Закрыто вручную",
    "manual_all": "Закрыты все позиции",
    "session_end": "Робот остановился",
    "exchange_closed": "Продано на бирже",
    "emergency_no_sl": "Аварийно продано (не выставился SL)",
}


@dataclass(slots=True)
class _PendingSessionEntry:
    """Активная сессия робота, ожидающая выполнения порогов подтверждения перед входом."""

    event: RobotSignalEvent
    attempted: bool = False


def format_trade_opened_html(trade: TradePosition) -> str:
    """Форматирует HTML-уведомление в Telegram о спотовой покупке на Bitget Spot."""
    mode_tag = _MODE_BADGES.get(trade.trading_mode, trade.trading_mode.upper())
    sym = html_escape(trade.symbol.upper())
    sl_str = format_price(trade.stop_loss_price) if trade.stop_loss_price else "—"
    tp_str = format_price(trade.take_profit_price) if trade.take_profit_price else "—"
    lines = [
        f"🟢 <b>SPOT BUY · {sym}</b> [{mode_tag}]",
        "",
        f"💵 Вход: <code>{format_price(trade.entry_price)}</code>",
        f"📦 Сумма: <code>{format_usd(trade.notional_usd)} ({trade.quantity:g} шт.)</code>",
        f"🛡 SL: <code>{sl_str}</code>  |  🎯 TP: <code>{tp_str}</code>",
    ]
    if trade.signal_id is not None:
        lines.append(f"🤖 По сигналу: <code>#{trade.signal_id}</code>")
    return "\n".join(lines)


def format_trade_closed_html(trade: TradePosition) -> str:
    """Форматирует HTML-уведомление в Telegram о закрытии спотовой позиции на Bitget Spot."""
    mode_tag = _MODE_BADGES.get(trade.trading_mode, trade.trading_mode.upper())
    sym = html_escape(trade.symbol.upper())
    is_win = trade.realized_pnl_usd > 0.0
    emoji = "✅" if is_win else ("🔴" if trade.realized_pnl_usd < 0.0 else "⚪️")
    reason_label = _REASON_LABELS.get(trade.close_reason or "", trade.close_reason or "Закрыто")
    sign = "+" if trade.realized_pnl_usd > 0 else ""
    exit_str = (
        format_price(trade.exit_price) if trade.exit_price else format_price(trade.mark_price)
    )

    lines = [
        f"{emoji} <b>SPOT SOLD · {sym}</b> [{mode_tag}]",
        f"📌 Причина: <b>{html_escape(reason_label)}</b>",
        "",
        f"💵 Вход → Выход: <code>{format_price(trade.entry_price)} → {exit_str}</code>",
        (
            f"💰 PnL: <code>{sign}{format_usd(trade.realized_pnl_usd)} "
            f"({format_percent(trade.realized_pnl_pct, signed=True, decimals=2)})</code>"
        ),
    ]
    if trade.error_message:
        lines.append(f"⚠️ Детали: <code>{html_escape(trade.error_message[:200])}</code>")
    return "\n".join(lines)


def _fallback_paper_rules(symbol: str, price: float) -> BitgetSpotSymbolRules:
    """Формирует запасные правила округления для `paper`-режима, если справочник недоступен."""
    clean = symbol.upper()
    base_coin = clean.removesuffix("USDT") or clean
    if price >= 1000.0:
        p_prec, q_prec = 2, 4
    elif price >= 10.0:
        p_prec, q_prec = 3, 2
    elif price >= 1.0:
        p_prec, q_prec = 4, 2
    else:
        p_prec, q_prec = 5, 2

    tick = Decimal("10") ** (-p_prec)
    step = Decimal("10") ** (-q_prec)
    return BitgetSpotSymbolRules(
        symbol=clean,
        base_coin=base_coin,
        quote_coin="USDT",
        price_precision=p_prec,
        quantity_precision=q_prec,
        quote_precision=4,
        tick_size=tick,
        step_size=step,
        quote_step=Decimal("0.0001"),
        min_qty=step,
        max_qty=Decimal("1000000000"),
        min_notional=Decimal("1"),
        taker_fee_rate=Decimal("0.001"),
    )


def _compute_pnl(
    *,
    entry_price: float,
    exit_price: float,
    quantity: float,
    notional_usd: float,
) -> tuple[float, float]:
    """Вычисляет PnL в USDT и доходность (%) от вложенной суммы для спотовой позиции."""
    pnl_usd = (exit_price - entry_price) * quantity
    base_usd = notional_usd if notional_usd > 0.0 else (entry_price * quantity)
    pnl_pct = (pnl_usd / base_usd) * 100.0 if base_usd > 0.0 else 0.0
    return round(pnl_usd, 4), round(pnl_pct, 2)


class BitgetSpotAutoTrader:
    """Автоматический исполнитель спотовых покупок на Bitget Spot с SL/TP и риск-контролем."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        env: EnvSettings,
        settings: DetectorSettingsSchema | None = None,
        client_factory: TradingClientFactory | None = None,
        is_session_active_fn: IsSessionActiveCallback | None = None,
        on_trade_notify: TradeNotifyCallback | None = None,
    ) -> None:
        """Инициализирует торговый модуль Bitget Spot."""
        self._db = db
        self._env = env
        self._settings = settings or DetectorSettingsSchema()
        self._client_factory = client_factory
        self._is_session_active_fn = is_session_active_fn
        self._on_trade_notify = on_trade_notify

        self._client: BitgetSpotTradingClient | None = None
        self._client_signature: tuple[str, str, str, str] | None = None
        self._symbol_locks: dict[str, asyncio.Lock] = {}
        self._pending_tasks: set[asyncio.Task[None]] = set()
        self._pending_sessions: dict[str, _PendingSessionEntry] = {}
        self._stopped = False

    @property
    def settings(self) -> DetectorSettingsSchema:
        """Возвращает текущие настройки торговли."""
        return self._settings

    def update_settings(self, new_settings: DetectorSettingsSchema) -> None:
        """Обновляет настройки автоторговли на лету без перезапуска воркера."""
        self._settings = new_settings

    async def stop(self) -> None:
        """Отменяет ожидающие отложенные входы и закрывает HTTP-клиент Bitget."""
        self._stopped = True
        for task in list(self._pending_tasks):
            if not task.done():
                task.cancel()
        if self._pending_tasks:
            await asyncio.gather(*self._pending_tasks, return_exceptions=True)
        self._pending_tasks.clear()
        self._pending_sessions.clear()

        if self._client is not None:
            await self._client.close()
            self._client = None
            self._client_signature = None

    async def _get_client(
        self,
        *,
        mode_override: TradingMode | None = None,
    ) -> BitgetSpotTradingClient:
        """Возвращает актуальный `BitgetSpotTradingClient`, пересоздавая при смене режима/ключей."""
        mode: TradingMode = mode_override or self._settings.trading_mode
        api_key, api_secret, api_pass, _ = resolve_bitget_credentials(self._env, self._settings)
        sig = (mode, api_key, api_secret, api_pass)

        if self._client is not None and self._client_signature == sig:
            return self._client

        if self._client is not None:
            with contextlib.suppress(Exception):
                await self._client.close()

        if self._client_factory is not None:
            self._client = self._client_factory(mode, api_key, api_secret, api_pass)
        else:
            self._client = BitgetSpotTradingClient(
                api_key=api_key,
                api_secret=api_secret,
                api_passphrase=api_pass,
                mode=mode,
            )
        self._client_signature = sig
        return self._client

    def _get_symbol_lock(self, symbol: str) -> asyncio.Lock:
        """Возвращает индивидуальный `asyncio.Lock` для предотвращения гонок по тикеру."""
        clean = symbol.upper()
        lock = self._symbol_locks.get(clean)
        if lock is None:
            lock = asyncio.Lock()
            self._symbol_locks[clean] = lock
        return lock

    async def handle_signal_event(self, event: RobotSignalEvent) -> None:
        """Обработчик подписки на `SignalPublisher` (`RobotSignalEvent`)."""
        cfg = self._settings
        if not cfg.trading_enabled or self._stopped:
            return

        symbol = event.symbol.upper()
        if self._has_session_gates(cfg):
            det = event.detection
            passed_now = self._check_session_gates(
                ticks=count_hit_clusters(det.slices_json, det.period_sec) or det.ticks_count,
                duration_sec=det.duration_sec,
                total_usd=det.total_usd,
                buy_ratio_pct=det.buy_ratio_pct,
                cfg=cfg,
            )
            if passed_now and cfg.trading_entry_delay_sec == 0:
                await self.process_signal_entry(
                    event,
                    reference_price=det.price_start if det.price_start > 0.0 else None,
                )
                return

            self._pending_sessions[symbol] = _PendingSessionEntry(event=event)
            logger.info(
                "Ожидание подтверждения сессии #{sid} ({sym}): старт {ticks} уд., "
                "цели: уд.>={mt}, длит.>={md}с, объём>=${mu:.0f}, BUY>={mb:.0f}%.",
                sid=event.signal_id,
                sym=symbol,
                ticks=det.ticks_count,
                mt=cfg.trading_min_session_ticks,
                md=cfg.trading_min_session_duration_sec,
                mu=cfg.trading_min_session_usd,
                mb=cfg.trading_min_entry_buy_ratio_pct,
            )
            return

        delay_sec = cfg.trading_entry_delay_sec
        if delay_sec > 0:
            task = asyncio.create_task(
                self._delayed_entry(event, delay_sec=delay_sec),
                name=f"trade-entry-{event.symbol}-{event.signal_id}",
            )
            self._pending_tasks.add(task)
            task.add_done_callback(self._pending_tasks.discard)
            return

        await self.process_signal_entry(event)

    async def on_robot_session_updated(
        self,
        session: ActiveRobotSession,
    ) -> TradePosition | None:
        """Проверяет ожидающую сессию на новом ударе и покупает на споте при подтверждении."""
        if self._stopped:
            return None

        symbol = session.symbol.upper()
        pending = self._pending_sessions.get(symbol)
        if pending is None or pending.attempted or pending.event.signal_id != session.signal_id:
            return None

        cfg = self._settings
        if not cfg.trading_enabled:
            self._pending_sessions.pop(symbol, None)
            return None

        if not self._check_session_gates(
            ticks=session.session_ticks_count,
            duration_sec=session.session_duration_sec,
            total_usd=session.session_total_usd,
            buy_ratio_pct=session.session_buy_ratio_pct,
            cfg=cfg,
        ):
            return None

        pending.attempted = True
        self._pending_sessions.pop(symbol, None)

        logger.info(
            "Сессия #{sid} ({sym}) подтверждена для входа: {ticks} уд., {dur:.0f}с, "
            "${usd:.0f}, BUY {buy:.0f}%.",
            sid=session.signal_id,
            sym=symbol,
            ticks=session.session_ticks_count,
            dur=session.session_duration_sec,
            usd=session.session_total_usd,
            buy=session.session_buy_ratio_pct,
        )
        return await self.process_signal_entry(
            pending.event,
            after_delay=True,
            reference_price=session.price_start if session.price_start > 0.0 else None,
        )

    @property
    def pending_session_symbols(self) -> set[str]:
        """Возвращает множество тикеров, ожидающих подтверждения активной сессии."""
        return set(self._pending_sessions.keys())

    async def _delayed_entry(self, event: RobotSignalEvent, *, delay_sec: int) -> None:
        """Ожидает `delay_sec` секунд подтверждения и затем выполняет попытку входа."""
        try:
            await asyncio.sleep(delay_sec)
            if self._stopped or not self._settings.trading_enabled:
                return
            await self.process_signal_entry(event, after_delay=True)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.exception(
                "Ошибка отложенного входа по сигналу #{sid} ({sym}).",
                sid=event.signal_id,
                sym=event.symbol,
            )

    async def process_signal_entry(
        self,
        event: RobotSignalEvent,
        *,
        after_delay: bool = False,
        reference_price: float | None = None,
    ) -> TradePosition | None:
        """Выполняет проверки риск-менеджмента и покупает монету на Bitget Spot."""
        cfg = self._settings
        if not cfg.trading_enabled:
            return None

        symbol = event.symbol.upper()
        lock = self._get_symbol_lock(symbol)
        async with lock:
            cfg = self._settings
            if not cfg.trading_enabled:
                return None

            # 1. Проверка минимальной уверенности сигнала
            if event.detection.confidence_score < cfg.trading_min_confidence:
                return await self._record_skipped(
                    event=event,
                    cfg=cfg,
                    reason="min_confidence",
                    details=(
                        f"Уверенность {event.detection.confidence_score:.1f}% < "
                        f"порога {cfg.trading_min_confidence:.1f}%."
                    ),
                )

            # 2. После задержки проверяем, что сессия робота не успела завершиться
            if (
                after_delay
                and self._is_session_active_fn is not None
                and not self._is_session_active_fn(symbol)
            ):
                return await self._record_skipped(
                    event=event,
                    cfg=cfg,
                    reason="session_ended",
                    details="Сессия робота завершилась за время задержки подтверждения.",
                )

            # 3. Проверки риск-лимитов в БД в рамках активного режима торговли
            async with self._db.session() as db_session:
                if await TradeRepository.has_open_for_symbol(
                    db_session,
                    symbol,
                    trading_mode=cfg.trading_mode,
                ):
                    return await self._record_skipped(
                        event=event,
                        cfg=cfg,
                        reason="already_open",
                        details=f"По {symbol} уже есть открытая позиция.",
                    )

                if cfg.trading_reentry_block_enabled and cfg.trading_reentry_block_hours > 0:
                    loss_only = cfg.trading_reentry_block_scope == "loss_only"
                    last_closed_at = await TradeRepository.get_last_closed_trade_time(
                        db_session,
                        symbol,
                        trading_mode=cfg.trading_mode,
                        loss_only=loss_only,
                    )
                    if last_closed_at is not None:
                        block_sec = cfg.trading_reentry_block_hours * 3600
                        elapsed_closed = (datetime.now(UTC) - last_closed_at).total_seconds()
                        if elapsed_closed < block_sec:
                            remaining_min = max(1, int((block_sec - elapsed_closed) // 60))
                            rem_h, rem_m = divmod(remaining_min, 60)
                            scope_label = "после убытка/SL" if loss_only else "после сделки"
                            return await self._record_skipped(
                                event=event,
                                cfg=cfg,
                                reason="reentry_blocked",
                                details=(
                                    f"Блок повторного входа по {symbol} ({scope_label}): "
                                    f"осталось {rem_h}ч {rem_m}м из "
                                    f"{cfg.trading_reentry_block_hours}ч."
                                ),
                            )

                if cfg.trading_symbol_cooldown_sec > 0:
                    last_at = await TradeRepository.get_last_trade_time(
                        db_session,
                        symbol,
                        trading_mode=cfg.trading_mode,
                    )
                    if last_at is not None:
                        elapsed = (datetime.now(UTC) - last_at).total_seconds()
                        if elapsed < cfg.trading_symbol_cooldown_sec:
                            return await self._record_skipped(
                                event=event,
                                cfg=cfg,
                                reason="symbol_cooldown",
                                details=(
                                    f"Cooldown по {symbol}: прошло {int(elapsed)}с из "
                                    f"{cfg.trading_symbol_cooldown_sec}с."
                                ),
                            )

                open_trades = await TradeRepository.list_open(
                    db_session,
                    trading_mode=cfg.trading_mode,
                )
                if len(open_trades) >= cfg.trading_max_open_positions:
                    return await self._record_skipped(
                        event=event,
                        cfg=cfg,
                        reason="max_open_positions",
                        details=(
                            f"Достигнут лимит открытых позиций "
                            f"({len(open_trades)}/{cfg.trading_max_open_positions})."
                        ),
                    )

                if cfg.trading_daily_loss_limit_usd > 0.0:
                    daily_pnl = await TradeRepository.get_daily_realized_pnl(
                        db_session,
                        trading_mode=cfg.trading_mode,
                    )
                    if daily_pnl <= -cfg.trading_daily_loss_limit_usd:
                        return await self._record_skipped(
                            event=event,
                            cfg=cfg,
                            reason="daily_loss_limit",
                            details=(
                                f"Достигнут дневной лимит убытка: ${daily_pnl:.2f} "
                                f"(лимит -${cfg.trading_daily_loss_limit_usd:.2f})."
                            ),
                        )

            # 4. Проверяем наличие API-ключей для demo/live
            api_key, api_secret, api_pass, _ = resolve_bitget_credentials(self._env, cfg)
            if cfg.trading_mode != "paper" and (not api_key or not api_secret or not api_pass):
                return await self._record_skipped(
                    event=event,
                    cfg=cfg,
                    reason="no_credentials",
                    details="Не заданы API Key / Secret / Passphrase Bitget Spot для Demo/Live.",
                )

            # 5. Запрашиваем актуальную цену на Bitget Spot и проверяем защиту от погони
            client = await self._get_client()
            try:
                spot_price = await client.fetch_ticker_price(symbol)
            except ExchangeAPIError as exc:
                return await self._record_error_before_open(
                    event=event,
                    cfg=cfg,
                    error_message=f"Не удалось получить цену Bitget Spot для {symbol}: {exc}",
                )

            detect_price = (
                reference_price
                if reference_price is not None and reference_price > 0.0
                else event.detection.price_detect
            )
            if cfg.trading_max_chase_pct > 0.0 and detect_price > 0.0:
                chase_pct = ((spot_price - detect_price) / detect_price) * 100.0
                if chase_pct > cfg.trading_max_chase_pct:
                    return await self._record_skipped(
                        event=event,
                        cfg=cfg,
                        reason="chase_limit",
                        details=(
                            f"Цена Bitget ({format_price(spot_price)}) выше старта "
                            f"на +{chase_pct:.2f}% (лимит +{cfg.trading_max_chase_pct:.1f}%)."
                        ),
                    )

            # 5b. Анти-дамп фильтр
            if cfg.trading_anti_dump_drop_pct > 0.0:
                try:
                    recent_high = await client.fetch_recent_high(
                        symbol,
                        window_min=cfg.trading_anti_dump_window_min,
                    )
                except ExchangeAPIError as exc:
                    logger.warning(
                        "Анти-дамп: не удалось загрузить свечи Bitget для {sym}: {err}",
                        sym=symbol,
                        err=exc,
                    )
                    recent_high = None

                if recent_high is not None and recent_high > 0.0:
                    drop_pct = ((recent_high - spot_price) / recent_high) * 100.0
                    if drop_pct >= cfg.trading_anti_dump_drop_pct:
                        return await self._record_skipped(
                            event=event,
                            cfg=cfg,
                            reason="anti_dump",
                            details=(
                                f"Слив от хая за {cfg.trading_anti_dump_window_min}м: "
                                f"-{drop_pct:.2f}% (лимит -{cfg.trading_anti_dump_drop_pct:.1f}%)."
                            ),
                        )

            # 6. Загружаем биржевые правила округления и строим план спотовой покупки
            try:
                rules = await client.fetch_symbol_rules(symbol)
            except ExchangeAPIError as exc:
                if cfg.trading_mode == "paper":
                    rules = _fallback_paper_rules(symbol, spot_price)
                else:
                    return await self._record_error_before_open(
                        event=event,
                        cfg=cfg,
                        error_message=f"Не удалось загрузить фильтры {symbol} на Bitget: {exc}",
                    )

            try:
                plan = compute_spot_order_plan(
                    entry_price=spot_price,
                    order_usdt=cfg.trading_order_usdt,
                    stop_loss_pct=cfg.trading_stop_loss_pct,
                    take_profit_pct=cfg.trading_take_profit_pct,
                    rules=rules,
                )
            except ValueError as exc:
                return await self._record_skipped(
                    event=event,
                    cfg=cfg,
                    reason="min_notional",
                    details=str(exc),
                )

            # 7. Исполнение: PAPER или реальный DEMO/LIVE на Bitget Spot
            if cfg.trading_mode == "paper":
                return await self._execute_paper_entry(event=event, cfg=cfg, plan=plan)

            return await self._execute_exchange_entry(
                event=event,
                cfg=cfg,
                client=client,
                rules=rules,
                plan=plan,
            )

    async def _execute_paper_entry(
        self,
        *,
        event: RobotSignalEvent,
        cfg: DetectorSettingsSchema,
        plan: SpotOrderPlan,
    ) -> TradePosition:
        """Открывает симулированную `paper`-позицию по реальной цене Bitget Spot."""
        async with self._db.session() as db_session:
            trade = await TradeRepository.create(
                db_session,
                TradeCreateDTO(
                    signal_id=event.signal_id,
                    symbol=event.symbol.upper(),
                    trading_mode="paper",
                    side="BUY",
                    status="open",
                    order_usdt=round(float(plan.order_usdt), 2),
                    quantity=float(plan.estimated_quantity),
                    notional_usd=round(float(plan.order_usdt), 2),
                    entry_price=float(plan.entry_price),
                    mark_price=float(plan.entry_price),
                    stop_loss_price=float(plan.stop_loss_price),
                    take_profit_price=float(plan.take_profit_price),
                    client_order_id=f"paper_{event.signal_id}",
                ),
            )

        logger.info(
            "[PAPER] Спотовая покупка #{tid} {sym}: вход={entry}, qty={qty}, SL={sl}, TP={tp}",
            tid=trade.id,
            sym=trade.symbol,
            entry=trade.entry_price,
            qty=trade.quantity,
            sl=trade.stop_loss_price,
            tp=trade.take_profit_price,
        )
        await self._notify(format_trade_opened_html(trade))
        return trade

    async def _execute_exchange_entry(
        self,
        *,
        event: RobotSignalEvent,
        cfg: DetectorSettingsSchema,
        client: BitgetSpotTradingClient,
        rules: BitgetSpotSymbolRules,
        plan: SpotOrderPlan,
    ) -> TradePosition:
        """Выполняет реальную покупку на Bitget Spot (Demo/Live) с биржевыми SL и TP."""
        symbol = event.symbol.upper()
        entry_cid = f"bg_{event.signal_id}_entry"

        # Защита от конфликта с уже купленной вручную спотовой позицией по этой монете
        try:
            existing_bal = await client.fetch_asset_balance(rules.base_coin)
        except Exception as exc:  # noqa: BLE001
            return await self._record_error_before_open(
                event=event,
                cfg=cfg,
                error_message=f"Не удалось проверить спотовый баланс {rules.base_coin}: {exc}",
            )

        existing_usd = existing_bal.total * float(plan.entry_price)
        dust_threshold = max(float(rules.min_notional), 2.0)
        if existing_usd >= dust_threshold:
            return await self._record_skipped(
                event=event,
                cfg=cfg,
                reason="exchange_position_exists",
                details=(
                    f"На споте Bitget уже есть {existing_bal.total:g} {rules.base_coin} "
                    f"(~${existing_usd:.2f}) — бот не вмешивается."
                ),
            )

        async with self._db.session() as db_session:
            trade = await TradeRepository.create(
                db_session,
                TradeCreateDTO(
                    signal_id=event.signal_id,
                    symbol=symbol,
                    trading_mode=cfg.trading_mode,
                    side="BUY",
                    status="opening",
                    order_usdt=round(float(plan.order_usdt), 2),
                    quantity=float(plan.estimated_quantity),
                    notional_usd=round(float(plan.order_usdt), 2),
                    entry_price=float(plan.entry_price),
                    mark_price=float(plan.entry_price),
                    stop_loss_price=float(plan.stop_loss_price),
                    take_profit_price=float(plan.take_profit_price),
                    client_order_id=entry_cid,
                ),
            )

        try:
            entry_res = await client.place_market_buy(
                symbol=symbol,
                quote_usdt=plan.order_usdt,
                client_order_id=entry_cid,
            )
        except Exception as exc:  # noqa: BLE001
            logger.error("Ошибка спотовой покупки {sym} на Bitget: {err}", sym=symbol, err=exc)
            async with self._db.session() as db_session:
                errored = await TradeRepository.mark_error(
                    db_session,
                    int(trade.id),
                    error_message=str(exc),
                )
            return errored or trade

        # Дожидаемся расчёта фактического исполнения и проверяем чистый баланс базовой монеты
        fill_info = await self._poll_fill_info(
            client=client,
            order_id=entry_res.order_id,
            base_coin=rules.base_coin,
        )
        actual_entry = (
            fill_info.avg_price
            if fill_info is not None and fill_info.avg_price > 0.0
            else float(plan.entry_price)
        )
        actual_spent_usdt = (
            fill_info.executed_quote_usd
            if fill_info is not None and fill_info.executed_quote_usd > 0.0
            else float(plan.order_usdt)
        )

        # Вычисляем точный доступный к продаже объём с учётом удержанной спотовой комиссии
        sellable_qty = await self._resolve_sellable_base_qty(
            client=client,
            rules=rules,
            fill_info=fill_info,
            fallback_qty=plan.estimated_quantity,
            pre_balance=existing_bal.available,
        )
        actual_qty = float(sellable_qty)

        # Пересчитываем точные SL/TP от фактической цены исполнения
        entry_dec = Decimal(str(actual_entry))
        sl_dec = round_to_step(
            entry_dec * (Decimal("1") - Decimal(str(cfg.trading_stop_loss_pct)) / Decimal("100")),
            rules.tick_size,
            rounding=ROUND_DOWN,
        )
        tp_dec = round_to_step(
            entry_dec * (Decimal("1") + Decimal(str(cfg.trading_take_profit_pct)) / Decimal("100")),
            rules.tick_size,
            rounding=ROUND_UP,
        )
        if sl_dec <= Decimal("0") or sl_dec >= entry_dec:
            sl_dec = max(
                rules.tick_size,
                round_to_step(entry_dec - rules.tick_size, rules.tick_size),
            )
        if tp_dec <= entry_dec:
            tp_dec = round_to_step(entry_dec + rules.tick_size, rules.tick_size, rounding=ROUND_UP)

        # 1. Критически важно: выставляем Stop-Loss (рыночный plan-ордер)
        sl_order_id: str | None = None
        try:
            sl_res = await client.place_plan_sell(
                symbol=symbol,
                trigger_price=sl_dec,
                base_quantity=sellable_qty,
                client_order_id=f"bg_{event.signal_id}_sl",
            )
            sl_order_id = sl_res.order_id
        except Exception as sl_exc:  # noqa: BLE001
            logger.error(
                "КРИТИЧНО: не удалось поставить SL по {sym} ({err}) — аварийно продаём монету!",
                sym=symbol,
                err=sl_exc,
            )
            return await self._handle_emergency_no_sl(
                trade=trade,
                symbol=symbol,
                client=client,
                rules=rules,
                sellable_qty=sellable_qty,
                actual_entry=actual_entry,
                actual_spent_usdt=actual_spent_usdt,
                entry_order_id=entry_res.order_id,
                sl_exc=sl_exc,
            )

        # 2. Выставляем Take-Profit (рыночный plan-ордер); при сбое TP остаётся в софт-мониторинге
        tp_order_id: str | None = None
        try:
            tp_res = await client.place_plan_sell(
                symbol=symbol,
                trigger_price=tp_dec,
                base_quantity=sellable_qty,
                client_order_id=f"bg_{event.signal_id}_tp",
            )
            tp_order_id = tp_res.order_id
        except Exception as tp_exc:  # noqa: BLE001
            logger.warning(
                "Не удалось выставить биржевой TP по {sym} ({err}); "
                "SL активен на бирже, TP отслеживается воркером.",
                sym=symbol,
                err=tp_exc,
            )

        async with self._db.session() as db_session:
            opened = await TradeRepository.mark_open(
                db_session,
                int(trade.id),
                quantity=actual_qty,
                notional_usd=round(actual_spent_usdt, 2),
                entry_price=actual_entry,
                stop_loss_price=float(sl_dec),
                take_profit_price=float(tp_dec),
                entry_order_id=entry_res.order_id,
                sl_order_id=sl_order_id,
                tp_order_id=tp_order_id,
            )

        final_trade = opened or trade
        logger.info(
            "[{mode}] Спотовая покупка #{tid} {sym}: вход={entry}, qty={qty}, SL={sl}, TP={tp}",
            mode=cfg.trading_mode.upper(),
            tid=final_trade.id,
            sym=symbol,
            entry=actual_entry,
            qty=actual_qty,
            sl=float(sl_dec),
            tp=float(tp_dec),
        )
        await self._notify(format_trade_opened_html(final_trade))
        return final_trade

    async def _poll_fill_info(
        self,
        *,
        client: BitgetSpotTradingClient,
        order_id: str,
        base_coin: str,
    ) -> SpotOrderExecutionResult | None:
        """Опрашивает `orderInfo` до получения фактического исполнения рыночного ордера."""
        if not order_id:
            return None
        last_info: SpotOrderExecutionResult | None = None
        for attempt in range(3):
            with contextlib.suppress(Exception):
                info = await client.fetch_order_info(order_id=order_id, base_coin=base_coin)
                if info is not None:
                    last_info = info
                    if info.status == "filled" or info.executed_base_qty > 0.0:
                        return info
            if attempt < 2:
                await asyncio.sleep(0.25)
        return last_info

    async def _resolve_sellable_base_qty(
        self,
        *,
        client: BitgetSpotTradingClient,
        rules: BitgetSpotSymbolRules,
        fill_info: SpotOrderExecutionResult | None,
        fallback_qty: Decimal,
        pre_balance: float,
    ) -> Decimal:
        """Определяет точный доступный к продаже объём базовой монеты с учётом спотовой комиссии.

        Именно несовпадение между gross-объёмом покупки и чистым балансом после удержания
        комиссии (0.1%) является частой причиной отклонения спотовых стоп-ордеров.
        """
        net_bought: Decimal | None = None
        if fill_info is not None and fill_info.executed_base_qty > 0.0:
            gross = Decimal(str(fill_info.executed_base_qty))
            if fill_info.fee_base_qty > 0.0:
                net_bought = max(Decimal("0"), gross - Decimal(str(fill_info.fee_base_qty)))
            else:
                # Если комиссия не вернулась в feeDetail — консервативно учитываем taker_fee_rate
                net_bought = gross * (Decimal("1") - rules.taker_fee_rate)

        avail_dec: Decimal | None = None
        with contextlib.suppress(Exception):
            bal = await client.fetch_asset_balance(rules.base_coin)
            if bal.available > 0.0:
                # Учитываем возможную пыль, бывшую на аккаунте до сделки
                delta = max(0.0, bal.available - pre_balance)
                avail_dec = Decimal(str(delta if delta > 0.0 else bal.available))

        if net_bought is not None and avail_dec is not None:
            raw_qty = min(net_bought, avail_dec)
        elif avail_dec is not None:
            raw_qty = avail_dec
        elif net_bought is not None:
            raw_qty = net_bought
        else:
            raw_qty = fallback_qty * (Decimal("1") - rules.taker_fee_rate)

        floored = round_to_step(raw_qty, rules.step_size, rounding=ROUND_DOWN)
        if floored <= Decimal("0"):
            floored = round_to_step(fallback_qty, rules.step_size, rounding=ROUND_DOWN)
        return floored

    async def _handle_emergency_no_sl(
        self,
        *,
        trade: TradePosition,
        symbol: str,
        client: BitgetSpotTradingClient,
        rules: BitgetSpotSymbolRules,
        sellable_qty: Decimal,
        actual_entry: float,
        actual_spent_usdt: float,
        entry_order_id: str,
        sl_exc: Exception,
    ) -> TradePosition:
        """Аварийно продаёт купленную монету по рынку, если не удалось выставить Stop-Loss."""
        exit_px = actual_entry
        close_succeeded = False
        last_close_err: str | None = None

        for attempt in range(2):
            try:
                close_res = await client.place_market_sell(
                    symbol=symbol,
                    base_quantity=sellable_qty,
                )
                sell_fill = await self._poll_fill_info(
                    client=client,
                    order_id=close_res.order_id,
                    base_coin=rules.base_coin,
                )
                if sell_fill is not None and sell_fill.avg_price > 0.0:
                    exit_px = sell_fill.avg_price
                close_succeeded = True
                break
            except Exception as close_exc:  # noqa: BLE001
                last_close_err = str(close_exc)
                if attempt == 0:
                    await asyncio.sleep(0.5)

        if not close_succeeded:
            warn_msg = (
                f"КРИТИЧНО: SL не выставился ({sl_exc}) и аварийная продажа не прошла "
                f"({last_close_err}) — ПРОДАЙТЕ {rules.base_coin} НА BITGET ВРУЧНУЮ!"
            )
            logger.critical("{sym}: {msg}", sym=symbol, msg=warn_msg)
            async with self._db.session() as db_session:
                opened_unprotected = await TradeRepository.mark_open(
                    db_session,
                    int(trade.id),
                    quantity=float(sellable_qty),
                    notional_usd=round(actual_spent_usdt, 2),
                    entry_price=actual_entry,
                    stop_loss_price=None,
                    take_profit_price=None,
                    entry_order_id=entry_order_id,
                    sl_order_id=None,
                    tp_order_id=None,
                    error_message=warn_msg,
                )
            await self._notify(
                f"🚨 <b>КРИТИЧЕСКАЯ ОШИБКА · {html_escape(symbol)}</b>\n"
                f"Монета куплена БЕЗ Stop-Loss и не продалась автоматически.\n"
                f"<b>Продайте её вручную на Bitget Spot!</b>\n"
                f"<code>{html_escape(warn_msg[:250])}</code>"
            )
            return opened_unprotected or trade

        pnl_usd, pnl_pct = _compute_pnl(
            entry_price=actual_entry,
            exit_price=exit_px,
            quantity=float(sellable_qty),
            notional_usd=actual_spent_usdt,
        )
        async with self._db.session() as db_session:
            closed = await TradeRepository.mark_closed(
                db_session,
                int(trade.id),
                exit_price=exit_px,
                realized_pnl_usd=pnl_usd,
                realized_pnl_pct=pnl_pct,
                close_reason="emergency_no_sl",
                error_message=f"SL failed: {sl_exc}",
            )
        if closed is not None:
            await self._notify(format_trade_closed_html(closed))
        return closed or trade

    async def sync_open_positions(self) -> int:
        """Синхронизирует открытые спотовые позиции, фиксирует SL/TP и чинит зависшие `opening`."""
        await self._reconcile_stale_opening()

        async with self._db.session() as db_session:
            open_trades = await TradeRepository.list_open(db_session)

        if not open_trades:
            return 0

        closed_count = 0
        paper_trades = [t for t in open_trades if t.trading_mode == "paper"]
        exchange_trades = [t for t in open_trades if t.trading_mode != "paper"]

        if paper_trades:
            closed_count += await self._sync_paper_positions(paper_trades)

        for trade in exchange_trades:
            if await self._sync_exchange_position(trade):
                closed_count += 1

        return closed_count

    async def _reconcile_stale_opening(self) -> None:
        """Разбирает зависшие в статусе `opening` сделки после аварийного рестарта."""
        async with self._db.session() as db_session:
            stale_list = await TradeRepository.list_stale_opening(db_session, older_than_sec=60)

        for trade in stale_list:
            if trade.trading_mode == "paper":
                async with self._db.session() as db_session:
                    await TradeRepository.mark_error(
                        db_session,
                        int(trade.id),
                        error_message="Прерванное открытие paper-позиции сброшено.",
                    )
                continue

            mode: TradingMode = "demo" if trade.trading_mode == "demo" else "live"
            client = await self._get_client(mode_override=mode)
            if not client.has_credentials:
                continue

            base_coin = trade.symbol.upper().removesuffix("USDT") or trade.symbol.upper()
            try:
                bal = await client.fetch_asset_balance(base_coin)
            except ExchangeAPIError:
                continue

            if bal.total > 0.0 and (bal.total * max(trade.entry_price, 0.000001)) >= 1.0:
                warn = "Позиция восстановлена после рестарта — проверьте наличие SL/TP на Bitget!"
                async with self._db.session() as db_session:
                    await TradeRepository.mark_open(
                        db_session,
                        int(trade.id),
                        quantity=bal.total,
                        notional_usd=round(trade.entry_price * bal.total, 2),
                        entry_price=trade.entry_price,
                        stop_loss_price=trade.stop_loss_price,
                        take_profit_price=trade.take_profit_price,
                        entry_order_id=trade.entry_order_id,
                        sl_order_id=trade.sl_order_id,
                        tp_order_id=trade.tp_order_id,
                        error_message=warn,
                    )
                await self._notify(f"⚠️ <b>{html_escape(trade.symbol)}</b>: {html_escape(warn)}")
            else:
                async with self._db.session() as db_session:
                    await TradeRepository.mark_error(
                        db_session,
                        int(trade.id),
                        error_message="Покупка не исполнилась до рестарта воркера (баланс 0).",
                    )

    async def _sync_paper_positions(self, trades: list[TradePosition]) -> int:
        """Обновляет рыночные цены и проверяет SL/TP для всех открытых `paper`-позиций."""
        client = await self._get_client(mode_override="paper")
        symbols = {t.symbol.upper() for t in trades}
        try:
            price_map = await client.fetch_last_prices(symbols)
        except ExchangeAPIError as exc:
            logger.debug("Не удалось обновить цены для paper-позиций: {err}", err=exc)
            return 0

        closed_count = 0
        for trade in trades:
            last_price = price_map.get(trade.symbol.upper())
            if last_price is None or last_price <= 0.0:
                continue

            close_reason: str | None = None
            exit_price = last_price
            if trade.stop_loss_price is not None and last_price <= trade.stop_loss_price:
                close_reason = "sl_hit"
                exit_price = trade.stop_loss_price
            elif trade.take_profit_price is not None and last_price >= trade.take_profit_price:
                close_reason = "tp_hit"
                exit_price = trade.take_profit_price

            if close_reason is not None:
                pnl_usd, pnl_pct = _compute_pnl(
                    entry_price=trade.entry_price,
                    exit_price=exit_price,
                    quantity=trade.quantity,
                    notional_usd=trade.notional_usd,
                )
                async with self._db.session() as db_session:
                    closed = await TradeRepository.mark_closed(
                        db_session,
                        int(trade.id),
                        exit_price=exit_price,
                        realized_pnl_usd=pnl_usd,
                        realized_pnl_pct=pnl_pct,
                        close_reason=close_reason,
                    )
                closed_count += 1
                if closed is not None:
                    await self._notify(format_trade_closed_html(closed))
            else:
                upnl, _ = _compute_pnl(
                    entry_price=trade.entry_price,
                    exit_price=last_price,
                    quantity=trade.quantity,
                    notional_usd=trade.notional_usd,
                )
                async with self._db.session() as db_session:
                    await TradeRepository.update_open_metrics(
                        db_session,
                        int(trade.id),
                        mark_price=last_price,
                        unrealized_pnl_usd=upnl,
                    )

        return closed_count

    async def _sync_exchange_position(self, trade: TradePosition) -> bool:
        """Сверяет одну реальную спотовую позицию (`demo`/`live`) с Bitget Spot."""
        mode: TradingMode = "demo" if trade.trading_mode == "demo" else "live"
        client = await self._get_client(mode_override=mode)
        if not client.has_credentials:
            return False

        symbol = trade.symbol.upper()
        base_coin = symbol.removesuffix("USDT") or symbol

        try:
            last_price = await client.fetch_ticker_price(symbol)
            bal = await client.fetch_asset_balance(base_coin)
        except ExchangeAPIError as exc:
            logger.warning(
                "Ошибка сверки спотовой позиции {sym} на Bitget: {err}", sym=symbol, err=exc
            )
            return False

        # 1. Проверяем историю plan-ордеров на предмет срабатывания SL или TP
        history_orders: list[dict[str, object]] = []
        with contextlib.suppress(ExchangeAPIError):
            start_ms = int(trade.created_at.timestamp() * 1000) - 60_000
            history_orders = list(
                await client.fetch_history_plan_orders(symbol, start_time_ms=start_ms)
            )

        tp_hist = self._find_plan_order(history_orders, trade.tp_order_id)
        sl_hist = self._find_plan_order(history_orders, trade.sl_order_id)

        if self._is_plan_triggered(tp_hist):
            if trade.sl_order_id:
                await client.cancel_plan_order(symbol, trade.sl_order_id)
            exit_price = await self._resolve_plan_exit_price(
                client=client,
                plan_data=tp_hist,
                base_coin=base_coin,
                fallback_price=trade.take_profit_price or last_price,
            )
            return await self._finalize_closed_trade(
                trade=trade,
                exit_price=exit_price,
                close_reason="tp_hit",
            )

        if self._is_plan_triggered(sl_hist):
            if trade.tp_order_id:
                await client.cancel_plan_order(symbol, trade.tp_order_id)
            exit_price = await self._resolve_plan_exit_price(
                client=client,
                plan_data=sl_hist,
                base_coin=base_coin,
                fallback_price=trade.stop_loss_price or last_price,
            )
            return await self._finalize_closed_trade(
                trade=trade,
                exit_price=exit_price,
                close_reason="sl_hit",
            )

        # 2. Самовосстановление стоп-лосса: если биржевой SL получил fail_trigger, продаём по рынку
        if (
            self._is_plan_failed(sl_hist)
            and bal.available > 0.0
            and trade.stop_loss_price is not None
            and last_price <= trade.stop_loss_price
        ):
            logger.warning(
                "SL plan-ордер {oid} по {sym} получил fail_trigger — выполняем рыночную продажу!",
                oid=trade.sl_order_id,
                sym=symbol,
            )
            closed_res = await self.manual_close_position(int(trade.id), reason="sl_hit")
            return closed_res is not None and closed_res.status == "closed"

        # 3. Проверяем, не продал ли пользователь монету вручную на самой бирже
        remaining_ratio = bal.total / trade.quantity if trade.quantity > 0.0 else 0.0
        if remaining_ratio < 0.15:
            if trade.sl_order_id:
                await client.cancel_plan_order(symbol, trade.sl_order_id)
            if trade.tp_order_id:
                await client.cancel_plan_order(symbol, trade.tp_order_id)
            return await self._finalize_closed_trade(
                trade=trade,
                exit_price=last_price,
                close_reason="exchange_closed",
            )

        # 4. Софт-страховка Take-Profit, если биржевой TP-ордер не выставился
        if (
            trade.tp_order_id is None
            and trade.take_profit_price is not None
            and last_price >= trade.take_profit_price
        ):
            closed_res = await self.manual_close_position(int(trade.id), reason="tp_hit")
            return closed_res is not None and closed_res.status == "closed"

        # 5. Позиция открыта — обновляем живую цену и нереализованный PnL
        upnl, _ = _compute_pnl(
            entry_price=trade.entry_price,
            exit_price=last_price,
            quantity=trade.quantity,
            notional_usd=trade.notional_usd,
        )
        async with self._db.session() as db_session:
            await TradeRepository.update_open_metrics(
                db_session,
                int(trade.id),
                mark_price=last_price,
                unrealized_pnl_usd=upnl,
            )
        return False

    async def _finalize_closed_trade(
        self,
        *,
        trade: TradePosition,
        exit_price: float,
        close_reason: str,
    ) -> bool:
        """Закрывает запись сделки в БД и отправляет уведомление в Telegram."""
        pnl_usd, pnl_pct = _compute_pnl(
            entry_price=trade.entry_price,
            exit_price=exit_price,
            quantity=trade.quantity,
            notional_usd=trade.notional_usd,
        )
        async with self._db.session() as db_session:
            closed = await TradeRepository.mark_closed(
                db_session,
                int(trade.id),
                exit_price=exit_price,
                realized_pnl_usd=pnl_usd,
                realized_pnl_pct=pnl_pct,
                close_reason=close_reason,
            )
        if closed is not None:
            await self._notify(format_trade_closed_html(closed))
            return True
        return False

    @staticmethod
    def _find_plan_order(
        orders: list[dict[str, object]],
        order_id: str | None,
    ) -> dict[str, object] | None:
        """Ищет plan-ордер по `orderId` в списке истории plan-ордеров."""
        if not order_id:
            return None
        for row in orders:
            if str(row.get("orderId") or "") == order_id:
                return row
        return None

    @staticmethod
    def _is_plan_triggered(plan_data: dict[str, object] | None) -> bool:
        """Проверяет, сработал ли plan-ордер на Bitget Spot."""
        if not plan_data:
            return False
        raw = str(plan_data.get("planStatus") or plan_data.get("status") or "").lower()
        return raw in {"triggered", "executed", "filled", "finished"}

    @staticmethod
    def _is_plan_failed(plan_data: dict[str, object] | None) -> bool:
        """Проверяет, провалилось ли срабатывание plan-ордера (`fail_trigger`)."""
        if not plan_data:
            return False
        raw = str(plan_data.get("planStatus") or plan_data.get("status") or "").lower()
        return raw in {"fail_trigger", "failed"}

    async def _resolve_plan_exit_price(
        self,
        *,
        client: BitgetSpotTradingClient,
        plan_data: dict[str, object] | None,
        base_coin: str,
        fallback_price: float,
    ) -> float:
        """Извлекает фактическую цену исполнения сработавшего plan-ордера (SL или TP)."""
        if plan_data:
            for key in ("executePrice", "priceAvg", "avgPrice"):
                raw_val = plan_data.get(key)
                if raw_val not in (None, "", "0", "0.0", 0, 0.0):
                    with contextlib.suppress(TypeError, ValueError):
                        px = float(str(raw_val))
                        if px > 0.0:
                            return px
            actual_oid = plan_data.get("executeOrderId") or plan_data.get("triggeredOrderId")
            if actual_oid:
                with contextlib.suppress(Exception):
                    info = await client.fetch_order_info(
                        order_id=str(actual_oid),
                        base_coin=base_coin,
                    )
                    if info is not None and info.avg_price > 0.0:
                        return info.avg_price
        return fallback_price

    async def on_robot_session_finished(
        self,
        symbol: str,
        *,
        session: ActiveRobotSession | None = None,
    ) -> None:
        """Фиксирует пропуск неподтверждённой сессии и опционально продаёт позицию при остановке."""
        clean = symbol.upper()
        pending = self._pending_sessions.pop(clean, None)
        if pending is not None and not pending.attempted:
            cfg = self._settings
            ticks = (
                session.session_ticks_count
                if session is not None
                else pending.event.detection.ticks_count
            )
            dur = (
                session.session_duration_sec
                if session is not None
                else pending.event.detection.duration_sec
            )
            usd = (
                session.session_total_usd
                if session is not None
                else pending.event.detection.total_usd
            )
            buy_pct = (
                session.session_buy_ratio_pct
                if session is not None
                else pending.event.detection.buy_ratio_pct
            )
            details = self._format_unconfirmed_reason(
                ticks=ticks,
                duration_sec=dur,
                total_usd=usd,
                buy_ratio_pct=buy_pct,
                cfg=cfg,
            )
            try:
                await self._record_skipped(
                    event=pending.event,
                    cfg=cfg,
                    reason="session_unconfirmed",
                    details=details,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Не удалось записать пропуск неподтверждённой сессии {sym}: {err}",
                    sym=clean,
                    err=exc,
                )

        if not self._settings.trading_enabled or not self._settings.trading_close_on_session_end:
            return

        async with self._db.session() as db_session:
            open_trades = await TradeRepository.list_open(
                db_session,
                trading_mode=self._settings.trading_mode,
            )

        for trade in open_trades:
            if trade.symbol.upper() == clean:
                try:
                    await self.manual_close_position(int(trade.id), reason="session_end")
                except Exception as exc:  # noqa: BLE001
                    logger.error(
                        "Ошибка закрытия позиции #{tid} ({sym}) по завершению сессии: {err}",
                        tid=trade.id,
                        sym=clean,
                        err=exc,
                    )

    async def manual_close_position(
        self,
        trade_id: int,
        *,
        reason: str = "manual",
    ) -> TradePosition | None:
        """Продаёт открытую спотовую позицию по рынку (кнопки Web UI, `session_end`, софт-TP)."""
        async with self._db.session() as db_session:
            trade = await TradeRepository.get_by_id(db_session, trade_id)
        if trade is None or trade.status != "open":
            return trade

        lock = self._get_symbol_lock(trade.symbol)
        async with lock:
            async with self._db.session() as db_session:
                trade = await TradeRepository.get_by_id(db_session, trade_id)
            if trade is None or trade.status != "open":
                return trade

            mode: TradingMode = (
                "paper"
                if trade.trading_mode == "paper"
                else ("demo" if trade.trading_mode == "demo" else "live")
            )
            client = await self._get_client(mode_override=mode)
            symbol = trade.symbol.upper()
            base_coin = symbol.removesuffix("USDT") or symbol

            exit_price = trade.mark_price if trade.mark_price > 0.0 else trade.entry_price
            if mode == "paper":
                with contextlib.suppress(ExchangeAPIError):
                    exit_price = await client.fetch_ticker_price(symbol)
            else:
                if trade.sl_order_id:
                    await client.cancel_plan_order(symbol, trade.sl_order_id)
                if trade.tp_order_id:
                    await client.cancel_plan_order(symbol, trade.tp_order_id)

                rules = await client.fetch_symbol_rules(symbol)
                bal = await client.fetch_asset_balance(base_coin)
                qty_raw = min(Decimal(str(trade.quantity)), Decimal(str(bal.available)))
                qty_to_sell = round_to_step(qty_raw, rules.step_size, rounding=ROUND_DOWN)

                if qty_to_sell >= rules.min_qty and qty_to_sell > Decimal("0"):
                    sell_res = await client.place_market_sell(
                        symbol=symbol,
                        base_quantity=qty_to_sell,
                    )
                    sell_fill = await self._poll_fill_info(
                        client=client,
                        order_id=sell_res.order_id,
                        base_coin=base_coin,
                    )
                    if sell_fill is not None and sell_fill.avg_price > 0.0:
                        exit_price = sell_fill.avg_price
                    else:
                        with contextlib.suppress(ExchangeAPIError):
                            exit_price = await client.fetch_ticker_price(symbol)
                else:
                    with contextlib.suppress(ExchangeAPIError):
                        exit_price = await client.fetch_ticker_price(symbol)

            pnl_usd, pnl_pct = _compute_pnl(
                entry_price=trade.entry_price,
                exit_price=exit_price,
                quantity=trade.quantity,
                notional_usd=trade.notional_usd,
            )
            async with self._db.session() as db_session:
                closed = await TradeRepository.mark_closed(
                    db_session,
                    int(trade.id),
                    exit_price=exit_price,
                    realized_pnl_usd=pnl_usd,
                    realized_pnl_pct=pnl_pct,
                    close_reason=reason,
                )

            if closed is not None:
                await self._notify(format_trade_closed_html(closed))
            return closed

    async def close_all_open_positions(self, *, reason: str = "manual_all") -> int:
        """Продаёт все текущие открытые позиции по рынку (Panic Close из Web UI)."""
        async with self._db.session() as db_session:
            open_trades = await TradeRepository.list_open(db_session)

        closed = 0
        for trade in open_trades:
            try:
                res = await self.manual_close_position(int(trade.id), reason=reason)
                if res is not None and res.status == "closed":
                    closed += 1
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Ошибка при закрытии позиции #{tid} ({sym}): {err}",
                    tid=trade.id,
                    sym=trade.symbol,
                    err=exc,
                )
        return closed

    async def _record_skipped(
        self,
        *,
        event: RobotSignalEvent,
        cfg: DetectorSettingsSchema,
        reason: str,
        details: str,
    ) -> TradePosition:
        """Записывает отклонённый риск-менеджментом вход для прозрачности в Web UI."""
        logger.info(
            "Торговля пропущена для {sym} (сигнал #{sid}): {reason} — {details}",
            sym=event.symbol,
            sid=event.signal_id,
            reason=reason,
            details=details,
        )
        async with self._db.session() as db_session:
            return await TradeRepository.create(
                db_session,
                TradeCreateDTO(
                    signal_id=event.signal_id,
                    symbol=event.symbol.upper(),
                    trading_mode=cfg.trading_mode,
                    side="BUY",
                    status="skipped",
                    order_usdt=cfg.trading_order_usdt,
                    entry_price=event.detection.price_detect,
                    mark_price=event.detection.price_detect,
                    close_reason=reason,
                    error_message=details,
                ),
            )

    async def _record_error_before_open(
        self,
        *,
        event: RobotSignalEvent,
        cfg: DetectorSettingsSchema,
        error_message: str,
    ) -> TradePosition:
        """Фиксирует ошибку API до создания ордера на бирже."""
        logger.warning(
            "Ошибка подготовки сделки {sym} (сигнал #{sid}): {err}",
            sym=event.symbol,
            sid=event.signal_id,
            err=error_message,
        )
        async with self._db.session() as db_session:
            return await TradeRepository.create(
                db_session,
                TradeCreateDTO(
                    signal_id=event.signal_id,
                    symbol=event.symbol.upper(),
                    trading_mode=cfg.trading_mode,
                    side="BUY",
                    status="error",
                    order_usdt=cfg.trading_order_usdt,
                    entry_price=event.detection.price_detect,
                    mark_price=event.detection.price_detect,
                    close_reason="error",
                    error_message=error_message[:500],
                ),
            )

    async def _notify(self, html_text: str) -> None:
        """Отправляет HTML-уведомление о сделке в Telegram, если включено в настройках."""
        if not self._settings.trading_notify_telegram or self._on_trade_notify is None:
            return
        try:
            await self._on_trade_notify(html_text)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось отправить торговое уведомление в Telegram: {err}", err=exc)

    @staticmethod
    def _has_session_gates(cfg: DetectorSettingsSchema) -> bool:
        """Показывает, включён ли хотя бы один живой фильтр подтверждения активной сессии."""
        return (
            cfg.trading_min_session_ticks > 0
            or cfg.trading_min_session_duration_sec > 0
            or cfg.trading_min_session_usd > 0.0
            or cfg.trading_min_entry_buy_ratio_pct > 0.0
        )

    @staticmethod
    def _check_session_gates(
        *,
        ticks: int,
        duration_sec: float,
        total_usd: float,
        buy_ratio_pct: float,
        cfg: DetectorSettingsSchema,
    ) -> bool:
        """Проверяет, выполнила ли активная сессия все включённые пороги подтверждения входа."""
        if cfg.trading_min_session_ticks > 0 and ticks < cfg.trading_min_session_ticks:
            return False
        if (
            cfg.trading_min_session_duration_sec > 0
            and duration_sec < cfg.trading_min_session_duration_sec
        ):
            return False
        if cfg.trading_min_session_usd > 0.0 and total_usd < cfg.trading_min_session_usd:
            return False
        return not (
            cfg.trading_min_entry_buy_ratio_pct > 0.0
            and buy_ratio_pct < cfg.trading_min_entry_buy_ratio_pct
        )

    @staticmethod
    def _format_unconfirmed_reason(
        *,
        ticks: int,
        duration_sec: float,
        total_usd: float,
        buy_ratio_pct: float,
        cfg: DetectorSettingsSchema,
    ) -> str:
        """Формирует компактное описание, каких порогов не хватило сессии до входа."""
        parts: list[str] = []
        if cfg.trading_min_session_ticks > 0:
            parts.append(f"ударов {ticks}/{cfg.trading_min_session_ticks}")
        if cfg.trading_min_session_duration_sec > 0:
            parts.append(f"длит. {int(duration_sec)}/{cfg.trading_min_session_duration_sec}с")
        if cfg.trading_min_session_usd > 0.0:
            parts.append(f"объём ${total_usd:.0f}/${cfg.trading_min_session_usd:.0f}")
        if cfg.trading_min_entry_buy_ratio_pct > 0.0:
            parts.append(f"BUY {buy_ratio_pct:.0f}%/{cfg.trading_min_entry_buy_ratio_pct:.0f}%")
        joined = ", ".join(parts) if parts else f"{ticks} уд., {int(duration_sec)}с"
        return f"Робот стих до подтверждения: {joined}."
