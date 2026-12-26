"""Трекер живых сессий обнаруженных BUY-роботов (склейка работы робота от старта до остановки)."""

import time
from collections import deque
from dataclasses import dataclass, field
from statistics import fmean, median
from typing import Any, Literal

from app.db.models import DetectorSettingsSchema
from app.db.repositories import SessionUpdateDTO
from app.detector.models import DetectionMode, DetectionResult, TradeSlice

SessionStatus = Literal["active", "finished"]

# Максимальное число ударов в кольцевом буфере последних событий сессии
_MAX_RECENT_SLICES = 50
# Сколько последних интервалов хранить для плавного расчёта актуального периода
_MAX_RECENT_INTERVALS = 12
# Максимальная пауза (сек), при которой соседние BUY-куски считаются одним «ударом»
_HIT_CLUSTER_MAX_GAP_SEC = 1.0
# Нижняя граница паузы склейки для быстрых роботов
_HIT_CLUSTER_MIN_GAP_SEC = 0.25


def _hit_cluster_gap_sec(period_sec: float | None) -> float:
    """Возвращает паузу (сек), в пределах которой соседние BUY-куски считаются одним ударом."""
    if period_sec is None or period_sec <= 0.0:
        return _HIT_CLUSTER_MAX_GAP_SEC
    return max(_HIT_CLUSTER_MIN_GAP_SEC, min(_HIT_CLUSTER_MAX_GAP_SEC, period_sec * 0.5))


def count_hit_clusters(slices: list[dict[str, Any]], period_sec: float | None) -> int:
    """Считает реальные удары: куски с малой паузой склеиваются в один удар."""
    gap_ms = _hit_cluster_gap_sec(period_sec) * 1000.0
    hit_times = sorted(int(item["ts_ms"]) for item in slices if item.get("is_chain_hit"))
    clusters = 0
    prev_ts: int | None = None
    for ts_ms in hit_times:
        if prev_ts is None or (ts_ms - prev_ts) > gap_ms:
            clusters += 1
        prev_ts = ts_ms
    return clusters


@dataclass(slots=True)
class ActiveRobotSession:
    """In-memory состояние одной активной (или только что завершённой) сессии BUY-робота."""

    signal_id: int
    symbol: str
    detector_mode: DetectionMode

    # Стартовые неизменяемые показатели (снимок момента детекта)
    started_at_ms: int
    detected_at_ms: int
    start_ticks_count: int
    start_duration_sec: float
    start_total_usd: float
    price_start: float
    price_detect: float
    volume_24h_usd: float
    baseline_tpm: float
    anchor_slice_usd: float
    period_std_sec: float | None

    # Живые накопительные показатели сессии
    last_hit_at_ms: int
    period_sec: float | None
    session_ticks_count: int
    session_total_usd: float
    session_buy_usd: float
    session_sell_usd: float
    price_last: float
    price_max: float
    slice_min_usd: float
    slice_max_usd: float

    status: SessionStatus = "active"
    ended_at_ms: int | None = None
    recent_intervals: deque[float] = field(
        default_factory=lambda: deque(maxlen=_MAX_RECENT_INTERVALS)
    )
    recent_slices: deque[dict[str, Any]] = field(
        default_factory=lambda: deque(maxlen=_MAX_RECENT_SLICES)
    )

    # Служебные флаги синхронизации с БД и Telegram
    dirty_db: bool = False
    dirty_tg: bool = False
    telegram_message_id: int | None = None
    telegram_chat_id: str | None = None
    telegram_edit_disabled: bool = False
    last_tg_edit_mono: float = 0.0

    @property
    def session_duration_sec(self) -> float:
        """Возвращает текущую длительность работы робота в секундах."""
        return round(max(0.0, (self.last_hit_at_ms - self.started_at_ms) / 1000.0), 3)

    @property
    def session_buy_ratio_pct(self) -> float:
        """Возвращает накопленную долю BUY-объёма по всей сессии в процентах."""
        total = self.session_buy_usd + self.session_sell_usd
        if total <= 0.0:
            return 100.0
        return round((self.session_buy_usd / total) * 100.0, 2)

    @property
    def session_price_change_pct(self) -> float:
        """Возвращает изменение цены от старта робота до последнего удара в процентах."""
        if self.price_start <= 0.0:
            return 0.0
        return round(((self.price_last - self.price_start) / self.price_start) * 100.0, 4)

    @property
    def price_max_change_pct(self) -> float:
        """Возвращает максимальный ценовой импульс от старта робота до пика в процентах."""
        if self.price_start <= 0.0:
            return 0.0
        return round(((self.price_max - self.price_start) / self.price_start) * 100.0, 4)

    @property
    def session_slice_avg_usd(self) -> float:
        """Возвращает средний размер одного удара робота за всю сессию в USD."""
        return round(self.session_total_usd / max(1, self.session_ticks_count), 2)

    def to_update_dto(self) -> SessionUpdateDTO:
        """Формирует `SessionUpdateDTO` для сохранения накопительного состояния в PostgreSQL."""
        return SessionUpdateDTO(
            last_hit_at_ms=self.last_hit_at_ms,
            period_sec=self.period_sec,
            session_ticks_count=self.session_ticks_count,
            session_total_usd=round(self.session_total_usd, 2),
            session_buy_usd=round(self.session_buy_usd, 2),
            session_sell_usd=round(self.session_sell_usd, 2),
            session_buy_ratio_pct=self.session_buy_ratio_pct,
            session_duration_sec=self.session_duration_sec,
            price_last=self.price_last,
            price_max=self.price_max,
            session_price_change_pct=self.session_price_change_pct,
            recent_slices_json=list(self.recent_slices),
        )


def _estimate_initial_buy_sell_usd(detection: DetectionResult) -> tuple[float, float]:
    """Оценивает стартовые BUY/SELL объёмы окна серии для плавного продолжения `buy_ratio_pct`."""
    buy_usd = max(0.0, float(detection.total_usd))
    ratio = float(detection.buy_ratio_pct)
    if 0.0 < ratio < 100.0 and buy_usd > 0.0:
        sell_usd = round(buy_usd * (100.0 - ratio) / ratio, 2)
    else:
        sell_usd = 0.0
    return round(buy_usd, 2), sell_usd


def _estimate_anchor_slice_usd(detection: DetectionResult) -> float:
    """Вычисляет медианный (опорный) размер удара робота по стартовому снапшоту."""
    hit_sizes = [
        float(item["notional_usd"])
        for item in detection.slices_json
        if item.get("is_chain_hit") and float(item.get("notional_usd", 0.0)) > 0.0
    ]
    if hit_sizes:
        return float(median(hit_sizes))
    return max(1.0, float(detection.slice_avg_usd))


class SessionTracker:
    """Управляет активными сессиями роботов в памяти воркера по всем монетам."""

    def __init__(self) -> None:
        """Инициализирует пустой реестр активных сессий."""
        self._by_symbol: dict[str, ActiveRobotSession] = {}
        self._by_signal_id: dict[int, ActiveRobotSession] = {}

    @property
    def active_count(self) -> int:
        """Возвращает число активных сессий роботов в текущий момент."""
        return len(self._by_symbol)

    def has_active(self, symbol: str) -> bool:
        """Проверяет, ведётся ли сейчас активная сессия по указанному тикеру."""
        return symbol.upper() in self._by_symbol

    def get_active(self, symbol: str) -> ActiveRobotSession | None:
        """Возвращает активную сессию по тикеру или `None`."""
        return self._by_symbol.get(symbol.upper())

    def get_by_signal_id(self, signal_id: int) -> ActiveRobotSession | None:
        """Возвращает активную сессию по её `signal_id` в БД или `None`."""
        return self._by_signal_id.get(signal_id)

    def active_sessions(self) -> list[ActiveRobotSession]:
        """Возвращает список всех текущих активных сессий."""
        return list(self._by_symbol.values())

    def start_session(
        self,
        *,
        signal_id: int,
        detection: DetectionResult,
        now_mono: float | None = None,
    ) -> ActiveRobotSession:
        """Регистрирует новую активную сессию после первичного сохранения сигнала в БД."""
        symbol = detection.symbol.upper()
        started_ms = (
            detection.started_at_ms
            if detection.started_at_ms > 0
            else max(0, detection.detected_at_ms - int(round(detection.duration_sec * 1000)))
        )
        price_max = (
            detection.price_max
            if detection.price_max > 0.0
            else max(detection.price_start, detection.price_detect)
        )
        buy_usd, sell_usd = _estimate_initial_buy_sell_usd(detection)
        anchor_usd = _estimate_anchor_slice_usd(detection)

        recent_slices: deque[dict[str, Any]] = deque(
            (dict(item) for item in detection.slices_json[-_MAX_RECENT_SLICES:]),
            maxlen=_MAX_RECENT_SLICES,
        )
        recent_intervals: deque[float] = deque(maxlen=_MAX_RECENT_INTERVALS)
        for item in detection.slices_json:
            if item.get("is_chain_hit") and item.get("dt_prev_sec") is not None:
                dt_val = float(item["dt_prev_sec"])
                if dt_val > 0.0:
                    recent_intervals.append(dt_val)

        mono_now = time.monotonic() if now_mono is None else now_mono
        session = ActiveRobotSession(
            signal_id=signal_id,
            symbol=symbol,
            detector_mode=detection.detector_mode,
            started_at_ms=started_ms,
            detected_at_ms=detection.detected_at_ms,
            start_ticks_count=detection.ticks_count,
            start_duration_sec=detection.duration_sec,
            start_total_usd=detection.total_usd,
            price_start=detection.price_start,
            price_detect=detection.price_detect,
            volume_24h_usd=detection.volume_24h_usd,
            baseline_tpm=detection.baseline_tpm,
            anchor_slice_usd=anchor_usd,
            period_std_sec=detection.period_std_sec,
            last_hit_at_ms=detection.detected_at_ms,
            period_sec=detection.period_sec,
            session_ticks_count=(
                count_hit_clusters(detection.slices_json, detection.period_sec)
                or detection.ticks_count
            ),
            session_total_usd=detection.total_usd,
            session_buy_usd=buy_usd,
            session_sell_usd=sell_usd,
            price_last=detection.price_detect,
            price_max=price_max,
            slice_min_usd=detection.slice_min_usd,
            slice_max_usd=detection.slice_max_usd,
            recent_intervals=recent_intervals,
            recent_slices=recent_slices,
            last_tg_edit_mono=mono_now,
        )

        old = self._by_symbol.get(symbol)
        if old is not None:
            self._by_signal_id.pop(old.signal_id, None)

        self._by_symbol[symbol] = session
        self._by_signal_id[signal_id] = session
        return session

    def set_telegram_ref(
        self,
        signal_id: int,
        *,
        message_id: int,
        chat_id: str,
        now_mono: float | None = None,
    ) -> None:
        """Сохраняет ID отправленного сообщения Telegram для последующего тихого редактирования."""
        session = self._by_signal_id.get(signal_id)
        if session is None:
            return
        session.telegram_message_id = message_id
        session.telegram_chat_id = chat_id
        session.last_tg_edit_mono = time.monotonic() if now_mono is None else now_mono

    def record_slice(
        self,
        trade_slice: TradeSlice,
        settings: DetectorSettingsSchema,
    ) -> bool:
        """Учитывает новый завершённый рыночный удар в активной сессии по символу."""
        symbol = trade_slice.symbol.upper()
        session = self._by_symbol.get(symbol)
        if session is None or session.status != "active":
            return False

        if trade_slice.ts_ms <= session.detected_at_ms:
            return False

        if trade_slice.side == "SELL":
            session.session_sell_usd = round(session.session_sell_usd + trade_slice.notional_usd, 2)
            self._append_recent_slice(session, trade_slice, is_hit=False, dt_prev_sec=None)
            session.dirty_db = True
            return False

        session.session_buy_usd = round(session.session_buy_usd + trade_slice.notional_usd, 2)

        if not _is_robot_hit(session, trade_slice, settings):
            self._append_recent_slice(session, trade_slice, is_hit=False, dt_prev_sec=None)
            session.dirty_db = True
            return False

        dt_sec = max(0.0, (trade_slice.ts_ms - session.last_hit_at_ms) / 1000.0)
        is_new_hit = dt_sec > _hit_cluster_gap_sec(session.period_sec)
        if is_new_hit:
            session.session_ticks_count += 1
        session.session_total_usd = round(session.session_total_usd + trade_slice.notional_usd, 2)
        if trade_slice.ts_ms > session.last_hit_at_ms:
            session.last_hit_at_ms = trade_slice.ts_ms

        session.price_last = trade_slice.vwap_price
        if trade_slice.vwap_price > session.price_max:
            session.price_max = trade_slice.vwap_price

        if trade_slice.notional_usd < session.slice_min_usd:
            session.slice_min_usd = round(trade_slice.notional_usd, 2)
        if trade_slice.notional_usd > session.slice_max_usd:
            session.slice_max_usd = round(trade_slice.notional_usd, 2)

        if (
            is_new_hit
            and session.period_sec is not None
            and 0.5 * session.period_sec <= dt_sec <= 1.5 * session.period_sec
        ):
            session.recent_intervals.append(dt_sec)
            session.period_sec = round(fmean(session.recent_intervals), 3)

        self._append_recent_slice(
            session,
            trade_slice,
            is_hit=True,
            dt_prev_sec=round(dt_sec, 3),
        )
        session.dirty_db = True
        session.dirty_tg = True
        return True

    def collect_dirty_db(self) -> list[ActiveRobotSession]:
        """Возвращает активные сессии с несохранёнными изменениями и сбрасывает флаг `dirty_db`."""
        dirty = [sess for sess in self._by_symbol.values() if sess.dirty_db]
        for sess in dirty:
            sess.dirty_db = False
        return dirty

    def collect_due_telegram_edits(
        self,
        *,
        edit_interval_sec: int,
        now_mono: float | None = None,
    ) -> list[ActiveRobotSession]:
        """Возвращает активные сессии, которым пора тихо обновить карточку в Telegram."""
        mono = time.monotonic() if now_mono is None else now_mono
        due: list[ActiveRobotSession] = []
        for sess in self._by_symbol.values():
            if (
                sess.dirty_tg
                and sess.telegram_message_id is not None
                and sess.telegram_chat_id
                and not sess.telegram_edit_disabled
                and (mono - sess.last_tg_edit_mono) >= edit_interval_sec
            ):
                sess.dirty_tg = False
                sess.last_tg_edit_mono = mono
                due.append(sess)
        return due

    def collect_expired(
        self,
        *,
        now_ms: int,
        idle_timeout_sec: int,
    ) -> list[ActiveRobotSession]:
        """Закрывает и извлекает сессии, по которым нет ударов дольше `idle_timeout_sec`."""
        timeout_ms = max(1, idle_timeout_sec) * 1000
        expired_symbols = [
            symbol
            for symbol, sess in self._by_symbol.items()
            if (now_ms - sess.last_hit_at_ms) >= timeout_ms
        ]

        finished: list[ActiveRobotSession] = []
        for symbol in expired_symbols:
            sess = self._by_symbol.pop(symbol)
            self._by_signal_id.pop(sess.signal_id, None)
            sess.status = "finished"
            sess.ended_at_ms = sess.last_hit_at_ms
            sess.dirty_db = False
            sess.dirty_tg = False
            finished.append(sess)
        return finished

    def clear(self) -> None:
        """Очищает все активные сессии из памяти."""
        self._by_symbol.clear()
        self._by_signal_id.clear()

    @staticmethod
    def _append_recent_slice(
        session: ActiveRobotSession,
        trade_slice: TradeSlice,
        *,
        is_hit: bool,
        dt_prev_sec: float | None,
    ) -> None:
        """Добавляет сериализованный удар в кольцевой буфер `recent_slices` сессии."""
        session.recent_slices.append(
            {
                "ts_ms": trade_slice.ts_ms,
                "side": trade_slice.side,
                "qty": round(trade_slice.qty, 6),
                "notional_usd": round(trade_slice.notional_usd, 2),
                "vwap_price": trade_slice.vwap_price,
                "raw_trades_count": trade_slice.raw_trades_count,
                "is_chain_hit": is_hit,
                "dt_prev_sec": dt_prev_sec,
            }
        )


def _is_robot_hit(
    session: ActiveRobotSession,
    trade_slice: TradeSlice,
    settings: DetectorSettingsSchema,
) -> bool:
    """Определяет, относится ли новый BUY-удар к текущему активному роботу."""
    min_slice = settings.periodic_min_slice_usd
    max_slice = settings.periodic_max_slice_usd

    notional = trade_slice.notional_usd
    if notional < min_slice:
        return False
    if max_slice is not None and notional > max_slice:
        return False

    anchor = session.anchor_slice_usd
    if anchor > 0.0:
        configured_ratio = settings.periodic_max_size_ratio
        ratio_limit = max(configured_ratio if configured_ratio is not None else 5.0, 3.5)
        if notional < (anchor / ratio_limit) or notional > (anchor * ratio_limit):
            return False

    return True
