"""Агрегатор сырых сделок в рыночные удары (`TradeSlice`) со скользящим буфером."""

from collections import deque

from app.detector.models import RawTrade, TradeSlice

# Максимальное число недавних trade_id на символ для защиты от дублей при реконнекте WS
_DEDUP_WINDOW_SIZE = 256


class _SymbolBuffer:
    """Внутреннее состояние скользящего буфера ударов и дедупликации одного символа."""

    __slots__ = ("slices", "recent_trade_ids", "recent_trade_id_set")

    def __init__(self) -> None:
        """Инициализирует пустой буфер ударов и окно последних `trade_id`."""
        self.slices: deque[TradeSlice] = deque()
        self.recent_trade_ids: deque[int] = deque()
        self.recent_trade_id_set: set[int] = set()

    def is_duplicate(self, trade_id: int) -> bool:
        """Проверяет, встречался ли `trade_id` недавно, и регистрирует новый идентификатор.

        Args:
            trade_id: Идентификатор сделки на бирже (`0` отключает дедупликацию).

        Returns:
            `True`, если сделка является дубликатом; иначе `False`.
        """
        if trade_id <= 0:
            return False

        if trade_id in self.recent_trade_id_set:
            return True

        self.recent_trade_ids.append(trade_id)
        self.recent_trade_id_set.add(trade_id)

        if len(self.recent_trade_ids) > _DEDUP_WINDOW_SIZE:
            expired_id = self.recent_trade_ids.popleft()
            self.recent_trade_id_set.discard(expired_id)

        return False


class SliceAggregator:
    """Склеивает дробные рыночные сделки одной стороны и хранит скользящее окно по символам."""

    def __init__(self) -> None:
        """Инициализирует хранилище буферов по тикерам."""
        self._buffers: dict[str, _SymbolBuffer] = {}

    @property
    def symbols_count(self) -> int:
        """Возвращает количество символов с активными буферами в памяти.

        Returns:
            Число символов в агрегаторе.
        """
        return len(self._buffers)

    def add_trade(
        self,
        trade: RawTrade,
        *,
        slice_merge_ms: int,
        retention_sec: int,
    ) -> tuple[TradeSlice | None, bool]:
        """Добавляет сырую сделку в буфер символа, при необходимости склеивая с текущим ударом.

        Склейка проверяется от начала удара `slice.ts_ms`, чтобы плотный непрерывный поток
        не мог бесконечно растягивать один `TradeSlice`.

        Args:
            trade: Входящая сырая сделка.
            slice_merge_ms: Окно склейки сделок одной стороны в миллисекундах (`0` — без склейки).
            retention_sec: Глубина хранения буфера в секундах относительно времени последней сделки.

        Returns:
            Кортеж `(slice, is_new_slice)`. При невалидной сделке или дубликате возвращает
            `(None, False)`.
        """
        if trade.price <= 0.0 or trade.qty <= 0.0 or trade.ts_ms <= 0:
            return None, False

        symbol = trade.symbol.upper()
        buf = self._buffers.get(symbol)
        if buf is None:
            buf = _SymbolBuffer()
            self._buffers[symbol] = buf

        if buf.is_duplicate(trade.trade_id):
            return None, False

        side = trade.side
        target_slice = self._find_merge_target(buf.slices, side, trade.ts_ms, slice_merge_ms)
        is_new_slice = target_slice is None

        if target_slice is not None:
            target_slice.merge_trade(trade)
        else:
            target_slice = TradeSlice(
                symbol=symbol,
                side=side,
                ts_ms=trade.ts_ms,
                last_ts_ms=trade.ts_ms,
                qty=trade.qty,
                notional_usd=trade.notional_usd,
                vwap_price=trade.price,
                raw_trades_count=1,
            )
            self._insert_sorted(buf.slices, target_slice)

        # Вытесняем устаревшие удары за пределами скользящего окна
        latest_ts_ms = buf.slices[-1].ts_ms
        self._evict_old(buf.slices, latest_ts_ms=latest_ts_ms, retention_sec=retention_sec)

        return target_slice, is_new_slice

    def get_slices(
        self,
        symbol: str,
        *,
        since_ms: int | None = None,
        until_ms: int | None = None,
    ) -> list[TradeSlice]:
        """Возвращает удары указанного символа за заданный временной диапазон.

        Args:
            symbol: Тикер контракта.
            since_ms: Нижняя граница времени удара включительно (`ts_ms >= since_ms`).
            until_ms: Верхняя граница времени удара включительно (`ts_ms <= until_ms`).

        Returns:
            Отсортированный по `ts_ms` список `TradeSlice`.
        """
        buf = self._buffers.get(symbol.upper())
        if buf is None or not buf.slices:
            return []

        result: list[TradeSlice] = []
        for item in buf.slices:
            if since_ms is not None and item.ts_ms < since_ms:
                continue
            if until_ms is not None and item.ts_ms > until_ms:
                break
            result.append(item)
        return result

    def clear_symbol(self, symbol: str) -> None:
        """Удаляет буфер указанного символа из памяти.

        Args:
            symbol: Тикер контракта для очистки.
        """
        self._buffers.pop(symbol.upper(), None)

    def clear(self) -> None:
        """Полностью очищает буферы всех символов."""
        self._buffers.clear()

    @staticmethod
    def _find_merge_target(
        slices: deque[TradeSlice],
        side: str,
        ts_ms: int,
        slice_merge_ms: int,
    ) -> TradeSlice | None:
        """Ищет в хвосте буфера удар той же стороны в пределах `slice_merge_ms`.

        Args:
            slices: Дека ударов символа, упорядоченная по `ts_ms`.
            side: Сторона входящей сделки (`"BUY"` или `"SELL"`).
            ts_ms: Временная метка входящей сделки в миллисекундах.
            slice_merge_ms: Допустимое окно склейки в миллисекундах.

        Returns:
            Найденный `TradeSlice` для объединения или `None`, если нужно создать новый удар.
        """
        if slice_merge_ms <= 0 or not slices:
            return None

        # Проходим с конца буфера, пока удары находятся в окне slice_merge_ms
        for item in reversed(slices):
            delta = ts_ms - item.ts_ms
            if delta > slice_merge_ms:
                break
            if item.side == side and abs(delta) <= slice_merge_ms:
                return item
        return None

    @staticmethod
    def _insert_sorted(slices: deque[TradeSlice], new_slice: TradeSlice) -> None:
        """Вставляет новый удар в деку с сохранением неубывающего порядка по `ts_ms`.

        Args:
            slices: Дека ударов символа.
            new_slice: Новый агрегированный удар.
        """
        if not slices or new_slice.ts_ms >= slices[-1].ts_ms:
            slices.append(new_slice)
            return

        # Редкий случай out-of-order тика: сдвигаем небольшой хвост
        tail: list[TradeSlice] = []
        while slices and slices[-1].ts_ms > new_slice.ts_ms:
            tail.append(slices.pop())
        slices.append(new_slice)
        while tail:
            slices.append(tail.pop())

    @staticmethod
    def _evict_old(
        slices: deque[TradeSlice],
        *,
        latest_ts_ms: int,
        retention_sec: int,
    ) -> None:
        """Удаляет слева все удары старше `latest_ts_ms - retention_sec * 1000`.

        Args:
            slices: Дека ударов символа.
            latest_ts_ms: Время самого свежего удара в буфере.
            retention_sec: Глубина хранения буфера в секундах.
        """
        cutoff_ms = latest_ts_ms - max(1, retention_sec) * 1000
        while slices and slices[0].ts_ms < cutoff_ms:
            slices.popleft()
