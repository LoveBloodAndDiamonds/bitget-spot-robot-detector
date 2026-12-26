"""Чистый детектор периодических BUY-роботов с устойчивым ритмом (`Periodic`)."""

from collections.abc import Sequence
from statistics import fmean, pstdev

from app.db.models import DetectorSettingsSchema
from app.detector.models import PeriodicMatch, TradeSlice

# Минимальная доля ударов цепочки среди всех подходящих BUY-ударов в интервале серии
# (защита от случайного совпадения ритма внутри плотного хаотичного потока)
_MIN_CHAIN_PURITY_RATIO = 0.5
# Максимальная доля периода, которую может занимать допуск джиттера (±25% от T)
_MAX_TOLERANCE_PERIOD_FRACTION = 0.25
# Максимально допустимое ожидаемое число сторонних BUY-ударов в коридоре 2 * tol
_MAX_EXPECTED_NOISE_IN_TOL = 0.35
# Максимальное отношение СКО интервалов к допуску (отсекает случайные точки по краям коридора)
_MAX_STD_TO_TOL_RATIO = 0.65


# Множитель допуска при одном пропущенном такте (2 * T)
_MISSED_TICK_TOL_MULTIPLIER = 1.35


def detect_periodic(
    slices: Sequence[TradeSlice],
    *,
    now_ms: int,
    settings: DetectorSettingsSchema,
) -> PeriodicMatch | None:
    """Ищет актуальную периодическую цепочку BUY-ударов в заданном окне.

    Алгоритм выделяет BUY-удары, проходящие фильтр по размеру, строит регулярные цепочки
    с периодом `T ∈ [min_interval, max_interval]` и допуском
    `max(jitter_abs_sec, T * jitter_pct / 100)`, допускает до `max_noise_between` чужих
    BUY-ударов между тиками и проверяет актуальность, суммарный объём и долю BUY.

    Args:
        slices: Хронологический список ударов (`BUY` и `SELL`) символа.
        now_ms: Текущее время оценки в миллисекундах.
        settings: Актуальные настройки детектора.

    Returns:
        Лучшее найденное совпадение `PeriodicMatch` или `None`, если робот не обнаружен.
    """
    if not settings.periodic_enabled or not slices:
        return None

    window_start_ms = now_ms - settings.periodic_window_sec * 1000
    window_slices = [s for s in slices if window_start_ms <= s.ts_ms <= now_ms]
    if not window_slices:
        return None

    # Отбираем BUY-удары, подходящие по размеру для режима Periodic
    max_slice = settings.periodic_max_slice_usd
    candidates = [
        s
        for s in window_slices
        if s.side == "BUY"
        and s.notional_usd >= settings.periodic_min_slice_usd
        and (max_slice is None or s.notional_usd <= max_slice)
    ]

    min_ticks = settings.periodic_min_ticks
    if len(candidates) < min_ticks:
        return None

    best_match: PeriodicMatch | None = None
    best_sort_key: tuple[int, float, int] = (0, -1.0, 0)

    n = len(candidates)
    max_step = settings.periodic_max_noise_between + 1
    min_interval = settings.periodic_min_interval_sec
    max_interval = settings.periodic_max_interval_sec

    # Перебираем стартовые пары (i, j) с учётом лимита шума и разброса размеров
    max_size_ratio = settings.periodic_max_size_ratio
    for i in range(n - min_ticks + 1):
        upper_j = min(n, i + 1 + max_step)
        first_usd = candidates[i].notional_usd
        for j in range(i + 1, upper_j):
            dt_0 = (candidates[j].ts_ms - candidates[i].ts_ms) / 1000.0
            if dt_0 < min_interval or dt_0 > max_interval:
                continue

            second_usd = candidates[j].notional_usd
            if not _fits_size_ratio(
                min(first_usd, second_usd),
                max(first_usd, second_usd),
                max_size_ratio=max_size_ratio,
            ):
                continue

            chain_indices, dts = _grow_chain(
                candidates=candidates,
                first_idx=i,
                second_idx=j,
                initial_dt=dt_0,
                settings=settings,
            )
            if len(chain_indices) < min_ticks:
                continue

            match = _validate_and_score_chain(
                chain_indices=chain_indices,
                dts=dts,
                candidates=candidates,
                window_slices=window_slices,
                now_ms=now_ms,
                settings=settings,
            )
            if match is None:
                continue

            # Предпочитаем более длинную цепочку, затем более уверенную и свежую
            sort_key = (match.ticks_count, match.confidence_score, match.chain[-1].ts_ms)
            if sort_key > best_sort_key:
                best_sort_key = sort_key
                best_match = match

    return best_match


def _interval_tolerance(period_sec: float, settings: DetectorSettingsSchema) -> float:
    """Вычисляет допустимое отклонение интервала для заданного периода `T`.

    Допуск ограничен сверху долей периода (`25%`), чтобы на коротких периодах (`1–1.5 с`)
    абсолютный джиттер не превращал случайные интервалы в ложный ритм.

    Args:
        period_sec: Оценочный период робота в секундах.
        settings: Актуальные настройки детектора.

    Returns:
        Максимально допустимое отклонение в секундах.
    """
    raw_tol = max(
        settings.periodic_jitter_abs_sec,
        period_sec * settings.periodic_jitter_pct / 100.0,
    )
    return min(raw_tol, period_sec * _MAX_TOLERANCE_PERIOD_FRACTION)


def _fits_size_ratio(
    min_usd: float,
    max_usd: float,
    *,
    max_size_ratio: float | None,
) -> bool:
    """Проверяет, укладывается ли разброс размеров ударов цепочки в допустимую кратность.

    Args:
        min_usd: Минимальный объём удара в цепочке (USD).
        max_usd: Максимальный объём удара в цепочке (USD).
        max_size_ratio: Максимально допустимое отношение `max_usd / min_usd` или `None`.

    Returns:
        `True`, если разброс допустим (или ограничение отключено); иначе `False`.
    """
    if max_size_ratio is None:
        return True
    if min_usd <= 0.0:
        return False
    return (max_usd / min_usd) <= max_size_ratio


def _grow_chain(
    *,
    candidates: Sequence[TradeSlice],
    first_idx: int,
    second_idx: int,
    initial_dt: float,
    settings: DetectorSettingsSchema,
) -> tuple[list[int], list[float]]:
    """Жадно наращивает периодическую цепочку от стартовой пары кандидатов.

    Args:
        candidates: Список отфильтрованных BUY-ударов в окне.
        first_idx: Индекс первого удара цепочки.
        second_idx: Индекс второго удара цепочки.
        initial_dt: Интервал между первым и вторым ударом в секундах.
        settings: Актуальные настройки детектора.

    Returns:
        Кортеж из списка индексов ударов цепочки и списка интервалов между ними (в секундах).
    """
    n = len(candidates)
    max_step = settings.periodic_max_noise_between + 1
    min_interval = settings.periodic_min_interval_sec
    max_interval = settings.periodic_max_interval_sec
    max_size_ratio = settings.periodic_max_size_ratio

    chain_indices = [first_idx, second_idx]
    dts = [initial_dt]
    running_period = initial_dt
    chain_min_usd = min(candidates[first_idx].notional_usd, candidates[second_idx].notional_usd)
    chain_max_usd = max(candidates[first_idx].notional_usd, candidates[second_idx].notional_usd)
    max_missed = settings.periodic_max_missed_ticks
    missed_used = 0
    prev_was_missed = False

    while True:
        last_idx = chain_indices[-1]
        last_ts = candidates[last_idx].ts_ms
        tol = _interval_tolerance(running_period, settings)

        best_next_idx: int | None = None
        best_next_step_dt = 0.0
        best_err = float("inf")

        upper_k = min(n, last_idx + 1 + max_step)
        for k in range(last_idx + 1, upper_k):
            dt = (candidates[k].ts_ms - last_ts) / 1000.0
            if dt > running_period + tol:
                break
            if dt < min_interval or dt > max_interval:
                continue

            cand_usd = candidates[k].notional_usd
            if not _fits_size_ratio(
                min(chain_min_usd, cand_usd),
                max(chain_max_usd, cand_usd),
                max_size_ratio=max_size_ratio,
            ):
                continue

            err = abs(dt - running_period)
            if err <= tol and err < best_err:
                best_err = err
                best_next_idx = k
                best_next_step_dt = dt

        used_missed_here = False
        # Если обычный такт не найден, пробуем перешагнуть один пропущенный такт (~2 * T)
        if best_next_idx is None and missed_used < max_missed and not prev_was_missed:
            missed_tol = min(tol * _MISSED_TICK_TOL_MULTIPLIER, running_period * 0.35)
            target_2t = 2.0 * running_period
            upper_k_missed = min(n, last_idx + 1 + max_step + 1)
            for k in range(last_idx + 1, upper_k_missed):
                dt = (candidates[k].ts_ms - last_ts) / 1000.0
                if dt > target_2t + missed_tol:
                    break
                if dt < target_2t - missed_tol:
                    continue

                half_dt = dt / 2.0
                if half_dt < min_interval or half_dt > max_interval:
                    continue

                cand_usd = candidates[k].notional_usd
                if not _fits_size_ratio(
                    min(chain_min_usd, cand_usd),
                    max(chain_max_usd, cand_usd),
                    max_size_ratio=max_size_ratio,
                ):
                    continue

                err = abs(dt - target_2t)
                if err <= missed_tol and err < best_err:
                    best_err = err
                    best_next_idx = k
                    best_next_step_dt = half_dt
                    used_missed_here = True

        if best_next_idx is None:
            break

        chain_indices.append(best_next_idx)
        dts.append(best_next_step_dt)
        running_period = fmean(dts)
        if used_missed_here:
            missed_used += 1
            prev_was_missed = True
        else:
            prev_was_missed = False

        next_usd = candidates[best_next_idx].notional_usd
        if next_usd < chain_min_usd:
            chain_min_usd = next_usd
        if next_usd > chain_max_usd:
            chain_max_usd = next_usd

    return chain_indices, dts


def _validate_and_score_chain(
    *,
    chain_indices: Sequence[int],
    dts: Sequence[float],
    candidates: Sequence[TradeSlice],
    window_slices: Sequence[TradeSlice],
    now_ms: int,
    settings: DetectorSettingsSchema,
) -> PeriodicMatch | None:
    """Проверяет найденную цепочку по всем критериям ТЗ и рассчитывает `confidence_score`.

    Args:
        chain_indices: Индексы ударов цепочки в `candidates`.
        dts: Интервалы между соседними ударами цепочки в секундах.
        candidates: Список отфильтрованных BUY-ударов в окне.
        window_slices: Все удары (`BUY` и `SELL`) в окне поиска.
        now_ms: Текущее время оценки в миллисекундах.
        settings: Актуальные настройки детектора.

    Returns:
        Заполненный `PeriodicMatch`, если цепочка прошла все проверки, иначе `None`.
    """
    period_sec = fmean(dts)
    if not (settings.periodic_min_interval_sec <= period_sec <= settings.periodic_max_interval_sec):
        return None

    # Перепроверяем каждый интервал относительно итогового среднего периода цепочки
    tol = _interval_tolerance(period_sec, settings)
    if any(abs(dt - period_sec) > tol for dt in dts):
        return None

    chain = tuple(candidates[idx] for idx in chain_indices)
    first_ts = chain[0].ts_ms
    last_ts = chain[-1].ts_ms

    # Проверка актуальности: последний удар цепочки должен быть свежим и на фронте потока
    age_sec = (now_ms - last_ts) / 1000.0
    max_age_sec = max(period_sec * 1.5, 10.0)
    if age_sec < 0.0 or age_sec > max_age_sec:
        return None
    tail_noise_buys = (len(candidates) - 1) - chain_indices[-1]
    if tail_noise_buys > settings.periodic_max_noise_between:
        return None

    # Защита от случайного попадания в плотный поток: проверяем чистоту серии и SNR в коридоре
    candidates_in_span = chain_indices[-1] - chain_indices[0] + 1
    purity_ratio = len(chain) / candidates_in_span
    if purity_ratio < _MIN_CHAIN_PURITY_RATIO:
        return None

    duration_sec = (last_ts - first_ts) / 1000.0
    other_candidates = len(candidates) - len(chain)
    observed_window_sec = max(
        (window_slices[-1].ts_ms - window_slices[0].ts_ms) / 1000.0,
        duration_sec,
        period_sec,
    )
    lambda_bg = other_candidates / observed_window_sec
    if (2.0 * tol * lambda_bg) > _MAX_EXPECTED_NOISE_IN_TOL:
        return None

    # Защита от искусственной гармоники 2*T (перешагивания через каждый второй тик робота)
    if _is_harmonic_chain(
        chain_indices=chain_indices,
        candidates=candidates,
        period_sec=period_sec,
        tol_sec=tol,
        min_interval_sec=settings.periodic_min_interval_sec,
    ):
        return None

    # Проверка суммарного объёма и согласованности размеров ударов серии
    notionals = [item.notional_usd for item in chain]
    if not _fits_size_ratio(
        min(notionals),
        max(notionals),
        max_size_ratio=settings.periodic_max_size_ratio,
    ):
        return None

    total_usd = sum(notionals)
    if total_usd < settings.periodic_min_total_usd:
        return None

    # Проверка однонаправленности (BUY %) от начала серии до текущего момента `now_ms`
    # (защита от BUY-сигнала, если сразу после цепочки начались массовые продажи)
    span_buy_usd = 0.0
    span_sell_usd = 0.0
    span_buy_slices_total = 0
    for item in window_slices:
        if item.ts_ms < first_ts:
            continue
        if item.ts_ms > now_ms:
            break
        if item.side == "BUY":
            span_buy_usd += item.notional_usd
            if item.ts_ms <= last_ts:
                span_buy_slices_total += 1
        else:
            span_sell_usd += item.notional_usd

    # Дополнительная защита от сверхплотного хаотичного потока мелких сделок
    max_allowed_buy_slices = len(chain) * (settings.periodic_max_noise_between + 2) + 4
    if span_buy_slices_total > max_allowed_buy_slices:
        return None

    span_total_usd = span_buy_usd + span_sell_usd
    if span_total_usd <= 0.0:
        return None

    buy_ratio_pct = (span_buy_usd / span_total_usd) * 100.0
    if buy_ratio_pct < settings.periodic_min_buy_ratio_pct:
        return None

    # Расчёт метрик стабильности ритма и итоговой уверенности (0..100)
    period_std_sec = pstdev(dts) if len(dts) >= 2 else 0.0
    if period_std_sec > tol * _MAX_STD_TO_TOL_RATIO:
        return None

    regularity = max(0.0, 1.0 - (period_std_sec / max(tol, 0.05)))
    length_factor = min(1.0, (len(chain) - 2) / 6.0)
    buy_factor = min(1.0, buy_ratio_pct / 100.0)
    confidence_score = round(
        min(
            100.0,
            max(
                0.0,
                regularity * 45.0 + length_factor * 25.0 + buy_factor * 20.0 + purity_ratio * 10.0,
            ),
        ),
        1,
    )

    return PeriodicMatch(
        chain=chain,
        period_sec=round(period_sec, 3),
        period_std_sec=round(period_std_sec, 3),
        ticks_count=len(chain),
        duration_sec=round(duration_sec, 3),
        total_usd=round(total_usd, 2),
        buy_ratio_pct=round(buy_ratio_pct, 2),
        confidence_score=confidence_score,
    )


def _is_harmonic_chain(
    *,
    chain_indices: Sequence[int],
    candidates: Sequence[TradeSlice],
    period_sec: float,
    tol_sec: float,
    min_interval_sec: float,
) -> bool:
    """Определяет, не является ли найденная цепочка искусственной гармоникой `2 * T`.

    Если между большинством соседних тиков цепочки имеется «пропущенный» кандидат ровно
    на половине периода `T / 2`, то настоящий ритм робота вдвое чаще и данную цепочку
    следует отбросить в пользу базового периода.

    Args:
        chain_indices: Индексы ударов цепочки в `candidates`.
        candidates: Список отфильтрованных BUY-ударов в окне.
        period_sec: Средний период проверяемой цепочки в секундах.
        tol_sec: Допустимый джиттер для проверяемой цепочки.
        min_interval_sec: Минимально допустимый период из настроек.

    Returns:
        `True`, если цепочка является гармоникой `2 * T`; иначе `False`.
    """
    half_period = period_sec / 2.0
    if half_period < min_interval_sec:
        return False

    gaps_count = len(chain_indices) - 1
    if gaps_count <= 0:
        return False

    half_tol = max(0.25, tol_sec * 0.75)
    midpoint_hits = 0

    for pos in range(gaps_count):
        left_idx = chain_indices[pos]
        right_idx = chain_indices[pos + 1]
        if right_idx - left_idx <= 1:
            continue

        left_ts = candidates[left_idx].ts_ms
        for mid_idx in range(left_idx + 1, right_idx):
            dt_mid = (candidates[mid_idx].ts_ms - left_ts) / 1000.0
            if abs(dt_mid - half_period) <= half_tol:
                midpoint_hits += 1
                break

    return (midpoint_hits / gaps_count) >= 0.5
