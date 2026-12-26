"""Тесты детектора периодических BUY-роботов и трекера живых сессий."""

from app.db.models import DetectorSettingsSchema
from app.detector.engine import DetectorEngine
from app.detector.models import RawTrade, SymbolContext, TradeSlice
from app.detector.sessions import SessionTracker


def test_detector_catches_periodic_robot_on_mtx() -> None:
    """Проверяет обнаружение ритмичного BUY-робота (раз в 5 с) на MTXUSDT."""
    settings = DetectorSettingsSchema(
        periodic_min_ticks=5,
        periodic_min_slice_usd=80.0,
        periodic_min_total_usd=500.0,
        max_24h_volume_usd=3_000_000.0,
        slice_merge_ms=150,
    )
    engine = DetectorEngine(settings)
    ctx = SymbolContext(volume_24h_usd=1_800_000.0)

    base_ms = 1_798_100_000_000
    detection = None
    for idx in range(5):
        trade = RawTrade(
            symbol="MTXUSDT",
            ts_ms=base_ms + idx * 5000,
            price=0.105 + idx * 0.0005,
            qty=1500.0,
            is_buyer_maker=False,
            trade_id=idx + 1,
        )
        detection = engine.process_trade(trade, context=ctx)

    assert detection is not None
    assert detection.symbol == "MTXUSDT"
    assert detection.detector_mode == "periodic"
    assert detection.ticks_count == 5
    assert detection.period_sec is not None
    assert abs(detection.period_sec - 5.0) < 0.1
    assert detection.total_usd >= 500.0


def test_detector_respects_whitelist_blacklist_and_volume() -> None:
    """Проверяет работу префильтров whitelist, blacklist и max_24h_volume_usd."""
    settings = DetectorSettingsSchema(
        whitelist=["MTXUSDT"],
        max_24h_volume_usd=2_000_000.0,
        periodic_min_ticks=5,
        periodic_min_slice_usd=50.0,
        periodic_min_total_usd=300.0,
    )
    engine = DetectorEngine(settings)

    base_ms = 1_798_100_000_000
    # Другая монета не в whitelist — игнорируется
    for idx in range(6):
        res = engine.process_trade(
            RawTrade("OTHERUSDT", base_ms + idx * 4000, 1.0, 100.0, False, idx),
            context=SymbolContext(volume_24h_usd=100_000.0),
        )
        assert res is None

    # Слишком большой суточный объём — игнорируется
    for idx in range(6):
        res = engine.process_trade(
            RawTrade("MTXUSDT", base_ms + idx * 4000, 0.1, 1000.0, False, idx + 10),
            context=SymbolContext(volume_24h_usd=5_000_000.0),
        )
        assert res is None


def test_session_tracker_accumulates_hits_and_expires() -> None:
    """Проверяет склейку последующих ударов робота в живую сессию и её завершение по таймауту."""
    settings = DetectorSettingsSchema(
        periodic_min_ticks=5,
        periodic_min_slice_usd=80.0,
        periodic_min_total_usd=400.0,
        session_idle_timeout_sec=120,
    )
    engine = DetectorEngine(settings)
    base_ms = 1_798_100_000_000
    det = None
    for idx in range(5):
        det = engine.process_trade(
            RawTrade("MTXUSDT", base_ms + idx * 5000, 0.10, 1200.0, False, idx + 1),
            context=SymbolContext(volume_24h_usd=500_000.0),
        )
    assert det is not None

    tracker = SessionTracker()
    sess = tracker.start_session(signal_id=42, detection=det, now_mono=100.0)
    assert tracker.has_active("MTXUSDT")
    assert sess.session_ticks_count == 5

    # Новый удар робота через 5 секунд увеличивает счётчик
    hit_ok = tracker.record_slice(
        TradeSlice(
            symbol="MTXUSDT",
            side="BUY",
            ts_ms=det.detected_at_ms + 5000,
            last_ts_ms=det.detected_at_ms + 5000,
            qty=1250.0,
            notional_usd=130.0,
            vwap_price=0.104,
        ),
        settings,
    )
    assert hit_ok is True
    assert sess.session_ticks_count == 6
    assert sess.price_max == 0.104

    # Истечение сессии после 120 с тишины
    expired = tracker.collect_expired(
        now_ms=sess.last_hit_at_ms + 125_000,
        idle_timeout_sec=120,
    )
    assert len(expired) == 1
    assert expired[0].status == "finished"
    assert not tracker.has_active("MTXUSDT")


def test_exclude_futures_symbols_filter_and_bitget_futures_parser() -> None:
    """Проверяет парсер фьючерсов Bitget (вкл. 1000*/1M*) и фильтр «только чисто спот»."""
    from app.exchanges.models import has_bitget_futures_contract, parse_bitget_futures_base_coins

    payload = {
        "code": "00000",
        "data": [
            {"symbol": "BTCUSDT", "baseCoin": "BTC", "symbolStatus": "normal"},
            {"symbol": "1000BONKUSDT", "baseCoin": "1000BONK", "symbolStatus": "normal"},
            {"symbol": "1MBABYDOGEUSDT", "baseCoin": "1MBABYDOGE", "symbolStatus": "normal"},
            {"symbol": "1INCHUSDT", "baseCoin": "1INCH", "symbolStatus": "normal"},
            {"symbol": "OLDUSDT", "baseCoin": "OLD", "symbolStatus": "off"},
        ],
    }
    bases = parse_bitget_futures_base_coins(payload)
    assert has_bitget_futures_contract("BTCUSDT", bases) is True
    assert has_bitget_futures_contract("BONKUSDT", bases) is True
    assert has_bitget_futures_contract("BABYDOGEUSDT", bases) is True
    assert has_bitget_futures_contract("1INCHUSDT", bases) is True
    assert has_bitget_futures_contract("OLDUSDT", bases) is False
    assert has_bitget_futures_contract("MTXUSDT", bases) is False

    settings = DetectorSettingsSchema(
        exclude_futures_symbols=True,
        periodic_min_ticks=5,
        periodic_min_slice_usd=50.0,
        periodic_min_total_usd=300.0,
    )
    engine = DetectorEngine(settings)
    base_ms = 1_798_100_000_000

    # Монета с фьючерсом на Bitget — должна игнорироваться при exclude_futures_symbols=True
    for idx in range(6):
        res = engine.process_trade(
            RawTrade("BONKUSDT", base_ms + idx * 4000, 0.000025, 4_000_000.0, False, idx + 1),
            context=SymbolContext(volume_24h_usd=500_000.0, has_bitget_futures=True),
        )
        assert res is None

    # Чисто спотовая монета (без фьючерса) — должна детектироваться штатно
    det = None
    for idx in range(5):
        det = engine.process_trade(
            RawTrade("MTXUSDT", base_ms + idx * 4000, 0.1, 1000.0, False, idx + 20),
            context=SymbolContext(volume_24h_usd=500_000.0, has_bitget_futures=False),
        )
    assert det is not None
    assert det.symbol == "MTXUSDT"
