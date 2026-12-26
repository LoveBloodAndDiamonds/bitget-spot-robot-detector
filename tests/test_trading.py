"""Тесты клиента Bitget Spot API v2 и торгового движка `BitgetSpotAutoTrader`."""

import base64
import hashlib
import hmac
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from app.core.env import EnvSettings
from app.db.models import DetectorSettingsSchema, TradePosition
from app.db.repositories import TradeCreateDTO
from app.detector.models import DetectionResult
from app.notifications.events import RobotSignalEvent
from app.trading.bitget_client import (
    BitgetSpotSymbolRules,
    BitgetSpotTradingClient,
    SpotAssetBalance,
    SpotOrderExecutionResult,
    compute_spot_order_plan,
    parse_bitget_symbol_rules,
    resolve_bitget_credentials,
    sign_bitget_v2_request,
)
from app.trading.trader import BitgetSpotAutoTrader


class _FakeDB:
    """Минимальная заглушка DatabaseManager для изолированных юнит-тестов автоторговли."""

    @asynccontextmanager
    async def session(self):
        yield object()


def _make_event(symbol: str = "MTXUSDT", price: float = 0.105) -> RobotSignalEvent:
    """Создаёт тестовое событие обнаружения BUY-робота."""
    now_ms = 1_798_100_000_000
    det = DetectionResult(
        detected_at_ms=now_ms,
        started_at_ms=now_ms - 20_000,
        symbol=symbol,
        detector_mode="periodic",
        period_sec=5.0,
        period_std_sec=0.1,
        ticks_count=5,
        duration_sec=20.0,
        slice_min_usd=100.0,
        slice_max_usd=150.0,
        slice_avg_usd=120.0,
        total_usd=600.0,
        buy_ratio_pct=95.0,
        price_start=price,
        price_detect=price,
        price_max=price,
        price_change_pct=0.5,
        volume_24h_usd=1_500_000.0,
        baseline_tpm=1.0,
        baseline_usd_per_min=100.0,
        confidence_score=85.0,
        slices_json=[],
    )
    return RobotSignalEvent(signal_id=77, detection=det, created_at=datetime.now(UTC))


def _make_mtx_rules() -> BitgetSpotSymbolRules:
    """Возвращает реальные биржевые правила MTXUSDT на Bitget Spot."""
    return BitgetSpotSymbolRules(
        symbol="MTXUSDT",
        base_coin="MTX",
        quote_coin="USDT",
        price_precision=4,
        quantity_precision=2,
        quote_precision=6,
        tick_size=Decimal("0.0001"),
        step_size=Decimal("0.01"),
        quote_step=Decimal("0.000001"),
        min_qty=Decimal("0.01"),
        max_qty=Decimal("900000000"),
        min_notional=Decimal("1"),
        taker_fee_rate=Decimal("0.001"),
    )


def test_bitget_v2_signature_and_credentials_priority() -> None:
    """Проверяет формулу Base64(HMAC-SHA256) подписи Bitget v2 и приоритет ключей из `.env`."""
    sig = sign_bitget_v2_request(
        timestamp_ms="1700000000000",
        method="POST",
        request_path="/api/v2/spot/trade/place-order",
        body='{"symbol":"MTXUSDT"}',
        api_secret="my_secret",
    )
    expected_msg = '1700000000000POST/api/v2/spot/trade/place-order{"symbol":"MTXUSDT"}'
    expected_sig = base64.b64encode(
        hmac.new(b"my_secret", expected_msg.encode(), hashlib.sha256).digest()
    ).decode()
    assert sig == expected_sig

    env = EnvSettings(
        bitget_api_key="env_k",
        bitget_api_secret="env_s",
        bitget_api_passphrase="env_p",
    )
    cfg = DetectorSettingsSchema(
        bitget_api_key="db_k",
        bitget_api_secret="db_s",
        bitget_api_passphrase="db_p",
    )
    assert resolve_bitget_credentials(env, cfg) == ("env_k", "env_s", "env_p", "env")

    empty_env = EnvSettings(bitget_api_key="", bitget_api_secret="", bitget_api_passphrase="")
    assert resolve_bitget_credentials(empty_env, cfg) == ("db_k", "db_s", "db_p", "db")


def test_parse_rules_and_compute_spot_order_plan() -> None:
    """Проверяет парсинг правил MTXUSDT и расчёт спотового плана с SL/TP."""
    rules_map = parse_bitget_symbol_rules(
        {
            "code": "00000",
            "data": [
                {
                    "symbol": "MTXUSDT",
                    "baseCoin": "MTX",
                    "quoteCoin": "USDT",
                    "status": "online",
                    "pricePrecision": "4",
                    "quantityPrecision": "2",
                    "quotePrecision": "6",
                    "minTradeAmount": "0",
                    "maxTradeAmount": "900000000",
                    "minTradeUSDT": "1",
                    "takerFeeRate": "0.001",
                }
            ],
        }
    )
    rules = rules_map["MTXUSDT"]
    assert rules.tick_size == Decimal("0.0001")
    assert rules.step_size == Decimal("0.01")
    assert rules.base_coin == "MTX"

    plan = compute_spot_order_plan(
        entry_price=0.1050,
        order_usdt=25.0,
        stop_loss_pct=2.0,
        take_profit_pct=5.0,
        rules=rules,
    )
    assert plan.order_usdt == Decimal("25")
    assert plan.estimated_quantity == Decimal("238.09")
    assert plan.stop_loss_price == Decimal("0.1029")
    assert plan.take_profit_price == Decimal("0.1103")

    # Слишком маленькая сумма ниже minTradeUSDT (с порогом +25%) должна бросать ValueError
    strict_rules = replace(rules, min_notional=Decimal("10"))
    with pytest.raises(ValueError, match="меньше минимума"):
        compute_spot_order_plan(
            entry_price=0.1050,
            order_usdt=5.0,
            stop_loss_pct=2.0,
            take_profit_pct=5.0,
            rules=strict_rules,
        )


async def test_bitget_client_sends_paptrading_header_in_demo_mode() -> None:
    """Проверяет, что в режиме `demo` клиент Bitget передаёт заголовок `paptrading: 1`."""
    captured_headers: dict[str, str] = {}

    async def handle_time(_request: web.Request) -> web.Response:
        return web.json_response({"code": "00000", "data": {"serverTime": "1700000000000"}})

    async def handle_assets(request: web.Request) -> web.Response:
        captured_headers.update({k.lower(): v for k, v in request.headers.items()})
        return web.json_response(
            {
                "code": "00000",
                "data": [{"coin": "USDT", "available": "150.5", "frozen": "0", "locked": "10.0"}],
            }
        )

    app = web.Application()
    app.router.add_get("/api/v2/public/time", handle_time)
    app.router.add_get("/api/v2/spot/account/assets", handle_assets)

    async with TestServer(app) as server:
        base_url = str(server.make_url("")).rstrip("/")
        client = BitgetSpotTradingClient(
            api_key="demo_key",
            api_secret="demo_secret",
            api_passphrase="demo_pass",
            mode="demo",
            base_url=base_url,
        )
        try:
            res = await client.test_connection_and_balance()
            assert res.ok is True
            assert res.available_balance_usdt == 150.5
            assert res.wallet_balance_usdt == 160.5
            assert captured_headers.get("paptrading") == "1"
            assert captured_headers.get("access-key") == "demo_key"
            assert captured_headers.get("access-passphrase") == "demo_pass"
        finally:
            await client.close()


async def test_live_spot_entry_adjusts_qty_for_fee_and_places_sl_tp() -> None:
    """Проверяет, что SL и TP ставятся на чистый спотовый баланс после вычета комиссии."""
    fake_client = AsyncMock(spec=BitgetSpotTradingClient)
    fake_client.has_credentials = True
    fake_client.fetch_ticker_price = AsyncMock(return_value=0.1050)
    fake_client.fetch_symbol_rules = AsyncMock(return_value=_make_mtx_rules())
    # До покупки баланс MTX = 0, после покупки = 190.28 (20 USDT / 0.105 = 190.476 - 0.1% комиссия)
    fake_client.fetch_asset_balance = AsyncMock(
        side_effect=[
            SpotAssetBalance(coin="MTX", available=0.0, frozen=0.0, locked=0.0),
            SpotAssetBalance(coin="MTX", available=190.2857, frozen=0.0, locked=0.0),
        ]
    )
    fake_client.place_market_buy = AsyncMock(
        return_value=SpotOrderExecutionResult(
            order_id="ord_buy_1",
            client_order_id="bg_77_entry",
            status="submitted",
            avg_price=0.0,
            executed_base_qty=0.0,
            executed_quote_usd=20.0,
        )
    )
    fake_client.fetch_order_info = AsyncMock(
        return_value=SpotOrderExecutionResult(
            order_id="ord_buy_1",
            client_order_id="bg_77_entry",
            status="filled",
            avg_price=0.1050,
            executed_base_qty=190.476,
            executed_quote_usd=20.0,
            fee_base_qty=0.190476,
        )
    )
    fake_client.place_plan_sell = AsyncMock(
        side_effect=[
            SpotOrderExecutionResult("sl_1", "bg_77_sl", "live", 0.0, 190.28, 0.0),
            SpotOrderExecutionResult("tp_1", "bg_77_tp", "live", 0.0, 190.28, 0.0),
        ]
    )

    stored: dict[int, TradePosition] = {}

    async def fake_create(_s: Any, dto: TradeCreateDTO) -> TradePosition:
        rec = TradePosition(id=1, created_at=datetime.now(UTC), **dto.model_dump())
        stored[1] = rec
        return rec

    async def fake_mark_open(_s: Any, tid: int, **kwargs: Any) -> TradePosition:
        rec = stored[tid]
        rec.status = "open"
        for k, v in kwargs.items():
            setattr(rec, k, v)
        return rec

    cfg = DetectorSettingsSchema(
        trading_enabled=True,
        trading_mode="live",
        bitget_api_key="k",
        bitget_api_secret="s",
        bitget_api_passphrase="p",
        trading_order_usdt=20.0,
        trading_stop_loss_pct=2.0,
        trading_take_profit_pct=4.0,
    )
    notifications: list[str] = []

    async def capture_notify(text: str) -> None:
        notifications.append(text)

    trader = BitgetSpotAutoTrader(
        db=_FakeDB(),  # type: ignore[arg-type]
        env=EnvSettings(bitget_api_key="", bitget_api_secret="", bitget_api_passphrase=""),
        settings=cfg,
        client_factory=lambda *_args: fake_client,
        on_trade_notify=capture_notify,
    )

    with (
        patch(
            "app.trading.trader.TradeRepository.has_open_for_symbol",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "app.trading.trader.TradeRepository.get_last_trade_time",
            new=AsyncMock(return_value=None),
        ),
        patch("app.trading.trader.TradeRepository.list_open", new=AsyncMock(return_value=[])),
        patch(
            "app.trading.trader.TradeRepository.get_daily_realized_pnl",
            new=AsyncMock(return_value=0.0),
        ),
        patch("app.trading.trader.TradeRepository.create", side_effect=fake_create),
        patch("app.trading.trader.TradeRepository.mark_open", side_effect=fake_mark_open),
    ):
        result = await trader.process_signal_entry(_make_event())

    assert result is not None
    assert result.status == "open"
    assert result.quantity == 190.28
    assert result.sl_order_id == "sl_1"
    assert result.tp_order_id == "tp_1"
    # Проверяем, что оба plan-ордера (SL и TP) выставлены ровно на 190.28 (после вычета комиссии)
    assert fake_client.place_plan_sell.call_count == 2
    for call in fake_client.place_plan_sell.call_args_list:
        assert call.kwargs["base_quantity"] == Decimal("190.28")
    assert len(notifications) == 1
    assert "SPOT BUY · MTXUSDT" in notifications[0]


async def test_emergency_market_sell_when_sl_placement_fails() -> None:
    """Проверяет аварийную рыночную продажу купленной монеты при сбое выставления Stop-Loss."""
    fake_client = AsyncMock(spec=BitgetSpotTradingClient)
    fake_client.has_credentials = True
    fake_client.fetch_ticker_price = AsyncMock(return_value=0.1050)
    fake_client.fetch_symbol_rules = AsyncMock(return_value=_make_mtx_rules())
    fake_client.fetch_asset_balance = AsyncMock(
        side_effect=[
            SpotAssetBalance(coin="MTX", available=0.0, frozen=0.0, locked=0.0),
            SpotAssetBalance(coin="MTX", available=190.28, frozen=0.0, locked=0.0),
        ]
    )
    fake_client.place_market_buy = AsyncMock(
        return_value=SpotOrderExecutionResult("buy_1", "bg_77_entry", "submitted", 0.0, 0.0, 20.0)
    )
    fake_client.fetch_order_info = AsyncMock(
        side_effect=[
            SpotOrderExecutionResult("buy_1", "bg_77_entry", "filled", 0.1050, 190.47, 20.0, 0.19),
            SpotOrderExecutionResult("sell_emg", "", "filled", 0.1045, 190.28, 19.88, 0.0),
        ]
    )
    fake_client.place_plan_sell = AsyncMock(side_effect=RuntimeError("SL rejected"))
    fake_client.place_market_sell = AsyncMock(
        return_value=SpotOrderExecutionResult("sell_emg", "", "submitted", 0.0, 190.28, 0.0)
    )

    stored: dict[int, TradePosition] = {}

    async def fake_create(_s: Any, dto: TradeCreateDTO) -> TradePosition:
        rec = TradePosition(id=2, created_at=datetime.now(UTC), **dto.model_dump())
        stored[2] = rec
        return rec

    async def fake_mark_closed(_s: Any, tid: int, **kwargs: Any) -> TradePosition:
        rec = stored[tid]
        rec.status = "closed"
        for k, v in kwargs.items():
            setattr(rec, k, v)
        return rec

    cfg = DetectorSettingsSchema(
        trading_enabled=True,
        trading_mode="live",
        bitget_api_key="k",
        bitget_api_secret="s",
        bitget_api_passphrase="p",
        trading_order_usdt=20.0,
    )
    trader = BitgetSpotAutoTrader(
        db=_FakeDB(),  # type: ignore[arg-type]
        env=EnvSettings(bitget_api_key="", bitget_api_secret="", bitget_api_passphrase=""),
        settings=cfg,
        client_factory=lambda *_args: fake_client,
    )

    with (
        patch(
            "app.trading.trader.TradeRepository.has_open_for_symbol",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "app.trading.trader.TradeRepository.get_last_trade_time",
            new=AsyncMock(return_value=None),
        ),
        patch("app.trading.trader.TradeRepository.list_open", new=AsyncMock(return_value=[])),
        patch(
            "app.trading.trader.TradeRepository.get_daily_realized_pnl",
            new=AsyncMock(return_value=0.0),
        ),
        patch("app.trading.trader.TradeRepository.create", side_effect=fake_create),
        patch("app.trading.trader.TradeRepository.mark_closed", side_effect=fake_mark_closed),
    ):
        result = await trader.process_signal_entry(_make_event())

    assert result is not None
    assert result.status == "closed"
    assert result.close_reason == "emergency_no_sl"
    fake_client.place_market_sell.assert_awaited_once()


async def test_reentry_block_skips_after_recent_loss_and_allows_when_off_or_expired() -> None:
    """Проверяет тумблер блокировки повторного входа по монете (24ч после убытка / любой сделки)."""
    fake_client = AsyncMock(spec=BitgetSpotTradingClient)
    fake_client.fetch_ticker_price = AsyncMock(return_value=0.1050)
    fake_client.fetch_symbol_rules = AsyncMock(return_value=_make_mtx_rules())

    async def fake_create(_s: Any, dto: TradeCreateDTO) -> TradePosition:
        return TradePosition(id=10, created_at=datetime.now(UTC), **dto.model_dump())

    # 1. Блокировка включена (`loss_only`, 24ч) и убыточная сделка закрылась 2 часа назад -> пропуск
    cfg_blocked = DetectorSettingsSchema(
        trading_enabled=True,
        trading_mode="paper",
        trading_reentry_block_enabled=True,
        trading_reentry_block_scope="loss_only",
        trading_reentry_block_hours=24,
    )
    trader = BitgetSpotAutoTrader(
        db=_FakeDB(),  # type: ignore[arg-type]
        env=EnvSettings(bitget_api_key="", bitget_api_secret="", bitget_api_passphrase=""),
        settings=cfg_blocked,
        client_factory=lambda *_args: fake_client,
    )
    mock_last_closed = AsyncMock(return_value=datetime.now(UTC) - timedelta(hours=2))

    with (
        patch(
            "app.trading.trader.TradeRepository.has_open_for_symbol",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "app.trading.trader.TradeRepository.get_last_closed_trade_time",
            new=mock_last_closed,
        ),
        patch("app.trading.trader.TradeRepository.create", side_effect=fake_create),
    ):
        skipped = await trader.process_signal_entry(_make_event())

    assert skipped is not None
    assert skipped.status == "skipped"
    assert skipped.close_reason == "reentry_blocked"
    assert skipped.error_message is not None
    assert "после убытка/SL" in skipped.error_message
    mock_last_closed.assert_awaited_once()
    assert mock_last_closed.call_args.kwargs["loss_only"] is True

    # 2. Если прошло больше 24 часов (`any_trade`) — вход разрешён
    trader.update_settings(
        cfg_blocked.model_copy(
            update={"trading_reentry_block_scope": "any_trade", "trading_symbol_cooldown_sec": 0}
        )
    )
    mock_old_closed = AsyncMock(return_value=datetime.now(UTC) - timedelta(hours=25))
    with (
        patch(
            "app.trading.trader.TradeRepository.has_open_for_symbol",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "app.trading.trader.TradeRepository.get_last_closed_trade_time",
            new=mock_old_closed,
        ),
        patch("app.trading.trader.TradeRepository.list_open", new=AsyncMock(return_value=[])),
        patch(
            "app.trading.trader.TradeRepository.get_daily_realized_pnl",
            new=AsyncMock(return_value=0.0),
        ),
        patch("app.trading.trader.TradeRepository.create", side_effect=fake_create),
    ):
        opened = await trader.process_signal_entry(_make_event())

    assert opened is not None
    assert opened.status == "open"
    assert mock_old_closed.call_args.kwargs["loss_only"] is False

    # 3. Если тумблер выключен — проверка блокировки не вызывается вообще
    trader.update_settings(
        cfg_blocked.model_copy(
            update={"trading_reentry_block_enabled": False, "trading_symbol_cooldown_sec": 0}
        )
    )
    mock_unused = AsyncMock(return_value=datetime.now(UTC))
    with (
        patch(
            "app.trading.trader.TradeRepository.has_open_for_symbol",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "app.trading.trader.TradeRepository.get_last_closed_trade_time",
            new=mock_unused,
        ),
        patch("app.trading.trader.TradeRepository.list_open", new=AsyncMock(return_value=[])),
        patch(
            "app.trading.trader.TradeRepository.get_daily_realized_pnl",
            new=AsyncMock(return_value=0.0),
        ),
        patch("app.trading.trader.TradeRepository.create", side_effect=fake_create),
    ):
        opened_when_off = await trader.process_signal_entry(_make_event())

    assert opened_when_off is not None
    assert opened_when_off.status == "open"
    mock_unused.assert_not_awaited()
