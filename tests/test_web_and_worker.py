"""Тесты веб-страниц, API свечей, Telegram-карточек и воркера Bitget Spot."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

from httpx import ASGITransport, AsyncClient

from app.core.env import EnvSettings
from app.db.models import DetectorSettingsSchema, Signal, TradePosition, WorkerHeartbeat
from app.db.repositories import SignalStats, TradeSummaryStats
from app.detector.models import DetectionResult
from app.exchanges.bitget_rest import BitgetSpotRestClient
from app.exchanges.models import Candle
from app.notifications.telegram import build_signal_inline_keyboard, format_signal_html
from app.trading.bitget_client import AccountBalanceResult
from app.web.auth import SessionManager
from app.web.main import create_app


class _StubDB:
    """Заглушка DatabaseManager для изолированных тестов FastAPI-роутов."""

    @asynccontextmanager
    async def session(self):
        yield object()

    async def dispose(self) -> None:
        return None


def _make_signal(signal_id: int = 10) -> Signal:
    """Создаёт тестовый ORM-объект Signal для проверки шаблонов и API."""
    now = datetime.now(UTC)
    now_ms = int(now.timestamp() * 1000)
    return Signal(
        id=signal_id,
        created_at=now,
        updated_at=now,
        detected_at_ms=now_ms,
        status="active",
        started_at_ms=now_ms - 25_000,
        last_hit_at_ms=now_ms,
        symbol="MTXUSDT",
        detector_mode="periodic",
        period_sec=5.0,
        period_std_sec=0.12,
        ticks_count=5,
        duration_sec=20.0,
        slice_min_usd=95.0,
        slice_max_usd=140.0,
        slice_avg_usd=115.0,
        total_usd=575.0,
        session_ticks_count=7,
        session_total_usd=820.0,
        session_buy_usd=820.0,
        session_sell_usd=40.0,
        session_buy_ratio_pct=95.3,
        session_duration_sec=30.0,
        buy_ratio_pct=96.0,
        price_start=0.104,
        price_detect=0.107,
        price_last=0.108,
        price_max=0.109,
        price_change_pct=2.88,
        session_price_change_pct=3.85,
        volume_24h_usd=1_890_000.0,
        baseline_tpm=1.2,
        baseline_usd_per_min=110.0,
        confidence_score=88.5,
        slices_json=[
            {
                "ts_ms": now_ms - 20_000,
                "side": "BUY",
                "qty": 1000.0,
                "notional_usd": 104.0,
                "vwap_price": 0.104,
                "raw_trades_count": 1,
                "is_chain_hit": True,
                "dt_prev_sec": None,
            }
        ],
        recent_slices_json=[],
        telegram_sent=True,
        telegram_error=None,
    )


def test_telegram_card_and_inline_keyboard_have_bitget_spot_no_binance() -> None:
    """Проверяет HTML-карточку и кнопки Telegram: только Bitget Spot, без упоминаний Binance."""
    det = DetectionResult(
        detected_at_ms=1_798_100_000_000,
        symbol="MTXUSDT",
        detector_mode="periodic",
        period_sec=5.1,
        period_std_sec=0.15,
        ticks_count=5,
        duration_sec=20.4,
        slice_min_usd=90.0,
        slice_max_usd=130.0,
        slice_avg_usd=110.0,
        total_usd=550.0,
        buy_ratio_pct=92.0,
        price_start=0.104,
        price_detect=0.108,
        price_change_pct=3.85,
        volume_24h_usd=1_890_000.0,
        baseline_tpm=1.1,
        baseline_usd_per_min=95.0,
        confidence_score=84.0,
    )
    html = format_signal_html(det, tz_name="Europe/Moscow")
    assert "MTXUSDT" in html
    assert "Bitget Spot" in html
    assert "Binance" not in html

    kb = build_signal_inline_keyboard(
        "MTXUSDT", signal_id=10, public_base_url="https://bot.example"
    )
    buttons = kb["inline_keyboard"]
    assert buttons[0][0]["text"] == "Bitget Spot"
    assert buttons[0][0]["url"] == "https://www.bitget.com/spot/MTXUSDT"
    assert buttons[1][0]["url"] == "https://bot.example/signals/10"


async def test_web_pages_and_candles_api_render_cleanly() -> None:
    """Проверяет рендер экранов Web UI (лента, сигнал, свечи, настройки, торговля, диагностика)."""
    env = EnvSettings(
        admin_username="admin",
        admin_password="secret_password",
        secret_key="test-secret-key-at-least-32-chars-long",
    )
    mock_bitget = AsyncMock(spec=BitgetSpotRestClient)
    mock_bitget.fetch_klines = AsyncMock(
        return_value=[
            Candle(
                open_time_ms=1_798_099_980_000,
                open=0.104,
                high=0.109,
                low=0.103,
                close=0.108,
                volume=5000.0,
                close_time_ms=1_798_100_039_999,
                quote_volume=530.0,
            )
        ]
    )

    app = create_app(env=env, db=_StubDB(), bitget_rest=mock_bitget)  # type: ignore[arg-type]
    cookie_val = SessionManager(env).create_token("admin")
    cookies = {"bitget_spot_session": cookie_val}

    sig = _make_signal(10)
    now = datetime.now(UTC)
    hb = WorkerHeartbeat(
        id=1,
        started_at=now,
        updated_at=now,
        metrics={
            "shards_active": 14,
            "shards_total": 14,
            "spot_symbols_count": 487,
            "symbols_total": 487,
            "trades_per_sec": 42.5,
            "trades_total": 12000,
            "periodic_enabled": True,
            "telegram_enabled": True,
            "trading_enabled": False,
            "trading_mode": "paper",
            "sync": {
                "bitget_spot_symbols": {
                    "status": "ok",
                    "count": 487,
                    "last_ok_at": now.isoformat(),
                },
                "bitget_tickers_24h": {
                    "status": "ok",
                    "count": 3500,
                    "last_ok_at": now.isoformat(),
                },
            },
        },
    )

    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport, base_url="http://testserver", cookies=cookies
    ) as client:
        with (
            patch(
                "app.web.routes_feed.SignalRepository.list_signals",
                new=AsyncMock(return_value=([sig], False)),
            ),
            patch(
                "app.web.routes_feed.SignalRepository.list_active",
                new=AsyncMock(return_value=[sig]),
            ),
            patch(
                "app.web.routes_feed.SignalRepository.get_latest_id", new=AsyncMock(return_value=10)
            ),
            patch("app.web.routes_feed.HeartbeatRepository.get", new=AsyncMock(return_value=hb)),
        ):
            r_feed = await client.get("/")
            assert r_feed.status_code == 200
            assert "BITGET SPOT DETECTOR" in r_feed.text
            assert "MTXUSDT" in r_feed.text
            assert "Binance" not in r_feed.text

        with (
            patch(
                "app.web.routes_signals.SignalRepository.get_by_id", new=AsyncMock(return_value=sig)
            ),
            patch(
                "app.web.routes_signals.SettingsRepository.get_settings",
                new=AsyncMock(return_value=(DetectorSettingsSchema(), now)),
            ),
            patch(
                "app.web.routes_signals.TradeRepository.get_for_signal",
                new=AsyncMock(return_value=None),
            ),
        ):
            r_sig = await client.get("/signals/10")
            assert r_sig.status_code == 200
            assert "MTXUSDT" in r_sig.text
            assert "https://www.bitget.com/spot/MTXUSDT" in r_sig.text

            r_candles = await client.get("/api/signals/10/candles?interval=1m")
            assert r_candles.status_code == 200
            body = r_candles.json()
            assert body["exchange"] == "bitget_spot"
            assert body["trade"] is None
            assert len(body["candles"]) == 1

        # Проверяем карточку сигнала и свечи с привязанной сделкой (переход из /trading)
        opened_dt = datetime.fromtimestamp(1_798_099_990, tz=UTC)
        closed_dt = datetime.fromtimestamp(1_798_100_015, tz=UTC)
        sample_trade = TradePosition(
            id=55,
            created_at=opened_dt,
            updated_at=closed_dt,
            closed_at=closed_dt,
            signal_id=10,
            symbol="MTXUSDT",
            trading_mode="live",
            side="BUY",
            status="closed",
            order_usdt=25.0,
            quantity=238.0,
            notional_usd=25.0,
            entry_price=0.105,
            mark_price=0.109,
            exit_price=0.109,
            stop_loss_price=0.1029,
            take_profit_price=0.1092,
            unrealized_pnl_usd=0.0,
            realized_pnl_usd=0.95,
            realized_pnl_pct=3.8,
            close_reason="tp_hit",
        )
        with (
            patch(
                "app.web.routes_signals.SignalRepository.get_by_id", new=AsyncMock(return_value=sig)
            ),
            patch(
                "app.web.routes_signals.SettingsRepository.get_settings",
                new=AsyncMock(return_value=(DetectorSettingsSchema(), now)),
            ),
            patch(
                "app.web.routes_signals.TradeRepository.get_for_signal",
                new=AsyncMock(return_value=sample_trade),
            ),
        ):
            r_trade_sig = await client.get("/signals/10", params={"trade_id": 55})
            assert r_trade_sig.status_code == 200
            assert "← К торговле" in r_trade_sig.text
            assert "Сделка #55" in r_trade_sig.text
            assert 'data-trade-id="55"' in r_trade_sig.text

            r_trade_candles = await client.get(
                "/api/signals/10/candles",
                params={"interval": "1m", "trade_id": 55},
            )
            assert r_trade_candles.status_code == 200
            trade_body = r_trade_candles.json()
            assert trade_body["trade"] is not None
            assert trade_body["trade"]["id"] == 55
            assert trade_body["trade"]["entry_price"] == 0.105
            marker_texts = [m["text"] for m in trade_body["markers"]]
            assert any(t.startswith("ВХОД ") for t in marker_texts)
            assert any(t.startswith("TP +$") for t in marker_texts)

        with patch(
            "app.web.routes_settings.SettingsRepository.get_settings",
            new=AsyncMock(return_value=(DetectorSettingsSchema(), now)),
        ):
            r_set = await client.get("/settings")
            assert r_set.status_code == 200
            assert "only_binance_symbols" not in r_set.text

        with (
            patch(
                "app.web.routes_trading.SettingsRepository.get_settings",
                new=AsyncMock(return_value=(DetectorSettingsSchema(), now)),
            ),
            patch(
                "app.web.routes_trading.TradeRepository.list_open", new=AsyncMock(return_value=[])
            ),
            patch(
                "app.web.routes_trading.TradeRepository.list_history",
                new=AsyncMock(return_value=[]),
            ),
            patch(
                "app.web.routes_trading.TradeRepository.get_summary_stats",
                new=AsyncMock(return_value=TradeSummaryStats()),
            ),
            patch(
                "app.web.routes_trading._test_bitget_connection",
                new=AsyncMock(
                    return_value=AccountBalanceResult(
                        ok=True,
                        mode="demo",
                        wallet_balance_usdt=1000.0,
                        available_balance_usdt=950.0,
                    )
                ),
            ),
        ):
            r_trade = await client.get("/trading")
            assert r_trade.status_code == 200
            assert "Автоторговля Bitget Spot" in r_trade.text
            assert "bitget_api_passphrase" in r_trade.text
            assert "trading_order_usdt" in r_trade.text
            assert "trading_reentry_block_enabled" in r_trade.text
            assert "trading_reentry_block_scope" in r_trade.text
            assert "trading_reentry_block_hours" in r_trade.text

            saved_holder: list[DetectorSettingsSchema] = []

            async def capture_save(
                _s: object,
                new_cfg: DetectorSettingsSchema,
            ) -> tuple[DetectorSettingsSchema, datetime]:
                saved_holder.append(new_cfg)
                return new_cfg, now

            with patch(
                "app.web.routes_trading.SettingsRepository.save_settings",
                side_effect=capture_save,
            ):
                r_save = await client.post(
                    "/trading/settings",
                    data={
                        "trading_mode": "paper",
                        "trading_order_usdt": "25",
                        "trading_reentry_block_enabled": "on",
                        "trading_reentry_block_scope": "any_trade",
                        "trading_reentry_block_hours": "24",
                    },
                )
            assert r_save.status_code == 303
            assert len(saved_holder) == 1
            assert saved_holder[0].trading_reentry_block_enabled is True
            assert saved_holder[0].trading_reentry_block_scope == "any_trade"
            assert saved_holder[0].trading_reentry_block_hours == 24

            r_test = await client.post(
                "/trading/test-connection",
                data={
                    "trading_mode": "demo",
                    "bitget_api_key": "k",
                    "bitget_api_secret": "s",
                    "bitget_api_passphrase": "p",
                },
            )
            assert r_test.status_code == 200
            assert "Bitget Spot (DEMO)" in r_test.text

        with (
            patch(
                "app.web.routes_diagnostics.HeartbeatRepository.get", new=AsyncMock(return_value=hb)
            ),
            patch(
                "app.web.routes_diagnostics.SignalRepository.get_stats",
                new=AsyncMock(return_value=SignalStats(total_signals=4, telegram_sent_count=4)),
            ),
        ):
            r_diag = await client.get("/diagnostics")
            assert r_diag.status_code == 200
            assert "WS Шарды Bitget Spot" in r_diag.text
            assert "487" in r_diag.text

        # После выхода HTMX-запрос на /partials/trading не должен редиректить на голый partial
        client.cookies.clear()
        r_htmx = await client.get("/partials/trading", headers={"HX-Request": "true"})
        assert r_htmx.status_code == 303
        assert r_htmx.headers["HX-Redirect"] == "/login?next=/trading"
