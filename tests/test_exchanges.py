"""Тесты парсеров, REST-клиента и WebSocket-пула Bitget Spot API v2."""

from aiohttp import web
from aiohttp.test_utils import TestServer

from app.exchanges.bitget_rest import BitgetSpotRestClient
from app.exchanges.bitget_ws import BitgetShardConnection, partition_symbols, plan_shard_rebalance
from app.exchanges.models import (
    parse_bitget_candles,
    parse_bitget_rest_fills,
    parse_bitget_spot_symbols,
    parse_bitget_tickers_24h,
    parse_bitget_trade_messages,
)


def test_parse_bitget_spot_symbols_excludes_tokenized_stocks() -> None:
    """Проверяет фильтрацию онлайн USDT-пар и отсечение r*-акций из зоны areaSymbol=yes."""
    payload = {
        "code": "00000",
        "msg": "success",
        "data": [
            {
                "symbol": "MTXUSDT",
                "baseCoin": "MTX",
                "quoteCoin": "USDT",
                "status": "online",
                "areaSymbol": "no",
            },
            {
                "symbol": "RMTXUSDT",
                "baseCoin": "rMTX",
                "quoteCoin": "USDT",
                "status": "online",
                "areaSymbol": "yes",
            },
            {
                "symbol": "PIUSDT",
                "baseCoin": "PI",
                "quoteCoin": "USDT",
                "status": "online",
                "areaSymbol": "yes",
            },
            {
                "symbol": "ETHBTC",
                "baseCoin": "ETH",
                "quoteCoin": "BTC",
                "status": "online",
                "areaSymbol": "no",
            },
            {
                "symbol": "OLDUSDT",
                "baseCoin": "OLD",
                "quoteCoin": "USDT",
                "status": "offline",
                "areaSymbol": "no",
            },
        ],
    }

    symbols = parse_bitget_spot_symbols(payload)
    assert symbols == ["MTXUSDT", "PIUSDT"]

    all_symbols = parse_bitget_spot_symbols(payload, exclude_tokenized_stocks=False)
    assert all_symbols == ["MTXUSDT", "PIUSDT", "RMTXUSDT"]


def test_parse_bitget_tickers_and_candles() -> None:
    """Проверяет парсинг 24h тикеров (change24h -> %) и OHLCV-свечей Bitget Spot."""
    tickers_payload = {
        "code": "00000",
        "data": [
            {
                "symbol": "MTXUSDT",
                "lastPr": "0.1078",
                "usdtVolume": "1893682.23",
                "change24h": "0.03158",
            }
        ],
    }
    tickers = parse_bitget_tickers_24h(tickers_payload)
    assert "MTXUSDT" in tickers
    assert tickers["MTXUSDT"].last_price == 0.1078
    assert tickers["MTXUSDT"].quote_volume_usd == 1893682.23
    assert abs(tickers["MTXUSDT"].price_change_pct - 3.158) < 1e-6

    candles_payload = {
        "code": "00000",
        "data": [
            ["1798107060000", "0.105", "0.1063", "0.105", "0.1063", "102.03", "10.84", "10.84"],
            ["1798107000000", "0.1046", "0.105", "0.1045", "0.105", "2874.91", "300.45", "300.45"],
        ],
    }
    candles = parse_bitget_candles(candles_payload, interval_sec=60)
    assert len(candles) == 2
    assert candles[0].open_time_ms == 1798107000000
    assert candles[0].close_time_ms == 1798107059999
    assert candles[0].quote_volume == 300.45
    assert candles[1].open_time_ms == 1798107060000


def test_parse_bitget_ws_trade_messages_and_rest_fills() -> None:
    """Проверяет игнорирование snapshot и корректное направление buy/sell в update-фреймах."""
    snapshot_frame = {
        "action": "snapshot",
        "arg": {"instType": "SPOT", "channel": "trade", "instId": "MTXUSDT"},
        "data": [
            {"ts": "1798107000000", "price": "0.1", "size": "10", "side": "buy", "tradeId": "1"}
        ],
    }
    assert parse_bitget_trade_messages(snapshot_frame) == []
    assert len(parse_bitget_trade_messages(snapshot_frame, include_snapshots=True)) == 1

    update_frame = {
        "action": "update",
        "arg": {"instType": "SPOT", "channel": "trade", "instId": "MTXUSDT"},
        "data": [
            {
                "ts": "1798107289162",
                "price": "0.1078",
                "size": "21.52",
                "side": "buy",
                "tradeId": "20",
            },
            {
                "ts": "1798107289100",
                "price": "0.1070",
                "size": "10.0",
                "side": "sell",
                "tradeId": "10",
            },
        ],
    }
    trades = parse_bitget_trade_messages(update_frame)
    assert len(trades) == 2
    assert trades[0].side == "SELL"
    assert trades[0].is_buyer_maker is True
    assert trades[1].side == "BUY"
    assert trades[1].is_buyer_maker is False
    assert trades[1].symbol == "MTXUSDT"

    rest_fills = parse_bitget_rest_fills(
        {
            "code": "00000",
            "data": [
                {
                    "symbol": "MTXUSDT",
                    "tradeId": "2",
                    "side": "buy",
                    "price": "0.1078",
                    "size": "50",
                    "ts": "1798107290000",
                }
            ],
        }
    )
    assert len(rest_fills) == 1
    assert rest_fills[0].side == "BUY"


async def test_bitget_rest_client_endpoints_and_cache() -> None:
    """Проверяет работу BitgetSpotRestClient с локальным aiohttp TestServer и кэшем свечей."""
    candle_hits = 0

    async def handle_symbols(_request: web.Request) -> web.Response:
        return web.json_response(
            {
                "code": "00000",
                "data": [
                    {
                        "symbol": "MTXUSDT",
                        "baseCoin": "MTX",
                        "quoteCoin": "USDT",
                        "status": "online",
                        "areaSymbol": "no",
                    }
                ],
            }
        )

    async def handle_candles(request: web.Request) -> web.Response:
        nonlocal candle_hits
        candle_hits += 1
        assert request.query["symbol"] == "MTXUSDT"
        assert request.query["granularity"] == "5min"
        return web.json_response(
            {
                "code": "00000",
                "data": [["1798107000000", "0.10", "0.11", "0.09", "0.105", "1000", "105", "105"]],
            }
        )

    app = web.Application()
    app.router.add_get("/api/v2/spot/public/symbols", handle_symbols)
    app.router.add_get("/api/v2/spot/market/candles", handle_candles)

    async with TestServer(app) as server:
        base_url = str(server.make_url("")).rstrip("/")
        async with BitgetSpotRestClient(base_url=base_url) as client:
            symbols = await client.fetch_spot_symbols()
            assert symbols == ["MTXUSDT"]

            c1 = await client.fetch_klines("MTXUSDT", interval="5m", limit=10)
            c2 = await client.fetch_klines("MTXUSDT", interval="5m", limit=10)
            assert len(c1) == 1 and len(c2) == 1
            assert candle_hits == 1


async def test_bitget_shard_handles_pong_and_subscribe_payload() -> None:
    """Проверяет формат подписки Bitget v2 и обработку текстового фрейма `pong` без ошибок."""
    received = []
    shard = BitgetShardConnection(
        shard_id=1,
        symbols=("MTXUSDT", "BTCUSDT"),
        on_trade=received.append,
    )
    payload = shard.build_subscribe_payload()
    assert payload == {
        "op": "subscribe",
        "args": [
            {"instType": "SPOT", "channel": "trade", "instId": "MTXUSDT"},
            {"instType": "SPOT", "channel": "trade", "instId": "BTCUSDT"},
        ],
    }

    await shard._handle_raw_message("pong")
    assert shard.parse_errors == 0

    await shard._handle_raw_message(
        '{"action":"update","arg":{"instType":"SPOT","channel":"trade","instId":"MTXUSDT"},'
        '"data":[{"ts":"1798107289162","price":"0.11","size":"100","side":"buy","tradeId":"9"}]}'
    )
    assert len(received) == 1
    assert received[0].symbol == "MTXUSDT"
    assert shard.trades_received == 1

    groups = partition_symbols(["MTXUSDT", "BTCUSDT", "ETHUSDT"], shard_size=2)
    assert groups == [("BTCUSDT", "ETHUSDT"), ("MTXUSDT",)]

    plan = plan_shard_rebalance({1: ("BTCUSDT", "ETHUSDT")}, ["BTCUSDT", "MTXUSDT"], shard_size=2)
    assert plan.added_symbols == frozenset({"MTXUSDT"})
    assert plan.removed_symbols == frozenset({"ETHUSDT"})
