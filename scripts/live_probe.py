"""Живая проверка публичного REST и WebSocket API Bitget Spot (включая MTXUSDT)."""

import asyncio
import sys

from app.detector.models import RawTrade
from app.exchanges.bitget_rest import BitgetSpotRestClient
from app.exchanges.bitget_ws import BitgetStreamPool


async def main() -> None:
    """Проверяет список спотовых пар, 24h тикеры, свечи и живой WS-поток Bitget Spot."""
    target_symbol = sys.argv[1].upper() if len(sys.argv) > 1 else "MTXUSDT"

    async with BitgetSpotRestClient() as rest:
        symbols = await rest.fetch_spot_symbols()
        tickers = await rest.fetch_tickers_24h()
        candles = await rest.fetch_klines(target_symbol, interval="1m", limit=10)
        fills = await rest.fetch_recent_fills(target_symbol, limit=15)

    ticker = tickers.get(target_symbol)
    print(f"Bitget Spot активных крипто-пар (USDT): {len(symbols)}")
    print(f"Всего тикеров загружено: {len(tickers)}")
    print(f"{target_symbol} в списке пар: {target_symbol in symbols}")
    if ticker is not None:
        print(
            f"{target_symbol} тикер: цена=${ticker.last_price:g}, "
            f"24h объём=${ticker.quote_volume_usd:,.2f}, изм. 24h={ticker.price_change_pct:+.2f}%"
        )
    print(f"{target_symbol} свечей 1m получено: {len(candles)}")
    print(f"{target_symbol} последних сделок (REST fills): {len(fills)}")
    for item in fills[-5:]:
        print(
            f"  fill ts={item.ts_ms} side={item.side:<4} "
            f"price={item.price:g} qty={item.qty:g} usd=${item.notional_usd:.2f}"
        )

    received: list[RawTrade] = []

    def _on_trade(trade: RawTrade) -> None:
        received.append(trade)

    pool = BitgetStreamPool(on_trade=_on_trade, shard_size=10, stagger_delay_sec=0.1)
    await pool.start(["BTCUSDT", target_symbol])
    await asyncio.sleep(4.0)
    metrics = pool.get_metrics()
    await pool.stop()

    print(
        f"WS тест (4с): активных шардов={metrics.shards_active}/{metrics.shards_total}, "
        f"сделок={metrics.trades_total} ({metrics.trades_per_sec:.1f}/с), "
        f"ошибок парсинга={metrics.parse_errors_total}"
    )


if __name__ == "__main__":
    asyncio.run(main())
