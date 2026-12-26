"""Пакет клиентов биржи Bitget Spot API v2 (REST и шардированный WebSocket)."""

from app.exchanges.bitget_rest import BITGET_REST_BASE_URL, BitgetSpotRestClient
from app.exchanges.bitget_ws import (
    BITGET_WS_PUBLIC_URL,
    BitgetShardConnection,
    BitgetStreamPool,
    ShardRebalancePlan,
    partition_symbols,
    plan_shard_rebalance,
)
from app.exchanges.models import (
    BITGET_INTERVAL_SECONDS,
    BITGET_KLINE_GRANULARITY_MAP,
    VALID_KLINE_INTERVALS,
    Candle,
    ExchangeAPIError,
    KlineTTLCache,
    Ticker24h,
    WsPoolMetrics,
    has_bitget_futures_contract,
    parse_bitget_candles,
    parse_bitget_futures_base_coins,
    parse_bitget_rest_fills,
    parse_bitget_spot_symbols,
    parse_bitget_tickers_24h,
    parse_bitget_trade_messages,
)

__all__ = [
    "BITGET_INTERVAL_SECONDS",
    "BITGET_KLINE_GRANULARITY_MAP",
    "BITGET_REST_BASE_URL",
    "BITGET_WS_PUBLIC_URL",
    "VALID_KLINE_INTERVALS",
    "BitgetShardConnection",
    "BitgetSpotRestClient",
    "BitgetStreamPool",
    "Candle",
    "ExchangeAPIError",
    "KlineTTLCache",
    "ShardRebalancePlan",
    "Ticker24h",
    "WsPoolMetrics",
    "has_bitget_futures_contract",
    "parse_bitget_candles",
    "parse_bitget_futures_base_coins",
    "parse_bitget_rest_fills",
    "parse_bitget_spot_symbols",
    "parse_bitget_tickers_24h",
    "parse_bitget_trade_messages",
    "partition_symbols",
    "plan_shard_rebalance",
]
