"""Hyperliquid market data and market rules shared across the pipeline."""

from functools import lru_cache

from pybinbot import (
    ExchangeId,
    HyperliquidFuturesPublic,
    KucoinFutures,
    SymbolModel,
)

FuturesMarket = KucoinFutures | HyperliquidFuturesPublic

FIFTEEN_MINUTES_MS = 15 * 60 * 1000
# The `source` that market data carries for each exchange binbot trades on.
KUCOIN_FUTURES_SOURCE = "kucoin_futures"
HYPERLIQUID_FUTURES_SOURCE = "hyperliquid_futures"
FUTURES_SOURCES = (KUCOIN_FUTURES_SOURCE, HYPERLIQUID_FUTURES_SOURCE)


def mover_source(exchange: ExchangeId) -> str:
    """The `source` a mover snapshot must carry to describe this exchange."""
    if exchange == ExchangeId.HYPERLIQUID:
        return HYPERLIQUID_FUTURES_SOURCE
    return KUCOIN_FUTURES_SOURCE


@lru_cache(maxsize=1)
def hyperliquid_market() -> HyperliquidFuturesPublic:
    """The one Hyperliquid client of this process.

    Hyperliquid limits requests per IP address and the client keeps that
    budget itself, so a second client would spend it twice. It reads public
    data only and never loads the signing stack, which enables the GIL.
    """
    return HyperliquidFuturesPublic()


def is_hip3(symbol: SymbolModel) -> bool:
    """A builder-deployed (HIP-3) market, which Hyperliquid names dex:coin."""
    return symbol.exchange_id == ExchangeId.HYPERLIQUID and ":" in symbol.symbol


def cap_leverage(leverage: int, symbol: SymbolModel) -> int:
    """Never ask for more than the exchange allows on this symbol. KuCoin
    symbols carry no limit here, so theirs pass unchanged."""
    if symbol.max_leverage is None:
        return leverage
    return min(leverage, symbol.max_leverage)


def merge_candles(cached: list[list], fresh: list[list], limit: int) -> list[list]:
    """The newest `limit` candles, a fresh row replacing its older copy."""
    rows = {int(row[0]): row for row in cached}
    rows.update((int(row[0]), row) for row in fresh)
    return [rows[key] for key in sorted(rows)][-limit:]


def fifteen_minute_candles(candles_5m: list[list]) -> list[list]:
    """Aggregate 5m rows into the 15m candles they belong to, oldest first."""
    buckets: dict[int, list[list]] = {}
    for row in candles_5m:
        open_time = int(row[0]) // FIFTEEN_MINUTES_MS * FIFTEEN_MINUTES_MS
        buckets.setdefault(open_time, []).append(row)
    return [
        [
            open_time,
            rows[0][1],
            max(row[2] for row in rows),
            min(row[3] for row in rows),
            rows[-1][4],
            sum(row[5] for row in rows),
            open_time + FIFTEEN_MINUTES_MS - 1,
        ]
        for open_time, rows in sorted(buckets.items())
    ]
