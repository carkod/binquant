"""Exit review of a choppy market, using the entry price-crossing interval.

A crossing count at the entry limit triggers the review. It never decides on its
own: a fixed take profit also needs an unarmed trail, lost momentum and a target
that is still ahead of the market. The model then judges whether that target is
reachable.
"""

import logging
from asyncio import timeout, to_thread
from time import time

from pybinbot import BotModel, Position

from agent.api.production import ProductionApi
from agent.exit.target import assessed_target
from agent.api.utils import safe_error_detail
from agent.shared.chop import (
    PRICE_CROSSING_LIMIT,
    PRICE_CROSSING_MINUTES,
    breadth_flips,
    price_crossing_count,
)
from agent.shared.market_wide import MarketWideCache
from agent.shared.models import FuturesMarketSnapshot
from agent.shared.utils import position_direction, trail_armed

logger = logging.getLogger(__name__)

# Six hours of candles for the crossing window.
BTC_CANDLE_COUNT = 6 * 60 // PRICE_CROSSING_MINUTES


async def btc_crossings(api: ProductionApi, shared: MarketWideCache) -> int | None:
    """Crossings of BTC's latest completed close. Supporting evidence only."""
    interval = PRICE_CROSSING_MINUTES * 60
    closed_at = int(time()) // interval * interval

    async def read() -> list:
        async with timeout(5):
            return await to_thread(
                api.futures_market.get_completed_klines,
                api.btc_contract,
                PRICE_CROSSING_MINUTES,
                BTC_CANDLE_COUNT,
                closed_at * 1000,
            )

    try:
        rows = await shared.get(f"btc_crossing_candles:{closed_at}", read)
        return price_crossing_count(rows, float(rows[-1][4]), time())
    except Exception as error:
        logger.warning("BTC crossing candles unavailable (%s)", type(error).__name__)
        return None


async def chop_review(
    api: ProductionApi,
    bot: BotModel,
    market: FuturesMarketSnapshot,
    evidence: dict,
    shared: MarketWideCache,
) -> dict:
    price = float(evidence["contract"]["lastTradePrice"])
    # The same candles as the 15m context: preparation resolves any fallback.
    source = market.sources.get(f"candles_{PRICE_CROSSING_MINUTES}")
    count = (
        price_crossing_count(source.data, price, time())
        if source is not None and not source.error
        else None
    )
    triggered = count is not None and count >= PRICE_CROSSING_LIMIT
    review: dict = {
        "interval_minutes": PRICE_CROSSING_MINUTES,
        "lookback_hours": 6,
        "crossings": count,
        "limit": PRICE_CROSSING_LIMIT,
        "triggered": triggered,
    }
    if not triggered:
        return review
    review["btc_crossings"] = await btc_crossings(api, shared)
    try:
        review["breadth_flips"] = breadth_flips(evidence["breadth"])
    except KeyError, TypeError, ValueError:
        review["breadth_flips"] = None

    direction = position_direction(bot.position)
    momentum = evidence["candles"].get("15", {}).get("short_momentum")
    favorable = "DOWN" if bot.position == Position.short else "UP"
    review["trail_armed"] = trail_armed(
        bot.position, bot.deal.opening_price, bot.deal.stop_loss_price
    )
    review["momentum_lost"] = momentum is not None and momentum != favorable
    if review["trail_armed"]:
        review["unavailable"] = "The trail is armed and must be kept"
    elif not review["momentum_lost"]:
        review["unavailable"] = "15m momentum still favors the position, or is unknown"
    else:
        try:
            target = await assessed_target(api, bot, evidence["exchange_position"])
        except Exception as error:
            review["unavailable"] = safe_error_detail(error)
        else:
            if (target - price) * direction <= 0:
                review["unavailable"] = (
                    "The market is already past the target; protect with the trail"
                )
            else:
                review["target_price"] = target
    return review
