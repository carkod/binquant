"""Choppy-market measures shared by entry gates and exit reviews."""

from itertools import pairwise

from pandas import DataFrame
from pybinbot.strategy.price_crossings import price_crossings_six_hours

from pybinbot import MarketBreadthSeries, timestamp_sort_key

from agent.shared.context import completed_candles

PRICE_CROSSING_LIMIT = 4
PRICE_CROSSING_MINUTES = 15


def price_crossing_count(raw_candles: list, price: float, now: float) -> int | None:
    """Six-hour crossings of `price` by completed 15m candles; None when unknown."""
    minutes = PRICE_CROSSING_MINUTES
    try:
        rows = completed_candles(raw_candles, minutes, now)
        frame = DataFrame(
            rows, columns=["open_time", "open", "high", "low", "close", "volume"]
        )
        frame["close_time"] = frame["open_time"] + minutes * 60_000 - 1
        return price_crossings_six_hours(
            frame, price, now_ms=now * 1000, interval_ms=minutes * 60_000
        )
    except TypeError, ValueError, OverflowError:
        return None


def has_crossing_window(raw_candles: list, now: float) -> bool:
    """Whether six complete hours through the latest 15m close are present."""
    # Completeness of the history does not depend on the reference price.
    return price_crossing_count(raw_candles, 1.0, now) is not None


def breadth_flips(payload: dict) -> dict:
    """Count changes of leadership between advancers and decliners.

    Ties keep the previous side. The covered hours are reported because the
    series can be shorter than the price-crossing window.
    """
    series = MarketBreadthSeries.model_validate(payload)
    rows = sorted(
        (stamp, up - down)
        for text, up, down in zip(
            series.timestamp, series.advancers, series.decliners, strict=True
        )
        if (stamp := timestamp_sort_key(text)) is not None
    )
    sides = [balance > 0 for _, balance in rows if balance]
    return {
        "flips": sum(left != right for left, right in pairwise(sides)),
        "samples": len(rows),
        "hours": (rows[-1][0] - rows[0][0]) / 3600 if rows else 0,
    }
