"""Confirmed and intact swing candidates for entry and exit stops."""

from collections.abc import Iterable
from itertools import pairwise

from pybinbot import Position

from agent.shared.analysis import FRACTAL_WING, STRUCTURE_BARS, fractal_indices
from agent.shared.utils import position_direction

STOP_TIMEFRAMES = (3, 5, 15)
ENTRY_STOP_TIMEFRAMES = (*STOP_TIMEFRAMES, 30)
MAX_STOP_ANCHORS = 8
ENTRY_STOP_RANGE_BARS = 5


def stop_invalidation_closes(evidence: dict) -> Iterable[tuple[int, int, float]]:
    """Yield the timeframe, close time in milliseconds and price for stop checks."""
    for interval, context in evidence["candles"].items():
        minutes = int(interval)
        for row in context.get("recent_candles", ()):
            yield minutes, row[0] + minutes * 60_000, row[4]
    for interval, closes in evidence.get("fallback_stop_closes", {}).items():
        for closed_at, price in closes:
            yield int(interval), closed_at, price


def stop_anchors(
    evidence: dict,
    position: Position,
    *,
    intervals: Iterable[int] = STOP_TIMEFRAMES,
    range_intervals: Iterable[int] = (),
) -> dict:
    """List intact wicks newest first, leaving volatility buffers to the model."""
    candles = evidence["candles"]
    direction = position_direction(position)
    wick_index = 3 if direction > 0 else 2
    closes = list(stop_invalidation_closes(evidence))
    anchors = {}
    swing_intervals = set(intervals)
    range_intervals = set(range_intervals)
    for minutes in sorted(swing_intervals | range_intervals):
        context = candles.get(str(minutes))
        if context is None:
            continue
        interval_ms = minutes * 60_000
        rows = context["recent_candles"][-STRUCTURE_BARS:]
        wicks = [row[wick_index] for row in rows]
        intact = []
        pivots = (
            fractal_indices(wicks, highs=direction < 0)
            if minutes in swing_intervals
            else []
        )
        for index in reversed(pivots):
            # The pivot and subsequent closes must come from a continuous series.
            history = rows[index - FRACTAL_WING :]
            if any(
                right[0] - left[0] != interval_ms for left, right in pairwise(history)
            ):
                continue
            opened_at = rows[index][0]
            anchor_closed_at = opened_at + interval_ms
            price = wicks[index]
            if any(
                closed_at > anchor_closed_at and (close - price) * direction < 0
                for _, closed_at, close in closes
            ):
                continue
            intact.append({"open_time": opened_at, "price": price})
            if len(intact) == MAX_STOP_ANCHORS:
                break
        if minutes in range_intervals and len(rows) >= ENTRY_STOP_RANGE_BARS:
            recent = rows[-ENTRY_STOP_RANGE_BARS:]
            if all(
                right[0] - left[0] == interval_ms for left, right in pairwise(recent)
            ):
                extreme = min(
                    reversed(recent), key=lambda row: row[wick_index] * direction
                )
                opened_at, price = extreme[0], extreme[wick_index]
                if not any(
                    closed_at > opened_at + interval_ms
                    and (close - price) * direction < 0
                    for _, closed_at, close in closes
                ) and all(anchor["open_time"] != opened_at for anchor in intact):
                    intact.append(
                        {"open_time": opened_at, "price": price, "range_fallback": True}
                    )
        anchors[str(minutes)] = intact
    return anchors
