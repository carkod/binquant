"""Confirmed and intact swing candidates for entry and exit stops."""

from collections.abc import Iterable
from itertools import pairwise

from pybinbot import Position

from agent.shared.analysis import FRACTAL_WING, STRUCTURE_BARS, fractal_indices
from agent.shared.utils import position_direction

STOP_TIMEFRAMES = (3, 5, 15)
MAX_STOP_ANCHORS = 8


def stop_anchors(
    evidence: dict,
    position: Position,
    *,
    intervals: Iterable[int] = STOP_TIMEFRAMES,
) -> dict:
    """List intact wicks newest first, leaving volatility buffers to the model."""
    candles = evidence["candles"]
    direction = position_direction(position)
    wick_index = 3 if direction > 0 else 2
    closes = [
        (row[0] + int(interval) * 60_000, row[4])
        for interval, context in candles.items()
        for row in context.get("recent_candles", ())
    ]
    anchors = {}
    for minutes in intervals:
        context = candles.get(str(minutes))
        if context is None:
            continue
        interval_ms = minutes * 60_000
        rows = context["recent_candles"][-STRUCTURE_BARS:]
        wicks = [row[wick_index] for row in rows]
        intact = []
        for index in reversed(fractal_indices(wicks, highs=direction < 0)):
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
                for closed_at, close in closes
            ):
                continue
            intact.append({"open_time": opened_at, "price": price})
            if len(intact) == MAX_STOP_ANCHORS:
                break
        anchors[str(minutes)] = intact
    return anchors
