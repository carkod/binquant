"""Confirmed and intact swing candidates for emergency stop reviews."""

from itertools import pairwise

from pybinbot import Position

from agent.shared.analysis import FRACTAL_WING
from agent.shared.utils import position_direction

STOP_TIMEFRAMES = (3, 5, 15)


def stop_anchors(evidence: dict, position: Position) -> dict:
    """List intact wicks newest first, leaving volatility buffers to the model."""
    candles = evidence["candles"]
    direction = position_direction(position)
    swings_key = "confirmed_lows" if direction > 0 else "confirmed_highs"
    anchors = {}
    for minutes in STOP_TIMEFRAMES:
        context = candles.get(str(minutes))
        if context is None:
            continue
        interval_ms = minutes * 60_000
        rows = context["recent_candles"]
        indices = {row[0]: index for index, row in enumerate(rows)}
        intact = []
        for swing in reversed(context["structure"][swings_key]):
            opened_at = swing["open_time"]
            index = indices[opened_at]
            # The pivot and subsequent closes must come from a continuous series.
            history = rows[index - FRACTAL_WING :]
            if index < FRACTAL_WING or any(
                right[0] - left[0] != interval_ms for left, right in pairwise(history)
            ):
                continue
            anchor_closed_at = opened_at + interval_ms
            price = swing["price"]
            if any(
                row[0] >= anchor_closed_at and (row[4] - price) * direction < 0
                for other in candles.values()
                for row in other["recent_candles"]
            ):
                continue
            intact.append(swing)
        anchors[str(minutes)] = intact
    return anchors
