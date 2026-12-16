import pytest
from pybinbot import Position

from agent.shared.stop_anchors import stop_anchors
from agent.shared.analysis import structure


def candle_series(minutes, highs, closes):
    step = minutes * 60_000
    return [
        [i * step, close, high, close - 1, close, 100]
        for i, (high, close) in enumerate(zip(highs, closes, strict=True))
    ]


def snapshot(rows):
    return {"recent_candles": rows, "structure": structure(rows, "short")}


def test_confirmed_3m_swing_survives_wick_only_break_and_precedes_5m():
    rows = candle_series(
        3, [95, 96, 100, 97, 98, 101, 98], [94, 95, 97, 95, 95, 99, 96]
    )
    longer = candle_series(5, [101, 102, 105, 103, 101], [98, 99, 99, 99, 98])
    candles = {"5": snapshot(longer), "3": snapshot(rows)}

    anchors = stop_anchors({"candles": candles}, Position.short)

    assert list(anchors) == ["3", "5"]
    assert anchors["3"] == [{"open_time": 360_000, "price": 100}]
    assert anchors["5"] == [{"open_time": 600_000, "price": 105}]


@pytest.mark.parametrize("issue", ["gap", "later_close", "other_timeframe_close"])
def test_incomplete_or_broken_3m_swing_leaves_5m_fallback(issue):
    rows = candle_series(3, [95, 96, 100, 97, 98, 101], [94, 95, 97, 95, 95, 99])
    longer = candle_series(5, [101, 102, 105, 103, 101], [98, 99, 99, 99, 98])
    if issue == "gap":
        rows[-1][0] += 180_000
    elif issue == "later_close":
        rows[-1][4] = 100.5
    else:
        longer[-1][4] = 100.5
    candles = {"3": snapshot(rows), "5": snapshot(longer)}

    anchors = stop_anchors({"candles": candles}, Position.short)

    assert anchors["3"] == []
    assert anchors["5"][0]["price"] == 105


def test_overlapping_15m_candle_can_close_through_a_confirmed_3m_anchor():
    shorter = candle_series(3, [98, 99, 100, 99, 99], [97, 98, 98, 98, 98])
    longer = candle_series(15, [101], [100.5])
    candles = {"3": snapshot(shorter), "15": snapshot(longer)}

    assert stop_anchors({"candles": candles}, Position.short)["3"] == []


def test_broken_newer_swings_do_not_crowd_out_an_older_intact_swing():
    highs = [99.5] * 40
    highs[2] = 101
    for index in range(6, 35, 4):
        highs[index] = 100
    highs[-1] = 100.6
    rows = candle_series(3, highs, [99] * 39 + [100.5])
    candles = {"3": snapshot(rows)}

    assert stop_anchors({"candles": candles}, Position.short)["3"] == [
        {"open_time": 360_000, "price": 101}
    ]


@pytest.mark.parametrize("gap", [False, True])
def test_entry_range_fallback_uses_only_consecutive_30m_candles(gap):
    rows = candle_series(30, [100, 101, 102, 103, 104], [98, 99, 100, 101, 102])
    if gap:
        rows[-1][0] += 1_800_000

    anchors = stop_anchors(
        {"candles": {"30": snapshot(rows)}},
        Position.short,
        intervals=(30,),
        include_range_fallback=True,
    )

    assert anchors["30"] == (
        [] if gap else [{"open_time": 7_200_000, "price": 104, "range_fallback": True}]
    )
