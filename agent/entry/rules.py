"""Moonshot/Skyfall entry gates and trend quality over production evidence."""

from itertools import pairwise
from math import isfinite
from statistics import median
from typing import Any

from pybinbot import (
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    MarketBreadthSeries,
    Position,
    timestamp_sort_key,
)

from agent.shared.context import completed_candles
from agent.shared.analysis import FRACTAL_WING, STRUCTURE_BARS, fractal_indices
from shared.fastest_mover_strategy import FastestMoverStrategy


# Wicks above this share of total 15m candle range over three hours mean the
# market is rejecting prices rather than trending.
MAX_WICK_SHARE_3H = 0.55


def entry_eligibility_deadline(evidence: dict) -> float:
    cvd_at = timestamp_sort_key(evidence["symbol_cvd"]["updated_at"])
    if cvd_at is None:
        raise ValueError("Entry CVD observation time unavailable")
    deadlines = [
        evidence["captured_at"] + 180,
        evidence["candidate"]["snapshot_recorded_at"] + 900,
        evidence["entry_breadth"]["observed_at"] + 1200,
        cvd_at + 90,
        *(
            evidence["source_times"][source] + 180
            for source in ("contract", "book", "trades")
        ),
        evidence["liquidity"]["book"]["exchange_at"] + 180,
        evidence["liquidity"]["tape"]["newest_at"] + 180,
        evidence["candles"]["15"]["last_closed_at"] + 1020,
        evidence["candles"]["60"]["last_closed_at"] + 3720,
    ]
    if not all(isfinite(value) for value in deadlines):
        raise ValueError("Entry source times must be finite")
    return min(deadlines)


def entry_breadth(payload: dict, now: float) -> dict[str, Any]:
    series = MarketBreadthSeries.model_validate(payload)
    rows = list(zip(series.timestamp, series.advancers, series.decliners, strict=True))
    if not rows:
        raise ValueError("Market breadth unavailable")
    timed = [(timestamp_sort_key(stamp), up, down) for stamp, up, down in rows]
    if any(
        stamp is None or not isfinite(stamp) or up < 0 or down < 0
        for stamp, up, down in timed
    ):
        raise ValueError("Invalid market breadth")
    stamp, up, down = max(
        timed, key=lambda row: row[0] if row[0] is not None else float("-inf")
    )
    if stamp is None or not 0 <= now - stamp <= 20 * 60 or up + down == 0:
        raise ValueError("Market breadth is stale, future-dated or empty")
    return {
        "observed_at": stamp,
        "gainers": up,
        "losers": down,
        "side": "Falling" if down > up else "Rising" if up > down else None,
        "position": Position.short
        if down > up
        else Position.long
        if up > down
        else None,
    }


def validate_ranking(snapshot: FastestMoversSnapshot, now: float) -> None:
    if (
        snapshot.source != "kucoin_futures"
        or snapshot.recorded_at is None
        or snapshot.comparison_at is None
        or not 0
        <= now - snapshot.recorded_at.timestamp()
        < FastestMoverStrategy.MAX_SIGNAL_AGE_SECONDS
        or not 50 * 60
        <= (snapshot.recorded_at - snapshot.comparison_at).total_seconds()
        <= 70 * 60
    ):
        raise ValueError(
            "Fresh KuCoin futures ranking with a one-hour comparison required"
        )


def ranked_candidates(
    current: FastestMoversSnapshot,
    previous: FastestMoversSnapshot | None,
    history: list[dict],
    breadth: dict,
    now: float,
) -> list[dict]:
    validate_ranking(current, now)
    if previous is None:
        raise ValueError(
            "Ranking warm-up: prepare again after the next distinct snapshot"
        )
    if (
        previous.source != current.source
        or previous.recorded_at is None
        or previous.comparison_at is None
        or current.recorded_at is None
        or not 0
        < (current.recorded_at - previous.recorded_at).total_seconds()
        <= FastestMoverStrategy.MAX_SNAPSHOT_GAP_SECONDS
        or not 50 * 60
        <= (previous.recorded_at - previous.comparison_at).total_seconds()
        <= 70 * 60
    ):
        raise ValueError("A continuous previous fastest-mover snapshot is required")
    rankings = [GainersLosersSnapshot.model_validate(row) for row in history]
    rankings = [row for row in rankings if row.source == "kucoin_futures"]
    timed = [(timestamp_sort_key(row.recorded_at), row) for row in rankings]
    if not timed or any(stamp is None or not isfinite(stamp) for stamp, _ in timed):
        raise ValueError("Established leader ranking unavailable or invalid")
    stamp, ranking = max(
        timed, key=lambda row: row[0] if row[0] is not None else float("-inf")
    )
    if (
        stamp is None
        or not 0 <= now - stamp <= FastestMoverStrategy.MAX_LEADER_RANKING_AGE_SECONDS
    ):
        raise ValueError("Established leader ranking is stale or future-dated")
    candidates = []
    # Breadth determines assessment order, not an exclusive trade direction.
    positions = (
        (Position.short, Position.long)
        if breadth["position"] == Position.short
        else (Position.long, Position.short)
    )
    for position in positions:
        short = position == Position.short
        movers = current.losers if short else current.gainers
        old_movers = previous.losers if short else previous.gainers
        old_members = {
            row.symbol for row in old_movers[: FastestMoverStrategy.RANK_LIMIT]
        }
        leaders = {
            row.symbol: rank
            for rank, row in enumerate(
                ranking.top_losers if short else ranking.top_gainers, 1
            )
        }
        direction = -1 if short else 1
        for rank, mover in enumerate(movers[: FastestMoverStrategy.RANK_LIMIT], 1):
            soft_gates = []
            if mover.symbol in old_members:
                soft_gates.append("Already in the previous top five")
            if (
                not isfinite(mover.price_change_1h_percent)
                or mover.price_change_1h_percent * direction <= 0
                or mover.price_change_3h_percent is None
                or not isfinite(mover.price_change_3h_percent)
                or mover.price_change_3h_percent * direction
                <= FastestMoverStrategy.MIN_CHANGE_3H_PCT
            ):
                soft_gates.append(
                    "Aligned 1h move and strictly greater than 3% 3h move required"
                )
            candidates.append(
                {
                    "symbol": mover.symbol,
                    "position": position,
                    "strategy": "skyfall" if short else "moonshot",
                    "side": "Falling" if short else "Rising",
                    "breadth_alignment": "neutral"
                    if breadth["position"] is None
                    else ("aligned" if position == breadth["position"] else "opposed"),
                    "rank": rank,
                    "snapshot_recorded_at": current.recorded_at.timestamp(),
                    "comparison_at": current.comparison_at.timestamp()
                    if current.comparison_at
                    else None,
                    "previous_snapshot_recorded_at": previous.recorded_at.timestamp(),
                    "leader_ranking_recorded_at": stamp,
                    "leader_rank": leaders.get(mover.symbol),
                    "mover": mover.model_dump(mode="json"),
                    "soft_gates": soft_gates,
                }
            )
    return candidates


def entry_structure(raw: list, position: Position, now: float) -> dict | None:
    """Confirm an unbroken directional swing using two closed bars on each side.

    Scale minimum swing separation to recent range instead of requiring a 5%
    price move between troughs/peaks, which excludes orderly early trends.
    """
    rows = completed_candles(raw, 15, now)[-STRUCTURE_BARS:]
    if (
        len(rows) < STRUCTURE_BARS
        or not 0 <= now - (rows[-1][0] / 1000 + 900) <= 1020
        or any(right[0] - left[0] != 900_000 for left, right in pairwise(rows))
        or any(
            min(row[1:5]) <= 0
            or row[2] < max(row[1], row[3], row[4])
            or row[3] > min(row[1], row[4])
            for row in rows
        )
    ):
        return None
    short = position == Position.short
    direction = -1 if short else 1
    values = [row[2 if short else 3] for row in rows]
    swings = fractal_indices(values, highs=short)
    if len(swings) < 2:
        return None
    first, second = swings[-2:]
    typical_range = median(row[2] - row[3] for row in rows[-13:])
    separation = (values[second] - values[first]) * direction
    if (
        typical_range <= 0
        or separation <= typical_range * 0.25
        or any(
            (value - values[second]) * direction <= 0 for value in values[second + 1 :]
        )
        or (rows[-1][4] - values[second]) * direction <= 0
    ):
        return None
    return {
        "pattern": "lower_high" if short else "higher_low",
        "first_swing_price": values[first],
        "second_swing_price": values[second],
        "first_swing_at": rows[first][0] / 1000,
        "second_swing_at": rows[second][0] / 1000,
        "confirmed_at": rows[second + FRACTAL_WING][0] / 1000 + 900,
        "separation_vs_median_range": separation / typical_range,
    }


def trend_quality(candles: dict, position: Position, now: float) -> dict:
    """Reject chop, large wicks and unstable candle ranges; keep metrics for the agent."""
    primary = candles.get("15")
    hourly = candles.get("60")
    reasons = []
    if not primary or not hourly:
        return {"blockers": ["15m and 1h trend evidence required"]}
    rows = primary["recent_candles"][-13:]
    if len(rows) < 13:
        return {"blockers": ["At least 13 completed 15m candles required"]}
    if any(right[0] - left[0] != 900_000 for left, right in pairwise(rows)):
        return {
            "blockers": [
                "13 consecutive completed 15m candles are required for the three-hour trend"
            ]
        }
    if (
        hourly["bars"] < 100
        or hourly["recent_coverage"] < 0.9
        or not 0 <= now - hourly["last_closed_at"] <= 3720
    ):
        reasons.append("Fresh, sufficiently complete hourly trend required")
    moves = [right[4] - left[4] for left, right in pairwise(rows)]
    gross = sum(abs(move) for move in moves)
    direction = -1 if position == Position.short else 1
    efficiency = sum(moves) * direction / gross if gross else 0.0
    # The first close anchors the 12 returns; its candle precedes the 3h window.
    range_rows = rows[1:]
    ranges = [row[2] - row[3] for row in range_rows]
    typical = median(ranges)
    largest_share = max(abs(move) for move in moves) / gross if gross else 0.0
    range_expansion = max(ranges) / typical if typical else None
    total_range = sum(ranges)
    wick_share = (
        1 - sum(abs(row[4] - row[1]) for row in range_rows) / total_range
        if total_range
        else 1.0
    )
    expected = "DOWN" if position == Position.short else "UP"
    if primary["regime"]["directional"] not in {expected, "NONE"} or efficiency < 0.35:
        reasons.append("Choppy or unconfirmed directional 15m trend")
    if hourly["regime"]["directional"] not in {expected, "NONE"}:
        reasons.append("Hourly trend opposes the entry")
    if range_expansion is None or range_expansion > 3:
        reasons.append("Unstable move: a candle range exceeds three times the median")
    if wick_share > MAX_WICK_SHARE_3H:
        reasons.append(
            f"Choppy large-wick candles: wicks exceed {MAX_WICK_SHARE_3H:.0%} of 3h candle range"
        )
    return {
        "directional_efficiency_3h": efficiency,
        "largest_move_share_3h": largest_share,
        "max_range_vs_median_3h": range_expansion,
        "wick_share_3h": wick_share,
        "microregime_directional": primary["regime"]["directional"],
        "microregime_oscillation_intensity": primary["regime"]["oscillation_intensity"],
        "macroregime_directional": hourly["regime"]["directional"],
        "macroregime_oscillation_intensity": hourly["regime"]["oscillation_intensity"],
        "blockers": reasons,
    }


def momentum_matches_any_timeframe(candles: dict, position: Position) -> bool:
    expected = "UP" if position == Position.long else "DOWN"
    return any(
        candles.get(str(minutes), {}).get("regime", {}).get("directional") == expected
        for minutes in (3, 5, 15, 60)
    )
