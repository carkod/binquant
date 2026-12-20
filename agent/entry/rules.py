"""Moonshot/Skyfall entry gates and trend quality over production evidence."""

from datetime import UTC, date, datetime
from dataclasses import dataclass
from itertools import pairwise
from math import inf, isclose, isfinite
from statistics import median
from typing import Any

from pandas import DataFrame
from pybinbot.models.fastest_movers import FastestMoverEntry
from pybinbot.strategy.price_crossings import price_crossings_six_hours

from pybinbot import (
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    MarketBreadthSeries,
    Position,
    coerce_number,
    timestamp_sort_key,
)

from agent.api.constants import ENTRY_EXCHANGE_MAX_AGE_SECONDS
from agent.shared.context import completed_candles
from agent.shared.models import MarketObservation
from agent.shared.analysis import FRACTAL_WING, STRUCTURE_BARS, fractal_indices
from agent.entry.decisions import EntryDecision
from shared.fastest_mover_strategy import FastestMoverStrategy
from agent.shared.stop_anchors import stop_invalidation_closes
from agent.shared.utils import position_direction


# Wicks above this share of total short-interval candle range over one hour mean the
# market is rejecting prices rather than trending.
MAX_WICK_SHARE_1H = 0.55

ENTRY_SPREAD_REWARD_MAX_BPS = 25
ENTRY_SIDE_DEPTH_REWARD_MIN_USDT = 100
ENTRY_QUOTE_TOLERANCE_BPS = 25
ENTRY_QUOTE_SCORE_FACTOR = "Entry quote proximity"
MIN_ENTRY_SCORE = 20
ENTRY_CANDIDATE_LIMIT = 10
TURNOVER_CANDIDATE_LIMIT = 5
PREVIOUS_TOP_MOVERS_FLAG = "Already in the previous top ten"
LEADER_RANK_CLIMB_MAX_GAP_SECONDS = 45 * 60
PRICE_CROSSING_LIMIT = 4
PRICE_CROSSING_REWARD_LIMIT = 3
SPIKE_FADE_PCT = 3.0
ENTRY_5M_INDICATOR_MIN_BARS = 20
ENTRY_5M_INDICATOR_WINDOW_BARS = 25
PULLBACK_CONFIRMATION_SECONDS = 360
WEEKLY_REPORT_MAX_AGE_DAYS = 7
MARKET_ACTIVITY_MAX_AGE_SECONDS = 20 * 60
MARKET_ACTIVITY_CLOCK_SKEW_SECONDS = 10
OPEN_INTEREST_BUCKET_MS = 5 * 60_000
# A 5m point is written at its boundary, so the newest is up to 5 minutes old;
# the rest is publishing delay.
OPEN_INTEREST_MAX_AGE_SECONDS = 10 * 60
# Report fields the decision model may cite; prices and market caps are omitted
# because they are snapshots from the report date, not live data.
WEEKLY_REPORT_ASSET_FIELDS = (
    "rank",
    "category",
    "verdict",
    "holding_horizon_years",
    "thesis",
    "catalyst",
    "principal_risks",
    "upcoming_unlocks",
)


def price_crossing_quality(raw_candles: list, price: float, now: float) -> dict:
    """Count six-hour crossings using completed native 15m candles."""
    minutes = 15
    blockers = []
    try:
        rows = completed_candles(raw_candles, minutes, now)
        frame = DataFrame(
            rows, columns=["open_time", "open", "high", "low", "close", "volume"]
        )
        frame["close_time"] = frame["open_time"] + minutes * 60_000 - 1
        count = price_crossings_six_hours(
            frame, price, now_ms=now * 1000, interval_ms=minutes * 60_000
        )
    except TypeError, ValueError, OverflowError:
        count = None
    if count is not None and count >= PRICE_CROSSING_LIMIT:
        blockers.append(
            f"15m six-hour price crossings: {count} >= {PRICE_CROSSING_LIMIT}; repeated trading through current price"
        )
    return {
        "price": price,
        "lookback_hours": 6,
        "counts": {"15": count},
        "blocked": bool(blockers),
        "blockers": blockers,
    }


def weekly_report_evidence(symbol: str, report: dict | None, now: float) -> dict:
    """Extract the fresh research report listing for this candidate."""
    result: dict[str, Any] = {"report_date": None}
    try:
        if not isinstance(report, dict) or not isinstance(report["assets"], list):
            raise TypeError
        report_date = date.fromisoformat(report["report_date"])
        assets = report["assets"]
    except KeyError, TypeError, ValueError:
        return result
    result["report_date"] = report_date.isoformat()
    age_days = (datetime.fromtimestamp(now, UTC).date() - report_date).days
    if not 0 <= age_days <= WEEKLY_REPORT_MAX_AGE_DAYS:
        return result
    asset = next(
        (
            row
            for row in assets
            if isinstance(row, dict) and row.get("contract_symbol") == symbol
        ),
        None,
    )
    if asset is not None:
        result["asset"] = {
            field: asset[field]
            for field in WEEKLY_REPORT_ASSET_FIELDS
            if field in asset
        }
    return result


def entry_leverage_for_score(score: int) -> int:
    """Map an eligible final entry score to the requested leverage tiers."""
    if not MIN_ENTRY_SCORE <= score <= 100:
        raise ValueError(
            f"Eligible entry score must be between {MIN_ENTRY_SCORE} and 100"
        )
    if score > 80:
        return 5
    if score > 60:
        return 3
    if score > 40:
        return 2
    return 1


def market_activity_timestamp(snapshot: dict | None, now: float) -> float | None:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("symbols"), list):
        return None
    observed = timestamp_sort_key(snapshot.get("as_of"))
    if observed is not None and (
        -MARKET_ACTIVITY_CLOCK_SKEW_SECONDS
        <= now - observed
        <= MARKET_ACTIVITY_MAX_AGE_SECONDS
    ):
        return observed
    return None


def market_activity_evidence(symbol: str, snapshot: dict | None, now: float) -> dict:
    """Report the sampled turnover and price change for a candidate."""
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("symbols"), list):
        return {"status": "unavailable"}
    as_of = snapshot.get("as_of")
    observed = timestamp_sort_key(as_of)
    if observed is None:
        return {"status": "unavailable"}
    if market_activity_timestamp(snapshot, now) is None:
        return {"status": "stale", "as_of": as_of}
    row = next(
        (
            row
            for row in snapshot["symbols"]
            if isinstance(row, dict) and row.get("symbol") == symbol
        ),
        None,
    )
    if row is None:
        return {"status": "unavailable", "as_of": as_of}
    return {
        "status": "fresh",
        "as_of": as_of,
        "candle_price_change": coerce_number(row.get("candle_price_change")),
        "relative_turnover": coerce_number(row.get("relative_turnover")),
    }


def open_interest_evidence(
    source: MarketObservation | None, evidence: dict, position: str, now: float
) -> dict:
    """
    Open interest agrees when the latest completed 5m change is positive and
    faster than the one before it, the same 5m candle moved in the entry
    direction, and the live contract has not given the growth back. The three
    history points must be consecutive 5m boundaries.
    """
    if source is None or source.error or not isinstance(source.data, list):
        return {"status": "unavailable"}
    points = sorted(source.data, key=lambda point: point.timestamp, reverse=True)[:3]
    if (
        len(points) < 3
        or any(
            newer.timestamp - older.timestamp != OPEN_INTEREST_BUCKET_MS
            for newer, older in pairwise(points)
        )
        or min(point.open_interest for point in points) <= 0
    ):
        return {"status": "unavailable"}
    latest, previous, before = points
    if not -10 <= now - latest.timestamp / 1000 <= OPEN_INTEREST_MAX_AGE_SECONDS:
        return {"status": "stale"}
    growth = (latest.open_interest / previous.open_interest - 1) * 100
    acceleration = growth - (previous.open_interest / before.open_interest - 1) * 100
    live = coerce_number(evidence["contract"].get("openInterest"))
    # The candle that spans the same interval as the latest OI change.
    candle = next(
        (
            row
            for row in evidence["candles"].get("5", {}).get("recent_candles", [])
            if row[0] == previous.timestamp
        ),
        None,
    )
    if candle is None or live is None or candle[1] <= 0:
        return {"status": "unavailable"}
    price_change = (candle[4] / candle[1] - 1) * 100
    return {
        "status": "fresh",
        "observed_at": source.observed_at,
        "latest_point_at": latest.timestamp,
        "oi_growth_5m": growth,
        "oi_acceleration_5m": acceleration,
        "live_open_interest": live,
        "candle_price_change_5m": price_change,
        "agrees": (
            price_change * position_direction(position) > 0
            and growth > 0
            and acceleration > 0
            and live >= latest.open_interest
        ),
    }


def entry_confirmation(evidence: dict, position: str) -> dict:
    """Require two of four distinct flow observations to support completed-candle trend."""
    direction = position_direction(position)
    cvd = evidence.get("symbol_cvd") or {}
    cvd_value = None
    cvd_window = None
    if not cvd.get("stale", True):
        for minutes in ("15", "60"):
            window = cvd.get("windows", {}).get(minutes, {})
            if (
                window.get("coverage", 0) >= 0.8
                and window.get("delta_usdt") is not None
            ):
                cvd_value = window["delta_usdt"]
                cvd_window = minutes
                break
    liquidity = evidence["liquidity"]
    observations = {
        "book_pressure": liquidity["book"]["depth"]["50"]["imbalance"],
        "recent_tape": liquidity["tape"]["imbalance"],
        "symbol_cvd": cvd_value,
    }
    votes = {
        name: value is not None and value * direction > 0
        for name, value in observations.items()
    }
    open_interest = evidence.get("open_interest") or {}
    observations["open_interest"] = open_interest.get("oi_growth_5m")
    votes["open_interest"] = bool(open_interest.get("agrees"))
    trend_interval = evidence.get("entry_context_interval", 15)
    momentum = evidence["candles"].get(str(trend_interval), {}).get("short_momentum")
    return {
        "observations": observations,
        "votes": votes,
        "agreeing": sum(votes.values()),
        "required": 2,
        "cvd_window_minutes": cvd_window,
        "trend_interval_minutes": trend_interval,
        "trend_aligned": momentum == ("UP" if direction > 0 else "DOWN"),
    }


def tape_sample_quality(evidence: dict) -> dict:
    """Identify when the supporting tape vote merits full credit."""
    tape = evidence["liquidity"]["tape"]
    seconds = tape["newest_at"] - tape["oldest_at"]
    return {
        "tape_window_seconds": seconds,
        "tape_representative": seconds >= 60 and tape["count"] >= 20,
    }


def entry_momentum_deadline(evidence: dict) -> float:
    """Expire the selected sequence as soon as the next candle closes."""
    minutes = evidence.get("entry_context_interval", 15)
    return evidence["candles"][str(minutes)]["last_closed_at"] + minutes * 60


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
        evidence["liquidity"]["book"]["exchange_at"] + ENTRY_EXCHANGE_MAX_AGE_SECONDS,
        evidence["liquidity"]["tape"]["newest_at"] + ENTRY_EXCHANGE_MAX_AGE_SECONDS,
        entry_momentum_deadline(evidence),
    ]
    turnover_at = evidence["candidate"].get("turnover_observed_at")
    if turnover_at is not None:
        deadlines.append(turnover_at + MARKET_ACTIVITY_MAX_AGE_SECONDS)
    open_interest = evidence.get("open_interest") or {}
    if open_interest.get("status") == "fresh":
        deadlines.append(open_interest["observed_at"] + 180)
        # A vote must not outlive the exchange point it rests on.
        if open_interest["agrees"]:
            deadlines.append(
                open_interest["latest_point_at"] / 1000 + OPEN_INTEREST_MAX_AGE_SECONDS
            )
    if hourly := evidence["candles"].get("60"):
        deadlines.append(hourly["last_closed_at"] + 3720)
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


def top_turnover_ranks(
    snapshot: dict | None, now: float
) -> tuple[dict[str, tuple[int, float | None]], float | None]:
    """Rank unique symbols by turnover above baseline in a fresh snapshot."""
    observed_at = market_activity_timestamp(snapshot, now)
    if snapshot is None or observed_at is None:
        return {}, None
    rows: dict[str, tuple[float, float | None]] = {}
    for row in snapshot["symbols"]:
        if not isinstance(row, dict):
            continue
        symbol = row.get("symbol")
        ratio = coerce_number(row.get("relative_turnover"))
        if not isinstance(symbol, str) or not symbol or ratio is None or ratio <= 1:
            continue
        if symbol not in rows or ratio > rows[symbol][0]:
            rows[symbol] = ratio, coerce_number(row.get("candle_price_change"))
    ordered = sorted(rows, key=lambda symbol: (-rows[symbol][0], symbol))
    ranks = {
        symbol: (rank, rows[symbol][1])
        for rank, symbol in enumerate(ordered[:TURNOVER_CANDIDATE_LIMIT], 1)
    }
    return ranks, observed_at


def directional_rank_climb(
    previous_rank: int | None, current_rank: int | None
) -> int | None:
    """Return places gained on the same leaderboard when both ranks are known."""
    if previous_rank is None or current_rank is None:
        return None
    return previous_rank - current_rank


def ranked_candidates(
    current: FastestMoversSnapshot,
    previous: FastestMoversSnapshot | None,
    history: list[dict],
    breadth: dict,
    now: float,
    *,
    activity: dict | None = None,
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
    previous_leader = max(
        (
            (older_stamp, row)
            for older_stamp, row in timed
            if older_stamp is not None
            and 0 < stamp - older_stamp <= LEADER_RANK_CLIMB_MAX_GAP_SECONDS
        ),
        key=lambda item: item[0],
        default=None,
    )
    turnover_ranks, turnover_at = top_turnover_ranks(activity, now)
    mover_symbols = {
        mover.symbol
        for movers in (current.gainers, current.losers)
        for mover in movers[:ENTRY_CANDIDATE_LIMIT]
    }
    candidates: list[dict] = []
    turnover_candidates: list[dict] = []
    # Breadth determines assessment order, not an exclusive trade direction.
    positions = (
        (Position.short, Position.long)
        if breadth["position"] == Position.short
        else (Position.long, Position.short)
    )
    for position in positions:
        short = position == Position.short
        side = "Falling" if short else "Rising"
        movers = current.losers if short else current.gainers
        old_movers = previous.losers if short else previous.gainers
        old_members = {row.symbol for row in old_movers[:ENTRY_CANDIDATE_LIMIT]}
        leaders = {
            row.symbol: rank
            for rank, row in enumerate(
                ranking.top_losers if short else ranking.top_gainers, 1
            )
        }
        previous_leaders = {}
        if previous_leader is not None:
            _, previous_ranking = previous_leader
            previous_leaders = {
                row.symbol: rank
                for rank, row in enumerate(
                    previous_ranking.top_losers
                    if short
                    else previous_ranking.top_gainers,
                    1,
                )
            }
        direction = position_direction(position)
        selected: list[tuple[str, int, FastestMoverEntry | None]] = [
            (mover.symbol, rank, mover)
            for rank, mover in enumerate(movers[:ENTRY_CANDIDATE_LIMIT], 1)
        ]
        selected.extend(
            (symbol, rank, None)
            for symbol, (rank, price_change) in turnover_ranks.items()
            if symbol not in mover_symbols
            and price_change is not None
            and price_change * direction > 0
        )
        for symbol, rank, mover in selected:
            soft_gates = []
            mover_evidence = mover.model_dump(mode="json") if mover else None
            if mover_evidence is not None:
                mover_evidence.pop("price_change_3h_percent", None)
            if symbol in old_members:
                soft_gates.append(PREVIOUS_TOP_MOVERS_FLAG)
            if mover is not None and (
                not isfinite(mover.price_change_1h_percent)
                or mover.price_change_1h_percent * direction <= 0
            ):
                soft_gates.append("Aligned 1h move required")
            leader_rank = leaders.get(symbol)
            previous_leader_rank = previous_leaders.get(symbol)
            turnover = turnover_ranks.get(symbol)
            turnover_only = mover is None
            candidate = {
                "symbol": symbol,
                "position": position,
                "strategy": "skyfall" if short else "moonshot",
                "side": "Relative turnover" if turnover_only else side,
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
                "leader_rank": leader_rank,
                "previous_leader_rank": previous_leader_rank,
                "leader_rank_climb": directional_rank_climb(
                    previous_leader_rank, leader_rank
                ),
                "mover": mover_evidence,
                "soft_gates": soft_gates,
                **({"turnover_rank": turnover[0]} if turnover is not None else {}),
                **({"turnover_observed_at": turnover_at} if turnover_only else {}),
            }
            if turnover_only:
                turnover_candidates.append(candidate)
            else:
                candidates.append(candidate)
    return candidates + sorted(turnover_candidates, key=lambda row: row["rank"])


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
    direction = position_direction(position)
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


def _one_hour_trend_rows(candles: dict, now: float) -> tuple[int, list] | None:
    """Find a contiguous one-hour path from native short-interval candles."""
    # Prefer a useful sample count while keeping every candle native. A 5m
    # path has twelve candles; other supported intervals are graceful fallbacks.
    for minutes in (5, 3, 1, 15, 30):
        context = candles.get(str(minutes))
        if not context:
            continue
        closed_at = context.get("last_closed_at")
        if (
            closed_at is None
            or not isfinite(closed_at)
            or not 0 <= now - closed_at <= minutes * 60 + 60
        ):
            continue
        count = 60 // minutes
        rows = context.get("recent_candles", [])[-count:]
        if len(rows) != count:
            continue
        interval_ms = minutes * 60_000
        if any(right[0] - left[0] != interval_ms for left, right in pairwise(rows)):
            continue
        return minutes, rows
    return None


def trend_quality(candles: dict, position: str, now: float) -> dict:
    """Score one hour of native short-interval candles for trend stability."""
    selected = _one_hour_trend_rows(candles, now)
    if selected is None:
        return {
            "soft_penalties": [
                "A contiguous one-hour path of short-interval candles is unavailable"
            ]
        }
    minutes, rows = selected
    moves = [rows[0][4] - rows[0][1]] + [
        right[4] - left[4] for left, right in pairwise(rows)
    ]
    gross = sum(abs(move) for move in moves)
    direction = position_direction(position)
    efficiency = sum(moves) * direction / gross if gross else 0.0
    ranges = [row[2] - row[3] for row in rows]
    typical = median(ranges)
    largest_share = max(abs(move) for move in moves) / gross if gross else 0.0
    range_expansion = max(ranges) / typical if typical else None
    total_range = sum(ranges)
    wick_share = (
        1 - sum(abs(row[4] - row[1]) for row in rows) / total_range
        if total_range
        else 1.0
    )
    reasons = []
    if efficiency < 0.35:
        reasons.append("Choppy or unconfirmed directional one-hour trend")
    if wick_share > MAX_WICK_SHARE_1H:
        reasons.append(
            f"Choppy large-wick candles: wicks exceed {MAX_WICK_SHARE_1H:.0%} of one-hour candle range"
        )
    return {
        "window_minutes": 60,
        "source_interval_minutes": minutes,
        "directional_efficiency_1h": efficiency,
        "largest_move_share_1h": largest_share,
        "max_range_vs_median_1h": range_expansion,
        "wick_share_1h": wick_share,
        "soft_penalties": reasons,
    }


def price_action_quality(evidence: dict, position: str, now: float) -> dict:
    """Measure directional drift and fading against the completed one-hour path."""
    selected = _one_hour_trend_rows(evidence["candles"], now)
    live = (evidence.get("contract") or {}).get("lastTradePrice")
    if selected is None or not isinstance(live, (int, float)) or not 0 < live < inf:
        return {}
    minutes, rows = selected
    direction = position_direction(position)
    last_close = rows[-1][4]
    drift_pct = (live - last_close) / last_close * 100 * direction
    extreme = (
        min(row[3] for row in rows) if direction < 0 else max(row[2] for row in rows)
    )
    fade_pct = (live - extreme) / extreme * 100 * -direction
    return {
        "source_interval_minutes": minutes,
        "drift_vs_last_close_pct": drift_pct,
        "retreat_from_one_hour_extreme_pct": fade_pct,
    }


def entry_quote_proximity(
    quote: float | None, entry_price: float | None, tick_size: float | None
) -> dict:
    """Measure the planned entry's distance from the observed executable quote."""
    if (
        not isinstance(quote, (float, int))
        or not isfinite(quote)
        or quote <= 0
        or entry_price is None
        or not isfinite(entry_price)
        or entry_price <= 0
    ):
        return {}
    tolerance = quote * ENTRY_QUOTE_TOLERANCE_BPS / 10_000
    if isinstance(tick_size, (float, int)) and isfinite(tick_size) and tick_size > 0:
        tolerance = max(tolerance, tick_size)
    gap = abs(entry_price - quote)
    return {
        "quote": quote,
        "entry_price": entry_price,
        "gap_bps": gap / quote * 10_000,
        "tolerance_bps": tolerance / quote * 10_000,
        "within_tolerance": gap <= tolerance or isclose(gap, tolerance),
    }


def entry_pullback(evidence: dict, position: Position, now: float) -> dict:
    """Use a completed 5m pullback and resumption for stretched entries."""
    candles = evidence["candles"]
    five_minute = candles.get("5", {})
    direction = position_direction(position)
    book = evidence["liquidity"]["book"]
    quote = book.get("bid" if direction < 0 else "ask")
    atr_pct = (five_minute.get("atr_pct") or {}).get("14")
    rows = five_minute.get("recent_candles", [])[-15:]
    if len(rows) >= 4:
        ranges = [
            max(row[2] - row[3], abs(row[2] - prior[4]), abs(row[3] - prior[4]))
            for prior, row in pairwise(rows)
        ]
        typical_range = median(ranges)
    else:
        typical_range = 0
    rsi_values = (
        (candles.get(interval, {}).get("indicators") or {}).get("rsi")
        for interval in ("5", "15")
    )
    stretched = any(
        isinstance(rsi, (int, float)) and (rsi >= 70 if direction > 0 else rsi <= 30)
        for rsi in rsi_values
    )
    if not quote or typical_range <= 0 or len(rows) < 4:
        return {"hold": stretched, "stretched": stretched}
    median_range = typical_range
    if isinstance(atr_pct, (int, float)) and atr_pct > 0:
        typical_range = max(typical_range, quote * atr_pct / 100)
    stretched = stretched or (quote - rows[-1][4]) * direction > typical_range / 2
    prior, pullback, resumed = rows[-3:]
    trigger = pullback[2 if direction > 0 else 3]
    has_resumed = (
        0 <= now - (resumed[0] / 1000 + 300) < PULLBACK_CONFIRMATION_SECONDS
        and resumed[0] - pullback[0] == pullback[0] - prior[0] == 300_000
        and (pullback[4] - prior[4]) * direction < 0
        and (resumed[4] - trigger) * direction > 0
        and 0 <= (quote - trigger) * direction <= typical_range / 2
    )
    result: dict = {
        "hold": stretched and not has_resumed,
        "stretched": stretched,
        "buffer": typical_range / 4,
    }
    swing = (evidence.get("entry_structure") or {}).get("second_swing_price")
    if has_resumed:
        wick_index = 3 if direction > 0 else 2
        wick_candle = min(
            (pullback, resumed), key=lambda row: row[wick_index] * direction
        )
        wick = wick_candle[wick_index]
        result.update(
            {
                "trigger": trigger,
                "max_chase": typical_range / 2,
                "initial_stop": wick - direction * typical_range / 4,
                "anchor_open_time_ms": wick_candle[0],
                "confirmed_at": resumed[0] / 1000 + 300,
            }
        )
        if swing:
            result["hold"] = (wick - swing) * direction <= 0
        return result
    # A continuation can enter close to the latest closed bar when its 5m
    # swing is confirmed inside intact 15m structure.
    expected_momentum = "UP" if direction > 0 else "DOWN"
    last_close_at = resumed[0] / 1000 + 300
    if (
        swing
        and five_minute.get("short_momentum") == expected_momentum
        and candles.get("15", {}).get("short_momentum") == expected_momentum
        and 0 <= now - last_close_at < PULLBACK_CONFIRMATION_SECONDS
        and abs(quote - resumed[4]) <= typical_range / 2
    ):
        values = [row[3 if direction > 0 else 2] for row in rows]
        pivots = fractal_indices(values, highs=direction < 0)
        if pivots:
            last = pivots[-1]
            wick = values[last]
            if (
                (wick - swing) * direction > 0
                and (quote - wick) * direction > 0
                and all((value - wick) * direction > 0 for value in values[last + 1 :])
                and all(
                    right[0] - left[0] == 300_000
                    for left, right in pairwise(rows[last - FRACTAL_WING :])
                )
            ):
                result.update(
                    {
                        "hold": False,
                        "initial_stop": wick - direction * typical_range / 4,
                        "anchor_open_time_ms": rows[last][0],
                        "trigger": resumed[4] - direction * typical_range / 2,
                        "max_chase": typical_range,
                        "confirmed_at": last_close_at,
                    }
                )
    if "trigger" not in result:
        # Unconfirmed setups pass only while unstretched. Persist the boundary
        # as a price so sizing and the final recheck can enforce it on a fresh
        # quote. The ATR range scales with the quote, so solve the stretch rule
        # for the quote rather than fixing the preparation quote's range.
        close = rows[-1][4]
        stretch_limit = close + direction * median_range / 2
        if isinstance(atr_pct, (int, float)) and 0 < atr_pct < 200:
            atr_limit = close / (1 - direction * atr_pct / 200)
            stretch_limit = (
                max(stretch_limit, atr_limit)
                if direction > 0
                else min(stretch_limit, atr_limit)
            )
        result["stretch_limit"] = stretch_limit
    return result


def _buffered_anchor_issue(
    evidence: dict,
    position: Position,
    interval: int,
    opened_at: int | float | None,
    stop: float | None,
) -> str | None:
    if opened_at is None or stop is None:
        return "The entry requires a verifiable stop anchor"
    candles = evidence["candles"]
    anchor_closed_at = opened_at + interval * 60_000
    cutoff = evidence.get("assembled_at", evidence["captured_at"]) * 1000
    rows = candles.get(str(interval), {}).get("recent_candles", ())
    anchor_row = next((row for row in rows if row[0] == opened_at), None)
    if anchor_row is None or anchor_closed_at > cutoff:
        return "The stop anchor must identify a supplied completed candle"
    direction = position_direction(position)
    wick_index = 3 if direction > 0 else 2
    anchor_price = anchor_row[wick_index]
    if (anchor_price - stop) * direction <= 0:
        return "The stop must be buffered beyond the anchor wick"
    for timeframe, closed_at, price in stop_invalidation_closes(evidence):
        if (
            anchor_closed_at < closed_at <= cutoff
            and (price - anchor_price) * direction < 0
        ):
            return f"A later completed {timeframe}m candle closed beyond the stop anchor at {anchor_price:g}"
    return None


def stop_anchor_issue(
    evidence: dict, position: Position, decision: EntryDecision
) -> str | None:
    """Validate the prepared 5m setup and the selected initial stop independently."""
    pullback = evidence.get("entry_pullback") or {}
    prepared_stop = pullback.get("initial_stop")
    if "initial_stop" in pullback:
        if issue := _buffered_anchor_issue(
            evidence, position, 5, pullback.get("anchor_open_time_ms"), prepared_stop
        ):
            return f"The prepared 5m entry setup is invalid. {issue}"

    anchor = decision.stop_anchor
    if anchor is None:
        if prepared_stop is None:
            return "The entry requires a verifiable stop anchor"
        if decision.invalidation_price is None or not isclose(
            decision.invalidation_price, prepared_stop, rel_tol=1e-10
        ):
            return "The invalidation price must match the prepared 5m stop"
        return None

    if issue := _buffered_anchor_issue(
        evidence,
        position,
        anchor.interval_minutes,
        anchor.open_time_ms,
        decision.invalidation_price,
    ):
        return issue
    anchors = evidence.get("stop_anchors")
    if anchors is not None and not any(
        swing["open_time"] == anchor.open_time_ms
        for swing in anchors.get(str(anchor.interval_minutes), ())
    ):
        return (
            "The initial stop must use an intact swing or range from completed candles"
        )
    return None


@dataclass(frozen=True)
class EntryScoreWeights:
    flow_agreement: tuple[int, int, int, int, int] = (0, 0, 1, 2, 3)
    confirmed_swing: int = 3
    live_price_alignment: int = 6
    rank_climb: tuple[int, int] = (3, 6)


def entry_score_breakdown(
    evidence: dict, *, weights: EntryScoreWeights = EntryScoreWeights()
) -> dict[str, dict[str, int]]:
    """Award setup points, with one point reserved for the proposed entry price."""
    candidate = evidence["candidate"]
    position = Position(candidate["position"])
    direction = position_direction(position)
    breadth = evidence["entry_breadth"]
    confirmation = evidence["entry_confirmation"]
    votes = confirmation["votes"]
    counts = evidence["price_crossings"]["counts"]
    quality = evidence["trend_quality"]
    action = evidence["price_action_quality"]
    drift = action.get("drift_vs_last_close_pct")
    book = evidence["liquidity"]["book"]
    depth = book["depth"]["50"]
    flow = tape_sample_quality(evidence)
    pattern = evidence["entry_structure"]
    candles = evidence["candles"]
    five_minute = candles.get("5", {})
    recent_5m = five_minute.get("recent_candles", [])
    # Context contains sorted, distinct closed bars. Allow five empty slots
    # in the latest 25 bars when awarding points from 14-period indicators.
    usable_5m = (
        len(recent_5m) >= ENTRY_5M_INDICATOR_MIN_BARS
        and recent_5m[-1][0] - recent_5m[-ENTRY_5M_INDICATOR_MIN_BARS][0]
        < ENTRY_5M_INDICATOR_WINDOW_BARS * 5 * 60_000
    )

    def award(maximum: int, supported: bool) -> int:
        return maximum if supported else 0

    mover_return = (candidate.get("mover") or {}).get("price_change_1h_percent")
    aligned_mover = (
        isinstance(mover_return, (int, float))
        and isfinite(mover_return)
        and mover_return * direction > 0
    )
    previous_flags = candidate.get("soft_gates", [])
    leader_rank = candidate.get("leader_rank")
    leader_rank_climb = candidate.get("leader_rank_climb")
    places_gained = leader_rank_climb if isinstance(leader_rank_climb, int) else 0
    rank_climb = weights.rank_climb[1 if places_gained >= 3 else 0]
    rsi_values = [
        rsi
        for minutes in ("3", "5", "15")
        if (minutes != "5" or usable_5m)
        and isinstance(
            rsi := (candles.get(minutes, {}).get("indicators") or {}).get("rsi"),
            (int, float),
        )
        and isfinite(rsi)
    ]
    # Estimate risk from the observed quote and confirmed swing. The model
    # chooses its actual invalidation later; it cannot change the prepared score.
    quote = book.get("bid" if direction < 0 else "ask")
    swing = (pattern or {}).get("second_swing_price")
    atr = (five_minute.get("indicators") or {}).get("14_ATR") if usable_5m else None
    risk_pct = risk_atr = inf
    if quote and swing and atr and min(quote, swing, atr) > 0:
        distance = (quote - swing) * direction
        if distance > 0:
            buffered_distance = distance + 0.5 * atr
            risk_pct = buffered_distance / quote * 100
            risk_atr = buffered_distance / atr

    report = evidence.get("weekly_report") or {}
    report_asset = report.get("asset")
    report_points = (
        (2 if report_asset.get("category") == "stronger_candidate" else 1)
        if report_asset and position == Position.long
        else 0
    )

    awards = {
        "15m crossings": (
            award(13, counts.get("15") in range(PRICE_CROSSING_REWARD_LIMIT)),
            13,
        ),
        "Live price alignment": (
            award(
                weights.live_price_alignment,
                isinstance(drift, (int, float)) and isfinite(drift) and drift >= 0,
            ),
            weights.live_price_alignment,
        ),
        "Market breadth": (award(12, breadth.get("position") == position), 12),
        "Flow agreement": (
            weights.flow_agreement[sum(votes.values())],
            weights.flow_agreement[-1],
        ),
        "Book pressure": (award(9, votes["book_pressure"]), 9),
        "Recent tape": (
            award(6 if flow["tape_representative"] else 2, votes["recent_tape"]),
            6,
        ),
        "Symbol CVD": (award(3, votes["symbol_cvd"]), 3),
        "Open interest": (award(3, votes["open_interest"]), 3),
        "Completed candle trend": (award(5, confirmation["trend_aligned"]), 5),
        "Confirmed swing": (
            award(weights.confirmed_swing, pattern is not None),
            weights.confirmed_swing,
        ),
        "One-hour trend quality": (
            award(2, quality.get("directional_efficiency_1h", -inf) >= 0.35)
            + award(2, quality.get("wick_share_1h", inf) <= MAX_WICK_SHARE_1H),
            4,
        ),
        "Spread": (
            award(3, 0 <= book.get("spread_bps", inf) <= ENTRY_SPREAD_REWARD_MAX_BPS),
            3,
        ),
        "Displayed depth": (
            award(
                3,
                min(depth.get("bid_usdt", 0), depth.get("ask_usdt", 0))
                >= ENTRY_SIDE_DEPTH_REWARD_MIN_USDT,
            ),
            3,
        ),
        "Fresh one-hour mover": (
            award(2, aligned_mover)
            + award(
                1,
                aligned_mover and PREVIOUS_TOP_MOVERS_FLAG not in previous_flags,
            ),
            3,
        ),
        "Directional leaderboard": (award(3, leader_rank in range(4, 11)), 3),
        "Directional rank climb": (
            award(rank_climb, places_gained >= 1),
            weights.rank_climb[-1],
        ),
        "Limited retreat from hourly extreme": (
            award(
                2, action.get("retreat_from_one_hour_extreme_pct", inf) < SPIKE_FADE_PCT
            ),
            2,
        ),
        ENTRY_QUOTE_SCORE_FACTOR: (0, 1),
        "Room before momentum stretches": (
            award(
                4,
                sum((rsi < 70 if direction > 0 else rsi > 30) for rsi in rsi_values)
                >= 2,
            ),
            4,
        ),
        "Estimated swing stop distance": (
            award(3, risk_pct <= 5) + award(3, risk_atr <= 3),
            6,
        ),
        "Weekly report": (report_points, 2),
    }
    return {
        name: {"earned": earned, "possible": possible}
        for name, (earned, possible) in awards.items()
    }
