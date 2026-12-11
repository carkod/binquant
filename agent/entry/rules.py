"""Moonshot/Skyfall entry gates and trend quality over production evidence."""

from datetime import UTC, date, datetime
from itertools import pairwise
from math import inf, isfinite
from statistics import median
from typing import Any

from pandas import DataFrame
from pybinbot.strategy.price_crossings import price_crossings_six_hours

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


# Wicks above this share of total short-interval candle range over one hour mean the
# market is rejecting prices rather than trending.
MAX_WICK_SHARE_1H = 0.55

# Recommendation tolerances, not execution or position-sizing limits.
ENTRY_SPREAD_SOFT_LIMIT_BPS = 100
ENTRY_SIDE_DEPTH_SOFT_MIN_USDT = 100
MIN_ENTRY_SCORE = 20
LEADERBOARD_EARLY_OPPORTUNITY_BONUS = 5
LEADERBOARD_NOT_TOP_TEN_PENALTY = 8
PRICE_CROSSING_LIMIT = 3
PRICE_CROSSING_BASE_PENALTY = 5
PRICE_CROSSING_PENALTY_CAP = 40
# The 15m count is the only one that can block. When it cannot be computed the
# block cannot be checked, so the entry pays one soft gate instead.
UNKNOWN_15M_CROSSING_PENALTY = 15
# Score-only checks against a spike that is already fading. Each costs
# PRICE_ACTION_PENALTY; neither blocks an entry.
ADVERSE_DRIFT_PCT = 0.5
SPIKE_FADE_PCT = 3.0
PRICE_ACTION_PENALTY = 10
# The weekly research report (Binbot /charts/weekly-report) lists long-term
# bullish candidates, so it is a long-only directional bias: a listed symbol
# supports a long entry and opposes a short one. Stronger candidates carry more
# weight than very speculative ones. A report whose date is more than 7 days old
# is stale and costs nothing.
WEEKLY_REPORT_STRONGER_CANDIDATE_POINTS = 10
WEEKLY_REPORT_SPECULATIVE_POINTS = 5
WEEKLY_REPORT_MAX_AGE_DAYS = 7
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


def price_crossing_quality(
    raw_candles: dict[int, list], price: float, now: float
) -> dict:
    """Assess repeated crossings of one fixed price using native completed bars.

    Where history is missing, stale or has gaps, the count is unknown (`None`).
    A known 15m count at the limit blocks; an unknown 15m count costs one soft
    gate, because the block could not be checked. Known 5m and 3m counts only
    cost score, and unknown ones are not enforced.
    """
    counts: dict[str, int | None] = {}
    passed: list[str] = []
    failed: list[str] = []
    unchecked: list[str] = []
    blockers = []
    soft_penalties = []
    penalty = 0
    for minutes in (15, 5, 3):
        try:
            rows = completed_candles(raw_candles.get(minutes, []), minutes, now)
            frame = DataFrame(
                rows, columns=["open_time", "open", "high", "low", "close", "volume"]
            )
            frame["close_time"] = frame["open_time"] + minutes * 60_000 - 1
            count = price_crossings_six_hours(
                frame, price, now_ms=now * 1000, interval_ms=minutes * 60_000
            )
        except TypeError, ValueError, OverflowError:
            count = None
        counts[str(minutes)] = count
        interval = f"{minutes}m"
        label = f"{interval} six-hour price crossings"
        if count is None and minutes == 15:
            failed.append(
                f"{interval} (no complete history, "
                f"-{UNKNOWN_15M_CROSSING_PENALTY} score)"
            )
            soft_penalties.append(
                f"{label}: unavailable (incomplete history; "
                f"-{UNKNOWN_15M_CROSSING_PENALTY} score)"
            )
            penalty += UNKNOWN_15M_CROSSING_PENALTY
        elif count is None:
            unchecked.append(interval)
        elif count < PRICE_CROSSING_LIMIT:
            passed.append(interval)
        elif minutes == 15:
            failed.append(f"{interval} ({count} crossings, blocks entry)")
            blockers.append(
                f"{label}: {count} >= {PRICE_CROSSING_LIMIT}; repeated trading through current price"
            )
        else:
            points = min(
                PRICE_CROSSING_PENALTY_CAP,
                PRICE_CROSSING_BASE_PENALTY * 2 ** min(count - PRICE_CROSSING_LIMIT, 3),
            )
            failed.append(f"{interval} ({count} crossings, -{points} score)")
            soft_penalties.append(f"{label}: {count} (-{points} score)")
            penalty += points
    if len(passed) == len(counts):
        summary = "Price crossings (6h): all passed"
    else:
        parts = []
        if passed:
            parts.append(f"passed {', '.join(passed)}")
        if failed:
            parts.append(f"failed {', '.join(failed)}")
        if unchecked:
            parts.append(f"not checked {', '.join(unchecked)} (no complete history)")
        summary = f"Price crossings (6h): {'; '.join(parts)}"
    return {
        "price": price,
        "lookback_hours": 6,
        "counts": counts,
        "blocked": bool(blockers),
        "blockers": blockers,
        "soft_penalties": soft_penalties,
        "penalty_points": penalty,
        "summary": summary,
    }


def leaderboard_score_adjustment(rank: int | None) -> tuple[int, str]:
    """Reward rising/falling leaders in ranks 4–10; softly penalize off-list names."""
    if rank is not None and 4 <= rank <= 10:
        return (
            LEADERBOARD_EARLY_OPPORTUNITY_BONUS,
            f"Top 4–10 directional leaderboard opportunity (+{LEADERBOARD_EARLY_OPPORTUNITY_BONUS})",
        )
    if rank is not None and 1 <= rank <= 3:
        return 0, "Top-three directional leaderboard: neutral score adjustment"
    return (
        -LEADERBOARD_NOT_TOP_TEN_PENALTY,
        f"Outside top 10 directional leaderboard (-{LEADERBOARD_NOT_TOP_TEN_PENALTY})",
    )


def market_trend_score_adjustment(
    position: Position | str, btc_risk: dict, market_breadth: dict
) -> tuple[int, str]:
    """Penalize opposing BTC and breadth trends, weighted independently."""
    position = Position(position)
    symbol_direction = -1 if position == Position.short else 1
    beta_raw = btc_risk.get("beta")
    correlation_raw = btc_risk.get("correlation")
    beta = float(beta_raw) if isinstance(beta_raw, (int, float)) else None
    correlation = (
        float(correlation_raw) if isinstance(correlation_raw, (int, float)) else None
    )
    beta_available = bool(
        btc_risk.get("status") != "unavailable" and beta is not None and isfinite(beta)
    )
    high_beta = bool(
        btc_risk.get("consider_btc")
        and beta_available
        and beta is not None
        and isfinite(beta)
        and correlation is not None
        and isfinite(correlation)
        and abs(beta) >= 0.5
        and abs(correlation) >= 0.6
    )
    low_beta = bool(beta_available and beta is not None and abs(beta) < 0.5)

    adjustments: list[str] = []
    penalty = 0
    btc_trend = btc_risk.get("btc_market_trend_1h") or {}
    btc_direction = (
        1
        if btc_trend.get("direction") == "up"
        else -1
        if btc_trend.get("direction") == "down"
        else None
    )
    if btc_direction is not None:
        expected_symbol_direction = (
            -btc_direction
            if high_beta and beta is not None and beta < 0
            else btc_direction
        )
        btc_opposes = expected_symbol_direction != symbol_direction
        btc_penalty = 10 if high_beta else 5 if low_beta else 0
        if btc_opposes and btc_penalty:
            penalty += btc_penalty
        adjustments.append(
            f"BTC {'inverse-beta ' if high_beta and beta is not None and beta < 0 else ''}"
            f"{'opposes' if btc_opposes else 'supports'}"
            + (
                f" (-{btc_penalty} for opposition)"
                if btc_penalty
                else " (unreliable beta; no weight)"
            )
        )

    breadth_position = market_breadth.get("position")
    breadth_direction = (
        1
        if breadth_position == Position.long
        else -1
        if breadth_position == Position.short
        else None
    )
    if breadth_direction is not None:
        breadth_opposes = breadth_direction != symbol_direction
        breadth_penalty = 10
        opposition_share = None
        gainers, losers = market_breadth.get("gainers"), market_breadth.get("losers")
        if (
            isinstance(gainers, (int, float))
            and not isinstance(gainers, bool)
            and isinstance(losers, (int, float))
            and not isinstance(losers, bool)
            and isfinite(gainers)
            and isfinite(losers)
            and gainers >= 0
            and losers >= 0
            and isfinite(gainers + losers)
            and gainers + losers > 0
        ):
            opposition_share = (gainers if symbol_direction < 0 else losers) / (
                gainers + losers
            )
            breadth_penalty = (
                25 if opposition_share >= 0.9 else 20 if opposition_share >= 0.8 else 10
            )
        if breadth_opposes:
            penalty += breadth_penalty
        adjustments.append(
            f"gainers-versus-losers breadth {'opposes' if breadth_opposes else 'supports'}"
            + (
                f" ({opposition_share:.1%} of market opposes entry)"
                if breadth_opposes and opposition_share is not None
                else ""
            )
            + (f" (-{breadth_penalty} for opposition)" if breadth_opposes else "")
        )

    if not adjustments:
        return 0, "Market trend: BTC and breadth direction unavailable; no adjustment"

    tier = "high-beta" if high_beta else "low-beta" if low_beta else "unreliable beta"
    description = f"Market trend ({tier}): " + "; ".join(adjustments)
    description += f" ({-penalty} score)" if penalty else " (no penalty)"
    return -penalty, description


def weekly_report_score_adjustment(
    position: Position | str, symbol: str, report: dict | None, now: float
) -> dict[str, Any]:
    """Score a candidate against the latest weekly research report.

    A listed symbol adds points to a long entry and removes them from a short
    one. An unlisted symbol, or a missing, invalid or stale report, has no
    effect: the report is optional score context, never a gate.
    """
    result: dict[str, Any] = {"score_adjustment": 0, "report_date": None}
    try:
        if not isinstance(report, dict) or not isinstance(report["assets"], list):
            raise TypeError
        report_date = date.fromisoformat(report["report_date"])
        assets = report["assets"]
    except KeyError, TypeError, ValueError:
        result["context"] = "Weekly report: unavailable; no adjustment"
        return result
    result["report_date"] = report_date.isoformat()
    age_days = (datetime.fromtimestamp(now, UTC).date() - report_date).days
    if not 0 <= age_days <= WEEKLY_REPORT_MAX_AGE_DAYS:
        result["context"] = (
            f"Weekly report: {report_date} is stale or future-dated; no adjustment"
        )
        return result
    asset = next(
        (
            row
            for row in assets
            if isinstance(row, dict) and row.get("contract_symbol") == symbol
        ),
        None,
    )
    if asset is None:
        result["context"] = f"Weekly report {report_date}: not listed; no adjustment"
        return result
    points = (
        WEEKLY_REPORT_STRONGER_CANDIDATE_POINTS
        if asset.get("category") == "stronger_candidate"
        else WEEKLY_REPORT_SPECULATIVE_POINTS
    )
    supports = Position(position) == Position.long
    result["score_adjustment"] = points if supports else -points
    result["asset"] = {
        field: asset[field] for field in WEEKLY_REPORT_ASSET_FIELDS if field in asset
    }
    result["context"] = (
        f"Weekly report {report_date}: #{asset.get('rank')} "
        f"{asset.get('category')} ({asset.get('verdict')}) "
        f"{'supports LONG' if supports else 'opposes SHORT'} "
        f"({'+' if supports else '-'}{points})"
    )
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


def entry_confirmation(evidence: dict, position: str) -> dict:
    """Require two distinct flow observations to support completed-candle trend."""
    direction = -1 if position == Position.short else 1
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
    return {
        "observations": observations,
        "votes": votes,
        "agreeing": sum(votes.values()),
        "required": 2,
        "cvd_window_minutes": cvd_window,
        "trend_aligned": momentum_matches_any_timeframe(
            evidence["candles"], Position(position)
        ),
    }


def flow_liquidity_quality(evidence: dict, position: str) -> dict:
    """Apply bounded entry penalties to the existing shared market measures."""
    direction = -1 if position == Position.short else 1
    flow_penalties = []
    flow_points = 0
    cvd = evidence.get("symbol_cvd") or {}
    if not cvd.get("stale", True) and any(
        (window := cvd.get("windows", {}).get(minutes, {})).get("coverage", 0) >= 0.8
        and (delta := window.get("delta_usdt")) is not None
        and delta * direction < 0
        for minutes in ("15", "60")
    ):
        flow_penalties.append("Opposing symbol_cvd direction (-5)")
        flow_points += 5
    liquidity = evidence["liquidity"]
    tape = liquidity["tape"]
    tape_seconds = tape["newest_at"] - tape["oldest_at"]
    tape_representative = tape_seconds >= 60 and tape["count"] >= 20
    if tape_representative and tape["imbalance"] * direction < -0.2:
        flow_penalties.append("Opposing recent taker pressure (-2)")
        flow_points += 2
    book = liquidity["book"]
    imbalance = book["depth"]["25"]["imbalance"]
    if imbalance is not None and imbalance * direction < -0.5:
        flow_penalties.append("Opposing displayed book imbalance (-1)")
        flow_points += 1
    liquidity_penalties = []
    if book["spread_bps"] > ENTRY_SPREAD_SOFT_LIMIT_BPS:
        liquidity_penalties.append("Spread above 100 bps (-1)")
    if (
        min(book["depth"]["50"][side] for side in ("bid_usdt", "ask_usdt"))
        < ENTRY_SIDE_DEPTH_SOFT_MIN_USDT
    ):
        liquidity_penalties.append(
            "Displayed side depth below 100 USDT within 50 bps (-1)"
        )
    return {
        "flow_penalty_points": min(10, flow_points),
        "liquidity_penalty_points": len(liquidity_penalties),
        "soft_penalties": flow_penalties + liquidity_penalties,
        "tape_window_seconds": tape_seconds,
        "tape_representative": tape_representative,
    }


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
    ]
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
            mover_evidence = mover.model_dump(mode="json")
            mover_evidence.pop("price_change_3h_percent", None)
            if mover.symbol in old_members:
                soft_gates.append("Already in the previous top five")
            if (
                not isfinite(mover.price_change_1h_percent)
                or mover.price_change_1h_percent * direction <= 0
            ):
                soft_gates.append("Aligned 1h move required")
            ranking_adjustment, ranking_context = leaderboard_score_adjustment(
                leaders.get(mover.symbol)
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
                    "leader_score_adjustment": ranking_adjustment,
                    "leader_score_context": ranking_context,
                    "mover": mover_evidence,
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
    direction = -1 if position == Position.short else 1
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
    """Penalize a price that is already moving against the entry direction.

    Adverse drift: the live price sits beyond ADVERSE_DRIFT_PCT on the wrong
    side of the last completed short-interval close, so the prepared candles are
    behind the market. Spike fade: the live price has retreated by at least
    SPIKE_FADE_PCT from the extreme of the last hour, which is buying (or
    selling) into a move that has already reversed. When the path or the price
    is unavailable the checks cannot run and cost nothing; trend_quality already
    penalizes a missing one-hour path.
    """
    selected = _one_hour_trend_rows(evidence["candles"], now)
    live = (evidence.get("contract") or {}).get("lastTradePrice")
    if selected is None or not isinstance(live, (int, float)) or not 0 < live < inf:
        return {"soft_penalties": [], "penalty_points": 0}
    minutes, rows = selected
    direction = -1 if position == Position.short else 1
    last_close = rows[-1][4]
    drift_pct = (live - last_close) / last_close * 100 * direction
    extreme = (
        min(row[3] for row in rows) if direction < 0 else max(row[2] for row in rows)
    )
    fade_pct = (live - extreme) / extreme * 100 * -direction
    reasons = []
    if drift_pct < -ADVERSE_DRIFT_PCT:
        reasons.append(
            f"Price {abs(drift_pct):.2f}% beyond the last {minutes}m close against "
            f"the entry (-{PRICE_ACTION_PENALTY} score)"
        )
    if fade_pct >= SPIKE_FADE_PCT:
        reasons.append(
            f"Price {fade_pct:.2f}% back from the one-hour extreme, a fading move "
            f"(-{PRICE_ACTION_PENALTY} score)"
        )
    return {
        "source_interval_minutes": minutes,
        "drift_vs_last_close_pct": drift_pct,
        "retreat_from_one_hour_extreme_pct": fade_pct,
        "soft_penalties": reasons,
        "penalty_points": PRICE_ACTION_PENALTY * len(reasons),
    }


def momentum_matches_any_timeframe(candles: dict, position: Position) -> bool:
    expected = "UP" if position == Position.long else "DOWN"
    return any(
        candles.get(str(minutes), {}).get("short_momentum") == expected
        for minutes in (1, 3, 5, 15, 30, 60)
    )
