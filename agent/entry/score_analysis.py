"""Compare scoring variants against recorded completed entries."""

from argparse import ArgumentTypeError
from datetime import UTC, datetime, timedelta
from math import fsum, isfinite
from pathlib import Path
from typing import TypedDict

from pybinbot import BotModel, Position, coerce_number, timestamp_sort_key

from agent.api.production import ProductionApi
from agent.entry.rules import (
    ENTRY_QUOTE_SCORE_FACTOR,
    MIN_ENTRY_SCORE,
    EntryScoreWeights,
    entry_leverage_for_score,
    entry_score_breakdown,
)
from agent.shared.store import WorkflowStore
from agent.shared.utils import position_direction


PROPOSED_WEIGHTS = EntryScoreWeights(
    flow_agreement=(0, 0, 1, 4, 5),
    confirmed_swing=4,
    live_price_alignment=5,
    rank_climb=(2, 4),
)


class ScoreResult(TypedDict):
    prepared_score: int
    final_score: int | None
    eligible: bool
    leverage: int | None


class CompletedTrade(TypedDict):
    bot_id: str
    symbol: str
    position: str
    closed_at: str


class MatchedTrade(CompletedTrade):
    proposal_id: str
    assessment_found: bool
    estimated_pnl_usdt: float | None
    current: ScoreResult | None
    proposed: ScoreResult | None
    eligibility_changed: bool | None
    leverage_changed: bool | None
    breadth_flag: bool | None


def utc_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ArgumentTypeError(
            "Use an ISO timestamp such as 2026-12-20T12:00:00Z"
        ) from None
    if parsed.utcoffset() != timedelta(0):
        raise ArgumentTypeError("Use an explicit UTC offset (Z or +00:00)")
    return parsed.astimezone(UTC)


def breadth_flag(evidence: dict, position: Position) -> bool | None:
    try:
        breadth = evidence["entry_breadth"]
        gainers, losers = breadth["gainers"], breadth["losers"]
        tape = evidence["entry_confirmation"]["votes"]["recent_tape"]
    except KeyError, TypeError:
        return None
    if (
        type(gainers) is not int
        or type(losers) is not int
        or min(gainers, losers) < 0
        or gainers + losers == 0
        or type(tape) is not bool
    ):
        return None
    opposing = losers if position == Position.long else gainers
    return 4 * opposing >= 3 * (gainers + losers) and not tape


def score_trade(
    evidence: dict, proposal: dict, weights: EntryScoreWeights
) -> ScoreResult | None:
    try:
        breakdown = entry_score_breakdown(evidence, weights=weights)
    except KeyError, TypeError, ValueError, IndexError, AttributeError:
        return None
    prepared_score = sum(factor["earned"] for factor in breakdown.values())
    eligible = prepared_score >= MIN_ENTRY_SCORE

    # Both variants use the same recorded quote award when placing the entry.
    quote_points = (
        (proposal.get("score_breakdown") or {}).get(ENTRY_QUOTE_SCORE_FACTOR) or {}
    ).get("earned")
    if type(quote_points) is not int or quote_points not in (0, 1):
        within_tolerance = (evidence.get("entry_quote_proximity") or {}).get(
            "within_tolerance"
        )
        quote_points = int(within_tolerance) if type(within_tolerance) is bool else None
    final_score = prepared_score + quote_points if quote_points is not None else None
    return {
        "prepared_score": prepared_score,
        "final_score": final_score,
        "eligible": eligible,
        "leverage": (
            entry_leverage_for_score(final_score)
            if eligible and final_score is not None
            else None
        ),
    }


def estimated_pnl(bot: BotModel, evidence: dict) -> float | None:
    """Estimate gross P&L on the recorded closing quantity for a linear contract."""
    deal = bot.deal
    contract = evidence.get("contract") or {}
    if contract.get("symbol") != bot.pair:
        return None
    multiplier = coerce_number(contract.get("multiplier"))
    if multiplier is None:
        return None
    values = (deal.opening_price, deal.closing_price, deal.closing_qty, multiplier)
    if not all(isfinite(value) and value > 0 for value in values):
        return None
    pnl = (
        (deal.closing_price - deal.opening_price)
        * deal.closing_qty
        * multiplier
        * position_direction(bot.position)
    )
    return pnl if isfinite(pnl) else None


def trade_summary(trades: list[MatchedTrade]) -> dict:
    def totals(rows: list[MatchedTrade]) -> dict:
        pnls = [
            pnl for trade in rows if (pnl := trade["estimated_pnl_usdt"]) is not None
        ]
        return {
            "trades": len(rows),
            "trades_with_estimated_pnl": len(pnls),
            "estimated_pnl_usdt": fsum(pnls) if pnls else None,
        }

    current_eligible = []
    proposed_eligible = []
    for trade in trades:
        if (current := trade["current"]) and (proposed := trade["proposed"]):
            if current["eligible"]:
                current_eligible.append(trade)
            if proposed["eligible"]:
                proposed_eligible.append(trade)
    return {
        "all_matched": totals(trades),
        "score_unavailable": sum(
            trade["current"] is None or trade["proposed"] is None for trade in trades
        ),
        "current_score_eligible": totals(current_eligible),
        "proposed_score_eligible": totals(proposed_eligible),
        "eligibility_changes": sum(
            trade["eligibility_changed"] is True for trade in trades
        ),
        "leverage_changes": sum(trade["leverage_changed"] is True for trade in trades),
        "breadth_flagged": totals(
            [trade for trade in trades if trade["breadth_flag"] is True]
        ),
        "breadth_unflagged": totals(
            [trade for trade in trades if trade["breadth_flag"] is False]
        ),
        "breadth_unavailable": totals(
            [trade for trade in trades if trade["breadth_flag"] is None]
        ),
    }


def analyze_scores(
    api: ProductionApi, database: Path, start: datetime, end: datetime
) -> dict:
    if start >= end:
        raise ValueError("--start must be earlier than --end")
    if not database.is_file():
        raise ValueError(f"Entry history database does not exist: {database}")
    lower, upper = start.timestamp(), end.timestamp()
    closed = [
        (stamp, bot)
        for bot in api.completed_futures_bots()
        if (stamp := timestamp_sort_key(bot.deal.closing_timestamp)) is not None
        and stamp > 0
        and lower <= stamp < upper
    ]
    history = WorkflowStore.read_entry_history(database, {bot.id for _, bot in closed})
    matched: list[MatchedTrade] = []
    unmatched: list[CompletedTrade] = []
    for stamp, bot in sorted(closed, key=lambda row: (row[0], row[1].id)):
        trade: CompletedTrade = {
            "bot_id": str(bot.id),
            "symbol": bot.pair,
            "position": bot.position,
            "closed_at": datetime.fromtimestamp(stamp, UTC).isoformat(),
        }
        if bot.id not in history:
            unmatched.append(trade)
            continue
        proposal_id, proposal, saved = history[bot.id]
        evidence = saved or {}
        position = Position(bot.position)
        candidate = evidence.get("candidate") or {}
        # Only replay evidence from the same directional setup as the filled bot.
        same_setup = (
            candidate.get("symbol") == bot.pair
            and candidate.get("position") == position
        )
        current = (
            score_trade(evidence, proposal, EntryScoreWeights()) if same_setup else None
        )
        proposed = (
            score_trade(evidence, proposal, PROPOSED_WEIGHTS) if same_setup else None
        )
        matched.append(
            {
                **trade,
                "proposal_id": proposal_id,
                "assessment_found": saved is not None,
                "estimated_pnl_usdt": estimated_pnl(bot, evidence),
                "current": current,
                "proposed": proposed,
                "eligibility_changed": (
                    current["eligible"] != proposed["eligible"]
                    if current and proposed
                    else None
                ),
                "leverage_changed": (
                    current["leverage"] != proposed["leverage"]
                    if current
                    and proposed
                    and current["final_score"] is not None
                    and proposed["final_score"] is not None
                    else None
                ),
                "breadth_flag": breadth_flag(evidence, position)
                if same_setup
                else None,
            }
        )

    losses = [
        (pnl, trade["bot_id"])
        for trade in matched
        if (pnl := trade["estimated_pnl_usdt"]) is not None and pnl < 0
    ]
    largest_loss = min(losses, default=None)
    excluded_id = largest_loss[1] if largest_loss else None
    return {
        "start_inclusive": start.isoformat(),
        "end_exclusive": end.isoformat(),
        "pnl_basis": "Gross USDT estimate from recorded fill prices, closing quantity and saved contract multiplier. Fees and funding are excluded. Fills and quantities are fixed.",
        "matched_trades": matched,
        "unmatched_trades": unmatched,
        "largest_loss_bot_id": excluded_id,
        "including_largest_loss": trade_summary(matched),
        "excluding_largest_loss": trade_summary(
            [trade for trade in matched if trade["bot_id"] != excluded_id]
        ),
    }
