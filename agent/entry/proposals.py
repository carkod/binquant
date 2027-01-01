"""Compact entry notices and validated entry parameters."""

from datetime import UTC, datetime
from html import escape
from math import inf, isfinite
from time import time
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field
from pybinbot import BotBase, EntryMode, Position
from telegram.error import TelegramError

from agent.api.constants import MAX_ENTRY_STOP_RISK_USDT
from agent.entry.decisions import ModelReasons
from agent.shared.config import Config
from agent.shared.models import DecisionProvenance
from agent.shared.telegram_notifications import Notifier, send_html_message


class EntryProposal(BaseModel):
    # Shared persistence also carries its subject key and created bot identity.
    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    id: str = Field(default_factory=lambda: uuid4().hex, pattern=r"^[a-f0-9]{32}$")
    symbol: str
    parameters: BotBase
    score: int = Field(ge=0, le=100)
    available_funds: float | None = Field(default=None, ge=0)
    entry_price: float = Field(gt=0)
    invalidation_price: float = Field(gt=0)
    risk_stop: float | None = Field(default=None, gt=0)
    stop_boundary: float | None = Field(default=None, gt=0)
    tick_size: float | None = Field(default=None, gt=0)
    contract_multiplier: float | None = Field(default=None, gt=0)
    risk_budget: float | None = Field(default=None, gt=0)
    estimated_risk: float | None = Field(default=None, gt=0)
    trigger: float | None = Field(default=None, gt=0)
    max_chase: float | None = Field(default=None, gt=0)
    stretch_limit: float | None = Field(default=None, gt=0)
    requires_pullback: bool = False
    created_at: float = Field(default_factory=time)
    expires_at: float
    score_breakdown: dict[str, dict[str, int]] = Field(default_factory=dict)
    scoring_revision: str | None = None
    baseline_score: int | None = Field(default=None, ge=0, le=100)
    baseline_paper_score: int | None = Field(default=None, ge=0, le=100)
    model_score: int | None = Field(default=None, ge=0, le=100)
    model_score_reason: str | None = Field(default=None, max_length=500)
    model_verdict: Literal["TAKE", "SKIP"] | None = None
    model_reasons: ModelReasons | None = None
    decision_provenance: DecisionProvenance | None = None
    gate_analysis: list[str] = Field(default_factory=list)
    paper: bool = False

    @property
    def risk_cap(self) -> float:
        # The loss cap protects real money. Every agent entry is measured on paper.
        return inf if self.paper else MAX_ENTRY_STOP_RISK_USDT

    @property
    def has_sufficient_funds(self) -> bool:
        return (
            self.available_funds is not None
            and self.parameters.fiat_order_size <= self.available_funds
        )


def _mapping(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if isfinite(value) else None


def gate_description(evidence: dict) -> list[str]:
    """Describe the worker's actual gates, without a second model interpretation.

    Every field is optional here: a line whose inputs are missing or malformed is
    left out, so describing the evidence can never stop an eligible entry.
    """
    confirmation = _mapping(evidence.get("entry_confirmation"))
    votes = _mapping(confirmation.get("votes"))
    observations = _mapping(confirmation.get("observations"))
    candidate = _mapping(evidence.get("candidate"))
    direction = str(candidate.get("position", "")).upper()
    # Successful proposals have already passed the worker's hard gates, and the
    # direction is stated in the message title. Keep the bullets for useful
    # evidence and score context only.
    lines: list[str] = []
    for name, label in (
        ("book_pressure", "Book pressure"),
        ("recent_tape", "Recent tape"),
        ("symbol_cvd", "Symbol CVD"),
        ("open_interest", "Open interest (5m)"),
    ):
        value = _number(observations.get(name))
        result = (
            "supports"
            if votes.get(name)
            else "opposes/neutral"
            if value is not None
            else "unavailable"
        )
        detail = f" ({value:+.3g})" if value is not None else ""
        lines.append(f"{label}: {result} {direction}{detail}")
    agreeing = _number(confirmation.get("agreeing"))
    if agreeing is not None:
        lines.append(f"Flow agreement: {agreeing:g}/4 (2 required)")
    liquidity = _mapping(evidence.get("liquidity"))
    tape = _mapping(liquidity.get("tape"))
    count = _number(tape.get("count"))
    newest, oldest = _number(tape.get("newest_at")), _number(tape.get("oldest_at"))
    if count is not None and newest is not None and oldest is not None:
        lines.append(f"Tape sample: {count:g} trades over {newest - oldest:.1f}s")
    book = _mapping(liquidity.get("book"))
    spread = _number(book.get("spread_bps"))
    depth = _mapping(_mapping(book.get("depth")).get("50"))
    bid, ask = _number(depth.get("bid_usdt")), _number(depth.get("ask_usdt"))
    if spread is not None and bid is not None and ask is not None:
        lines.append(
            f"Liquidity: {spread:.1f} bps spread; 50 bps depth ${bid:.0f} bid / ${ask:.0f} ask (score only)"
        )
    elif spread is not None:
        lines.append(f"Liquidity: {spread:.1f} bps spread (score only)")
    proximity = _mapping(evidence.get("entry_quote_proximity"))
    gap = _number(proximity.get("gap_bps"))
    tolerance = _number(proximity.get("tolerance_bps"))
    if gap is not None and tolerance is not None:
        lines.append(f"Entry quote gap: {gap:.1f} bps (allowance {tolerance:.1f} bps)")
    if "entry_structure" in evidence:
        lines.append(
            f"Swing structure: {'confirmed' if evidence['entry_structure'] else 'unconfirmed'} (optional)"
        )
    quality = _mapping(evidence.get("trend_quality"))
    efficiency = _number(quality.get("directional_efficiency_1h"))
    wicks = _number(quality.get("wick_share_1h"))
    if efficiency is not None:
        wick_detail = f"; wicks {wicks:.0%}" if wicks is not None else ""
        lines.append(
            f"Trend quality: efficiency {efficiency:.2f}{wick_detail} (score only)"
        )
    if "rank" in candidate:
        side = candidate.get("side", "unknown")
        if candidate.get("rank_source") == "rank_change":
            side = f"{side} one-hour rank change"
        lines.append(f"Ranking: {side} #{candidate['rank']} (score context)")
    if leader_context := candidate.get("leader_score_context"):
        lines.append(str(leader_context))
    previous_rank = _number(candidate.get("previous_leader_rank"))
    current_rank = _number(candidate.get("leader_rank"))
    if previous_rank is not None and current_rank is not None:
        lines.append(f"Directional leaderboard: #{previous_rank:g} → #{current_rank:g}")
    if market_context := evidence.get("market_trend_context"):
        lines.append(str(market_context))
    if report_context := _mapping(evidence.get("weekly_report")).get("context"):
        lines.append(str(report_context))
    crossings = _mapping(evidence.get("price_crossings"))
    if summary := crossings.get("summary"):
        lines.append(str(summary))
    elif counts := _mapping(crossings.get("counts")):
        count = counts.get("15")
        lines.append(
            f"Six-hour 15m crossings: {count if count is not None else 'unknown'}"
        )
    breadth = _mapping(evidence.get("entry_breadth"))
    gainers, losers = _number(breadth.get("gainers")), _number(breadth.get("losers"))
    if gainers is not None and losers is not None:
        lines.append(f"Breadth: {gainers:g} rising / {losers:g} falling (optional)")
    if "btc_trend" in evidence:
        btc_change = _number(_mapping(evidence["btc_trend"]).get("change_pct"))
        lines.append(
            f"BTC 1h close-to-close: {btc_change:+.2f}%"
            if btc_change is not None
            else "BTC 1h trend unavailable"
        )
    soft_gates = evidence.get("soft_gates")
    soft_gates = soft_gates if isinstance(soft_gates, list) else []
    crossing_penalties = crossings.get("soft_penalties", [])
    lines.extend(
        f"Score deduction: {gate}"
        for gate in soft_gates
        if gate not in crossing_penalties
    )
    if not soft_gates and not evidence.get("score_breakdown"):
        lines.append("Optional score gates: no deductions")
    return lines


async def send_entry_notice(
    bot: Notifier,
    config: Config,
    proposal: EntryProposal,
    *,
    status_line: str | None = None,
) -> None:
    if proposal.expires_at <= time():
        raise ValueError("The entry proposal has expired")
    text = entry_message_text(config, proposal, status_line=status_line)
    try:
        await send_html_message(bot, config.chat_id, text, None)
    except TelegramError:
        raise RuntimeError(
            "Entry notice delivery failed or is uncertain; inspect before retrying"
        ) from None


def entry_message_text(
    config: Config,
    proposal: EntryProposal,
    *,
    status_line: str | None = None,
    bot_id: str | None = None,
    entry_expires_at: float | None = None,
) -> str:
    p = proposal.parameters
    link = (
        config.bot_dashboard_url(bot_id)
        if bot_id is not None
        else f"{config.terminal_url}/bots/futures/new/{proposal.symbol}"
    )
    dashboard_label = "Open bot dashboard" if bot_id is not None else "Open dashboard"
    possible_points = sum(
        points["possible"] for points in proposal.score_breakdown.values()
    )
    lines = [
        *([f"<b>{escape(status_line)}</b>"] if status_line else []),
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a> · {Position(p.position).value.upper()}</b>',
        f"<b>Score</b>: {proposal.score}/{possible_points or 100}",
        "",
        "• <b>Available funds</b>: "
        + (
            "unlimited (paper)"
            if proposal.paper
            else f"{proposal.available_funds:g} {proposal.parameters.fiat}"
            if proposal.available_funds is not None
            else "unavailable"
        ),
        *(
            [
                f"⚠️ Required margin {p.fiat_order_size:g} {p.fiat} exceeds available funds; bot not opened."
            ]
            if proposal.available_funds is not None
            and p.fiat_order_size > proposal.available_funds
            else []
        ),
        f"• <b>Entry mode</b>: {EntryMode(p.entry_mode).value}",
        (
            f"• <b>Entry limit</b>: {proposal.entry_price:g}"
            if p.entry_mode == EntryMode.conditional_limit
            else f"• <b>Entry reference</b>: {proposal.entry_price:g} (immediate)"
        ),
        *(
            [
                "• <b>Entry expires</b>: "
                + datetime.fromtimestamp(entry_expires_at / 1000, UTC).strftime(
                    "%Y-%m-%d %H:%M:%S UTC"
                )
            ]
            if p.entry_mode == EntryMode.conditional_limit
            and entry_expires_at is not None
            else []
        ),
        f"• <b>Estimated stop</b>: {proposal.invalidation_price:g} (fill-relative)",
        f"• <b>Margin</b>: {p.fiat_order_size:g} {p.fiat} · <b>{p.futures_leverage}x</b>",
        *(
            [
                (
                    f"• <b>Estimated loss at {proposal.risk_stop:g}</b>: {proposal.estimated_risk:.2f} {proposal.parameters.fiat}"
                    if p.entry_mode == EntryMode.conditional_limit
                    else f"• <b>Estimated loss at stop</b>: {proposal.estimated_risk:.2f} {proposal.parameters.fiat}"
                )
            ]
            if proposal.estimated_risk is not None and proposal.risk_stop is not None
            else []
        ),
        "• <b>Trailing</b>: on",
        f"• <b>stop_loss</b>: {p.stop_loss:g}%",
        f"• <b>trailing_profit</b>: {p.trailing_profit:g}%",
        f"• <b>trailing_deviation</b>: {p.trailing_deviation:g}%",
        f'<a href="{escape(link, quote=True)}">{dashboard_label}</a>',
        *(
            ["", *[f"• {escape(line)}" for line in proposal.gate_analysis]]
            if proposal.gate_analysis
            and not (proposal.score_breakdown or proposal.model_score_reason)
            else []
        ),
    ]
    if proposal.score_breakdown or proposal.model_score_reason:
        points = []
        if proposal.model_reasons is not None:
            reasons = proposal.model_reasons.labelled()
            points.append(
                f"• <b>Reasons for the trade</b> · {proposal.model_reasons.supporting}/{len(reasons)}"
            )
            points.extend(
                f"{'✅' if reason.supports else '❌'} {escape(label)} · {escape(reason.note)}"
                for label, reason in reasons
            )
        points.extend(
            f"• {escape(name)} · {item['earned']}/{item['possible']}"
            for name, item in proposal.score_breakdown.items()
        )
        if proposal.model_score_reason:
            if proposal.model_verdict is not None:
                points.append(
                    f"• Model verdict (not applied) · {proposal.model_verdict}"
                )
            points.append(f"• Model assessment · {escape(proposal.model_score_reason)}")
            if proposal.baseline_paper_score is not None:
                points.append(
                    f"• Rule-based paper score · {proposal.baseline_paper_score}/100"
                )
        details = [f"• {escape(line)}" for line in proposal.gate_analysis]
        lines.extend(
            [
                "",
                "<blockquote expandable><b>Scoring breakdown</b>",
                *(
                    [f"• Scoring revision · {escape(proposal.scoring_revision)}"]
                    if proposal.scoring_revision is not None
                    else []
                ),
                *points,
                "",
                *details,
                "</blockquote>",
            ]
        )
    return "\n".join(lines)


async def send_auto_entry_notice(
    bot: Notifier,
    config: Config,
    proposal: EntryProposal,
    *,
    status_line: str,
    bot_id: str | None = None,
    entry_expires_at: float | None = None,
) -> None:
    await send_html_message(
        bot,
        config.chat_id,
        entry_message_text(
            config,
            proposal,
            status_line=status_line,
            bot_id=bot_id,
            entry_expires_at=entry_expires_at,
        ),
        None,
    )
