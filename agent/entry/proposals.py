"""Compact entry proposals; the shared listener alone executes approvals."""

from html import escape
from time import time
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field
from pybinbot import BotBase, Position
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

from agent.shared.config import bot_dashboard_url
from agent.shared.models import WorkflowConfig
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import send_html_message


class EntryProposal(BaseModel):
    # Shared persistence also carries its subject key and created bot identity.
    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    id: str = Field(default_factory=lambda: uuid4().hex, pattern=r"^[a-f0-9]{32}$")
    symbol: str = Field(pattern=r"^[A-Z0-9]+USDTM$")
    parameters: BotBase
    score: int = Field(ge=0, le=100)
    available_funds: float | None = Field(default=None, ge=0)
    entry_price: float = Field(gt=0)
    invalidation_price: float = Field(gt=0)
    created_at: float = Field(default_factory=time)
    expires_at: float
    gate_analysis: list[str] = Field(default_factory=list)

    @property
    def has_sufficient_funds(self) -> bool:
        return (
            self.available_funds is not None
            and self.parameters.fiat_order_size <= self.available_funds
        )


def gate_description(evidence: dict) -> list[str]:
    """Describe the worker's actual gates, without a second model interpretation."""
    confirmation = evidence.get("entry_confirmation", {})
    votes = confirmation.get("votes", {})
    direction = evidence["candidate"]["position"].upper()
    # Successful proposals have already passed the worker's hard gates, and the
    # direction is stated in the message title. Keep the bullets for useful
    # evidence and score context only.
    lines: list[str] = []
    for name, label in (
        ("book_pressure", "Book pressure"),
        ("recent_tape", "Recent tape"),
        ("symbol_cvd", "Symbol CVD"),
    ):
        value = confirmation.get("observations", {}).get(name)
        result = (
            "supports"
            if votes.get(name)
            else "opposes/neutral"
            if value is not None
            else "unavailable"
        )
        detail = f" ({value:+.3g})" if value is not None else ""
        lines.append(f"{label}: {result} {direction}{detail}")
    if confirmation:
        lines.append(f"Flow agreement: {confirmation['agreeing']}/3 (2 required)")
    liquidity = evidence.get("liquidity", {})
    tape = liquidity.get("tape", {})
    if "oldest_at" in tape:
        lines.append(
            f"Tape sample: {tape['count']} trades over {tape['newest_at'] - tape['oldest_at']:.1f}s"
        )
    book = liquidity.get("book", {})
    if "spread_bps" in book:
        depth = book["depth"]["50"]
        lines.append(
            f"Liquidity: {book['spread_bps']:.1f} bps spread; 50 bps depth ${depth['bid_usdt']:.0f} bid / ${depth['ask_usdt']:.0f} ask (score only)"
        )
    if "entry_structure" in evidence:
        lines.append(
            f"Swing structure: {'confirmed' if evidence['entry_structure'] else 'unconfirmed'} (optional)"
        )
    quality = evidence.get("trend_quality", {})
    if quality.get("directional_efficiency_1h") is not None:
        lines.append(
            f"Trend quality: efficiency {quality['directional_efficiency_1h']:.2f}; wicks {quality['wick_share_1h']:.0%} (score only)"
        )
    candidate = evidence["candidate"]
    if "rank" in candidate:
        lines.append(
            f"Ranking: {candidate['side']} #{candidate['rank']} (score context)"
        )
    if "leader_score_context" in candidate:
        lines.append(candidate["leader_score_context"])
    if market_context := evidence.get("market_trend_context"):
        lines.append(market_context)
    breadth = evidence.get("entry_breadth", {})
    if "gainers" in breadth:
        lines.append(
            f"Breadth: {breadth['gainers']} rising / {breadth['losers']} falling (optional)"
        )
    lines.extend(f"Score deduction: {gate}" for gate in evidence.get("soft_gates", []))
    if not evidence.get("soft_gates"):
        lines.append("Optional score gates: no deductions")
    return lines


async def send_entry_proposal(
    bot: Bot,
    config: WorkflowConfig,
    store: WorkflowStore,
    proposal: EntryProposal,
    *,
    status_line: str | None = None,
) -> None:
    if proposal.expires_at <= time():
        raise ValueError("The entry proposal has expired")
    if store.awaiting_response(proposal.symbol, time()):
        raise ValueError("This symbol already has an entry awaiting a response")
    text = entry_message_text(config, proposal, status_line=status_line)
    buttons = None
    if proposal.has_sufficient_funds:
        buttons = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        "✅ Approve",
                        callback_data=f"entry:{proposal.id}:approve",
                        style="success",
                    ),
                    InlineKeyboardButton(
                        "❌ Deny",
                        callback_data=f"entry:{proposal.id}:deny",
                        style="danger",
                    ),
                ]
            ]
        )
    # Entry and exit share WorkflowStore's proposal transitions but use separate DBs.
    payload = {**proposal.model_dump(mode="json"), "bot_id": proposal.symbol}
    if buttons is not None:
        store.create(payload, config.chat_id)
    try:
        message = await send_html_message(bot, config.chat_id, text, buttons)
    except TelegramError as error:
        if buttons is not None:
            store.finish(proposal.id, applied=False, error=type(error).__name__)
        raise RuntimeError(
            "Entry delivery failed or is uncertain; inspect before retrying"
        ) from None
    if buttons is not None:
        store.attach_message(payload, message.message_id)


def entry_message_text(
    config: WorkflowConfig,
    proposal: EntryProposal,
    *,
    status_line: str | None = None,
    bot_id: str | None = None,
) -> str:
    p = proposal.parameters
    link = (
        bot_dashboard_url(config.terminal_url, bot_id)
        if bot_id is not None
        else f"{config.terminal_url}/bots/futures/new/{proposal.symbol}"
    )
    dashboard_label = "Open bot dashboard" if bot_id is not None else "Open dashboard"
    lines = [
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a> · {Position(p.position).value.upper()}</b>',
        "",
        *([f"<b>{escape(status_line)}</b>"] if status_line else []),
        "<b>available funds</b>: "
        + (
            f"{proposal.available_funds:g} USDT"
            if proposal.available_funds is not None
            else "unavailable"
        ),
        *(
            [
                f"⚠️ Required margin {p.fiat_order_size:g} USDT exceeds available funds; approval disabled."
            ]
            if proposal.available_funds is not None
            and p.fiat_order_size > proposal.available_funds
            else []
        ),
        f"<b>Score</b>: {proposal.score}/100",
        f"<b>Entry</b>: {proposal.entry_price:g}",
        f"<b>Invalidation</b>: {proposal.invalidation_price:g}",
        f"<b>Margin</b>: {p.fiat_order_size:g} USDT · <b>{p.futures_leverage}x</b>",
        "<b>Trailing</b>: on",
        f"<b>stop_loss</b>: {p.stop_loss:g}%",
        f"<b>trailing_profit</b>: {p.trailing_profit:g}%",
        f"<b>trailing_deviation</b>: {p.trailing_deviation:g}%",
        f'<a href="{escape(link, quote=True)}">{dashboard_label}</a>',
        *(
            ["", *[f"• {escape(line)}" for line in proposal.gate_analysis]]
            if proposal.gate_analysis
            else []
        ),
    ]
    return "\n".join(lines)


async def send_auto_entry_notice(
    bot: Bot,
    config: WorkflowConfig,
    proposal: EntryProposal,
    *,
    status_line: str,
    bot_id: str | None = None,
) -> None:
    await send_html_message(
        bot,
        config.chat_id,
        entry_message_text(config, proposal, status_line=status_line, bot_id=bot_id),
        None,
    )
