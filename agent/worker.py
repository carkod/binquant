"""Evidence preparation and decision handling for agent-made exit assessments."""

import asyncio
import json
import logging
from uuid import UUID
from time import time

from pybinbot import BotModel
from telegram import Bot

from agent.config import RUNTIME_DIR, WorkflowConfig
from agent.market_context import build_market_context, finite_number
from agent.production import ProductionApi, validate_manual_bot
from agent.proposals import (
    APPROVAL_TIMEOUT_SECONDS,
    ExitDecision,
    ExitParameters,
    ExitProposal,
    ProposalStore,
    exit_parameters,
)
from agent.telegram import send_proposal
from pybinbot import FuturesMarketSnapshot


logger = logging.getLogger(__name__)


def decision_proposal(
    bot: BotModel,
    decision: ExitDecision,
    captured_at: float,
    now: float,
    *,
    current_price: float | None = None,
) -> ExitProposal | None:
    validate_manual_bot(bot)
    before = exit_parameters(bot)
    if decision.action == "HOLD":
        return None
    if now - captured_at > 180 or captured_at > now + 10:
        raise ValueError("The market snapshot is too old for a new proposal")
    after = decision.parameters
    if all(
        abs(getattr(after, key) - getattr(before, key)) < 0.25
        for key in type(before).model_fields
    ):
        return None
    if any(round(value, 2) != value for value in after.model_dump().values()):
        raise ValueError("AI parameters must have at most two decimal places")
    armed = bot.deal.trailing_stop_loss_price != 0
    price = bot.deal.current_price if current_price is None else current_price
    losing = (
        price > bot.deal.opening_price
        if bot.position == "short"
        else price < bot.deal.opening_price
    )
    if (armed or losing) and after.stop_loss > before.stop_loss:
        raise ValueError("The proposal widens protection on an armed or losing bot")
    if armed and after.trailing_deviation > before.trailing_deviation:
        raise ValueError("The proposal loosens an armed trail")
    return ExitProposal(
        bot_id=bot.id,
        symbol=bot.pair,
        before=before,
        after=after,
        created_at=now,
        expires_at=now + APPROVAL_TIMEOUT_SECONDS,
    )


def evidence_path(bot_id: UUID):
    return RUNTIME_DIR / f"evidence-{bot_id}.json"


async def prepare_assessments(
    api: ProductionApi, store: ProposalStore, *, symbol: str | None = None
) -> list[dict]:
    """Fetch fresh evidence for the active bots and save it for the deciding agent."""
    bots = await asyncio.to_thread(api.active_futures_bots)
    if symbol:
        bots = [bot for bot in bots if bot.pair == symbol.upper()]
    RUNTIME_DIR.mkdir(exist_ok=True)
    markets: dict[str, FuturesMarketSnapshot] = {}
    results = []
    for bot in bots:
        result: dict = {"bot_id": str(bot.id), "symbol": bot.pair}
        if store.awaiting_response(bot.id, time()):
            results.append({**result, "status": "awaiting-approval"})
            continue
        evidence: dict = {"symbol": bot.pair}
        try:
            # Refresh each symbol close to its assessment; never reuse stale data.
            market = await asyncio.to_thread(api.market_snapshot, bot.pair)
            markets[bot.pair] = market
            benchmark = markets.get("XBTUSDTM")
            if benchmark is None or time() - benchmark.captured_at > 180:
                try:
                    benchmark = await asyncio.to_thread(api.market_snapshot, "XBTUSDTM")
                    markets["XBTUSDTM"] = benchmark
                except Exception:
                    benchmark = None
            evidence = await asyncio.to_thread(
                build_market_context, api, bot, market, benchmark
            )
            if evidence["blockers"]:
                store.supersede_pending(bot.id)
                reason = evidence["blockers"]
                store.record_assessment(
                    bot.id, evidence, {"action": "HOLD", "reason": reason}
                )
                results.append({**result, "status": "held", "reason": reason})
                continue
            path = evidence_path(bot.id)
            path.write_text(
                json.dumps(
                    {
                        "parameters": exit_parameters(bot).model_dump(),
                        "evidence": evidence,
                        "previous_decision": store.previous_decision(bot.id),
                    },
                    allow_nan=False,
                )
            )
            results.append({**result, "status": "ready", "evidence_file": str(path)})
        except Exception as error:
            store.supersede_pending(bot.id)
            store.record_assessment(
                bot.id, evidence, {"action": "HOLD", "reason": type(error).__name__}
            )
            results.append(
                {**result, "status": "error", "reason": type(error).__name__}
            )
            logger.error(
                "Preparation failed for %s (%s)", bot.pair, type(error).__name__
            )
    return results


async def submit_decision(
    config: WorkflowConfig,
    api: ProductionApi,
    store: ProposalStore,
    telegram_bot: Bot | None,
    bot_id: UUID,
    decision: ExitDecision,
) -> dict:
    """Validate an agent decision against its prepared evidence; propose it if needed."""
    path = evidence_path(bot_id)
    if not path.is_file():
        raise RuntimeError("No prepared evidence for this bot; run 'prepare' first")
    prepared = json.loads(path.read_text())
    evidence = prepared["evidence"]
    prepared_parameters = ExitParameters.model_validate(prepared["parameters"])
    if decision.action == "HOLD" and decision.parameters != prepared_parameters:
        raise ValueError("A HOLD decision must preserve the current parameters")
    store.record_assessment(bot_id, evidence, decision.model_dump(mode="json"))
    path.unlink()
    if decision.action == "HOLD":
        store.supersede_pending(bot_id)
        return {"status": "recorded", "action": "HOLD"}
    current = await asyncio.to_thread(api.get_bot, bot_id)
    # Strategy bots are recorded but never taken over; only terminal bots update.
    if current.name != "terminal":
        return {"status": "recorded", "action": "UPDATE", "proposal": None}
    if exit_parameters(current) != prepared_parameters:
        store.supersede_pending(bot_id)
        return {
            "status": "superseded",
            "reason": "Bot parameters changed since prepare",
        }
    proposal = decision_proposal(
        current,
        decision,
        evidence["captured_at"],
        time(),
        current_price=finite_number(evidence["contract"]["lastTradePrice"]),
    )
    if proposal is None or not store.should_notify(proposal, time()):
        return {"status": "recorded", "action": "UPDATE", "proposal": None}
    if telegram_bot is None:
        return {"status": "recorded", "action": "UPDATE", "proposal": "not-notified"}
    await send_proposal(telegram_bot, config, store, api, proposal)
    return {"status": "recorded", "action": "UPDATE", "proposal": proposal.id}
