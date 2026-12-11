"""Evidence preparation and decision handling for agent-made exit assessments."""

import asyncio
import json
import logging
from time import time
from typing import Literal
from uuid import UUID

from pybinbot import (
    BotModel,
    FuturesMarketSnapshot,
    MarketObservation,
    Status,
    round_numbers,
)
from telegram import Bot

from agent.exit.notifications import send_auto_approval_notice
from agent.exit.proposals import (
    ExitDecision,
    ExitParameters,
    ExitProposal,
    exit_parameters,
)
from agent.shared.config import APPROVAL_TIMEOUT_SECONDS, Config, RUNTIME_DIR
from agent.shared.context import build_market_context, has_recent_candles
from agent.shared.market_wide import MarketWideCache
from agent.shared.production import (
    MANAGED_MANUAL_BOT_NAMES,
    PERCENT_DECIMALS,
    UNCONFIRMED_WRITE_GRACE_SECONDS,
    ProductionApi,
    ProductionApiError,
    validate_manual_bot,
)
from agent.shared.store import WorkflowStore

logger = logging.getLogger(__name__)


def decision_proposal(
    bot: BotModel,
    decision: ExitDecision,
    captured_at: float,
    now: float,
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
    if any(
        round_numbers(value, PERCENT_DECIMALS) != value
        for value in after.model_dump().values()
    ):
        raise ValueError(
            f"AI parameters must have at most {PERCENT_DECIMALS} decimal places"
        )
    return ExitProposal(
        bot_id=bot.id,
        symbol=bot.pair,
        before=before,
        after=after,
        created_at=now,
        expires_at=now + APPROVAL_TIMEOUT_SECONDS,
    )


async def reconcile_uncertain_exits(
    api: ProductionApi, store: WorkflowStore, now: float
) -> None:
    """Release locks of unconfirmed writes once production shows their outcome.

    An exit update is applied when the bot shows the new parameters, superseded
    when it shows parameters from neither side, and failed when the bot is no
    longer active or, after the grace period, still shows the old parameters.
    A panic close is completed once the bot is closed with no position, and
    failed if the bot is still active after the grace period. A bot production
    cannot read keeps its lock. Configuration and unknown legacy operations
    require explicit operator release: bot settings alone cannot prove activation.
    """
    for row in store.uncertain_proposals():
        proposal = ExitProposal.model_validate(row["payload"])
        try:
            bot = await asyncio.to_thread(api.get_bot, proposal.bot_id)
        except Exception as error:
            logger.warning(
                "Cannot reconcile proposal %s yet (%s)", row["id"], type(error).__name__
            )
            continue
        settled = now - (row["decided_at"] or now) >= UNCONFIRMED_WRITE_GRACE_SECONDS
        current = exit_parameters(bot)
        status: Literal["applied", "failed", "superseded"]
        if bot.status != Status.active:
            status, reason = "failed", "bot is no longer active"
        elif current == proposal.after:
            status, reason = "applied", "production shows the new parameters"
        elif current != proposal.before:
            status, reason = "superseded", "parameters changed outside this proposal"
        elif settled:
            status, reason = "failed", "production still shows the old parameters"
        else:
            continue
        store.resolve_uncertain(row["id"], status=status, reason=reason)
        await asyncio.to_thread(
            api.log,
            bot.id,
            f"Unconfirmed proposal {row['id']} resolved as {status}: {reason}",
        )
    for command in store.uncertain_panic_commands():
        # Active/inactive status cannot verify a two-stage settings update.
        # Unknown legacy local commands may also have been configuration writes.
        # take_profit_close belongs to the removed local monitor; old rows are
        # still closes and are reconciled the same way.
        if command["operation_kind"] not in {"panic_close", "take_profit_close"}:
            continue
        try:
            bot = await asyncio.to_thread(api.get_bot, UUID(command["bot_id"]))
        except Exception as error:
            logger.warning(
                "Cannot reconcile panic close for %s yet (%s)",
                command["symbol"],
                type(error).__name__,
            )
            continue
        closed = (
            bot.status in {Status.completed, Status.closed, Status.inactive}
            and bot.deal.current_position_qty == 0
        )
        if closed:
            outcome, reason = "completed", "bot is closed with no position"
        elif (
            bot.status == Status.active
            and now - command["recorded_at"] >= UNCONFIRMED_WRITE_GRACE_SECONDS
        ):
            outcome, reason = "failed", "bot is still active"
        else:
            continue
        store.finish_panic_command(
            command["chat_id"], command["message_id"], status=outcome, error=reason
        )
        await asyncio.to_thread(
            api.log, bot.id, f"Unconfirmed panic close resolved as {outcome}: {reason}"
        )


def has_fixed_take_profit(bot: BotModel) -> bool:
    """A fixed take profit is saved: trailing is off and a percentage is set.

    Binbot places and keeps the exchange order, so the agent keeps no state for
    it. Model assessments only tune trailing parameters and would not fit a bot
    that exits at a fixed price.
    """
    return not bot.trailing and bot.take_profit > 0


def evidence_path(bot_id: UUID):
    return RUNTIME_DIR / f"evidence-{bot_id}.json"


async def prepare_assessments(
    api: ProductionApi,
    store: WorkflowStore,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
) -> list[dict]:
    """Fetch fresh evidence for the active bots and save it for the deciding agent."""
    await reconcile_uncertain_exits(api, store, time())
    shared = MarketWideCache()
    bots = await asyncio.to_thread(api.active_futures_bots)
    if symbol:
        bots = [bot for bot in bots if bot.pair == symbol.upper()]
    if bot_id is not None:
        bots = [bot for bot in bots if bot.id == bot_id]
    RUNTIME_DIR.mkdir(exist_ok=True)
    markets: dict[str, FuturesMarketSnapshot] = {}
    results = []
    for bot in bots:
        result: dict = {"bot_id": str(bot.id), "symbol": bot.pair}
        if has_fixed_take_profit(bot):
            results.append({**result, "status": "take-profit-managed"})
            continue
        if store.awaiting_response(bot.id, time()):
            results.append({**result, "status": "write-in-progress"})
            continue
        evidence: dict = {"symbol": bot.pair}
        try:
            # Refresh each symbol close to its assessment; never reuse stale data.
            market = markets.get(bot.pair)
            if market is None or time() - market.captured_at > 30:
                market = await asyncio.to_thread(api.market_snapshot, bot.pair)
                markets[bot.pair] = market
            fallback_intervals = {
                minutes
                for minutes in (3, 5)
                if not has_recent_candles(market, minutes, time())
            }
            candle_fallbacks = {}
            if fallback_intervals and isinstance(api, ProductionApi):
                try:
                    fetched = await asyncio.to_thread(
                        api.market_candle_fallbacks, bot.pair, fallback_intervals
                    )
                except Exception as error:
                    fetched = {
                        minutes: {"error": type(error).__name__}
                        for minutes in fallback_intervals
                    }
                for minutes, candle_data in fetched.items():
                    if "data" not in candle_data:
                        candle_fallbacks[str(minutes)] = {
                            "source": "kucoin_futures_uta",
                            "error": candle_data.get("error", "Unavailable"),
                        }
                        continue
                    market.sources[f"candles_{minutes}"] = MarketObservation(
                        observed_at=candle_data["observed_at"],
                        data=candle_data["data"],
                    )
                    candle_fallbacks[str(minutes)] = {
                        "source": "kucoin_futures_uta",
                        "interval": candle_data["source_interval"],
                        "observed_at": candle_data["observed_at"],
                        "bars": len(candle_data["data"]),
                    }
            benchmark = markets.get("XBTUSDTM")
            if benchmark is None or time() - benchmark.captured_at > 30:
                try:
                    benchmark = await asyncio.to_thread(api.market_snapshot, "XBTUSDTM")
                    markets["XBTUSDTM"] = benchmark
                except Exception:
                    benchmark = None
            evidence = await build_market_context(
                api,
                bot.pair,
                bot.position,
                market,
                benchmark,
                bot=bot,
                shared=shared,
            )
            if candle_fallbacks:
                evidence["candle_fallbacks"] = candle_fallbacks
            if evidence["blockers"]:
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
            # ProductionApiError messages are sanitized at the API boundary.
            reason = (
                str(error)
                if isinstance(error, ProductionApiError)
                else type(error).__name__
            )
            store.record_assessment(
                bot.id, evidence, {"action": "HOLD", "reason": reason}
            )
            results.append({**result, "status": "error", "reason": reason})
            logger.error("Preparation failed for %s (%s)", bot.pair, reason)
    return results


async def submit_decision(
    config: Config,
    api: ProductionApi,
    store: WorkflowStore,
    telegram_bot: Bot | None,
    bot_id: UUID,
    decision: ExitDecision,
) -> dict:
    """Validate an agent decision against its prepared evidence; propose it if needed."""
    if has_fixed_take_profit(await asyncio.to_thread(api.get_bot, bot_id)):
        return {"status": "take-profit-managed", "action": "HOLD", "proposal": None}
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
        return {"status": "recorded", "action": "HOLD"}
    current = await asyncio.to_thread(api.get_bot, bot_id)
    # Strategy bots are recorded, while agent and legacy terminal bots update.
    if current.name not in MANAGED_MANUAL_BOT_NAMES:
        return {"status": "recorded", "action": "UPDATE", "proposal": None}
    if exit_parameters(current) != prepared_parameters:
        return {
            "status": "superseded",
            "reason": "Bot parameters changed since prepare",
        }
    proposal = decision_proposal(
        current,
        decision,
        evidence["captured_at"],
        time(),
    )
    if proposal is None or store.awaiting_response(proposal.bot_id, time()):
        return {"status": "recorded", "action": "UPDATE", "proposal": None}
    if telegram_bot is None:
        return {"status": "recorded", "action": "UPDATE", "proposal": "not-notified"}
    payload = proposal.model_dump(mode="json")
    store.create(payload, config.chat_id)
    if not store.begin_auto_approval(
        proposal.id,
        chat_id=config.chat_id,
        user_id=config.approver_id,
        now=time(),
    ):
        store.finish(proposal.id, applied=False, error="auto-approval-claim-failed")
        try:
            await send_auto_approval_notice(
                telegram_bot,
                config,
                proposal,
                success=False,
                error="Proposal could not be claimed safely",
            )
        except Exception as delivery_error:
            logger.warning(
                "Auto-approval skipped notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return {"status": "auto-approval-skipped", "proposal": proposal.id}
    write_task = asyncio.create_task(
        asyncio.to_thread(
            api.update_deal,
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    )
    try:
        await asyncio.shield(write_task)
    except asyncio.CancelledError:
        try:
            await asyncio.shield(write_task)
        except Exception as error:
            store.finish_failed_write(proposal.id, error)
        else:
            store.finish(proposal.id, applied=True)
        raise
    except Exception as error:
        if store.finish_failed_write(proposal.id, error):
            outcome = (
                "is unconfirmed; the bot stays locked until production shows "
                "the outcome"
            )
        else:
            outcome = "failed; nothing was saved"
        await asyncio.to_thread(
            api.log,
            proposal.bot_id,
            f"Auto-approval for proposal {proposal.id} {outcome} "
            f"({type(error).__name__})",
        )
        try:
            await send_auto_approval_notice(
                telegram_bot,
                config,
                proposal,
                success=False,
                error=f"{type(error).__name__}; {outcome}",
            )
        except Exception as delivery_error:
            logger.warning(
                "Auto-approval failure notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return {"status": "auto-approval-failed", "proposal": proposal.id}
    store.finish(proposal.id, applied=True)
    await asyncio.to_thread(
        api.log,
        proposal.bot_id,
        f"Auto-approval applied for proposal {proposal.id}: {proposal.changes}",
    )
    try:
        await send_auto_approval_notice(telegram_bot, config, proposal, success=True)
    except Exception as error:
        logger.warning(
            "Auto-approved exit message delivery failed (%s)",
            type(error).__name__,
        )
    return {"status": "auto-approved", "proposal": proposal.id}
