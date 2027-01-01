"""Evidence preparation and decision handling for agent-made exit assessments."""

import asyncio
import json
import logging
from functools import partial
from pathlib import Path
from time import time
from typing import Literal
from uuid import UUID, uuid4

from pybinbot import (
    BotBase,
    BotModel,
    Position,
    Status,
    round_numbers,
)

from agent.shared.models import MarketObservation
from agent.exit.chop import chop_review
from agent.exit.notifications import send_update_notice
from agent.exit.proposals import (
    ExitDecision,
    ExitParameters,
    ExitProposal,
    exit_parameters,
)
from agent.exit.risk import check_stop_widening
from agent.exit.target import assessed_target
from agent.shared.stop_anchors import STOP_TIMEFRAMES, stop_anchors
from agent.shared.config import (
    PROPOSAL_TIMEOUT_SECONDS,
    Config,
    RUNTIME_DIR,
    ENTRY_DATABASE_PATH,
)
from agent.shared.chop import has_crossing_window
from agent.shared.context import (
    build_market_context,
    has_recent_candles,
    valid_observed_candles,
)
from agent.shared.market_wide import MarketWideCache
from agent.api.constants import (
    MANAGED_MANUAL_BOT_NAMES,
    PERCENT_DECIMALS,
    DECISION_WINDOW_SECONDS,
    UNCONFIRMED_WRITE_GRACE_SECONDS,
)
from agent.api.exceptions import CloseRejected, ProductionApiError
from agent.api.production import ProductionApi
from agent.api.utils import (
    safe_error_detail,
    validate_manual_bot,
)
from agent.shared.risk import widens_stop
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import Notifier

logger = logging.getLogger(__name__)

MAX_PARALLEL_PREPARATIONS = 4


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
    if now - captured_at > DECISION_WINDOW_SECONDS or captured_at > now + 10:
        raise ValueError("The market snapshot is too old for a new proposal")
    if decision.action != "UPDATE":
        raise ValueError("Only UPDATE creates a trailing parameter proposal")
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
        expires_at=now + PROPOSAL_TIMEOUT_SECONDS,
        reason=decision.reason,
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


def combine_15m(
    primary: MarketObservation | None,
    fallback: MarketObservation | None,
    now: float,
) -> MarketObservation | None:
    """Valid native 15m bars that had closed when read; primary bars win."""
    observations = [item for item in (fallback, primary) if item is not None]
    rows: dict[int, list] = {}
    observed_at = []
    for observation in observations:
        valid = valid_observed_candles(observation, 15, now)
        if valid:
            rows.update(valid)
            observed_at.append(observation.observed_at)
    if not rows:
        return None
    return MarketObservation(
        observed_at=max(observed_at), data=[rows[key] for key in sorted(rows)]
    )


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

    async def prepare_bot(bot: BotModel) -> dict:
        result: dict = {"bot_id": str(bot.id), "symbol": bot.pair}
        if has_fixed_take_profit(bot):
            return {**result, "status": "take-profit-managed"}
        if store.awaiting_response(bot.id, time()):
            return {**result, "status": "write-in-progress"}
        evidence: dict = {"symbol": bot.pair}
        try:
            # Refresh each symbol close to its assessment; never reuse stale data.
            # Two bots on one symbol share the read, but not each other's repairs.
            market = await shared.get(
                f"market:{bot.pair}",
                partial(asyncio.to_thread, api.market_snapshot, bot.pair),
            )
            market = market.model_copy(update={"sources": dict(market.sources)})
            fallback_intervals = {
                minutes
                for minutes in (3, 5)
                if not has_recent_candles(market, minutes, time())
            }
            # The 15m context and the crossing count read one window, so a
            # missing latest or interior bar is resolved before either.
            primary_15m = market.sources.get("candles_15")
            if not has_recent_candles(market, 15, time()) or not has_crossing_window(
                primary_15m.data if primary_15m else [], time()
            ):
                fallback_intervals.add(15)
            fallback_15m = None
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
                    observation = MarketObservation(
                        observed_at=candle_data["observed_at"],
                        data=candle_data["data"],
                    )
                    if minutes == 15:
                        fallback_15m = observation
                    else:
                        market.sources[f"candles_{minutes}"] = observation
                    candle_fallbacks[str(minutes)] = {
                        "source": "kucoin_futures_uta",
                        "interval": candle_data["source_interval"],
                        "observed_at": candle_data["observed_at"],
                        "bars": len(candle_data["data"]),
                    }
            combined_15m = combine_15m(primary_15m, fallback_15m, time())
            if combined_15m is not None:
                market.sources["candles_15"] = combined_15m
            evidence = await build_market_context(
                api,
                bot.pair,
                bot.position,
                market,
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
                return {**result, "status": "held", "reason": reason}
            evidence["stop_anchors"] = stop_anchors(evidence, bot.position)
            evidence["chop_review"] = await chop_review(
                api, bot, market, evidence, shared
            )
            opened = bot.deal.opening_timestamp
            if (
                len(evidence["stop_anchors"]) == len(STOP_TIMEFRAMES)
                and opened > 0
                and 0 <= time() * 1000 - opened <= 30 * 60 * 1000
            ):
                try:
                    evidence["fading_take_profit"] = {
                        "target_price": await assessed_target(
                            api, bot, evidence["exchange_position"]
                        ),
                        "policy": "one tick beyond fee-adjusted break-even; requires supported recovery",
                    }
                except Exception as error:
                    evidence["fading_take_profit"] = {
                        "unavailable": safe_error_detail(error)
                    }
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
            return {**result, "status": "ready", "evidence_file": str(path)}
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
            logger.error("Preparation failed for %s (%s)", bot.pair, reason)
            return {**result, "status": "error", "reason": reason}

    slots = asyncio.Semaphore(MAX_PARALLEL_PREPARATIONS)

    async def limited(bot: BotModel) -> dict:
        async with slots:
            return await prepare_bot(bot)

    return list(await asyncio.gather(*(limited(bot) for bot in bots)))


def is_assessed_position(prepared_bot: dict, current: BotModel) -> bool:
    """Whether settings and position are still the ones that the model saw."""
    settings = BotBase.model_validate(current.model_dump()).model_dump(mode="json")
    return all(
        prepared_bot.get(key) == value
        for key, value in settings.items()
        if key not in {"logs", "updated_at"}
    ) and all(
        prepared_bot.get("deal", {}).get(key) == getattr(current.deal, key)
        for key in ("opening_timestamp", "opening_price", "current_position_qty")
    )


async def submit_decision(
    config: Config,
    api: ProductionApi,
    store: WorkflowStore,
    telegram_bot: Notifier | None,
    bot_id: UUID,
    decision: ExitDecision,
    *,
    entry_database_path: Path | None = None,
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
    if (
        decision.action in {"HOLD", "TAKE_PROFIT", "CLOSE"}
        and decision.parameters != prepared_parameters
    ):
        raise ValueError(
            f"A {decision.action} decision must preserve the current parameters"
        )
    anchors = evidence.get("stop_anchors")
    partial_candle_evidence = anchors is not None and len(anchors) < len(
        STOP_TIMEFRAMES
    )
    reason = None
    if anchors is not None:
        if partial_candle_evidence and (
            decision.action in {"TAKE_PROFIT", "CLOSE"}
            or decision.parameters.trailing_profit
            != prepared_parameters.trailing_profit
            or decision.parameters.trailing_deviation
            != prepared_parameters.trailing_deviation
        ):
            reason = "Trailing and fading take-profit changes and closes require complete 3m, 5m and 15m evidence"
        elif decision.parameters.stop_loss != prepared_parameters.stop_loss and not any(
            anchors.values()
        ):
            reason = "An emergency stop change requires an intact confirmed swing"
    if reason:
        store.record_assessment(bot_id, evidence, {"action": "HOLD", "reason": reason})
        path.unlink()
        return {"status": "held", "action": "HOLD", "reason": reason}
    store.record_assessment(bot_id, evidence, decision.model_dump(mode="json"))
    path.unlink()
    if decision.action == "HOLD":
        return {"status": "recorded", "action": "HOLD"}
    current = await asyncio.to_thread(api.get_bot, bot_id)
    if not api.matches_market(current):
        return {
            "status": "superseded",
            "reason": "Bot no longer matches the configured exchange and fiat",
        }
    # Strategy bots are recorded, while agent and legacy terminal bots update.
    if current.name not in MANAGED_MANUAL_BOT_NAMES:
        return {"status": "recorded", "action": decision.action, "proposal": None}
    if exit_parameters(current) != prepared_parameters:
        return {
            "status": "superseded",
            "reason": "Bot parameters changed since prepare",
        }
    if decision.action in {"TAKE_PROFIT", "CLOSE"}:
        # Import locally: commands shares the reconciliation functions above.
        from agent.exit.commands import assessed_take_profit, close_bot
        from agent.exit.notifications import (
            send_assessed_close_notice,
            send_assessed_take_profit_notice,
        )

        validate_manual_bot(current)
        prepared_bot = evidence.get("bot", {})
        if not is_assessed_position(prepared_bot, current):
            return {
                "status": "superseded",
                "reason": "Bot settings or position changed since prepare",
            }
        if not -10 <= time() - evidence["captured_at"] <= DECISION_WINDOW_SECONDS:
            raise ValueError(f"The market snapshot is too old for {decision.action}")
        if telegram_bot is None:
            return {
                "status": "recorded",
                "action": decision.action,
                "proposal": "not-notified",
            }
        entry_store = WorkflowStore(entry_database_path or ENTRY_DATABASE_PATH)
        if decision.action == "CLOSE":

            def still_valid(latest: BotModel) -> None:
                # Claiming the close reads production and can take seconds.
                if not is_assessed_position(prepared_bot, latest):
                    raise CloseRejected("The position changed since the assessment")
                if time() - evidence["captured_at"] > DECISION_WINDOW_SECONDS:
                    raise CloseRejected("The assessment expired before the close")

            result = await close_bot(
                api,
                store,
                entry_store,
                config,
                current,
                uuid4().int % (2**63 - 1),
                source="Model close",
                check=still_valid,
            )
            try:
                await send_assessed_close_notice(
                    telegram_bot,
                    config,
                    result,
                    Position(current.position),
                    decision.reason,
                )
            except Exception as error:
                logger.warning(
                    "Close result notification failed (%s)", type(error).__name__
                )
            return result
        choppy_target = evidence.get("chop_review", {}).get("target_price")
        target = choppy_target or evidence.get("fading_take_profit", {}).get(
            "target_price"
        )
        if target is None or target != decision.target_price:
            raise ValueError(
                "TAKE_PROFIT must use the prepared fee-adjusted one-tick target"
            )
        result = await assessed_take_profit(
            api,
            store,
            entry_store,
            config,
            current,
            target,
            evidence["captured_at"],
            young_only=choppy_target is None,
        )
        try:
            await send_assessed_take_profit_notice(
                telegram_bot, config, result, decision.reason
            )
        except Exception as error:
            logger.warning(
                "Take-profit result notification failed (%s)", type(error).__name__
            )
        return result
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
    risk_check = {}
    if widens_stop(proposal.before.stop_loss, proposal.after.stop_loss):
        risk_budget = WorkflowStore(
            entry_database_path or ENTRY_DATABASE_PATH
        ).entry_risk_budget(bot_id)
        risk_check["validate_risk"] = partial(
            check_stop_widening,
            api,
            stop_loss=proposal.after.stop_loss,
            risk_budget=risk_budget,
        )
    payload = proposal.model_dump(mode="json")
    store.create(payload, config.chat_id)
    if not store.claim_proposal(proposal.id, chat_id=config.chat_id, now=time()):
        store.finish(proposal.id, applied=False, error="proposal-claim-failed")
        try:
            await send_update_notice(
                telegram_bot,
                config,
                proposal,
                position=Position(current.position),
                success=False,
                error="Proposal could not be claimed safely",
            )
        except Exception as delivery_error:
            logger.warning(
                "Skipped update notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return {"status": "update-skipped", "proposal": proposal.id}
    write_task = asyncio.create_task(
        asyncio.to_thread(
            api.update_deal,
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
            require_unarmed_trail=partial_candle_evidence,
            **risk_check,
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
            f"Update for proposal {proposal.id} {outcome} ({safe_error_detail(error)})",
        )
        try:
            await send_update_notice(
                telegram_bot,
                config,
                proposal,
                position=Position(current.position),
                success=False,
                error=f"{safe_error_detail(error)}; {outcome}",
            )
        except Exception as delivery_error:
            logger.warning(
                "Update failure notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return {"status": "update-failed", "proposal": proposal.id}
    store.finish(proposal.id, applied=True)
    await asyncio.to_thread(
        api.log,
        proposal.bot_id,
        f"Update applied for proposal {proposal.id}: {proposal.changes}",
    )
    try:
        await send_update_notice(
            telegram_bot,
            config,
            proposal,
            position=Position(current.position),
            success=True,
        )
    except Exception as error:
        logger.warning(
            "Exit update message delivery failed (%s)",
            type(error).__name__,
        )
    return {"status": "updated", "proposal": proposal.id}
