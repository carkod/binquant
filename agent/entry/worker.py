"""Prepare production entry evidence and record the invoking agent's decision."""

import asyncio
import json
import logging
import re
from copy import deepcopy
from functools import partial
from math import isfinite
from time import time
from uuid import uuid4

from aiohttp import ClientError
from pybinbot import (
    EntryMode,
    Position,
    Status,
    coerce_number,
)

from agent.shared.models import DecisionProvenance, MarketObservation
from agent.entry.decisions import EntryDecision
from agent.entry.proposals import (
    EntryProposal,
    gate_description,
    send_auto_entry_notice,
    send_entry_notice,
)
from agent.entry.rules import (
    ENTRY_MOVER_SNAPSHOT_LIMIT,
    ENTRY_QUOTE_SCORE_FACTOR,
    ENTRY_SCORING_REVISION,
    MIN_ENTRY_SCORE,
    PAPER_ENTRY_SCORING_REVISION,
    PAPER_MODEL_SCORING_REVISION,
    PULLBACK_CONFIRMATION_SECONDS,
    entry_breadth,
    entry_btc_trend,
    entry_confirmation,
    entry_eligibility_deadline,
    entry_leverage_for_score,
    entry_momentum_deadline,
    entry_pullback,
    entry_quote_proximity,
    entry_structure,
    entry_score_breakdown,
    open_interest_evidence,
    paper_entry_score_breakdown,
    price_action_quality,
    price_crossing_quality,
    ranked_candidates,
    stop_anchor_issue,
    trend_quality,
    validate_ranking,
    weekly_report_evidence,
)
from agent.entry.sizing import (
    check_entry_risk_cap,
    estimate_entry_risk,
    projected_stop_price,
    recheck_entry_price,
)
from agent.shared.config import Config, ENTRY_RUNTIME_DIR as RUNTIME_DIR
from agent.shared.context import (
    build_market_context,
    has_recent_candles,
    merge_candle_observations,
    valid_observed_candles,
)
from agent.shared.market_wide import (
    BREADTH,
    BTC_HOURLY_CANDLES,
    FASTEST_MOVERS,
    GAINERS_LOSERS,
    MarketWideCache,
)
from agent.api.constants import (
    ENTRY_BOT_NAME,
    ENTRY_RISK_USDT,
    UNCONFIRMED_WRITE_GRACE_SECONDS,
    WEEKLY_REPORT_DEADLINE_SECONDS,
)
from agent.api.exceptions import EntryRiskHold, ProductionApiError
from agent.api.paper import PaperBook
from agent.api.production import ProductionApi
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import Notifier, PaperNotifier
from agent.shared.stop_anchors import ENTRY_STOP_TIMEFRAMES, stop_anchors
from agent.shared.utils import position_direction

logger = logging.getLogger(__name__)


def evidence_path(symbol: str):
    if not re.fullmatch(r"[A-Z0-9]+USD[TC]M", symbol):
        raise ValueError("A USDT or USDC futures symbol is required")
    return RUNTIME_DIR / f"evidence-{symbol}.json"


async def open_bot(
    config: Config,
    api: ProductionApi,
    store: WorkflowStore,
    telegram_bot: Notifier,
    proposal: EntryProposal,
    evidence: dict,
) -> str:
    payload = {**proposal.model_dump(mode="json"), "bot_id": proposal.symbol}
    store.create(payload, config.chat_id)
    if not store.claim_proposal(proposal.id, chat_id=config.chat_id, now=time()):
        store.finish(proposal.id, applied=False, error="proposal-claim-failed")
        try:
            await send_auto_entry_notice(
                telegram_bot,
                config,
                proposal,
                status_line="⚠️ BOT NOT OPENED · proposal could not be claimed safely",
            )
        except Exception as delivery_error:
            logger.warning(
                "Bot-not-opened notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return "open-skipped"
    created_ids = []

    def remember_created(bot_id):
        store.pin_created_entry(proposal.id, bot_id)
        created_ids.append(str(bot_id))

    risk_check = (
        {"validate_risk": partial(recheck_entry_price, api, proposal)}
        if proposal.risk_stop is not None
        else {}
    )
    write_task = asyncio.create_task(
        asyncio.to_thread(
            api.open_entry,
            proposal.parameters,
            proposal.expires_at,
            remember_created,
            **risk_check,
        )
    )
    try:
        opened = await asyncio.shield(write_task)
    except asyncio.CancelledError:
        try:
            opened = await asyncio.shield(write_task)
        except Exception as error:
            store.finish_failed_write(proposal.id, error)
        else:
            store.finish(proposal.id, applied=True)
        raise
    except Exception as error:
        unconfirmed = store.finish_failed_write(proposal.id, error)
        store.record_assessment(
            proposal.symbol,
            evidence,
            {
                "action": "BOT_OPEN_FAILED",
                "proposal_id": proposal.id,
                "created_bot_id": created_ids[0] if created_ids else None,
                "error": type(error).__name__,
                "unconfirmed": unconfirmed,
            },
        )
        outcome = (
            f"{proposal.symbol} stays locked until production shows the outcome"
            if unconfirmed
            else "nothing was opened"
        )
        try:
            await send_auto_entry_notice(
                telegram_bot,
                config,
                proposal,
                status_line=(f"⚠️ BOT OPEN FAILED · {outcome} ({type(error).__name__})"),
                bot_id=created_ids[0] if created_ids else None,
            )
        except Exception as delivery_error:
            logger.warning(
                "Bot-open failure notice delivery failed (%s)",
                type(delivery_error).__name__,
            )
        return "open-failed"
    store.finish(proposal.id, applied=True)
    store.record_assessment(
        proposal.symbol,
        evidence,
        {
            "action": "BOT_OPENED",
            "proposal_id": proposal.id,
            "created_bot_id": str(opened.id),
        },
    )
    outcome = (
        "conditional limit submitted"
        if proposal.parameters.entry_mode == EntryMode.conditional_limit
        else "bot activated"
    )
    await asyncio.to_thread(
        api.log,
        opened.id,
        f"Bot opened from entry proposal {proposal.id}; {outcome}",
    )
    try:
        await send_auto_entry_notice(
            telegram_bot,
            config,
            proposal,
            status_line=f"✅ BOT OPENED · {outcome}",
            bot_id=str(opened.id),
            entry_expires_at=opened.entry_expires_at,
        )
    except Exception as error:
        logger.warning("Bot-opened message delivery failed (%s)", type(error).__name__)
    return "opened"


async def reconcile_uncertain_entries(
    api: ProductionApi, store: WorkflowStore, now: float
) -> None:
    """Release symbol locks of unconfirmed entries once production shows the outcome.

    The entry is applied when its created bot (pinned, or else an agent bot for
    the symbol created since the decision) is active or pending, and failed when
    none is after the grace period. Unreadable production keeps every lock.
    """
    uncertain = store.uncertain_proposals()
    if not uncertain:
        return
    try:
        bots = await asyncio.to_thread(api.client.get_bots, status=Status.all)
    except Exception as error:
        logger.warning("Cannot reconcile entries yet (%s)", type(error).__name__)
        return
    for row in uncertain:
        decided_at = row["decided_at"] or now
        created_id = row["payload"].get("created_bot_id")
        candidates = [
            bot
            for bot in bots
            if str(bot.id) == created_id
            or (
                created_id is None
                and bot.pair == row["bot_id"]
                and bot.name == ENTRY_BOT_NAME
                # Allow for clock differences between this host and Binbot.
                and bot.created_at >= (decided_at - 60) * 1000
            )
        ]
        opened = next(
            (
                bot
                for bot in candidates
                if bot.status in {Status.active, Status.pending}
            ),
            None,
        )
        if opened is not None:
            store.resolve_uncertain(
                row["id"], status="applied", reason=f"bot {opened.id} is open"
            )
            await asyncio.to_thread(
                api.log,
                opened.id,
                f"Unconfirmed entry proposal {row['id']} resolved as applied",
            )
        elif now - decided_at >= UNCONFIRMED_WRITE_GRACE_SECONDS:
            store.resolve_uncertain(
                row["id"],
                status="failed",
                reason="no open bot after the grace period",
            )


async def entry_funds_hold(api: ProductionApi) -> dict | None:
    """Report a live account hold on autotrade, capacity or margin."""
    try:
        required, available = await asyncio.gather(
            asyncio.to_thread(api.entry_required_margin),
            asyncio.to_thread(api.available_funds),
        )
    except EntryRiskHold as error:
        return {"status": "held", "reason": str(error)}
    except (ProductionApiError, ValueError) as error:
        return {
            "status": "held",
            "reason": f"Entry funds unavailable ({type(error).__name__})",
        }
    if available < required:
        return {
            "status": "held",
            "reason": "Available funds are below the required entry margin",
            "available_funds": available,
            "required_funds": required,
        }
    return None


async def read_weekly_report(api: ProductionApi) -> dict | None:
    """The weekly report is optional score context; a failed or late read costs nothing.

    The read has its own deadline, shorter than the batch deadline it runs in,
    so a stalled report never cancels the required reads beside it.
    """
    try:
        async with asyncio.timeout(WEEKLY_REPORT_DEADLINE_SECONDS):
            return await asyncio.to_thread(api.weekly_report)
    except (ProductionApiError, TimeoutError) as error:
        logger.warning("Weekly report unavailable (%s)", error or "timed out")
        return None


async def read_btc_hourly_candles(api: ProductionApi, closed_at: int) -> list | None:
    """Fetch the two BTC closes used by the shared breadth score."""
    try:
        async with asyncio.timeout(5):
            return await asyncio.to_thread(
                api.futures_market.get_completed_klines,
                api.btc_contract,
                60,
                2,
                closed_at * 1000,
            )
    except Exception as error:
        logger.warning("BTC hourly candles unavailable (%s)", type(error).__name__)
        return None


async def prepare_entries(
    api: ProductionApi,
    store: WorkflowStore,
    *,
    symbol: str | None = None,
    shared: MarketWideCache | None = None,
    paper: PaperBook | None = None,
) -> list[dict]:
    """Prepare the candidates that the live or the paper bot set can take.

    Without `paper`, only the live set counts. With it, a candidate the live set
    cannot take is still scored for paper, and its evidence records why.
    """
    await reconcile_uncertain_entries(api, store, time())
    if paper is not None:
        await reconcile_uncertain_entries(paper.api, paper.entry_store, time())
    shared = shared or MarketWideCache()
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    # A failed or held refresh must not leave an earlier actionable recommendation.
    for path in (
        [evidence_path(symbol)] if symbol else RUNTIME_DIR.glob("evidence-*.json")
    ):
        path.unlink(missing_ok=True)
    ranking_error: Exception | None = None
    try:
        async with asyncio.timeout(30):
            # Keep ranking continuity even during long unfunded periods. Persist
            # valid snapshots independently of account and other market reads.
            current = await shared.get(
                FASTEST_MOVERS,
                lambda: api.client.get_fastest_movers(limit=ENTRY_MOVER_SNAPSHOT_LIMIT),
            )
            validate_ranking(current, time())
    except (ProductionApiError, ValueError, TimeoutError, ClientError) as error:
        # A late or unavailable ranking must not hide an unfunded account. It
        # still blocks funded candidates, and invalid rankings are never saved.
        ranking_error = error
    else:
        previous = store.observe(current)
    paper_pairs = None if paper is None else await paper_open_pairs(paper)
    funds_hold = await entry_funds_hold(api)
    if funds_hold and paper_pairs is None:
        return [funds_hold]
    if ranking_error is not None:
        raise ranking_error
    async with asyncio.timeout(30):
        # Independent reads run together; validation still precedes persistence.
        # The shared cache keeps recent copies so a refresh or the candidates of
        # this cycle do not read the same market-wide data again.
        # Binbot's active symbols are the ones that can take new trades: not
        # delisted, scheduled for delisting, pre-market, blacklisted or in
        # cooldown. Read them first; an unreadable list stops the cycle.
        (
            series,
            history_rows,
            tradeable_symbols,
            weekly_report,
        ) = await asyncio.gather(
            shared.get(BREADTH, lambda: api.client.get_market_breadth(size=14)),
            shared.get(
                GAINERS_LOSERS,
                lambda: api.client.get_gainers_losers_series(limit=48),
            ),
            asyncio.to_thread(api.client.get_symbols, active=True),
            read_weekly_report(api),
        )
        tradeable = {symbol.id for symbol in tradeable_symbols}
        if series is None:
            raise ValueError("Market breadth unavailable")
        breadth = entry_breadth(series.model_dump(mode="json"), time())
        history = [row.model_dump(mode="json") for row in history_rows]
    try:
        candidates = ranked_candidates(current, previous, history, breadth, time())
    except ValueError as error:
        return [{"status": "held", "reason": str(error), "breadth": breadth}]
    if symbol:
        candidates = [row for row in candidates if row["symbol"] == symbol]
    if not candidates:
        return [
            {
                "status": "held",
                "reason": "No candidates in Rising or Falling",
                "breadth": breadth,
            }
        ]
    active_bots = await asyncio.to_thread(api.active_futures_bots)
    active = {bot.pair for bot in active_bots}
    btc_closed_at = None
    btc_trend = None
    results = []
    for candidate in candidates:
        pair = candidate["symbol"]
        evidence = {"candidate": candidate, "entry_breadth": breadth, "symbol": pair}
        score = 0
        blockers = []
        live_hold = None
        if pair in active:
            live_hold = "An active futures bot already uses this symbol"
        elif store.awaiting_response(pair, time()):
            live_hold = "An earlier entry for this symbol is in flight or unconfirmed"
        elif funds_hold:
            live_hold = funds_hold["reason"]
        paper_open = (
            paper is not None
            and paper_pairs is not None
            and pair not in paper_pairs
            and not paper.entry_store.awaiting_response(pair, time())
        )
        if pair not in tradeable:
            blockers.append(
                "Not an active Binbot symbol (inactive, delisted, scheduled for "
                "delisting, pre-market or in cooldown)"
            )
        elif live_hold and not paper_open:
            blockers.append(live_hold)
        try:
            if not blockers:
                market = await asyncio.to_thread(api.market_snapshot, pair)
                fallback_intervals = {
                    minutes
                    for minutes in (1, 3, 5, 15, 30, 60)
                    if not has_recent_candles(
                        market, minutes, time(), entry_use="momentum"
                    )
                }
                contract = market.sources.get("contract")
                primary_15m = market.sources.get("candles_15")
                fallback_15m = None
                merged_15m = None
                if contract is not None and isinstance(contract.data, dict):
                    now = time()
                    crossing_history = price_crossing_quality(
                        crossing_candles(primary_15m, now),
                        contract.data.get("lastTradePrice", 0),
                        now,
                    )
                    if crossing_history["counts"]["15"] is None:
                        fallback_intervals.add(15)
                candle_fallbacks = {}
                supplemental_candle_sources: dict[int, MarketObservation] = {}
                if fallback_intervals and isinstance(api, ProductionApi):
                    try:
                        fetched = await asyncio.to_thread(
                            api.market_candle_fallbacks, pair, fallback_intervals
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
                                "interval": f"{minutes}m",
                                "error": candle_data.get("error", "Unavailable"),
                            }
                            continue
                        source = f"candles_{minutes}"
                        observation = MarketObservation(
                            observed_at=candle_data["observed_at"],
                            data=candle_data["data"],
                        )
                        if minutes == 15:
                            fallback_15m = observation
                        now = time()
                        primary = market.sources.get(source)
                        merged = (
                            merge_candle_observations(
                                primary, observation, minutes, now
                            )
                            if minutes in (15, 30) and primary is not None
                            else None
                        )
                        if minutes == 15:
                            merged_15m = merged
                        fallback_market = market.model_copy(
                            update={"sources": {**market.sources, source: observation}}
                        )
                        fallback_ready = has_recent_candles(
                            fallback_market, minutes, now, entry_use="momentum"
                        )
                        selected = observation
                        selected_source = "kucoin_futures_uta"
                        if not fallback_ready:
                            primary_ready = has_recent_candles(
                                market, minutes, now, entry_use="momentum"
                            )
                            if (
                                merged is not None
                                and not primary_ready
                                and has_recent_candles(
                                    market.model_copy(
                                        update={
                                            "sources": {
                                                **market.sources,
                                                source: merged,
                                            }
                                        }
                                    ),
                                    minutes,
                                    now,
                                    entry_use="momentum",
                                )
                            ):
                                selected = merged
                                selected_source = "kucoin_futures_and_uta"
                                supplemental_candle_sources[minutes] = merged
                            elif primary_ready or (
                                not has_recent_candles(
                                    fallback_market, minutes, now, entry_use="stop"
                                )
                                and has_recent_candles(
                                    market, minutes, now, entry_use="stop"
                                )
                            ):
                                supplemental_candle_sources[minutes] = observation
                                continue
                        market.sources[source] = selected
                        candle_fallbacks[str(minutes)] = {
                            "source": selected_source,
                            "interval": candle_data["source_interval"],
                            "observed_at": selected.observed_at,
                            "bars": len(selected.data),
                        }
                evidence.update(
                    await build_market_context(
                        api,
                        pair,
                        candidate["position"],
                        market,
                        shared=shared,
                    )
                )
                if candle_fallbacks:
                    evidence["candle_fallbacks"] = candle_fallbacks
                supplemental_closes = {}
                for minutes, observation in supplemental_candle_sources.items():
                    history = evidence["candles"].get(str(minutes), {})
                    closes = _additional_fallback_closes(
                        observation,
                        minutes,
                        history.get("recent_candles", ()),
                        evidence["assembled_at"],
                    )
                    if closes:
                        supplemental_closes[str(minutes)] = closes
                if supplemental_closes:
                    evidence["fallback_stop_closes"] = supplemental_closes
                blockers.extend(evidence["blockers"])
                if not blockers:
                    # A failed position read is stored as None with a warning;
                    # name it instead of failing validation on a missing value.
                    exchange_position = evidence.get("exchange_position")
                    position_issue = None
                    if exchange_position is None:
                        position_issue = (
                            "Exchange position unavailable; a confirmed flat "
                            "exchange position is required"
                        )
                    elif coerce_number(exchange_position.get("current_qty")) != 0:
                        position_issue = (
                            "A confirmed flat exchange position is required"
                        )
                    if position_issue and not live_hold:
                        live_hold = position_issue
                        if not paper_open:
                            blockers.append(position_issue)
                    if live_hold and paper_open:
                        # The paper account is flat on this symbol.
                        evidence["exchange_position"] = {
                            "symbol": pair,
                            "current_qty": 0,
                        }
                    # A complete six-hour window can establish crossings even
                    # when its source is too short for market context.
                    now = time()
                    price = evidence.get("contract", {}).get("lastTradePrice", 0)
                    crossings = price_crossing_quality(
                        crossing_candles(primary_15m, now), price, now
                    )
                    for source, crossing_observation in (
                        ("kucoin_futures_uta", fallback_15m),
                        ("kucoin_futures_and_uta", merged_15m),
                    ):
                        if crossings["counts"]["15"] is not None:
                            break
                        if crossing_observation is None:
                            continue
                        crossings = price_crossing_quality(
                            crossing_candles(crossing_observation, now), price, now
                        )
                        if crossings["counts"]["15"] is not None:
                            crossings["source"] = source
                    evidence["price_crossings"] = crossings
                    blockers.extend(crossings["blockers"])
                    pattern = (
                        entry_structure(
                            market.sources["candles_15"].data,
                            candidate["position"],
                            time(),
                        )
                        if evidence.get("entry_context_interval", 15) == 15
                        else None
                    )
                    evidence["entry_structure"] = pattern
                    pullback = entry_pullback(evidence, candidate["position"], time())
                    evidence["entry_pullback"] = pullback
                    now = time()
                    evidence["stop_anchors"] = stop_anchors(
                        evidence,
                        candidate["position"],
                        intervals=(
                            minutes
                            for minutes in ENTRY_STOP_TIMEFRAMES
                            if has_recent_candles(
                                market, minutes, now, entry_use="stop"
                            )
                        ),
                        range_intervals=ENTRY_STOP_TIMEFRAMES,
                    )
                    evidence["entry_modes"] = (
                        ["conditional_limit"]
                        if pullback["hold"]
                        else ["immediate", "conditional_limit"]
                    )
                    if pullback["hold"] and "stretch_limit" not in pullback:
                        blockers.append(
                            "Wait for a completed 5m pullback and resumption near the live quote"
                        )
                    evidence["trend_quality"] = trend_quality(
                        evidence["candles"], candidate["position"], time()
                    )
                    evidence["price_action_quality"] = price_action_quality(
                        evidence, candidate["position"], time()
                    )
                    evidence["open_interest"] = open_interest_evidence(
                        market.sources.get("open_interest"),
                        evidence,
                        candidate["position"],
                        time(),
                    )
                    confirmation = entry_confirmation(evidence, candidate["position"])
                    evidence["entry_confirmation"] = confirmation
                    if not confirmation["trend_aligned"]:
                        blockers.append(
                            f"The completed {confirmation['trend_interval_minutes']}m "
                            "candle sequence does not align with the entry direction"
                        )
                    if confirmation["agreeing"] < confirmation["required"]:
                        blockers.append(
                            "At least two of book pressure, recent tape, symbol CVD and open interest must agree with entry direction"
                        )
                    evidence["weekly_report"] = weekly_report_evidence(
                        pair, weekly_report, time()
                    )
                    # Check again after the read in case it straddled the close.
                    while (closed_at := int(time()) // 3600 * 3600) != btc_closed_at:
                        btc_candles = await shared.get(
                            f"{BTC_HOURLY_CANDLES}:{closed_at}",
                            partial(read_btc_hourly_candles, api, closed_at),
                        )
                        btc_trend = entry_btc_trend(btc_candles, closed_at)
                        btc_closed_at = closed_at
                    evidence["btc_trend"] = btc_trend
                    breakdown = entry_score_breakdown(evidence)
                    evidence["score_breakdown"] = breakdown
                    evidence["scoring_revision"] = ENTRY_SCORING_REVISION
                    score = sum(item["earned"] for item in breakdown.values())
                    if not blockers and score < MIN_ENTRY_SCORE:
                        blockers.append(
                            f"Entry score below minimum recommendation score ({MIN_ENTRY_SCORE})"
                        )
                    if not blockers:
                        evidence["eligible_until"] = entry_eligibility_deadline(
                            evidence
                        )
                        if "confirmed_at" in pullback:
                            evidence["eligible_until"] = min(
                                evidence["eligible_until"],
                                pullback["confirmed_at"]
                                + PULLBACK_CONFIRMATION_SECONDS,
                            )
                        if time() >= evidence["eligible_until"]:
                            blockers.append(
                                "Mandatory entry source data expired during preparation"
                            )
            evidence["blockers"] = blockers
            evidence["score"] = score
            if blockers:
                store.record_assessment(
                    pair, evidence, {"action": "HOLD", "reason": blockers}
                )
                results.append({"symbol": pair, "status": "held", "reason": blockers})
                continue
            path = evidence_path(pair)
            books = (
                {} if paper is None else {"live_hold": live_hold, "paper": paper_open}
            )
            path.write_text(
                json.dumps(
                    {
                        "evidence": evidence,
                        "previous_decision": store.previous_decision(pair),
                        **books,
                    },
                    allow_nan=False,
                )
            )
            results.append(
                {
                    "symbol": pair,
                    "position": candidate["position"],
                    "strategy": candidate["strategy"],
                    "status": "ready",
                    "evidence_file": str(path),
                    **books,
                }
            )
        except Exception as error:
            reason = (
                str(error)
                if isinstance(error, ProductionApiError)
                else type(error).__name__
            )
            store.record_assessment(
                pair, evidence, {"action": "HOLD", "reason": reason}
            )
            results.append({"symbol": pair, "status": "error", "reason": reason})
    return results


async def paper_open_pairs(paper: PaperBook) -> set[str] | None:
    """Pairs with an open paper bot, or None when paper can take no new one."""
    try:
        settings, pairs = await asyncio.gather(
            asyncio.to_thread(paper.api.client.get_autotrade_settings),
            asyncio.to_thread(paper.api.client.get_paper_active_pairs),
        )
    except Exception as error:
        logger.warning("Paper bots unavailable (%s)", type(error).__name__)
        return None
    if len(pairs) >= settings.max_active_autotrade_bots:
        return None
    return set(pairs)


def crossing_candles(observation: MarketObservation | None, now: float) -> list:
    """Return raw 15m rows for the crossing check."""
    if observation is None or observation.error or observation.observed_at > now + 10:
        return []
    return observation.data


def _additional_fallback_closes(
    observation: MarketObservation,
    minutes: int,
    retained_rows: list | tuple,
    now: float,
) -> list[tuple[int, float]]:
    """Keep valid close times absent from the retained candle evidence."""
    retained_opens = {row[0] for row in retained_rows}
    return sorted(
        (opened_at + minutes * 60_000, row[4])
        for opened_at, row in valid_observed_candles(observation, minutes, now).items()
        if opened_at not in retained_opens
    )


def failure_reason(error: Exception) -> str:
    """Keep worker-written messages; reduce anything else to its type.

    Plain ValueErrors come from this worker's own validation. Subclasses such as
    pydantic's ValidationError can echo input values, so only their type is kept.
    """
    if isinstance(error, ProductionApiError) or type(error) is ValueError:
        return str(error)
    return type(error).__name__


async def build_entry_proposal(
    api: ProductionApi,
    symbol: str,
    position: str,
    decision: EntryDecision,
    evidence: dict,
    *,
    paper: bool = False,
) -> EntryProposal:
    assert (
        decision.entry_mode is not None
        and decision.invalidation_price is not None
        and decision.trailing_profit is not None
        and decision.trailing_deviation is not None
    )
    pullback = evidence.get("entry_pullback")
    if pullback is None:
        raise EntryRiskHold("Prepare fresh evidence with the 5m pullback check")
    if pullback["hold"] and decision.entry_mode == "immediate":
        raise EntryRiskHold("Wait for a pullback or choose a conditional limit")
    if pullback["hold"] and "stretch_limit" not in pullback:
        raise EntryRiskHold(
            "The 5m setup does not support a conditional pullback entry"
        )
    reference_price = decision.entry_price
    if reference_price is None:
        reference_price = await asyncio.to_thread(
            api.entry_executable_quote, symbol, position
        )
        if (
            reference_price is None
            or not isfinite(reference_price)
            or reference_price <= 0
        ):
            raise EntryRiskHold(
                "A fresh executable quote is required for immediate entry"
            )
    direction = position_direction(position)
    initial_stop = decision.invalidation_price
    if decision.stop_anchor is None:
        initial_stop = pullback.get("initial_stop", initial_stop)
    parameters = await asyncio.to_thread(
        api.entry_parameters,
        symbol,
        position,
        reference_price,
        initial_stop,
        entry_mode=EntryMode(decision.entry_mode),
        entry_expires_at=(
            decision.entry_expires_at
            if "entry_expires_at" in decision.model_fields_set
            else None
        ),
        trailing_profit=decision.trailing_profit,
        trailing_deviation=decision.trailing_deviation,
        futures_leverage=entry_leverage_for_score(decision.score),
    )
    try:
        available_funds = await asyncio.to_thread(api.available_funds)
    except ProductionApiError:
        available_funds = None
    if available_funds is None:
        raise EntryRiskHold("Available margin is unknown")
    if parameters.entry_price is not None:
        reference_price = parameters.entry_price
    contract = evidence.get("contract") or {}
    # The price step now, and the one Binbot places stops on. They are the same
    # on KuCoin, which sends no separate stop step.
    price_tick, stop_tick = (
        step if isinstance(step, (int, float)) and isfinite(step) and step > 0 else None
        for step in (
            contract.get("tickSize"),
            contract.get("stopTickSize", contract.get("tickSize")),
        )
    )
    actual_stop = projected_stop_price(
        reference_price, parameters.stop_loss, direction, stop_tick
    )
    stop_boundary = None
    if decision.entry_mode == "immediate":
        anchor = decision.stop_anchor
        interval, opened_at = (
            (anchor.interval_minutes, anchor.open_time_ms)
            if anchor is not None
            else (5, pullback.get("anchor_open_time_ms"))
        )
        stop_boundary = next(
            (
                row[3 if direction > 0 else 2]
                for row in evidence["candles"]
                .get(str(interval), {})
                .get("recent_candles", ())
                if row[0] == opened_at
            ),
            None,
        )
        if stop_boundary is None:
            raise EntryRiskHold("Immediate entry requires a verified stop anchor")
    breakdown = evidence.get("score_breakdown", {}).copy()
    score = decision.score
    if ENTRY_QUOTE_SCORE_FACTOR in breakdown:
        try:
            async with asyncio.timeout(2):
                quote = await asyncio.to_thread(
                    api.entry_executable_quote, symbol, position
                )
        except ProductionApiError, TimeoutError:
            quote = None
        proximity = entry_quote_proximity(
            quote,
            reference_price,
            price_tick,
        )
        points = int(proximity.get("within_tolerance", False))
        breakdown[ENTRY_QUOTE_SCORE_FACTOR] = {"earned": points, "possible": 1}
        score += points
        leverage = await asyncio.to_thread(
            api.allowed_leverage, symbol, entry_leverage_for_score(score)
        )
        if leverage != parameters.futures_leverage:
            parameters = parameters.model_copy(update={"futures_leverage": leverage})
        evidence["entry_quote_proximity"] = proximity
        evidence["proposal_score"] = score
    risk_estimate = await asyncio.to_thread(
        estimate_entry_risk,
        api,
        parameters,
        available_funds,
        actual_stop,
        trigger=pullback.get("trigger"),
        max_chase=pullback.get("max_chase"),
        stretch_limit=pullback.get("stretch_limit"),
        requires_pullback=pullback["hold"],
        stop_boundary=stop_boundary,
        tick_size=stop_tick,
    )
    assessment = decision.model_assessment
    proposal = EntryProposal(
        paper=paper,
        model_score=assessment.score if assessment is not None else None,
        model_verdict=assessment.verdict if assessment is not None else None,
        model_score_reason=assessment.reason if assessment is not None else None,
        model_reasons=assessment.reasons if assessment is not None else None,
        symbol=symbol,
        parameters=parameters,
        score=score,
        available_funds=available_funds,
        entry_price=reference_price,
        invalidation_price=actual_stop,
        risk_stop=actual_stop,
        stop_boundary=stop_boundary,
        tick_size=stop_tick,
        contract_multiplier=risk_estimate.contract_multiplier,
        estimated_risk=risk_estimate.loss_usdt,
        risk_budget=ENTRY_RISK_USDT,
        trigger=pullback.get("trigger"),
        max_chase=pullback.get("max_chase"),
        stretch_limit=pullback.get("stretch_limit"),
        requires_pullback=pullback["hold"],
        expires_at=evidence["eligible_until"],
        gate_analysis=gate_description(evidence),
        score_breakdown=breakdown,
        scoring_revision=evidence.get("scoring_revision"),
        decision_provenance=evidence.get("decision_provenance"),
    )
    check_entry_risk_cap(risk_estimate.loss_usdt, parameters.fiat, proposal.risk_cap)
    return proposal


def paper_copy(api: ProductionApi, live: EntryProposal) -> EntryProposal:
    """The live proposal with the paper order size: the same decision and quote."""
    parameters = live.parameters.model_copy(
        update={"fiat_order_size": api.entry_required_margin()}
    )
    assert live.risk_stop is not None
    estimate = estimate_entry_risk(
        api,
        parameters,
        api.available_funds(),
        live.risk_stop,
        trigger=live.trigger,
        max_chase=live.max_chase,
        stretch_limit=live.stretch_limit,
        requires_pullback=live.requires_pullback,
        stop_boundary=live.stop_boundary,
        tick_size=live.tick_size,
    )
    return live.model_copy(
        update={
            "id": uuid4().hex,
            "parameters": parameters,
            "available_funds": api.available_funds(),
            "estimated_risk": estimate.loss_usdt,
            "paper": True,
        }
    )


async def open_paper_entry(
    paper: PaperBook,
    telegram_bot: PaperNotifier,
    symbol: str,
    decision: EntryDecision,
    evidence: dict,
    live: EntryProposal | None,
) -> dict:
    """Open the paper bot of an ENTER decision. A failure never affects live."""
    try:
        if live is None:
            proposal = await build_entry_proposal(
                paper.api,
                symbol,
                evidence["candidate"]["position"],
                decision,
                evidence,
                paper=True,
            )
        else:
            proposal = await asyncio.to_thread(paper_copy, paper.api, live)
        breakdown = paper_entry_score_breakdown(proposal.score_breakdown)
        paper_rule_score = sum(item["earned"] for item in breakdown.values())
        assessment = decision.model_assessment
        score = assessment.score if assessment is not None else paper_rule_score
        revision = (
            PAPER_MODEL_SCORING_REVISION
            if assessment is not None
            else PAPER_ENTRY_SCORING_REVISION
        )
        proposal = proposal.model_copy(
            update={
                "baseline_score": proposal.score,
                "baseline_paper_score": paper_rule_score
                if assessment is not None
                else None,
                "score": score,
                "score_breakdown": {} if assessment is not None else breakdown,
                "scoring_revision": revision,
            }
        )
        evidence = {
            **evidence,
            "baseline_score": proposal.baseline_score,
            "score": score
            if assessment is not None
            else score - breakdown[ENTRY_QUOTE_SCORE_FACTOR]["earned"],
            "proposal_score": score,
            "score_breakdown": proposal.score_breakdown,
            "scoring_revision": revision,
        }
        if assessment is not None:
            evidence["baseline_paper_score"] = paper_rule_score
            evidence["baseline_paper_score_breakdown"] = breakdown
        status = await open_bot(
            paper.config,
            paper.api,
            paper.entry_store,
            telegram_bot,
            proposal,
            evidence,
        )
    except Exception as error:
        logger.warning(
            "Paper entry for %s was not opened (%s)", symbol, failure_reason(error)
        )
        return {"status": "not-opened", "reason": failure_reason(error)}
    return {"status": status}


async def submit_entry(
    config: Config,
    api: ProductionApi,
    store: WorkflowStore,
    telegram_bot: Notifier | None,
    symbol: str,
    decision: EntryDecision,
    *,
    provenance: DecisionProvenance | None = None,
    paper: PaperBook | None = None,
) -> dict:
    path = evidence_path(symbol)
    if not path.is_file():
        raise ValueError("No prepared entry evidence; run prepare first")
    prepared = json.loads(path.read_text())
    evidence = prepared["evidence"]
    live_hold = prepared.get("live_hold")
    paper_open = paper is not None and prepared.get("paper", False)
    if provenance is not None:
        evidence["decision_provenance"] = provenance.model_dump()
    candidate = evidence["candidate"]
    if decision.action == "ENTER" and candidate.get("side") == "Relative turnover":
        raise ValueError("Entry candidate source is no longer eligible; prepare again")
    scoring_revision = evidence.get("scoring_revision")
    if (
        decision.action == "ENTER"
        and scoring_revision is not None
        and scoring_revision != ENTRY_SCORING_REVISION
    ):
        raise ValueError("Entry scoring has changed; prepare again")
    link = f"{config.terminal_url}/bots/futures/new/{symbol}"
    prepared_score = evidence.get("score")
    if (
        type(prepared_score) is not int
        or not 0 <= prepared_score <= 100
        or decision.score != prepared_score
    ):
        raise ValueError("Entry decision score differs from prepared evidence")
    if decision.action == "ENTER" and decision.score < MIN_ENTRY_SCORE:
        decision = decision.model_copy(
            update={
                "action": "HOLD",
                "entry_mode": None,
                "entry_price": None,
                "entry_expires_at": None,
                "invalidation_price": None,
                "stop_anchor": None,
                "trailing_profit": None,
                "trailing_deviation": None,
                "reason": (
                    f"Score {decision.score} is below the minimum recommendation "
                    f"score ({MIN_ENTRY_SCORE}); no Telegram proposal was sent."
                ),
            }
        )
        store.record_assessment(symbol, evidence, decision.model_dump(mode="json"))
        path.unlink()
        return {
            "status": "held",
            "action": "HOLD",
            "symbol": symbol,
            "position": candidate["position"],
            "reason": decision.reason,
            "notified": False,
        }
    if decision.action == "ENTER":
        now = time()
        eligible_until = evidence.get("eligible_until")
        if (
            evidence["symbol"] != symbol
            or candidate["symbol"] != symbol
            or evidence["blockers"]
            or not -10 <= now - evidence["captured_at"] <= 180
            or not 0 <= now - candidate["snapshot_recorded_at"] < 900
            or not 0 <= now - evidence["entry_breadth"]["observed_at"] <= 1200
            or not isinstance(eligible_until, (int, float))
            or not isfinite(eligible_until)
        ):
            raise ValueError("Entry evidence is blocked or stale; prepare again")
        eligible_until = min(eligible_until, entry_momentum_deadline(evidence))
        if now >= eligible_until:
            raise ValueError("Entry evidence is blocked or stale; prepare again")
        evidence["eligible_until"] = eligible_until
        assert (
            decision.entry_mode is not None
            and decision.invalidation_price is not None
            and decision.trailing_profit is not None
            and decision.trailing_deviation is not None
        )
        direction = position_direction(Position(candidate["position"]))
        if (
            decision.entry_price is not None
            and (decision.entry_price - decision.invalidation_price) * direction <= 0
        ):
            raise ValueError(
                "Invalidation must be below a long entry or above a short entry"
            )
        if not live_hold and any(
            bot.pair == symbol
            for bot in await asyncio.to_thread(api.active_futures_bots)
        ):
            if not paper_open:
                raise ValueError(
                    "An active futures bot already uses this symbol; prepare again"
                )
            live_hold = "An active futures bot already uses this symbol"
        if time() >= eligible_until:
            raise ValueError("Entry evidence is blocked or stale; prepare again")
    proposal: EntryProposal | None = None
    paper_evidence = deepcopy(evidence)

    async def with_paper(result: dict) -> dict:
        # After the live work, so that paper never delays it.
        if paper is None or not paper_open or decision.action != "ENTER":
            return result
        if provenance is not None and decision.model_assessment is None:
            return {
                **result,
                "paper": {
                    "status": "not-opened",
                    "reason": "Model paper score unavailable",
                },
            }
        telegram = await paper.notifier()
        outcome = await open_paper_entry(
            paper,
            telegram,
            symbol,
            decision,
            evidence if proposal else paper_evidence,
            proposal,
        )
        return {**result, "paper": outcome}

    if decision.action == "ENTER":
        # Build everything that can fail before ENTER is persisted, so a
        # decision that cannot be executed is never recorded as an entry.
        try:
            if (
                "entry_expires_at" in decision.model_fields_set
                and decision.entry_expires_at is not None
                and decision.entry_expires_at <= time() * 1000
            ):
                paper_open = False
                raise EntryRiskHold("The conditional entry deadline has passed")
            if issue := stop_anchor_issue(
                evidence, Position(candidate["position"]), decision
            ):
                paper_open = False
                raise EntryRiskHold(issue)
            if telegram_bot is not None and not live_hold:
                proposal = await build_entry_proposal(
                    api,
                    symbol,
                    candidate["position"],
                    decision,
                    evidence,
                )
        except EntryRiskHold as error:
            store.record_assessment(
                symbol, evidence, {"action": "HOLD", "reason": str(error)}
            )
            path.unlink()
            held = {
                "status": "held",
                "action": "HOLD",
                "symbol": symbol,
                "position": candidate["position"],
                "reason": str(error),
                "notified": False,
            }
            return await with_paper(held)
        except Exception as error:
            reason = failure_reason(error)
            store.record_assessment(
                symbol,
                evidence,
                {
                    "action": "ENTRY_NOT_EXECUTED",
                    "decision": decision.model_dump(mode="json"),
                    "error": reason,
                },
            )
            path.unlink()
            logger.warning("Entry for %s was not executed (%s)", symbol, reason)
            failed = {
                "status": "not-executed",
                "action": decision.action,
                "symbol": symbol,
                "position": candidate["position"],
                "reason": reason,
                "dashboard_url": link,
                "notified": False,
            }
            return await with_paper(failed)
    # Persist before delivery; an uncertain send must not be retried automatically.
    store.record_assessment(symbol, evidence, decision.model_dump(mode="json"))
    path.unlink()
    notified = False
    if telegram_bot is not None and proposal is not None:
        if proposal.has_sufficient_funds:
            status = await open_bot(
                config, api, store, telegram_bot, proposal, evidence
            )
            if status != "opened":
                logger.warning("Bot was not opened (%s)", status)
        else:
            try:
                await send_entry_notice(
                    telegram_bot,
                    config,
                    proposal,
                    status_line="BOT NOT OPENED · insufficient or unavailable funds",
                )
            except RuntimeError:
                # A lost live notice must not lose the paper entry.
                await with_paper({})
                raise
        notified = True
    return await with_paper(
        {
            "status": "recorded",
            "action": decision.action,
            "symbol": symbol,
            "position": candidate["position"],
            "dashboard_url": link,
            "notified": notified,
        }
    )
