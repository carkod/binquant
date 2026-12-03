"""Prepare production entry evidence and record the invoking agent's decision."""

import asyncio
import json
import re
from html import escape
from math import isfinite
from time import time

from kucoin_universal_sdk.generate.futures.positions.model_get_position_details_resp import (
    GetPositionDetailsResp,
)
from pybinbot import MarketObservation, Position
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

from agent.entry.decisions import EntryDecision
from agent.entry.rules import (
    entry_breadth,
    entry_eligibility_deadline,
    entry_structure,
    momentum_matches_any_timeframe,
    ranked_candidates,
    trend_quality,
    validate_ranking,
)
from agent.shared.config import ENTRY_RUNTIME_DIR as RUNTIME_DIR
from agent.shared.models import WorkflowConfig
from agent.shared.context import build_market_context, has_recent_candles
from agent.shared.production import ProductionApi, ProductionApiError
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import send_html_message


def evidence_path(symbol: str):
    if not re.fullmatch(r"[A-Z0-9]+USDTM", symbol):
        raise ValueError("A KuCoin USDT futures symbol is required")
    return RUNTIME_DIR / f"evidence-{symbol}.json"


async def prepare_entries(
    api: ProductionApi, store: WorkflowStore, *, symbol: str | None = None
) -> list[dict]:
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    # A failed or held refresh must not leave an earlier actionable recommendation.
    for path in (
        [evidence_path(symbol)] if symbol else RUNTIME_DIR.glob("evidence-*.json")
    ):
        path.unlink(missing_ok=True)
    async with asyncio.timeout(30):
        current = await api.client.get_fastest_movers(limit=10)
        validate_ranking(current, time())
        previous = store.observe(current)
        series = await api.client.get_market_breadth(size=14)
        if series is None:
            raise ValueError("Market breadth unavailable")
        breadth = entry_breadth(series.model_dump(mode="json"), time())
        history = [
            row.model_dump(mode="json")
            for row in await api.client.get_gainers_losers_series(limit=48)
        ]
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
                "reason": "No top-five candidates in Rising or Falling",
                "breadth": breadth,
            }
        ]
    active = {bot.pair for bot in await asyncio.to_thread(api.active_futures_bots)}
    benchmark = None
    results = []
    for candidate in candidates:
        pair = candidate["symbol"]
        evidence = {"candidate": candidate, "entry_breadth": breadth, "symbol": pair}
        soft_gates = list(candidate["soft_gates"])
        score = 100 - 15 * len(soft_gates)
        blockers = []
        if pair in active:
            blockers.append("An active futures bot already uses this symbol")
        try:
            if not blockers:
                market = await asyncio.to_thread(api.market_snapshot, pair)
                fallback_intervals = {
                    minutes
                    for minutes in (5, 15, 60, 1440)
                    if not has_recent_candles(market, minutes, time())
                }
                candle_fallbacks = {}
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
                if pair == "XBTUSDTM":
                    benchmark = market
                elif benchmark is None or time() - benchmark.captured_at > 30:
                    try:
                        benchmark = await asyncio.to_thread(
                            api.market_snapshot, "XBTUSDTM"
                        )
                    except ProductionApiError:
                        benchmark = None
                evidence.update(
                    await build_market_context(
                        api,
                        pair,
                        candidate["position"],
                        market,
                        benchmark,
                    )
                )
                if candle_fallbacks:
                    evidence["candle_fallbacks"] = candle_fallbacks
                blockers.extend(evidence["blockers"])
                if not blockers:
                    position = GetPositionDetailsResp.model_validate(
                        evidence["exchange_position"]
                    )
                    if position.current_qty is None or position.current_qty != 0:
                        blockers.append(
                            "A confirmed flat exchange position is required"
                        )
                    pattern = entry_structure(
                        market.sources["candles_15"].data, candidate["position"], time()
                    )
                    evidence["entry_structure"] = pattern
                    if pattern is None:
                        soft_gates.append(
                            "A confirmed higher low/ lower high matching the entry is required"
                        )
                        score -= 20
                    quality = trend_quality(
                        evidence["candles"], candidate["position"], time()
                    )
                    evidence["trend_quality"] = quality
                    soft_gates.extend(quality["blockers"])
                    score -= 10 * len(quality["blockers"])
                    if not momentum_matches_any_timeframe(
                        evidence["candles"], candidate["position"]
                    ):
                        soft_gates.append(
                            "No available timeframe aligns with entry momentum"
                        )
                        score -= 15
                    score = max(0, score)
                    if not blockers:
                        evidence["eligible_until"] = entry_eligibility_deadline(
                            evidence
                        )
                        if time() >= evidence["eligible_until"]:
                            blockers.append(
                                "Mandatory entry source data expired during preparation"
                            )
            evidence["blockers"] = blockers
            evidence["soft_gates"] = soft_gates
            evidence["score"] = max(0, score)
            if blockers:
                store.record_assessment(
                    pair, evidence, {"action": "HOLD", "reason": blockers}
                )
                results.append({"symbol": pair, "status": "held", "reason": blockers})
                continue
            path = evidence_path(pair)
            path.write_text(
                json.dumps(
                    {
                        "evidence": evidence,
                        "previous_decision": store.previous_decision(pair),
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


async def submit_entry(
    config: WorkflowConfig,
    api: ProductionApi,
    store: WorkflowStore,
    telegram_bot: Bot | None,
    symbol: str,
    decision: EntryDecision,
) -> dict:
    path = evidence_path(symbol)
    if not path.is_file():
        raise ValueError("No prepared entry evidence; run prepare first")
    evidence = json.loads(path.read_text())["evidence"]
    candidate = evidence["candidate"]
    link = f"{config.terminal_url}/bots/futures/new/{symbol}"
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
            or now >= eligible_until
        ):
            raise ValueError("Entry evidence is blocked or stale; prepare again")
        assert (
            decision.entry_price is not None and decision.invalidation_price is not None
        )
        direction = -1 if Position(candidate["position"]) == Position.short else 1
        if (decision.entry_price - decision.invalidation_price) * direction <= 0:
            raise ValueError(
                "Invalidation must be below a long entry or above a short entry"
            )
        if any(
            bot.pair == symbol
            for bot in await asyncio.to_thread(api.active_futures_bots)
        ):
            raise ValueError(
                "An active futures bot already uses this symbol; prepare again"
            )
        if time() >= eligible_until:
            raise ValueError("Entry evidence is blocked or stale; prepare again")
    # Persist before delivery; an uncertain send must not be retried automatically.
    store.record_assessment(symbol, evidence, decision.model_dump(mode="json"))
    path.unlink()
    notified = False
    if telegram_bot is not None and decision.action == "ENTER":
        message = (
            f"<b>{escape(symbol)} — {candidate['position'].upper()} entry recommendation</b>\n"
            f"Strategy: {candidate['strategy']} · {candidate['side']} #{candidate['rank']}\n"
            f"Setup score: {decision.score}/100\n"
            f"Entry: <b>{decision.entry_price}</b>\nInvalidation: <b>{decision.invalidation_price}</b>\n"
            f"{escape(decision.reason)}\nManual creation through the dashboard."
        )
        try:
            await send_html_message(
                telegram_bot,
                chat_id=config.chat_id,
                text=message,
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("Open dashboard", url=link)]]
                ),
            )
        except TelegramError as error:
            raise RuntimeError(
                f"Entry recorded; Telegram delivery failed or is uncertain ({type(error).__name__}). Inspect before sending again."
            ) from None
        notified = True
    return {
        "status": "recorded",
        "action": decision.action,
        "symbol": symbol,
        "position": candidate["position"],
        "dashboard_url": link,
        "notified": notified,
    }
