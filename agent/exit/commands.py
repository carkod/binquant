"""Explicit local panic and fixed take-profit operations; no incoming Telegram commands."""

import asyncio
from collections.abc import Callable
from decimal import Decimal
from functools import partial
from math import isfinite
from time import time
from uuid import UUID, uuid4

from pybinbot import BotModel, Position, Status

from agent.entry.worker import reconcile_uncertain_entries
from agent.exit.worker import reconcile_uncertain_exits
from agent.shared.config import Config
from agent.shared.production import (
    MANAGED_MANUAL_BOT_NAMES,
    ProductionApi,
    UnconfirmedWriteError,
    validate_manual_bot,
)
from agent.shared.store import ExitOperationKind, WorkflowStore

STALE_POSITION_HOURS = 36
STALE_POSITION_SECONDS = STALE_POSITION_HOURS * 60 * 60


def stale_position_age(bot: BotModel, now: float) -> bool:
    opened = bot.deal.opening_timestamp
    return opened > 0 and now * 1000 - opened >= STALE_POSITION_SECONDS * 1000


async def process_stale_positions(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
) -> list[dict]:
    """Arm break-even targets for aged, low-conviction managed positions."""
    # An explicit target or cancellation wins over the automatic age policy.
    existing = {
        row["bot_id"] for row in store.take_profit_targets(include_inactive=True)
    }
    results = []
    for bot in await asyncio.to_thread(api.active_futures_bots):
        if (
            bot.name not in MANAGED_MANUAL_BOT_NAMES
            or str(bot.id) in existing
            or (symbol and bot.pair != symbol.upper())
            or (bot_id is not None and bot.id != bot_id)
            or not stale_position_age(bot, time())
        ):
            continue
        try:
            result = await take_profit(
                api,
                store,
                entry_store,
                config,
                bot_id=bot.id,
                break_even=True,
                stale_only=True,
            )
            if result["status"] != "not-stale":
                results.append(result)
        except Exception as error:
            results.append(
                {
                    "bot_id": str(bot.id),
                    "symbol": bot.pair,
                    "status": "stale-target-error",
                    "error": type(error).__name__,
                }
            )
    return results


def select_bot(
    api: ProductionApi, *, bot_id: UUID | None = None, symbol: str | None = None
) -> BotModel:
    if (bot_id is None) == (symbol is None):
        raise ValueError("Provide exactly one bot UUID or symbol")
    if bot_id is not None:
        bot = api.get_bot(bot_id)
    else:
        candidates = [
            bot
            for bot in api.active_futures_bots()
            if bot.pair == str(symbol).upper() and bot.name in {"agent", "terminal"}
        ]
        if not candidates:
            raise ValueError("No active agent or terminal bot found for this symbol")
        bot = max(candidates, key=lambda item: (item.created_at, str(item.id)))
    validate_manual_bot(bot)
    return bot


async def claim_command(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    bot: BotModel,
    command_id: int,
    *,
    operation_kind: ExitOperationKind = "panic_close",
) -> str:
    await reconcile_uncertain_exits(api, store, time())
    await reconcile_uncertain_entries(api, entry_store, time())
    if any(
        row["bot_id"] == str(bot.id)
        and row["status"] in {"configuring", "closing", "uncertain"}
        for row in store.take_profit_targets()
    ):
        return "write-in-progress"
    # The old table also preserves unfinished closes from the removed Telegram
    # listener. Local commands use identity 0 and a caller-visible request ID.
    if not store.claim_panic_command(
        0, command_id, 0, bot.pair, operation_kind=operation_kind
    ):
        return "already-handled"
    if entry_store.awaiting_response(bot.pair, time()) or not store.begin_panic_close(
        0, command_id, bot.id
    ):
        store.finish_panic_command(0, command_id, status="finished")
        return "write-in-progress"
    return "claimed"


async def apply_command(
    store: WorkflowStore,
    command_id: int,
    operation: Callable[[], BotModel],
    *,
    close: bool,
) -> BotModel:
    task = asyncio.create_task(asyncio.to_thread(operation))
    try:
        result = await asyncio.shield(task)
    except asyncio.CancelledError:
        try:
            result = await asyncio.shield(task)
        except Exception as error:
            store.finish_panic_command(
                0, command_id, status="uncertain", error=type(error).__name__
            )
        else:
            store.finish_panic_command(0, command_id, status="completed")
        raise
    except Exception as error:
        # A close may have reached the backend even when the response was lost.
        status = (
            "uncertain"
            if close or isinstance(error, UnconfirmedWriteError)
            else "failed"
        )
        store.finish_panic_command(
            0, command_id, status=status, error=type(error).__name__
        )
        raise
    store.finish_panic_command(0, command_id, status="completed")
    return result


async def panic(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    *,
    bot_id: UUID | None = None,
    symbol: str | None = None,
    request_id: int | None = None,
) -> dict:
    bot = await asyncio.to_thread(select_bot, api, bot_id=bot_id, symbol=symbol)
    command_id = request_id if request_id is not None else uuid4().int % (2**63 - 1)
    if not 0 < command_id < 2**63:
        raise ValueError("Request ID must be a positive signed 64-bit integer")
    status = await claim_command(api, store, entry_store, bot, command_id)
    result = {
        "bot_id": str(bot.id),
        "symbol": bot.pair,
        "request_id": command_id,
        "dashboard_url": config.bot_dashboard_url(bot.id),
    }
    if status != "claimed":
        return {**result, "status": status}
    try:
        await apply_command(
            store, command_id, lambda: api.panic_close(bot.id, bot.pair), close=True
        )
    except Exception as error:
        return {**result, "status": "uncertain", "error": type(error).__name__}
    store.set_take_profit_status(bot.id, "completed")
    api.log(bot.id, f"Local /panic confirmed; request {command_id}")
    return {**result, "status": "closed"}


async def take_profit(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    *,
    bot_id: UUID | None = None,
    symbol: str | None = None,
    target_price: float | None = None,
    percent: float | None = None,
    break_even: bool = False,
    stale_only: bool = False,
) -> dict:
    if sum((target_price is not None, percent is not None, break_even)) != 1:
        raise ValueError("Choose a target price, profit percentage, or break-even")
    bot = await asyncio.to_thread(select_bot, api, bot_id=bot_id, symbol=symbol)
    if stale_only and not break_even:
        raise ValueError("Stale positions require a fee-adjusted break-even target")
    if stale_only and not stale_position_age(bot, time()):
        return {"bot_id": str(bot.id), "symbol": bot.pair, "status": "not-stale"}
    if break_even:
        target_price = await asyncio.to_thread(api.break_even_price, bot)
    elif percent is not None:
        if not isfinite(percent) or not 0 <= percent <= 100:
            raise ValueError("Profit percentage must be between 0 and 100")
        direction = -1 if bot.position == Position.short else 1
        # Decimal, not float: 100 * (1 + 10 / 100) is 110.00000000000001, which
        # would make a quote exactly on the requested 10% wait for another tick.
        target_price = float(
            Decimal(str(bot.deal.opening_price))
            * (1 + direction * Decimal(str(percent)) / 100)
        )
    assert target_price is not None
    direction = -1 if bot.position == Position.short else 1
    if stale_only:
        price = await asyncio.to_thread(api.current_price, bot.pair)
        if not isfinite(price) or price <= 0 or bot.deal.opening_price <= 0:
            raise ValueError("A valid current and opening price are required")
        profit = (
            (Decimal(str(price)) / Decimal(str(bot.deal.opening_price)) - 1)
            * 100
            * direction
        )
        if not -1 <= profit < 1:
            return {"bot_id": str(bot.id), "symbol": bot.pair, "status": "not-stale"}
    if (
        not isfinite(target_price)
        or target_price <= 0
        or (target_price - bot.deal.opening_price) * direction < 0
    ):
        raise ValueError("Target must be a finite positive price at or beyond entry")
    command_id = uuid4().int % (2**63 - 1)
    status = await claim_command(
        api, store, entry_store, bot, command_id, operation_kind="take_profit_config"
    )
    result = {
        "bot_id": str(bot.id),
        "symbol": bot.pair,
        "request_id": command_id,
        "target_price": target_price,
        "dashboard_url": config.bot_dashboard_url(bot.id),
    }
    if status != "claimed":
        return {**result, "status": status}
    payload = {
        "symbol": bot.pair,
        "position": bot.position,
        "opening_price": bot.deal.opening_price,
        "opening_timestamp": bot.deal.opening_timestamp,
        "target_price": target_price,
    }
    if stale_only:
        payload["trigger"] = "36-hour-low-conviction"
    try:
        store.save_take_profit_target(bot.id, payload, replace_existing=not stale_only)
    except Exception:
        store.finish_panic_command(
            0, command_id, status="failed", error="target-save-failed"
        )
        raise
    try:
        await apply_command(
            store,
            command_id,
            lambda: api.configure_fixed_take_profit(bot, target_price),
            close=False,
        )
    except asyncio.CancelledError:
        store.set_take_profit_status(bot.id, "uncertain", command_id)
        raise
    except Exception as error:
        target_status = (
            "uncertain" if isinstance(error, UnconfirmedWriteError) else "cancelled"
        )
        store.set_take_profit_status(bot.id, target_status, command_id)
        return {**result, "status": target_status, "error": type(error).__name__}
    store.set_take_profit_status(bot.id, "active", command_id)
    api.log(
        bot.id,
        f"{'36-hour low-conviction' if stale_only else 'Local'} take-profit target {target_price:g} armed; trailing disabled; exit schedule checks every 15 minutes",
    )
    return {**result, "status": "target-armed", "check_interval_seconds": 900}


async def process_take_profit_targets(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
) -> list[dict]:
    """Execute only persisted, explicitly armed local targets; never reissue uncertain closes."""
    results = []
    for row in store.take_profit_targets():
        identifier = UUID(row["bot_id"])
        target = row["payload"]
        if (bot_id is not None and identifier != bot_id) or (
            symbol and target["symbol"] != symbol.upper()
        ):
            continue
        result = {
            "bot_id": str(identifier),
            "symbol": target["symbol"],
            "target_price": target["target_price"],
        }
        try:
            bot = await asyncio.to_thread(api.get_bot, identifier)
            if (
                bot.status in {Status.completed, Status.closed, Status.inactive}
                and bot.deal.current_position_qty == 0
            ):
                store.set_take_profit_status(identifier, "completed")
                results.append({**result, "status": "target-completed"})
                continue
            if row["status"] != "active":
                results.append({**result, "status": "target-needs-inspection"})
                continue
            validate_manual_bot(bot)
            if (
                bot.pair != target["symbol"]
                or bot.position != target["position"]
                or bot.deal.opening_price != target["opening_price"]
                or bot.deal.opening_timestamp != target["opening_timestamp"]
            ):
                store.set_take_profit_status(identifier, "uncertain")
                raise ValueError("Target no longer matches the original position")
            price = await asyncio.to_thread(api.current_price, bot.pair)
            if not isfinite(price) or price <= 0:
                raise ValueError("Current price is unavailable")
            direction = -1 if bot.position == Position.short else 1
            if (price - target["target_price"]) * direction < 0:
                results.append(
                    {**result, "status": "target-waiting", "current_price": price}
                )
                continue
            command_id = uuid4().int % (2**63 - 1)
            status = await claim_command(
                api,
                store,
                entry_store,
                bot,
                command_id,
                operation_kind="take_profit_close",
            )
            if status != "claimed":
                results.append({**result, "status": status})
                continue
            # Reconciliation may have taken time. Confirm the price again only
            # after owning the write lock, immediately before requesting a close.
            try:
                price = await asyncio.to_thread(api.current_price, bot.pair)
                if not isfinite(price) or price <= 0:
                    raise ValueError("Current price is unavailable")
            except BaseException as error:
                # Nothing was sent yet, so settle the claim as not sent. This
                # includes cancellation (a stopped schedule or the run limit):
                # an `applying` row would block every later close for this bot.
                store.finish_panic_command(
                    0,
                    command_id,
                    status="failed",
                    error=(
                        "price-recheck-failed"
                        if isinstance(error, Exception)
                        else "price-recheck-cancelled"
                    ),
                )
                raise
            if (price - target["target_price"]) * direction < 0:
                store.finish_panic_command(
                    0, command_id, status="finished", error="target-no-longer-reached"
                )
                results.append(
                    {**result, "status": "target-waiting", "current_price": price}
                )
                continue
            # The target was loaded before several awaited reads. Only an
            # unchanged, still-active target may become a close; one cancelled
            # or replaced meanwhile must not be overwritten and executed.
            if not store.begin_take_profit_close(identifier, target, command_id):
                store.finish_panic_command(
                    0, command_id, status="finished", error="target-changed"
                )
                results.append({**result, "status": "target-changed"})
                continue
            try:
                await apply_command(
                    store,
                    command_id,
                    partial(api.panic_close, bot.id, bot.pair),
                    close=True,
                )
            except BaseException:
                store.set_take_profit_status(identifier, "uncertain", command_id)
                raise
            store.set_take_profit_status(identifier, "completed", command_id)
            api.log(
                bot.id,
                f"Local take-profit target {target['target_price']:g} reached at observed price {price:g}; close confirmed",
            )
            results.append(
                {
                    **result,
                    "status": "take-profit-closed",
                    "current_price": price,
                    "dashboard_url": config.bot_dashboard_url(bot.id),
                }
            )
        except Exception as error:
            results.append(
                {**result, "status": "target-error", "error": type(error).__name__}
            )
    return results
