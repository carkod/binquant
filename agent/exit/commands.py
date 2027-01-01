"""Explicit local panic and fixed take-profit settings; no incoming Telegram commands."""

import asyncio
from collections.abc import Callable
from decimal import Decimal
from math import isfinite
from time import time
from uuid import UUID, uuid4

from pybinbot import BotModel

from agent.entry.worker import reconcile_uncertain_entries
from agent.exit.worker import has_fixed_take_profit, reconcile_uncertain_exits
from agent.shared.config import Config
from agent.api.constants import MANAGED_MANUAL_BOT_NAMES
from agent.api.exceptions import CloseRejected, UnconfirmedWriteError
from agent.api.production import ProductionApi
from agent.api.utils import (
    production_errors,
    safe_error_detail,
    validate_manual_bot,
)
from agent.shared.store import ExitOperationKind, WorkflowStore
from agent.shared.utils import position_direction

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
    """Set a break-even take profit on aged, low-conviction managed positions."""
    results = []
    for bot in await asyncio.to_thread(api.active_futures_bots):
        if (
            bot.name not in MANAGED_MANUAL_BOT_NAMES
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
            if result["status"] != "not-eligible":
                results.append(result)
        except Exception as error:
            results.append(
                {
                    "bot_id": str(bot.id),
                    "symbol": bot.pair,
                    "status": "stale-take-profit-error",
                    "error": safe_error_detail(error),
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
    if not api.matches_market(bot):
        raise ValueError("The bot does not match the configured exchange and fiat")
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
                0,
                command_id,
                status="failed" if isinstance(error, CloseRejected) else "uncertain",
                error=safe_error_detail(error),
            )
        else:
            store.finish_panic_command(0, command_id, status="completed")
        raise
    except Exception as error:
        # A close may have reached the backend even when the response was lost.
        status = (
            "uncertain"
            if (close and not isinstance(error, CloseRejected))
            or isinstance(error, UnconfirmedWriteError)
            else "failed"
        )
        store.finish_panic_command(
            0, command_id, status=status, error=safe_error_detail(error)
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
    return await close_bot(
        api, store, entry_store, config, bot, command_id, source="Local /panic"
    )


async def close_bot(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    bot: BotModel,
    command_id: int,
    *,
    source: str,
    check: Callable[[BotModel], None] | None = None,
) -> dict:
    """Close at market through Binbot, once, and confirm that no position is left."""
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
            store,
            command_id,
            lambda: api.panic_close(bot.id, bot.pair, check=check),
            close=True,
        )
    except CloseRejected as error:
        return {**result, "status": "rejected", "error": safe_error_detail(error)}
    except Exception as error:
        return {**result, "status": "uncertain", "error": safe_error_detail(error)}
    api.log(bot.id, f"{source} confirmed; request {command_id}")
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
    # Checked on the freshly loaded bot: a take profit saved after the bot list
    # was read must not be overwritten with break-even.
    if stale_only and (
        has_fixed_take_profit(bot) or not stale_position_age(bot, time())
    ):
        return {"bot_id": str(bot.id), "symbol": bot.pair, "status": "not-eligible"}
    if break_even:
        with production_errors("break-even inputs"):
            position = await asyncio.to_thread(
                api.client.get_futures_position, bot.pair
            )
        target_price = await asyncio.to_thread(api.break_even_price, bot, position)
    elif percent is not None:
        if not isfinite(percent) or not 0 < percent <= 100:
            raise ValueError("Profit percentage must be above 0 and at most 100")
        direction = position_direction(bot.position)
        # Decimal, not float: 100 * (1 + 10 / 100) is 110.00000000000001, which
        # would make a quote exactly on the requested 10% wait for another tick.
        target_price = float(
            Decimal(str(bot.deal.opening_price))
            * (1 + direction * Decimal(str(percent)) / 100)
        )
    assert target_price is not None
    direction = position_direction(bot.position)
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
            return {"bot_id": str(bot.id), "symbol": bot.pair, "status": "not-eligible"}
    if (
        not isfinite(target_price)
        or target_price <= 0
        or (target_price - bot.deal.opening_price) * direction <= 0
    ):
        raise ValueError("Target must be a finite positive price beyond the entry")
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
    try:
        await apply_command(
            store,
            command_id,
            lambda: api.configure_fixed_take_profit(bot, target_price),
            close=False,
        )
    except Exception as error:
        status = "uncertain" if isinstance(error, UnconfirmedWriteError) else "failed"
        return {**result, "status": status, "error": safe_error_detail(error)}
    api.log(
        bot.id,
        f"{'36-hour low-conviction' if stale_only else 'Local'} take profit {target_price:g} saved; "
        "trailing disabled; the exchange limit order is managed by binbot",
    )
    return {**result, "status": "take-profit-set"}


async def assessed_take_profit(
    api: ProductionApi,
    store: WorkflowStore,
    entry_store: WorkflowStore,
    config: Config,
    bot: BotModel,
    target_price: float,
    captured_at: float,
    *,
    young_only: bool,
) -> dict:
    """Apply a prepared model target using the shared configuration operation lock."""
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
    try:
        saved = await apply_command(
            store,
            command_id,
            lambda: api.configure_assessed_take_profit(
                bot, target_price, captured_at, young_only=young_only
            ),
            close=False,
        )
    except Exception as error:
        return {
            **result,
            "status": "uncertain"
            if isinstance(error, UnconfirmedWriteError)
            else "failed",
            "error": safe_error_detail(error),
        }
    direction = position_direction(saved.position)
    effective = float(
        Decimal(str(saved.deal.opening_price))
        * (1 + direction * Decimal(str(saved.take_profit)) / 100)
    )
    return {
        **result,
        "status": "take-profit-set",
        "saved_take_profit_pct": saved.take_profit,
        "saved_price_before_tick_rounding": effective,
    }
