"""Validate the risk of widening an existing stop against the live position."""

from decimal import Decimal
from math import isfinite

from pybinbot import (
    BotModel,
    Position,
    ceil_price_to_tick,
    floor_price_to_tick,
    stop_limit_price,
)

from agent.api.constants import ENTRY_RISK_USDT
from agent.api.exceptions import EntryRiskHold
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.risk import contract_price_terms, loss_per_contract
from agent.shared.utils import position_direction, stop_loss_base_price


def check_stop_widening(
    api: ProductionApi,
    bot: BotModel,
    stop_loss: float,
    risk_budget: float | None,
) -> None:
    budget = (
        ENTRY_RISK_USDT if risk_budget is None else min(risk_budget, ENTRY_RISK_USDT)
    )
    with production_errors("stop widening risk read"):
        position = api.client.get_futures_position(bot.pair)
        contract = api.live_priced_contract(bot.pair)
    qty = position.current_qty
    direction = position_direction(bot.position)
    if (
        qty is None
        or not isfinite(qty)
        or qty * direction <= 0
        or abs(qty) != bot.deal.current_position_qty
    ):
        raise EntryRiskHold(
            "Live position size does not match the bot for stop widening"
        )
    if (
        bot.deal.opening_price <= 0
        or position.avg_entry_price is None
        or abs(position.avg_entry_price - bot.deal.opening_price) > 1e-10
    ):
        raise EntryRiskHold(
            "Live average entry does not match the bot for stop widening"
        )
    mark = position.mark_price
    current_stop = bot.deal.stop_loss_price
    if (
        mark is None
        or not isfinite(mark)
        or current_stop <= 0
        or (mark - current_stop) * direction <= 0
    ):
        raise EntryRiskHold(
            "Current emergency stop has been reached or cannot be verified"
        )
    multiplier, fee, tick = contract_price_terms(contract)
    entry = Decimal(str(bot.deal.opening_price))
    base = Decimal(str(stop_loss_base_price(bot)))
    stop = base * (1 - direction * Decimal(str(stop_loss)) / 100)
    if not 0 < stop:
        raise EntryRiskHold("Proposed stop price is invalid")
    # Price the worst fill as Binbot places the order: the stop on the
    # contract's step, rounded away from the market, then its limit.
    round_stop = floor_price_to_tick if direction > 0 else ceil_price_to_tick
    limit = stop_limit_price(
        round_stop(float(stop), float(tick)), Position(bot.position), float(tick)
    )
    loss = Decimal(str(abs(qty))) * loss_per_contract(
        entry, Decimal(str(limit)), direction, multiplier, fee
    )
    if loss > Decimal(str(budget)):
        raise EntryRiskHold(
            f"Wider stop risks {loss:.2f} {bot.fiat} against a {budget:g} {bot.fiat} budget"
        )
