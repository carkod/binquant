"""Validate entry margin and price, and estimate the loss at the planned stop."""

from decimal import Decimal
from math import isclose, isfinite
from typing import NamedTuple

from pybinbot import BotBase, EntryMode, protective_stop_price

from agent.api.constants import MAX_ENTRY_STOP_RISK_USDT
from agent.api.exceptions import EntryRiskHold
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.entry.proposals import EntryProposal
from agent.shared.utils import position_direction


class EntryRiskEstimate(NamedTuple):
    loss_usdt: float
    contract_multiplier: float


def projected_stop_price(
    entry: float, stop_loss: float, direction: int, tick_size: float | None
) -> float:
    """Project Binbot's fill-relative stop, rounded away from the fill."""
    if tick_size is None:
        return float(
            Decimal(str(entry)) * (1 - direction * Decimal(str(stop_loss)) / 100)
        )
    stop = protective_stop_price(entry, stop_loss, direction, tick_size)
    if stop <= 0:
        raise EntryRiskHold("Planned stop cannot be placed on the exchange tick grid")
    return stop


def immediate_stop_price(
    parameters: BotBase,
    quote: float,
    tick_size: float | None,
    stop_boundary: float | None,
) -> float:
    if tick_size is None:
        raise EntryRiskHold(
            "An exchange tick size is required to project the immediate stop"
        )
    direction = position_direction(parameters.position)
    stop = projected_stop_price(quote, parameters.stop_loss, direction, tick_size)
    if stop_boundary is not None and (stop_boundary - stop) * direction <= 0:
        raise EntryRiskHold("Projected stop is no longer beyond the verified swing")
    return stop


def projected_entry_loss(parameters: BotBase, entry: float, stop: float) -> float:
    direction = position_direction(parameters.position)
    rounded_stop_ratio = (
        (Decimal(str(entry)) - Decimal(str(stop))) * direction / Decimal(str(entry))
    )
    ratio = max(parameters.stop_loss / 100, float(rounded_stop_ratio))
    return parameters.fiat_order_size * parameters.futures_leverage * ratio


def check_entry_risk_cap(
    loss: float, fiat: str, cap: float = MAX_ENTRY_STOP_RISK_USDT
) -> None:
    if loss > cap and not isclose(loss, cap):
        raise EntryRiskHold(
            f"Estimated loss at the planned stop ({loss:.4f} {fiat}) "
            f"exceeds the entry risk cap ({cap:.2f} {fiat})"
        )


def check_entry_price(
    api: ProductionApi,
    parameters: BotBase,
    stop: float,
    *,
    trigger: float | None,
    max_chase: float | None,
    stretch_limit: float | None,
    requires_pullback: bool = False,
) -> float:
    """Return a fresh executable quote that is still inside the entry plan."""
    quote = api.entry_executable_quote(parameters.pair, parameters.position)
    conditional = parameters.entry_mode == EntryMode.conditional_limit
    entry = parameters.entry_price if conditional else quote
    if (
        not quote
        or not entry
        or min(quote, entry, stop) <= 0
        or not all(map(isfinite, (quote, entry, stop)))
    ):
        raise EntryRiskHold("A fresh executable quote is required for the entry")
    direction = position_direction(parameters.position)
    resting = conditional and (quote - entry) * direction > 0
    if (
        not resting
        and trigger is not None
        and (max_chase is None or not 0 <= (quote - trigger) * direction <= max_chase)
    ):
        raise EntryRiskHold("Live price left the 5m pullback entry range")
    if trigger is not None and (
        max_chase is None or not 0 <= (entry - trigger) * direction <= max_chase
    ):
        raise EntryRiskHold("Proposed entry is outside the 5m entry range")
    if (
        not resting
        and stretch_limit is not None
        and (quote - stretch_limit) * direction > 0
    ):
        raise EntryRiskHold("Live price moved past the 5m stretch limit")
    if stretch_limit is not None and (entry - stretch_limit) * direction > 0:
        raise EntryRiskHold("Proposed entry is past the 5m stretch limit")
    if requires_pullback and not resting:
        raise EntryRiskHold(
            "A pullback requires a resting limit better than the live quote"
        )
    initial_stop = entry * (1 - direction * parameters.stop_loss / 100)
    if (quote - initial_stop) * direction <= 0 or (quote - stop) * direction <= 0:
        raise EntryRiskHold("Live price crossed the planned stop")
    return quote


def estimate_entry_risk(
    api: ProductionApi,
    parameters: BotBase,
    available: float,
    stop: float,
    *,
    trigger: float | None = None,
    max_chase: float | None = None,
    stretch_limit: float | None = None,
    requires_pullback: bool = False,
    stop_boundary: float | None = None,
    tick_size: float | None = None,
) -> EntryRiskEstimate:
    """Check funding and minimum lot size, then estimate gross risk at full margin."""
    margin = parameters.fiat_order_size
    if not isfinite(margin) or margin <= 0:
        raise EntryRiskHold("Entry margin must be positive and finite")
    if not isfinite(available) or available < margin:
        raise EntryRiskHold("Available funds are below the required entry margin")
    quote = check_entry_price(
        api,
        parameters,
        stop,
        trigger=trigger,
        max_chase=max_chase,
        stretch_limit=stretch_limit,
        requires_pullback=requires_pullback,
    )
    immediate = parameters.entry_mode == EntryMode.immediate
    entry = quote if immediate else parameters.entry_price
    assert entry is not None
    leverage = parameters.futures_leverage
    with production_errors("entry contract read"):
        contract = api.contract_spec(parameters.pair)
    if contract.symbol != parameters.pair:
        raise EntryRiskHold("Contract metadata does not match the entry symbol")
    multiplier, lot_size = contract.multiplier, contract.lot_size
    # Binbot rejects an entry that cannot buy one lot; hold it here instead.
    if lot_size * multiplier * entry > margin * leverage:
        raise EntryRiskHold(
            "The configured margin cannot cover the minimum contract lot"
        )
    # Binbot rounds the size down to whole lots, then checks the order value.
    lot = Decimal(str(lot_size))
    price = Decimal(str(entry)) * Decimal(str(multiplier))
    size = Decimal(str(margin)) * leverage / price // lot * lot
    if size * price < Decimal(str(contract.min_notional)):
        raise EntryRiskHold(
            f"The order value is below the exchange minimum of {contract.min_notional:g}"
        )
    if immediate:
        tick_size = tick_size if tick_size is not None else contract.tick_size
        stop = immediate_stop_price(parameters, quote, tick_size, stop_boundary)
    return EntryRiskEstimate(projected_entry_loss(parameters, entry, stop), multiplier)


def recheck_entry_price(api: ProductionApi, proposal: EntryProposal) -> None:
    """Reject activation once the live price leaves the proposal's entry plan."""
    assert proposal.risk_stop is not None
    quote = check_entry_price(
        api,
        proposal.parameters,
        proposal.risk_stop,
        trigger=proposal.trigger,
        max_chase=proposal.max_chase,
        stretch_limit=proposal.stretch_limit,
        requires_pullback=proposal.requires_pullback,
    )
    if proposal.parameters.entry_mode == EntryMode.immediate:
        tick_size = proposal.tick_size
        if tick_size is None:
            with production_errors("entry contract read"):
                tick_size = api.contract_spec(proposal.symbol).tick_size
        stop = immediate_stop_price(
            proposal.parameters, quote, tick_size, proposal.stop_boundary
        )
        check_entry_risk_cap(
            projected_entry_loss(proposal.parameters, quote, stop),
            proposal.parameters.fiat,
            proposal.risk_cap,
        )
