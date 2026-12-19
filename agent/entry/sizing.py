"""Validate entry margin and price, and estimate the loss at the planned stop."""

from math import isfinite

from pybinbot import BotBase, EntryMode

from agent.api.exceptions import EntryRiskHold
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.entry.proposals import EntryProposal
from agent.shared.utils import position_direction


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
    if (
        not conditional
        and trigger is not None
        and (max_chase is None or not 0 <= (quote - trigger) * direction <= max_chase)
    ):
        raise EntryRiskHold("Live price left the 5m pullback entry range")
    if trigger is not None and (
        max_chase is None or not 0 <= (entry - trigger) * direction <= max_chase
    ):
        raise EntryRiskHold("Proposed entry is outside the 5m entry range")
    if (
        not conditional
        and stretch_limit is not None
        and (quote - stretch_limit) * direction > 0
    ):
        raise EntryRiskHold("Live price moved past the 5m stretch limit")
    if stretch_limit is not None and (entry - stretch_limit) * direction > 0:
        raise EntryRiskHold("Proposed entry is past the 5m stretch limit")
    if requires_pullback and (not conditional or (quote - entry) * direction <= 0):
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
) -> float:
    """Check funding and minimum lot size, then estimate gross risk at full margin."""
    margin = parameters.fiat_order_size
    if not isfinite(margin) or margin <= 0:
        raise EntryRiskHold("Entry margin must be positive and finite")
    if not isfinite(available) or available < margin:
        raise EntryRiskHold("Available USDT funds are below the required entry margin")
    quote = check_entry_price(
        api,
        parameters,
        stop,
        trigger=trigger,
        max_chase=max_chase,
        stretch_limit=stretch_limit,
        requires_pullback=requires_pullback,
    )
    entry = parameters.entry_price if parameters.entry_price is not None else quote
    leverage = parameters.futures_leverage
    with production_errors("entry contract read"):
        contract = api.kucoin_futures.get_symbol_info(parameters.pair)
    if contract.symbol is not None and contract.symbol != parameters.pair:
        raise EntryRiskHold("Contract metadata does not match the entry symbol")
    multiplier, lot_size = contract.multiplier, contract.lot_size
    if (
        multiplier is None
        or lot_size is None
        or not isfinite(multiplier * lot_size)
        or min(multiplier, lot_size) <= 0
    ):
        raise EntryRiskHold("A valid contract multiplier and lot size are required")
    # Binbot rejects an entry that cannot buy one lot; hold it here instead.
    if lot_size * multiplier * entry > margin * leverage:
        raise EntryRiskHold(
            "The configured margin cannot cover the minimum contract lot"
        )
    # Both modes derive the stop from the fill. Include outward tick rounding
    # at the reference price without understating the saved percentage budget.
    risk_ratio = max(
        parameters.stop_loss / 100,
        (entry - stop) * position_direction(parameters.position) / entry,
    )
    return margin * leverage * risk_ratio


def recheck_entry_price(api: ProductionApi, proposal: EntryProposal) -> None:
    """Reject activation once the live price leaves the proposal's entry plan."""
    assert proposal.risk_stop is not None
    check_entry_price(
        api,
        proposal.parameters,
        proposal.risk_stop,
        trigger=proposal.trigger,
        max_chase=proposal.max_chase,
        stretch_limit=proposal.stretch_limit,
        requires_pullback=proposal.requires_pullback,
    )
