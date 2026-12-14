"""Size entry margin to the stop-loss budget and recheck the live entry price."""

from math import floor, isfinite

from pybinbot import BotBase

from agent.api.constants import ENTRY_RISK_USDT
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
) -> float:
    """Return a fresh executable quote that is still inside the entry plan."""
    quote = api.entry_executable_quote(parameters.pair, parameters.position)
    entry = parameters.entry_price
    if (
        not quote
        or not entry
        or min(quote, entry, stop) <= 0
        or not all(map(isfinite, (quote, entry, stop)))
    ):
        raise EntryRiskHold("A fresh executable quote is required for the entry")
    direction = position_direction(parameters.position)
    if trigger is not None and (
        max_chase is None or not 0 <= (quote - trigger) * direction <= max_chase
    ):
        raise EntryRiskHold("Live price left the 5m pullback entry range")
    if trigger is not None and (
        max_chase is None or not 0 <= (entry - trigger) * direction <= max_chase
    ):
        raise EntryRiskHold("Proposed entry is outside the 5m entry range")
    if stretch_limit is not None and (quote - stretch_limit) * direction > 0:
        raise EntryRiskHold("Live price moved past the 5m stretch limit")
    if stretch_limit is not None and (entry - stretch_limit) * direction > 0:
        raise EntryRiskHold("Proposed entry is past the 5m stretch limit")
    initial_stop = entry * (1 - direction * parameters.stop_loss / 100)
    if (quote - initial_stop) * direction <= 0 or (quote - stop) * direction <= 0:
        raise EntryRiskHold("Live price crossed the stop used for risk sizing")
    return quote


def size_entry(
    api: ProductionApi,
    parameters: BotBase,
    available: float,
    stop: float,
    *,
    trigger: float | None = None,
    max_chase: float | None = None,
    stretch_limit: float | None = None,
) -> tuple[BotBase, float]:
    """Size margin so the price move to the risk stop fits the USDT budget.

    Binbot treats ``stop_loss`` as the budgeted stop: whatever limit price it
    chooses, it caps contracts so the loss at the planned stop stays within
    ``fiat_order_size * futures_leverage * stop_loss / 100``. Sizing against
    ``stop``, which can be wider than ``stop_loss``, keeps room to widen the
    stop later within the same budget.
    """
    quote = check_entry_price(
        api,
        parameters,
        stop,
        trigger=trigger,
        max_chase=max_chase,
        stretch_limit=stretch_limit,
    )
    if not isfinite(available):
        raise EntryRiskHold("Available funds are required to size the entry")
    assert parameters.entry_price is not None
    entry = parameters.entry_price
    risk_pct = (entry - stop) * position_direction(parameters.position) / entry
    leverage = parameters.futures_leverage
    margin = min(
        ENTRY_RISK_USDT / (leverage * risk_pct),
        available,
        parameters.fiat_order_size,
    )
    margin = floor(margin * 100) / 100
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
    if lot_size * multiplier * max(quote, entry) > margin * leverage:
        raise EntryRiskHold(
            "The minimum contract lot cannot fit the available margin and USDT risk budget"
        )
    return (
        parameters.model_copy(update={"fiat_order_size": margin}),
        margin * leverage * risk_pct,
    )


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
    )
