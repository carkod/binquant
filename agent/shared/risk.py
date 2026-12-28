"""Risk estimates shared by the entry and exit workflows."""

from decimal import Decimal

from kucoin_universal_sdk.generate.futures.market.model_get_symbol_resp import (
    GetSymbolResp,
)
from pybinbot import ContractSpec

from agent.api.exceptions import EntryRiskHold

FILL_ALLOWANCE = Decimal("0.005")


def widens_stop(before: float, after: float) -> bool:
    """A stop of 0 is disabled, so setting one adds protection instead of widening."""
    return before > 0 and after > before


def contract_price_terms(
    contract: GetSymbolResp | ContractSpec,
) -> tuple[Decimal, Decimal, Decimal]:
    """Read the multiplier, taker fee and tick used to price contract exits."""
    values = (contract.multiplier, contract.taker_fee_rate, contract.tick_size)
    if all(value is not None for value in values):
        multiplier, fee, tick = (Decimal(str(value)) for value in values)
        if (
            all(value.is_finite() for value in (multiplier, fee, tick))
            and min(multiplier, tick) > 0
            and 0 <= fee < 1
        ):
            return multiplier, fee, tick
    raise EntryRiskHold("Valid multiplier, fees and tick size are required")


def loss_per_contract(
    entry: Decimal,
    stop: Decimal,
    direction: int,
    multiplier: Decimal,
    fee: Decimal,
    tick: Decimal,
) -> Decimal:
    exit_price = stop * (1 - direction * FILL_ALLOWANCE) - direction * tick
    return multiplier * (
        max(Decimal(0), (entry - exit_price) * direction) + (entry + exit_price) * fee
    )
