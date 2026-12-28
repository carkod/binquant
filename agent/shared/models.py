"""Models shared by the local entry and exit workflows."""

from typing import Any, Self

from pybinbot import FuturesPosition
from pydantic import BaseModel, Field

from agent.shared.utils import position_direction


class DecisionRationale(BaseModel):
    methods: list[str] = Field(min_length=1, max_length=8)
    timeframes: list[str] = Field(min_length=1, max_length=4)
    reason: str = Field(min_length=1, max_length=2000)


class DecisionProvenance(BaseModel):
    """The model and reasoning effort requested by the local runner."""

    model: str
    reasoning_effort: str


class MarketObservation(BaseModel):
    """One market source, with either its data or the reason it is missing."""

    observed_at: float
    data: Any = None
    error: str | None = None


class FuturesMarketSnapshot(BaseModel):
    """Contract, book, trades and candles for one symbol, keyed by source name."""

    symbol: str
    captured_at: float
    sources: dict[str, MarketObservation]
    # Entries need symbol CVD; Hyperliquid has no trade history to build it from.
    cvd_required: bool = True


class HyperliquidPosition(BaseModel):
    """A position for shared entry and exit checks. Sizes are in coins, so
    they are not whole contracts as on KuCoin."""

    symbol: str
    current_qty: float
    avg_entry_price: float | None = None
    mark_price: float | None = None

    @classmethod
    def from_exchange(cls, symbol: str, position: FuturesPosition) -> Self:
        """Sign the size, under Binbot's `symbol` instead of Hyperliquid's name."""
        return cls(
            symbol=symbol,
            current_qty=position_direction(position.side) * position.quantity,
            avg_entry_price=position.entry_price,
            mark_price=position.mark_price,
        )
