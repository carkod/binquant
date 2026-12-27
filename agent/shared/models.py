"""Models shared by the local entry and exit workflows."""

from typing import Any

from pydantic import BaseModel, Field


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
