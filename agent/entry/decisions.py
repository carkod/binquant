"""Agent entry recommendations; no bot creation or trading calls."""

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from agent.shared.models import DecisionRationale


class StopAnchor(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    interval_minutes: int = Field(gt=0)
    open_time_ms: int = Field(gt=0)


class EntryDecision(DecisionRationale):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    action: Literal["HOLD", "ENTER"]
    score: int = Field(ge=0, le=100)
    entry_price: float | None = Field(gt=0)
    invalidation_price: float | None = Field(gt=0)
    stop_anchor: StopAnchor | None
    trailing_profit: float | None = Field(gt=0, le=100)
    trailing_deviation: float | None = Field(gt=0, le=100)

    @model_validator(mode="after")
    def validate_prices(self) -> Self:
        if self.action == "ENTER" and (
            self.entry_price is None or self.invalidation_price is None
        ):
            raise ValueError("An entry needs entry and invalidation prices")
        if self.action == "ENTER" and (
            self.trailing_profit is None
            or self.trailing_deviation is None
            or self.trailing_deviation >= self.trailing_profit
        ):
            raise ValueError(
                "An entry needs positive trailing deviation below trailing profit"
            )
        if self.action == "HOLD" and (
            self.entry_price is not None
            or self.invalidation_price is not None
            or self.stop_anchor is not None
        ):
            raise ValueError("A HOLD must use null prices and stop anchor")
        if self.action == "HOLD" and (
            self.trailing_profit is not None or self.trailing_deviation is not None
        ):
            raise ValueError("A HOLD must use null trailing parameters")
        return self
