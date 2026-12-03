"""Agent entry recommendations; no bot creation or trading calls."""

from typing import Literal, Self

from pydantic import ConfigDict, Field, model_validator

from agent.shared.models import DecisionRationale


class EntryDecision(DecisionRationale):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    action: Literal["HOLD", "ENTER"]
    score: int = Field(default=0, ge=0, le=100)
    entry_price: float | None = Field(gt=0)
    invalidation_price: float | None = Field(gt=0)

    @model_validator(mode="after")
    def validate_prices(self) -> Self:
        if self.action == "ENTER" and (
            self.entry_price is None or self.invalidation_price is None
        ):
            raise ValueError("An entry needs entry and invalidation prices")
        if self.action == "HOLD" and (
            self.entry_price is not None or self.invalidation_price is not None
        ):
            raise ValueError("A HOLD must use null prices")
        return self
