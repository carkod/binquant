"""Exit decision and proposal validation; persistence lives in shared/store.py."""

from time import time
from typing import Literal, Self
from uuid import UUID, uuid4

from pybinbot import BotModel
from pydantic import BaseModel, ConfigDict, Field, model_validator

from agent.shared.models import DecisionRationale


class ExitParameters(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    stop_loss: float = Field(ge=0, le=100)
    trailing_profit: float = Field(ge=0, le=100)
    trailing_deviation: float = Field(ge=0, le=100)


class ExitDecision(DecisionRationale):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        json_schema_extra=lambda schema: schema.update(
            required=list(schema["properties"])
        ),
    )

    timeframes: list[str] = Field(min_length=1, max_length=5)
    action: Literal["HOLD", "UPDATE", "TAKE_PROFIT", "CLOSE"]
    parameters: ExitParameters
    target_price: float | None = Field(default=None, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_target(self) -> Self:
        if (self.action == "TAKE_PROFIT") != (self.target_price is not None):
            raise ValueError("Only TAKE_PROFIT requires a target price")
        return self


class ExitProposal(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(default_factory=lambda: uuid4().hex, pattern=r"^[a-f0-9]{32}$")
    bot_id: UUID
    symbol: str = Field(pattern=r"^[A-Za-z0-9]+$")
    before: ExitParameters
    after: ExitParameters
    created_at: float = Field(default_factory=time)
    expires_at: float
    reason: str = Field(default="", max_length=2000)

    @model_validator(mode="after")
    def validate_update(self) -> Self:
        if self.before == self.after:
            raise ValueError("A proposal must change at least one parameter")
        if not 0 < self.after.trailing_deviation < self.after.trailing_profit:
            raise ValueError(
                "Trailing deviation must be positive and below trailing profit"
            )
        if self.after.stop_loss <= 0:
            raise ValueError("The proposed stop loss must be positive")
        if self.expires_at <= self.created_at:
            raise ValueError("The proposal must expire after it is created")
        return self

    @property
    def changes(self) -> dict[str, float]:
        return {
            key: value
            for key, value in self.after.model_dump().items()
            if value != getattr(self.before, key)
        }


def exit_parameters(bot: BotModel) -> ExitParameters:
    return ExitParameters(
        stop_loss=bot.stop_loss,
        trailing_profit=bot.trailing_profit,
        trailing_deviation=bot.trailing_deviation,
    )
