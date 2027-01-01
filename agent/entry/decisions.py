"""Agent entry recommendations; no bot creation or trading calls."""

from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pybinbot import timestamp
from pybinbot.models.bot_base import DEFAULT_ENTRY_EXPIRY_MS

from agent.shared.models import DecisionRationale


class StopAnchor(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    interval_minutes: int = Field(gt=0)
    open_time_ms: int = Field(gt=0)


class ModelReason(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    supports: bool = Field(strict=True)
    note: str = Field(min_length=1, max_length=80)


class ModelReasons(BaseModel):
    """The same questions for every entry, so that scores can be compared."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    trend: ModelReason = Field(title="Trend")
    momentum: ModelReason = Field(title="Momentum")
    order_flow: ModelReason = Field(title="Order flow")
    open_interest: ModelReason = Field(title="Open interest")
    market: ModelReason = Field(title="Market")
    liquidity: ModelReason = Field(title="Liquidity")
    entry_timing: ModelReason = Field(title="Entry timing")
    stop: ModelReason = Field(title="Stop")
    reward: ModelReason = Field(title="Reward")
    clean_price_action: ModelReason = Field(title="Clean price action")

    def labelled(self) -> list[tuple[str, ModelReason]]:
        return [
            (field.title or name, getattr(self, name))
            for name, field in type(self).model_fields.items()
        ]

    @property
    def supporting(self) -> int:
        return sum(reason.supports for _, reason in self.labelled())


class ModelEntryAssessment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    reasons: ModelReasons
    # Measured against live and paper P&L; it never opens or blocks a bot.
    verdict: Literal["TAKE", "SKIP"]
    reason: str = Field(min_length=1, max_length=300)

    @property
    def score(self) -> int:
        """The share of supporting reasons, from 0 to 100."""
        return round(100 * self.reasons.supporting / len(ModelReasons.model_fields))


class EntryDecision(DecisionRationale):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    action: Literal["HOLD", "ENTER"]
    score: int = Field(ge=0, le=100)
    model_assessment: ModelEntryAssessment | None = None
    entry_mode: Literal["immediate", "conditional_limit"] | None
    entry_price: float | None = Field(gt=0)
    entry_expires_at: int | None = Field(
        default_factory=lambda data: (
            timestamp() + DEFAULT_ENTRY_EXPIRY_MS
            if data.get("entry_mode") == "conditional_limit"
            else None
        ),
        gt=0,
        description="Optional conditional limit deadline in Unix milliseconds",
    )
    invalidation_price: float | None = Field(gt=0)
    stop_anchor: StopAnchor | None
    trailing_profit: float | None = Field(gt=0, le=100)
    trailing_deviation: float | None = Field(gt=0, le=100)

    @model_validator(mode="before")
    @classmethod
    def use_default_expiry(cls, data: Any) -> Any:
        if (
            isinstance(data, dict)
            and data.get("entry_expires_at") is None
            and "entry_expires_at" in data
        ):
            data = {**data}
            del data["entry_expires_at"]
        return data

    @model_validator(mode="after")
    def validate_prices(self) -> Self:
        if self.entry_expires_at is not None and self.entry_mode != "conditional_limit":
            raise ValueError("Only conditional limits can specify an entry expiry")
        if self.action == "ENTER":
            if self.entry_mode is None or self.invalidation_price is None:
                raise ValueError("An entry needs a mode and invalidation price")
            if self.entry_mode == "immediate" and self.entry_price is not None:
                raise ValueError("Immediate entry must use a null entry price")
            if self.entry_mode == "conditional_limit" and self.entry_price is None:
                raise ValueError("Conditional limit entry needs an entry price")
        if self.action == "ENTER" and (
            self.trailing_profit is None
            or self.trailing_deviation is None
            or self.trailing_deviation >= self.trailing_profit
        ):
            raise ValueError(
                "An entry needs positive trailing deviation below trailing profit"
            )
        if self.action == "HOLD" and (
            self.entry_mode is not None
            or self.entry_price is not None
            or self.invalidation_price is not None
            or self.stop_anchor is not None
        ):
            raise ValueError("A HOLD must use null entry mode, prices and stop anchor")
        if self.action == "HOLD" and (
            self.trailing_profit is not None or self.trailing_deviation is not None
        ):
            raise ValueError("A HOLD must use null trailing parameters")
        return self
