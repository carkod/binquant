"""Models shared by the local entry and exit workflows."""

from pydantic import BaseModel, Field


class DecisionRationale(BaseModel):
    methods: list[str] = Field(min_length=1, max_length=8)
    timeframes: list[str] = Field(min_length=1, max_length=4)
    reason: str = Field(min_length=1, max_length=2000)
