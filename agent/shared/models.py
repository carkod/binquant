"""Models shared by the local entry and exit workflows."""

from dataclasses import dataclass
from pydantic import BaseModel, Field


@dataclass(frozen=True)
class ProposalMessage:
    proposal_id: str
    bot_id: str
    chat_id: int
    message_id: int
    status: str


class DecisionRationale(BaseModel):
    methods: list[str] = Field(min_length=1, max_length=8)
    timeframes: list[str] = Field(min_length=1, max_length=4)
    reason: str = Field(min_length=1, max_length=2000)
