"""Models shared by the local entry and exit workflows."""

from dataclasses import dataclass, field
from pydantic import BaseModel, Field


@dataclass(frozen=True)
class WorkflowConfig:
    api_base_url: str
    service_email: str = field(repr=False)
    service_password: str = field(repr=False)
    terminal_url: str
    telegram_token: str = field(repr=False)
    chat_id: int
    approver_id: int
    auto_approve_until: float | None = None

    def auto_approval_active(self, now: float) -> bool:
        return self.auto_approve_until is not None and now < self.auto_approve_until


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
