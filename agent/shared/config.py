"""Configuration for the local entry and exit agent workflows."""

import logging
from dataclasses import dataclass, field
from datetime import datetime
from os import environ
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from dotenv import dotenv_values
from telegram import Bot

AGENT_DIR = Path(__file__).resolve().parents[1]
REPOSITORY_DIR = AGENT_DIR.parent
DATABASE_PATH = AGENT_DIR / "state.sqlite3"
RUNTIME_DIR = AGENT_DIR / "runtime"
ENTRY_DATABASE_PATH = AGENT_DIR / "entry.sqlite3"
ENTRY_RUNTIME_DIR = RUNTIME_DIR / "entry"
APPROVAL_TIMEOUT_SECONDS = 15 * 60


class _Unset:
    pass


_UNSET = _Unset()


@dataclass(frozen=True)
class Config:
    """Load agent settings from binquant's env files and optional shell overrides."""

    api_base_url: str
    service_email: str = field(repr=False)
    service_password: str = field(repr=False)
    terminal_url: str
    telegram_token: str = field(repr=False)
    chat_id: int
    approver_id: int
    auto_approve_until: float | None = None
    has_environment_overrides: bool = field(
        init=False, default=False, repr=False, compare=False
    )

    def __init__(
        self,
        *,
        include_environment: bool = True,
        api_base_url: str | None = None,
        service_email: str | None = None,
        service_password: str | None = None,
        terminal_url: str | None = None,
        telegram_token: str | None = None,
        chat_id: int | None = None,
        approver_id: int | None = None,
        auto_approve_until: float | None | _Unset = _UNSET,
    ) -> None:
        values: dict[str, str] = {}
        for path in (REPOSITORY_DIR / ".env", REPOSITORY_DIR / ".env.local"):
            values.update(
                {
                    key: value
                    for key, value in dotenv_values(path).items()
                    if value is not None
                }
            )
        file_values = values.copy()
        if include_environment:
            values.update(environ)

        explicit_values = {
            "BINBOT_API_BASE": api_base_url,
            "SERVICE_EMAIL": service_email,
            "SERVICE_PASSWORD": service_password,
            "BINBOT_TERMINAL_URL": terminal_url,
            "TELEGRAM_AGENT_BOT_KEY": telegram_token,
            "TELEGRAM_USER_ID": str(chat_id) if chat_id is not None else None,
            "AI_WORKFLOW_TELEGRAM_APPROVER_ID": (
                str(approver_id) if approver_id is not None else None
            ),
        }
        values.update(
            {key: value for key, value in explicit_values.items() if value is not None}
        )

        resolved = self._resolve_values(values, auto_approve_until)
        has_environment_overrides = False
        if include_environment:
            file_values.update(
                {
                    key: value
                    for key, value in explicit_values.items()
                    if value is not None
                }
            )
            try:
                file_resolved = self._resolve_values(file_values, auto_approve_until)
            except ValueError:
                # Shell-only required settings cannot be reproduced by a background job.
                has_environment_overrides = True
            else:
                has_environment_overrides = resolved != file_resolved
        for name, value in resolved.items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "has_environment_overrides", has_environment_overrides)

    @classmethod
    def _resolve_values(
        cls, values: dict[str, str], auto_approve_until: float | None | _Unset
    ) -> dict[str, str | int | float | None]:
        """Parse effective settings identically for shell and file configuration."""
        required = (
            "BINBOT_API_BASE",
            "SERVICE_EMAIL",
            "SERVICE_PASSWORD",
            "TELEGRAM_AGENT_BOT_KEY",
            "TELEGRAM_USER_ID",
        )
        missing = [key for key in required if not values.get(key)]
        if missing:
            raise ValueError(f"Missing configuration: {', '.join(missing)}")

        api_url = cls._validate_url(values["BINBOT_API_BASE"], "BINBOT_API_BASE")
        terminal_value = values.get("BINBOT_TERMINAL_URL")
        terminal_url = (
            cls._validate_url(terminal_value, "BINBOT_TERMINAL_URL")
            if terminal_value
            else cls._dashboard_url_from_api(api_url)
        )
        chat_id = int(values["TELEGRAM_USER_ID"])
        approver_value = values.get("AI_WORKFLOW_TELEGRAM_APPROVER_ID")
        if not approver_value and chat_id <= 0:
            raise ValueError("Group chats require AI_WORKFLOW_TELEGRAM_APPROVER_ID")
        approver_id = int(approver_value) if approver_value else chat_id
        if approver_id <= 0:
            raise ValueError("The Telegram approver must be a positive user ID")

        parsed_auto_approve_until = None
        if not isinstance(auto_approve_until, _Unset):
            parsed_auto_approve_until = auto_approve_until
        else:
            auto_approve_value = values.get("AI_WORKFLOW_AUTO_APPROVE_UNTIL")
            if auto_approve_value:
                try:
                    auto_approve_at = datetime.fromisoformat(
                        auto_approve_value.replace("Z", "+00:00")
                    )
                except ValueError:
                    raise ValueError(
                        "AI_WORKFLOW_AUTO_APPROVE_UNTIL must be an ISO 8601 timestamp"
                    ) from None
                if auto_approve_at.tzinfo is None:
                    raise ValueError(
                        "AI_WORKFLOW_AUTO_APPROVE_UNTIL must include a timezone"
                    )
                parsed_auto_approve_until = auto_approve_at.timestamp()

        return {
            "api_base_url": api_url,
            "service_email": values["SERVICE_EMAIL"],
            "service_password": values["SERVICE_PASSWORD"],
            "terminal_url": terminal_url.rstrip("/"),
            "telegram_token": values["TELEGRAM_AGENT_BOT_KEY"],
            "chat_id": chat_id,
            "approver_id": approver_id,
            "auto_approve_until": parsed_auto_approve_until,
        }

    async def check_telegram(self) -> None:
        """Verify the configured Telegram bot can use long polling."""
        async with Bot(self.telegram_token) as bot:
            info = await bot.get_webhook_info()
            if info.url:
                raise RuntimeError(
                    "This Telegram bot already has a webhook; use a separate bot"
                )

    @staticmethod
    def _validate_url(value: str, name: str) -> str:
        url = value.rstrip("/")
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(f"{name} must be an HTTP(S) URL")
        return url

    @staticmethod
    def _dashboard_url_from_api(api_url: str) -> str:
        """Fallback for older env files without an explicit dashboard URL."""
        parts = urlsplit(api_url)
        return urlunsplit((parts.scheme, parts.netloc.removeprefix("api."), "", "", ""))

    def auto_approval_active(self, now: float) -> bool:
        return self.auto_approve_until is not None and now < self.auto_approve_until

    def bot_dashboard_url(self, bot_id: UUID | str) -> str:
        return f"{self.terminal_url}/bots/futures/edit/{bot_id}"


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # Telegram HTTP URLs contain the bot token; keep them out of info logs.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
