"""Local agent configuration; credentials never belong in model input."""

import logging
from os import environ
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from dotenv import dotenv_values
from agent.shared.models import WorkflowConfig

AGENT_DIR = Path(__file__).resolve().parents[1]
REPOSITORY_DIR = AGENT_DIR.parent
DATABASE_PATH = AGENT_DIR / "state.sqlite3"
RUNTIME_DIR = AGENT_DIR / "runtime"
ENTRY_DATABASE_PATH = AGENT_DIR / "entry.sqlite3"
ENTRY_RUNTIME_DIR = RUNTIME_DIR / "entry"
APPROVAL_TIMEOUT_SECONDS = 15 * 60


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # Telegram HTTP URLs contain the bot token; keep them out of info logs.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def dashboard_url(api_url: str) -> str:
    """Production serves the API on api.<dashboard host>, e.g. api.terminal.binbot.in."""
    parts = urlsplit(api_url)
    host = parts.netloc.removeprefix("api.")
    return urlunsplit((parts.scheme, host, "", "", ""))


def bot_dashboard_url(terminal_url: str, bot_id: UUID | str) -> str:
    """Build the terminal route for an existing futures bot."""
    return f"{terminal_url.rstrip('/')}/bots/futures/edit/{bot_id}"


def load_config(*, include_environment: bool = True) -> WorkflowConfig:
    values: dict[str, str] = {}
    for path in (
        REPOSITORY_DIR / ".env",
        REPOSITORY_DIR / ".env.local",
        AGENT_DIR / ".env",
    ):
        values.update(
            {
                key: value
                for key, value in dotenv_values(path).items()
                if value is not None
            }
        )
    if include_environment:
        values.update(environ)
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
    api_url = values["BINBOT_API_BASE"].rstrip("/")
    parsed = urlsplit(api_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("BINBOT_API_BASE must be an HTTP(S) URL")
    terminal_url = values.get("BINBOT_TERMINAL_URL") or dashboard_url(api_url)
    parsed_terminal = urlsplit(terminal_url)
    if parsed_terminal.scheme not in {"http", "https"} or not parsed_terminal.netloc:
        raise ValueError("BINBOT_TERMINAL_URL must be an HTTP(S) URL")
    chat_id = int(values["TELEGRAM_USER_ID"])
    approver = values.get("AI_WORKFLOW_TELEGRAM_APPROVER_ID")
    if not approver and chat_id <= 0:
        raise ValueError("Group chats require AI_WORKFLOW_TELEGRAM_APPROVER_ID")
    approver_id = int(approver) if approver else chat_id
    if approver_id <= 0:
        raise ValueError("The Telegram approver must be a positive user ID")
    return WorkflowConfig(
        api_base_url=api_url,
        service_email=values["SERVICE_EMAIL"],
        service_password=values["SERVICE_PASSWORD"],
        terminal_url=terminal_url.rstrip("/"),
        telegram_token=values["TELEGRAM_AGENT_BOT_KEY"],
        chat_id=chat_id,
        approver_id=approver_id,
    )
