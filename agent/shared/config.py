"""Configuration for the local entry and exit agent workflows."""

import logging
from logging.handlers import TimedRotatingFileHandler
from copy import copy
from dataclasses import dataclass, field
from os import environ
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from dotenv import dotenv_values

AGENT_DIR = Path(__file__).resolve().parents[1]
REPOSITORY_DIR = AGENT_DIR.parent
DATABASE_PATH = AGENT_DIR / "state.sqlite3"
RUNTIME_DIR = AGENT_DIR / "runtime"
ENTRY_DATABASE_PATH = AGENT_DIR / "entry.sqlite3"
# Paper bots keep their own state, apart from live locks and risk budgets.
PAPER_DATABASE_PATH = AGENT_DIR / "paper.sqlite3"
PAPER_ENTRY_DATABASE_PATH = AGENT_DIR / "paper_entry.sqlite3"
ENTRY_RUNTIME_DIR = RUNTIME_DIR / "entry"
HYPERLIQUID_SAMPLES_PATH = ENTRY_RUNTIME_DIR / "hyperliquid_samples.sqlite"
LOG_DIR = RUNTIME_DIR / "logs"
# Rotate every Monday at 00:00 UTC and keep eight weeks.
LOG_ROTATION = "W0"
LOG_BACKUPS = 8
APPROVAL_TIMEOUT_SECONDS = 15 * 60
# Staging is selected by ENV; its checkout sits beside the production one.
STAGING_ENV = "staging"
STAGING_CHECKOUT_NAME = "binquant-staging"
PRODUCTION_API_HOSTS = frozenset({"api.terminal.binbot.in", "terminal.binbot.in"})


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
    # Main account address; public. Needed only to trade on Hyperliquid.
    hyperliquid_wallet: str
    environment: str
    # The legacy Binquant bot, which carries the paper notices. Optional.
    paper_telegram_token: str = field(repr=False)
    bot_page: str = field(init=False, default="bots/futures/edit")
    has_environment_overrides: bool = field(
        init=False, default=False, repr=False, compare=False
    )

    @staticmethod
    def load_env(path: Path) -> dict[str, str]:
        """Parse one dotenv file without mutating the process environment."""
        return {
            key: value
            for key, value in dotenv_values(path).items()
            if value is not None
        }

    @classmethod
    def _environment_file_paths(
        cls, env_file_variable: str | None = None
    ) -> tuple[Path, ...]:
        override_path = environ.get(env_file_variable) if env_file_variable else None
        if override_path:
            return (Path(override_path).expanduser(),)
        return (REPOSITORY_DIR / ".env", REPOSITORY_DIR / ".env.local")

    @classmethod
    def load_environment_values(
        cls,
        *,
        include_environment: bool = True,
        env_file_variable: str | None = None,
    ) -> dict[str, str]:
        """Merge repository dotenv files and optional shell overrides."""
        values: dict[str, str] = {}
        for path in cls._environment_file_paths(env_file_variable):
            values.update(cls.load_env(path))
        if include_environment:
            values.update(environ)
        return values

    @classmethod
    def is_staging(cls) -> bool:
        """Read ENV alone, for callers that do not need the full config."""
        return cls.load_environment_values().get("ENV") == STAGING_ENV

    @staticmethod
    def _require_separation(environment: str, api_url: str) -> None:
        """Keep staging code and settings away from the production API."""
        if environment != STAGING_ENV:
            if REPOSITORY_DIR.name == STAGING_CHECKOUT_NAME:
                raise ValueError(
                    f"The {STAGING_CHECKOUT_NAME} checkout requires ENV={STAGING_ENV}"
                )
        elif urlsplit(api_url).hostname in PRODUCTION_API_HOSTS:
            raise ValueError("ENV=staging cannot use the production Binbot API")

    @classmethod
    def load_credentials(cls) -> tuple[str, str]:
        """Load analysis credentials without constructing the full config."""
        base = token = environment = ""
        sources = [
            cls.load_env(path)
            for path in cls._environment_file_paths("BINBOT_ENV_FILE")
        ]
        sources.append(dict(environ))
        for values in sources:
            source_base = values.get("BINBOT_API_BASE") or values.get(
                "BINBOT_TERMINAL_API_BASE_URL"
            )
            source_token = values.get("BINBOT_API_TOKEN") or values.get(
                "BINBOT_TERMINAL_API_TOKEN"
            )
            if source_base:
                base = source_base
            if source_token:
                token = source_token
            environment = values.get("ENV") or environment
        if not base or not token:
            raise SystemExit(
                "Missing API credentials. Set BINBOT_TERMINAL_API_BASE_URL and "
                "BINBOT_TERMINAL_API_TOKEN (or BINBOT_API_BASE and BINBOT_API_TOKEN) "
                "in the environment, binquant .env or .env.local. "
                "BINBOT_ENV_FILE selects a different file."
            )
        cls._require_separation(environment, base)
        return base.rstrip("/"), token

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
    ) -> None:
        file_values = self.load_environment_values(include_environment=False)
        values = file_values.copy()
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

        resolved = self._resolve_values(values)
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
                file_resolved = self._resolve_values(file_values)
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
        cls, values: dict[str, str]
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
        environment = values.get("ENV", "")
        cls._require_separation(environment, api_url)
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

        return {
            "api_base_url": api_url,
            "service_email": values["SERVICE_EMAIL"],
            "service_password": values["SERVICE_PASSWORD"],
            "terminal_url": terminal_url.rstrip("/"),
            "telegram_token": values["TELEGRAM_AGENT_BOT_KEY"],
            "chat_id": chat_id,
            "approver_id": approver_id,
            "hyperliquid_wallet": values.get("HYPERLIQUID_WALLET", "").strip(),
            "environment": environment,
            "paper_telegram_token": values.get("TELEGRAM_BOT_KEY", ""),
        }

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

    def bot_dashboard_url(self, bot_id: UUID | str) -> str:
        return f"{self.terminal_url}/{self.bot_page}/{bot_id}"

    def paper(self) -> Config:
        """The same settings for paper notices and dashboard links."""
        config = copy(self)
        object.__setattr__(config, "telegram_token", self.paper_telegram_token)
        object.__setattr__(config, "bot_page", "paper-trading")
        return config


def configure_logging(workflow: str | None = None) -> None:
    """Log to the console and, for a workflow, to its own weekly-rotated file.

    One file per workflow: entry and exit run as separate processes, and a file
    rotated by two processes could lose lines. Safe to call more than once.

    Call this after all imports: importing pybinbot resets the root logging
    configuration, which would drop a file handler added earlier.
    """
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # Telegram HTTP URLs contain the bot token; keep them out of info logs.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    if workflow is None:
        return
    path = LOG_DIR / f"{workflow}.log"
    root = logging.getLogger()
    if any(getattr(h, "baseFilename", None) == str(path) for h in root.handlers):
        return
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    handler = TimedRotatingFileHandler(
        path,
        when=LOG_ROTATION,
        utc=True,
        backupCount=LOG_BACKUPS,
        encoding="utf-8",
        delay=True,
    )
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    root.addHandler(handler)
    root.setLevel(logging.INFO)
