"""Small validation, logging and write helpers shared by API modules."""

import logging
import re
from collections.abc import Generator
from contextlib import contextmanager
from time import monotonic
from typing import Any
from urllib.parse import urlsplit

from pybinbot import BotModel, BotResponse, MarketType, Status

from agent.api.constants import (
    MANAGED_MANUAL_BOT_NAMES,
    READ_RETRIES,
    SLOW_READ_SECONDS,
)
from agent.api.exceptions import (
    EntryRiskHold,
    ProductionApiError,
    UnconfirmedWriteError,
)
from agent.api.request_stats import REQUEST_STATS

logger = logging.getLogger(__name__)


@contextmanager
def unconfirmed_write(action: str) -> Generator[None]:
    """Report any failure here as a write production may have applied."""
    try:
        yield
    except Exception as error:
        # Worker-written ValueErrors and sanitized ProductionApiErrors are safe
        # to repeat; anything else is reduced to its type.
        detail = (
            str(error)
            if isinstance(error, ProductionApiError) or type(error) is ValueError
            else type(error).__name__
        )
        raise UnconfirmedWriteError(f"{action} is unconfirmed: {detail}") from None


@contextmanager
def production_errors(action: str) -> Generator[None]:
    # HTTP client messages can contain URLs and tokens, so keep only the type.
    try:
        yield
    except ProductionApiError:
        raise
    except Exception as error:
        raise ProductionApiError(
            f"Production {action} failed ({type(error).__name__})"
        ) from None


def safe_error_detail(error: Exception) -> str:
    """Keep trusted backend/validation detail without raw client URLs or tokens."""
    return (
        str(error)
        if isinstance(error, (ProductionApiError, EntryRiskHold))
        or type(error) is ValueError
        else type(error).__name__
    )


def validate_manual_bot(bot: BotModel) -> None:
    """Only manually managed bots with an open position can take an approved update.

    Activating a bot without a filled entry would open a new deal instead of
    updating protection, so the position checks stay alongside the name gate.
    Agent-created bots and legacy terminal bots are managed by this workflow.
    """
    if bot.status != Status.active or bot.market_type != MarketType.FUTURES:
        raise ValueError("Only active futures bots can be updated")
    if bot.name not in MANAGED_MANUAL_BOT_NAMES:
        raise ValueError("Only agent or terminal bots can be updated")
    if bot.deal.opening_price <= 0 or not bot.orders:
        raise ValueError("The bot must have a filled position and existing orders")


def checked_write(response: BotResponse, action: str) -> None:
    # Binbot reports some rejected writes as HTTP 200 with error=1.
    if response.error:
        # Backend rejection text is useful, but never echo credential-bearing
        # payloads, even quoted JSON or multiword authorization values.
        detail = response.message
        if re.search(
            r"(?i)token|password|secret|authorization|api[_-]?key|bearer", detail
        ):
            detail = "Backend details contained credentials and were redacted"
        detail = re.sub(r"https?://\S+", "[redacted URL]", detail)
        raise ProductionApiError(f"Production rejected the {action}: {detail[:500]}")


def bot_status_value(status: Status | str) -> str:
    """Persist a Pydantic str-enum's value, while accepting raw status strings."""
    return str(getattr(status, "value", status))


# Every production read must give up: a request that waits forever holds its
def _describe(args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[str, str]:
    """Method and endpoint path of a call; never the query string or headers."""
    url = kwargs.get("url", args[0] if args else "")
    method = kwargs.get("method", args[1] if len(args) > 1 else "GET")
    return str(method).upper(), urlsplit(str(url)).path or "/"


def _attempts(method: str) -> int:
    """Tries for a call: reads get retries, anything else exactly one."""
    return 1 + READ_RETRIES if method == "GET" else 1


def _note_success(method: str, path: str, started: float) -> None:
    elapsed = monotonic() - started
    if elapsed >= SLOW_READ_SECONDS:
        REQUEST_STATS.record("slow")
        logger.warning("slow read: %s %s took %.1fs", method, path, elapsed)


def _note_failure(
    method: str, path: str, started: float, attempt: int, attempts: int, error: str
) -> None:
    """Log a failed attempt; error is a type name, never a message or URL."""
    elapsed = monotonic() - started
    if attempt < attempts - 1:
        REQUEST_STATS.record("retries")
        logger.warning(
            "read retry: %s %s attempt %d/%d failed after %.1fs (%s)",
            method,
            path,
            attempt + 1,
            attempts,
            elapsed,
            error,
        )
    else:
        REQUEST_STATS.record("failures")
        logger.warning(
            "read failed: %s %s after %.1fs on attempt %d/%d (%s)",
            method,
            path,
            elapsed,
            attempt + 1,
            attempts,
            error,
        )
