"""Production reads and the terminal's Update deal flow through BinbotApi."""

import logging
from copy import deepcopy
from collections.abc import Iterator
from contextlib import contextmanager
from time import time
from typing import Any
from uuid import UUID

from pybinbot import (
    BinbotApi,
    BotBase,
    BotModel,
    BotResponse,
    FuturesMarketSnapshot,
    MarketType,
    Status,
)
from requests import HTTPError

from agent.config import WorkflowConfig
from agent.proposals import ExitProposal, exit_parameters

logger = logging.getLogger(__name__)

# Every production read gets a bounded wait; BinbotApi.request has no default.
READ_TIMEOUT = (5, 30)


class ProductionApiError(RuntimeError):
    pass


@contextmanager
def production_errors(action: str) -> Iterator[None]:
    # HTTP client messages can contain URLs and tokens, so keep only the type.
    try:
        yield
    except ProductionApiError:
        raise
    except Exception as error:
        raise ProductionApiError(
            f"Production {action} failed ({type(error).__name__})"
        ) from None


def validate_manual_bot(bot: BotModel) -> None:
    """Only manual terminal bots with an open position can take an approved update.

    Activating a bot without a filled entry would open a new deal instead of
    updating protection, so the position checks stay alongside the name gate.
    """
    if bot.status != Status.active or bot.market_type != MarketType.FUTURES:
        raise ValueError("Only active futures bots can be updated")
    if bot.name != "terminal":
        raise ValueError("Only terminal bots can be updated")
    if bot.deal.opening_price <= 0 or not bot.orders:
        raise ValueError("The bot must have a filled position and existing orders")


def checked_write(response: BotResponse, action: str) -> None:
    # Binbot reports some rejected writes as HTTP 200 with error=1.
    if response.error:
        raise ProductionApiError(f"Production rejected the {action}")


class ProductionApi:
    def __init__(self, config: WorkflowConfig) -> None:
        self.config = config
        self.client = BinbotApi(
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        self._context_cache: dict[tuple, tuple[float, dict[str, Any]]] = {}

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        # Reuse context briefly across bots. Never cache bot or live position reads.
        cacheable = path.startswith(("/charts/", "/symbol/")) or path == "/signals"
        key = (path, tuple(sorted((params or {}).items())))
        cached = self._context_cache.get(key) if cacheable else None
        if cached is not None and time() - cached[0] < 30:
            return deepcopy(cached[1])
        with production_errors("read"):
            payload = self.client.request(
                url=f"{self.config.api_base_url}{path}",
                params=params or {},
                timeout=READ_TIMEOUT,
            )
        if not isinstance(payload, dict) or payload.get("error"):
            raise ProductionApiError("Production API rejected the request")
        if cacheable:
            now = time()
            self._context_cache = {
                key: entry
                for key, entry in self._context_cache.items()
                if now - entry[0] < 30
            }
            self._context_cache[key] = (now, deepcopy(payload))
        return payload

    def get_bot(self, bot_id: UUID) -> BotModel:
        with production_errors("bot read"):
            bot = self.client.get_bot(str(bot_id))
        if bot.id != bot_id:
            raise ProductionApiError("Production returned a different bot")
        return bot

    def active_futures_bots(self) -> list[BotModel]:
        bots: dict[UUID, BotModel] = {}
        offset = 0
        while True:
            payload = self.get(
                "/bot", {"status": "active", "limit": 200, "offset": offset}
            )
            rows = payload["data"]
            for row in rows:
                bot = BotModel.model_validate(row)
                if (
                    bot.status == Status.active
                    and bot.market_type == MarketType.FUTURES
                    and bot.pair.endswith("USDTM")
                ):
                    bots[bot.id] = bot
            if len(rows) < 200:
                return list(bots.values())
            offset += len(rows)

    def market_snapshot(self, symbol: str) -> FuturesMarketSnapshot:
        with production_errors("market read"):
            try:
                snapshot = self.client.get_futures_market(symbol)
            except HTTPError as error:
                if error.response is not None and error.response.status_code == 404:
                    raise ProductionApiError(
                        f"Production futures-market request for {symbol} returned HTTP 404. "
                        "Check that /charts/futures-market is deployed and the symbol is supported."
                    ) from None
                raise
        if snapshot.symbol != symbol:
            raise ProductionApiError("Production returned a different market symbol")
        return snapshot

    def log(self, bot_id: UUID, message: str) -> None:
        """Record an agent action in the bot's own logs; never block the action on it."""
        try:
            self.client.submit_bot_event_logs(str(bot_id), f"[exit-params] {message}")
        except Exception as error:
            logger.warning(
                "Could not write bot log for %s (%s)", bot_id, type(error).__name__
            )

    def apply(self, proposal: ExitProposal) -> None:
        bot = self.get_bot(proposal.bot_id)
        validate_manual_bot(bot)
        if proposal.expires_at <= time():
            raise ValueError("The proposal has expired")
        if bot.pair != proposal.symbol or exit_parameters(bot) != proposal.before:
            raise ValueError("Bot parameters changed after this proposal was created")
        payload = BotBase.model_validate(bot.model_dump()).model_dump(mode="json")
        payload.update(proposal.changes)
        with production_errors("bot edit"):
            response = self.client.edit_bot(str(bot.id), payload)
        checked_write(response, "bot edit")
        self.log(bot.id, f"Saved approved parameters {proposal.changes}")

        # Match terminal's save-then-activate flow. Recheck between its two writes;
        # they are separate HTTP operations and are not an atomic transaction.
        saved_bot = self.get_bot(bot.id)
        validate_manual_bot(saved_bot)
        if exit_parameters(saved_bot) != proposal.after:
            raise ValueError("Bot parameters changed while saving this update")
        with production_errors("Update deal"):
            response = self.client.activate_bot(str(bot.id))
        checked_write(response, "Update deal")
        updated_bot = self.get_bot(bot.id)
        validate_manual_bot(updated_bot)
        if exit_parameters(updated_bot) != proposal.after:
            raise ProductionApiError(
                "The updated bot parameters could not be confirmed"
            )
