"""Binbot's Hyperliquid paper bots, behind the same API as the live bots.

Entry and exit code runs unchanged on the paper set: only the Binbot routes,
the account figures and the local store differ. The stores are separate files,
so no live lock or risk budget ever sees a paper bot.
"""

import asyncio
import logging
from typing import Any, NamedTuple
from uuid import UUID

from pybinbot import BinbotApi, BinbotErrors, BotModel, Status

from agent.api.hyperliquid.api import HyperliquidBinbotApi, HyperliquidProductionApi
from agent.api.production import ProductionApi
from agent.shared.config import (
    PAPER_DATABASE_PATH,
    PAPER_ENTRY_DATABASE_PATH,
    Config,
)
from agent.shared.models import HyperliquidPosition
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import PaperNotifier
from agent.shared.utils import position_direction

logger = logging.getLogger(__name__)

# The paper balance is unlimited, as on Binbot's simulated exchange.
PAPER_BALANCE = 1_000_000_000.0


class PaperBinbotApi(HyperliquidBinbotApi):
    """Bot reads and writes go to /paper-trading. Market reads are unchanged."""

    get_bots = BinbotApi.get_paper_bots
    create_bot = BinbotApi.create_paper_bot
    edit_bot = BinbotApi.edit_paper_bot
    activate_bot = BinbotApi.activate_paper_bot
    deactivate_bot = BinbotApi.deactivate_paper_bot
    get_autotrade_settings = BinbotApi.get_paper_autotrade_settings

    def get_active_pairs(self, collection_name="bots") -> list[str]:
        if collection_name != "bots":
            raise ValueError("Only the bots collection is supported")
        return self.get_paper_active_pairs()

    def get_bot(self, bot_id: str) -> BotModel:
        # pybinbot has no typed read of one paper bot.
        response = self.request(url=f"{self.bb_paper_trading_url}/{bot_id}")
        if response.get("error"):
            raise BinbotErrors(response["message"], response["error"])
        return BotModel.model_validate(response["data"])

    # A paper position exists only as its bot: there is no exchange to ask.
    def _position(self, bot: BotModel) -> HyperliquidPosition:
        return HyperliquidPosition(
            symbol=bot.pair,
            current_qty=position_direction(bot.position)
            * bot.deal.current_position_qty,
            avg_entry_price=bot.deal.opening_price,
        )

    def get_futures_positions(self) -> list[HyperliquidPosition]:
        return [
            self._position(bot)
            for bot in self.get_bots(status=Status.active)
            if bot.deal.current_position_qty
        ]

    def get_futures_position(self, symbol: str) -> HyperliquidPosition:
        position = next(
            (row for row in self.get_futures_positions() if row.symbol == symbol),
            None,
        )
        if position is None:
            return HyperliquidPosition(symbol=symbol, current_qty=0)
        mark = self.market.get_ticker_price(self.exchange_symbol(symbol))
        return position.model_copy(update={"mark_price": mark})

    def get_available_fiat(
        self, exchange: str, fiat: str = "USDC", is_margin=False
    ) -> float:
        return PAPER_BALANCE


class PaperProductionApi(HyperliquidProductionApi):
    def __init__(self, config: Config, live: HyperliquidProductionApi) -> None:
        # The market client, its request budget and caches are the live ones.
        self.__dict__.update(live.__dict__)
        self.binbot = PaperBinbotApi(
            live.hyperliquid,
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        self.binbot.fiat = self.fiat
        self.client = self.binbot

    def entry_enabled(self) -> bool:
        """Follow the paper autotrade switch. A failed read opens nothing."""
        try:
            settings = self.client.get_autotrade_settings()
            if not settings.autotrade:
                return False
            self._require_entry_settings(settings)
        except Exception as error:
            logger.warning("Paper entries unavailable (%s)", type(error).__name__)
            return False
        return True

    # The simulator charges the fee Binbot stored for the symbol, never the
    # live wallet's fee tier.
    live_priced_contract = HyperliquidProductionApi.priced_contract

    def position_realised_pnl(self, bot: BotModel, position: Any) -> float:
        """An open paper position has booked only its entry fee."""
        rate = self.priced_contract(bot.pair).taker_fee_rate
        assert rate is not None
        return -abs(position.current_qty) * bot.deal.opening_price * rate

    def log(self, bot_id: UUID, message: str) -> None:
        """Binbot has no log route for paper bots."""


class PaperBook(NamedTuple):
    """Everything that differs for the paper bot set."""

    api: PaperProductionApi
    config: Config
    entry_store: WorkflowStore
    exit_store: WorkflowStore

    async def notifier(self) -> PaperNotifier:
        """Follow the paper Telegram switch, never the live one. A failed read
        drops the notice and does not stop the paper write."""
        try:
            deliver = await asyncio.to_thread(self.api.telegram_delivery_enabled)
        except Exception as error:
            logger.warning(
                "Paper delivery settings unavailable (%s)", type(error).__name__
            )
            deliver = False
        return PaperNotifier(self.config.telegram_token, deliver=deliver)


def paper_book(config: Config, api: ProductionApi) -> PaperBook | None:
    """Paper trading exists only on Hyperliquid. A failure never stops live work."""
    if not isinstance(api, HyperliquidProductionApi):
        return None
    try:
        return PaperBook(
            PaperProductionApi(config, api),
            config.paper(),
            WorkflowStore(PAPER_ENTRY_DATABASE_PATH),
            WorkflowStore(PAPER_DATABASE_PATH),
        )
    except Exception as error:
        logger.warning("Paper trading unavailable (%s)", type(error).__name__)
        return None
