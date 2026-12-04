"""Production API reads, bot logs and approved Update deal writes for local skills."""

import logging
from collections.abc import Generator
from contextlib import contextmanager
from time import time
from uuid import UUID

from pybinbot import (
    BinbotApi,
    BotBase,
    BotModel,
    BotResponse,
    FuturesMarketSnapshot,
    KucoinFutures,
    KucoinKlineIntervals,
    MarketType,
    Status,
)
from requests import HTTPError

from agent.shared.models import WorkflowConfig

logger = logging.getLogger(__name__)


class ProductionApiError(RuntimeError):
    pass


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
        self.client = BinbotApi(
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        # Public candle endpoints do not require KuCoin credentials.
        self.kucoin_futures = KucoinFutures(key="", secret="", passphrase="")
        self.kucoin_uta_market = (
            self.kucoin_futures.futures_client.rest_service()
            .get_uta_service()
            .get_market_api()
        )

    def market_candle_fallbacks(self, symbol: str, intervals: set[int]) -> dict:
        """Read missing native futures candle intervals from KuCoin's public API."""
        result = {}
        for interval in (
            KucoinKlineIntervals.THREE_MINUTES,
            KucoinKlineIntervals.FIVE_MINUTES,
            KucoinKlineIntervals.FIFTEEN_MINUTES,
            KucoinKlineIntervals.ONE_HOUR,
            KucoinKlineIntervals.ONE_DAY,
        ):
            minutes = interval.to_minutes()
            if minutes not in intervals:
                continue
            try:
                response = self.kucoin_uta_market.get_klines(
                    **{
                        "symbol": symbol,
                        "tradeType": "FUTURES",
                        "klineType": "TRADE",
                        "interval": interval.value,
                    }
                )
                data = response.data
                raw_rows = data.get("list", []) if isinstance(data, dict) else []
                rows = sorted(
                    (
                        [
                            int(float(row[0]) * 1000),
                            *(float(value) for value in row[1:6]),
                        ]
                        for row in raw_rows
                        if len(row) >= 6
                    ),
                    key=lambda row: row[0],
                )
                result[minutes] = {
                    "observed_at": time(),
                    "data": rows,
                    "source_interval": interval.value,
                }
            except Exception as error:
                result[minutes] = {"error": type(error).__name__}
        return result

    def exit_candle_fallbacks(self, symbol: str, intervals: set[int]) -> dict:
        """Backward-compatible name for exit workflow candle fallbacks."""
        return self.market_candle_fallbacks(symbol, intervals)

    def get_bot(self, bot_id: UUID) -> BotModel:
        with production_errors("bot read"):
            bot = self.client.get_bot(str(bot_id))
        if bot.id != bot_id:
            raise ProductionApiError("Production returned a different bot")
        return bot

    def active_futures_bots(self) -> list[BotModel]:
        with production_errors("bot list read"):
            bots = self.client.get_bots(status=Status.active)
        return [
            bot
            for bot in bots
            if bot.status == Status.active
            and bot.market_type == MarketType.FUTURES
            and bot.pair.endswith("USDTM")
        ]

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

    def panic_close(self, bot_id: UUID, symbol: str) -> BotModel:
        """Deactivate this exact terminal bot once after a human Telegram command."""
        bot = self.get_bot(bot_id)
        if (
            bot.pair != symbol
            or bot.status != Status.active
            or bot.market_type != MarketType.FUTURES
            or bot.name != "terminal"
        ):
            raise ValueError(
                "The selected bot is no longer an active terminal futures bot"
            )
        with production_errors("panic close"):
            response = self.client.deactivate_bot(str(bot_id), algorithmic_close=False)
        checked_write(response, "panic close")
        closed = self.get_bot(bot_id)
        if (
            closed.pair != symbol
            or closed.status not in {Status.completed, Status.closed, Status.inactive}
            or closed.deal.current_position_qty != 0
        ):
            raise ProductionApiError("Panic close could not be confirmed")
        return closed

    def update_deal(
        self,
        *,
        bot_id: UUID,
        symbol: str,
        before: dict[str, float],
        after: dict[str, float],
        expires_at: float,
    ) -> None:
        """Save approved exit parameters and run the terminal's Update deal flow.

        The caller owns Telegram approval. Expected values and expiry guard
        this non-atomic save/activate operation against superseded proposals.
        """
        fields = {"stop_loss", "trailing_profit", "trailing_deviation"}
        if before.keys() != fields or after.keys() != fields:
            raise ValueError("Update deal requires exactly the three exit parameters")
        changes = {key: value for key, value in after.items() if value != before[key]}
        bot = self.get_bot(bot_id)
        validate_manual_bot(bot)
        if expires_at <= time():
            raise ValueError("The proposal has expired")
        if bot.pair != symbol or any(
            getattr(bot, key) != value for key, value in before.items()
        ):
            raise ValueError("Bot parameters changed after this proposal was created")
        payload = BotBase.model_validate(bot.model_dump()).model_dump(mode="json")
        payload.update(changes)
        with production_errors("bot edit"):
            response = self.client.edit_bot(str(bot.id), payload)
        checked_write(response, "bot edit")
        self.log(bot.id, f"Saved approved parameters {changes}")

        # Terminal save and activation are separate HTTP operations.
        saved_bot = self.get_bot(bot.id)
        validate_manual_bot(saved_bot)
        if any(getattr(saved_bot, key) != value for key, value in after.items()):
            raise ValueError("Bot parameters changed while saving this update")
        with production_errors("Update deal"):
            response = self.client.activate_bot(str(bot.id))
        checked_write(response, "Update deal")
        updated_bot = self.get_bot(bot.id)
        validate_manual_bot(updated_bot)
        if any(getattr(updated_bot, key) != value for key, value in after.items()):
            raise ProductionApiError(
                "The updated bot parameters could not be confirmed"
            )
