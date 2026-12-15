"""Create and activate approved entry bots through Binbot."""

from collections.abc import Callable
from time import time
from uuid import UUID

from pybinbot import BotBase, BotModel, MarketType, Status

from agent.api.constants import ENTRY_BOT_NAME
from agent.api.exceptions import EntryRiskHold, ProductionApiError
from agent.api.production import ProductionApi
from agent.api.utils import checked_write, production_errors, unconfirmed_write


def open_entry(
    api: ProductionApi,
    parameters: BotBase,
    expires_at: float,
    on_created: Callable[[UUID], None],
    *,
    validate_risk: Callable[[], None] | None = None,
) -> BotModel:
    """Create then activate the validated payload once through BinbotApi."""
    if (
        parameters.name != ENTRY_BOT_NAME
        or parameters.market_type != MarketType.FUTURES
        or not parameters.pair.endswith("USDTM")
    ):
        raise ValueError("Only agent USDT futures entries can be created")
    if expires_at <= time():
        raise ValueError("The entry proposal has expired")
    if (
        not parameters.trailing
        or not 0 < parameters.trailing_deviation < parameters.trailing_profit
    ):
        raise ValueError(
            "Entry creation requires enabled trailing with valid protection parameters"
        )
    if parameters.fiat_order_size > api.available_funds():
        raise ValueError("Available USDT funds are below the required entry margin")
    with production_errors("entry exposure read"):
        bots = api.client.get_bots(status=Status.all)
        position = api.client.get_futures_position(parameters.pair)
    if any(
        b.pair == parameters.pair and b.status in {Status.active, Status.pending}
        for b in bots
    ):
        raise ValueError("This symbol already has an active or pending bot")
    if position.current_qty is None or position.current_qty != 0:
        raise ValueError("A confirmed flat exchange position is required")
    if validate_risk is not None:
        validate_risk()
    if expires_at <= time():
        raise ValueError("The entry proposal has expired")
    # A lost response may hide a created bot; an explicit rejection created none.
    with unconfirmed_write("Bot creation"), production_errors("bot creation"):
        response = api.client.create_bot(parameters)
    checked_write(response, "bot creation")

    # The bot exists: any failure from here leaves it unconfirmed.
    with unconfirmed_write("Entry"):
        if (
            not isinstance(response.data, BotModel)
            or response.data.pair != parameters.pair
        ):
            raise ProductionApiError("Created bot identity could not be confirmed")
        bot_id = response.data.id
        on_created(bot_id)
        for field in (
            "pair",
            "position",
            "name",
            "market_type",
            "entry_price",
            "fiat_order_size",
            "futures_leverage",
            "dynamic_position_sizing",
            "stop_loss",
            "trailing",
            "trailing_profit",
            "trailing_deviation",
        ):
            if getattr(response.data, field) != getattr(parameters, field):
                raise ProductionApiError(
                    "Created bot terms differ from the decision; inactive bot retained for inspection"
                )
        if expires_at <= time():
            raise ValueError(
                "Entry expired after creation; inactive bot retained for inspection"
            )
        if validate_risk is not None:
            validate_risk()
            if expires_at <= time():
                raise EntryRiskHold(
                    "The entry proposal expired during the final risk check"
                )
        with production_errors("entry activation"):
            response = api.client.activate_bot(str(bot_id))
        checked_write(response, "entry activation")
        opened = api.get_bot(bot_id)
        if (
            opened.pair != parameters.pair
            or opened.position != parameters.position
            or opened.status not in {Status.active, Status.pending}
            or not opened.trailing
            or opened.trailing_profit != parameters.trailing_profit
            or opened.trailing_deviation != parameters.trailing_deviation
        ):
            raise ProductionApiError(
                "Entry activation could not be confirmed; inspect the created bot"
            )
    return opened
