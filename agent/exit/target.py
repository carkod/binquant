"""The fee-adjusted take-profit target offered to an exit assessment."""

from asyncio import to_thread

from pybinbot import BotModel

from agent.api.production import ProductionApi


async def assessed_target(
    api: ProductionApi, bot: BotModel, exchange_position: dict
) -> float:
    """One tick beyond break-even, from the position the assessment already read."""
    return await to_thread(
        api.fading_take_profit_price,
        bot,
        api.position_model.model_validate(exchange_position),
    )
