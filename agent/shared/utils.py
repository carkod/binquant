from pybinbot import BotModel, EntryMode, Position


def position_direction(position: Position | str) -> int:
    """Return the sign used for directional price moves and P&L."""
    return -1 if position == Position.short else 1


def trail_armed(
    position: Position | str, opening_price: float, stop_loss_price: float
) -> bool:
    """True when Binbot's ``stop_loss_price`` is the trailing stop.

    Matches Binbot's rule: a stop loss sits on the loss side of the fill and a
    trail only arms in profit.
    """
    if opening_price <= 0 or stop_loss_price <= 0:
        return False
    return (stop_loss_price - opening_price) * position_direction(position) > 0


def stop_loss_base_price(bot: BotModel) -> float:
    """Price Binbot measures the budgeted ``stop_loss`` percent from.

    Matches Binbot's rule: ``entry_price`` for planned immediate entries,
    unless the fill is already beyond that invalidation; otherwise the fill.
    """
    fill = bot.deal.opening_price
    if bot.entry_mode == EntryMode.immediate and bot.entry_price and bot.stop_loss > 0:
        direction = position_direction(bot.position)
        invalidation = bot.entry_price * (1 - direction * bot.stop_loss / 100)
        if fill <= 0 or (fill - invalidation) * direction > 0:
            return bot.entry_price
    return fill
