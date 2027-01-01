"""When an open position needs a new model review."""

from agent.shared.stop_anchors import stop_invalidation_closes
from agent.shared.utils import position_direction, trail_armed

# One assessment runs every 15 minutes, so this allows three quiet ones.
MAX_REVIEW_INTERVAL_SECONDS = 55 * 60
YOUNG_POSITION_SECONDS = 30 * 60
PRICE_MOVE_ATR = 1.0
# 3m momentum and swings change too often to mean something on their own.
TRIGGER_TIMEFRAMES = ("5", "15")


def review_trigger(
    prepared: dict, last: tuple[float, dict, dict] | None, now: float
) -> str | None:
    """Why the model must review this bot again, or None when nothing changed.

    `last` is the time, evidence and decision of the latest model review. Any
    value that cannot be compared asks for a review.
    """
    if last is None:
        return "No earlier model review"
    reviewed_at, before, decision = last
    evidence = prepared["evidence"]
    if now - reviewed_at >= MAX_REVIEW_INTERVAL_SECONDS:
        return "The last review is one hour old"
    if decision["action"] not in {"HOLD", "UPDATE"}:
        return f"The last {decision['action']} left the position open"
    if decision["parameters"] != prepared["parameters"]:
        return "The bot settings differ from the last decision"
    try:
        bot, old_bot = evidence["bot"], before["bot"]
        deal, old_deal = bot["deal"], old_bot["deal"]
        if now - deal["opening_timestamp"] / 1000 < YOUNG_POSITION_SECONDS:
            return "The position is less than 30 minutes old"
        if any(
            deal[key] != old_deal[key]
            for key in ("opening_timestamp", "opening_price", "current_position_qty")
        ):
            return "The position changed"
        position = bot["position"]
        if trail_armed(
            position, deal["opening_price"], deal["stop_loss_price"]
        ) != trail_armed(
            position, old_deal["opening_price"], old_deal["stop_loss_price"]
        ):
            return "The trail was armed or reset"
        price = float(evidence["contract"]["lastTradePrice"])
        move = abs(price - float(before["contract"]["lastTradePrice"]))
        if move >= PRICE_MOVE_ATR * evidence["candles"]["15"]["indicators"]["14_ATR"]:
            return "The price moved by one 15m ATR"
        for minutes in TRIGGER_TIMEFRAMES:
            if (
                evidence["candles"][minutes]["short_momentum"]
                != before["candles"][minutes]["short_momentum"]
            ):
                return f"The {minutes}m momentum changed"
        direction = position_direction(position)
        closes = [
            close
            for _, closed_at, close in stop_invalidation_closes(evidence)
            if closed_at > before["captured_at"] * 1000
        ]
        for minutes in TRIGGER_TIMEFRAMES:
            if any(
                (close - anchor["price"]) * direction < 0
                for anchor in before["stop_anchors"][minutes][:1]
                for close in closes
            ):
                return f"A completed candle broke the {minutes}m swing"
        if (
            evidence["chop_review"]["triggered"]
            and not (before["chop_review"]["triggered"])
        ):
            return "The market became choppy"
    except KeyError, TypeError, ValueError:
        return "The last review cannot be compared"
    return None
