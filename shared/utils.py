from datetime import UTC, datetime
from typing import Any

from pybinbot import ExchangeId, MarketType


def clamp(value: float, low: float = -1.0, high: float = 1.0) -> float:
    return max(low, min(high, float(value)))


def non_negative(value: float) -> float:
    return max(0.0, float(value))


def safe_pct(current: float, previous: float) -> float:
    if previous == 0:
        return 0.0
    return (float(current) - float(previous)) / abs(float(previous))


def format_context_timestamp_line(context: Any) -> str:
    timestamp = getattr(context, "timestamp", None)
    if timestamp is None:
        return "- Context timestamp: UNAVAILABLE"
    formatted = datetime.fromtimestamp(float(timestamp) / 1000, tz=UTC)
    return f"- Context timestamp: {formatted.strftime('%Y-%m-%d %H:%M:%S UTC')}"


def build_links_msg(
    terminal_host: str,
    exchange: ExchangeId,
    market_type: MarketType,
    symbol: str,
    exchange_symbol: str,
) -> tuple[str, str]:
    """
    Builds links for the Telegram message
    - terminal_host: Config.frontend_domain, configured through FRONTEND_DOMAIN
    - exchange: ExchangeId, determined in the autotrade_settings
    - market_type: MarketType, FUTURES, SPOT, determined in the bot
    - exchange_symbol: the market as the exchange names it, for its own link
    - symbol: can be Binance style or Kucoin style, up to the user of this function to pass the right symbol format. This function will try to handle both.
    """

    if exchange == ExchangeId.BINANCE:
        exchange_link = f"https://www.binance.com/en/trade/{symbol}"
    elif exchange == ExchangeId.KUCOIN and market_type == MarketType.FUTURES:
        exchange_link = f"https://www.kucoin.com/trade/futures/{symbol}"
    elif exchange == ExchangeId.KUCOIN and market_type == MarketType.SPOT:
        exchange_link = f"https://www.kucoin.com/trade/{symbol}"
    elif exchange == ExchangeId.HYPERLIQUID and market_type == MarketType.FUTURES:
        exchange_link = f"https://app.hyperliquid.xyz/trade/{exchange_symbol}"
    else:
        raise NotImplementedError(
            f"Exchange links are not implemented for {ExchangeId(exchange).value} "
            f"{market_type}"
        )

    terminal_host = terminal_host.rstrip("/")

    terminal_link = (
        market_type == MarketType.FUTURES
        and f"{terminal_host}/bots/futures/new/{symbol}"
        or f"{terminal_host}/bots/new/{symbol}"
    )

    return exchange_link, terminal_link
