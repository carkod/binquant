import pytest
from pybinbot import ExchangeId, MarketType

from shared.config import Config
from shared.utils import build_links_msg


@pytest.mark.parametrize(
    "host",
    [
        "https://terminal.binbot.in",
        "http://staging-binbot",
        "http://localhost:3000",
        "https://custom-terminal.example.com/dashboard",
    ],
)
@pytest.mark.parametrize("trailing_slash", ["", "/"])
@pytest.mark.parametrize(
    ("market_type", "path", "exchange_path", "symbol"),
    [
        (MarketType.FUTURES, "bots/futures/new", "trade/futures", "BTCUSDTM"),
        (MarketType.SPOT, "bots/new", "trade", "BTC-USDT"),
    ],
)
def test_dashboard_trade_links_use_configured_frontend_domain(
    monkeypatch, host, trailing_slash, market_type, path, exchange_path, symbol
):
    monkeypatch.setenv("ENV", "CI")
    monkeypatch.setenv("FRONTEND_DOMAIN", host + trailing_slash)
    config = Config()
    exchange_link, terminal_link = build_links_msg(
        config.frontend_domain, ExchangeId.KUCOIN, market_type, symbol, symbol
    )

    assert terminal_link == f"{host}/{path}/{symbol}"
    assert exchange_link == f"https://www.kucoin.com/{exchange_path}/{symbol}"


@pytest.mark.parametrize(
    ("exchange", "market_type"),
    [
        (ExchangeId.OKX, MarketType.FUTURES),
        (ExchangeId.KUCOIN, MarketType.MARGIN),
    ],
)
def test_exchange_link_for_an_unimplemented_market_raises(exchange, market_type):
    with pytest.raises(NotImplementedError):
        build_links_msg(
            "https://terminal.binbot.in", exchange, market_type, "XBTUSDTM", "XBTUSDTM"
        )


def test_hyperliquid_links_use_its_market_name_and_the_binbot_id():
    exchange_link, terminal_link = build_links_msg(
        "https://terminal.binbot.in",
        ExchangeId.HYPERLIQUID,
        MarketType.FUTURES,
        "XYZTSLAUSDCM",
        "xyz:TSLA",
    )

    assert exchange_link == "https://app.hyperliquid.xyz/trade/xyz:TSLA"
    assert terminal_link == ("https://terminal.binbot.in/bots/futures/new/XYZTSLAUSDCM")
