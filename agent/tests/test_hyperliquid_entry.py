"""The entry agent when binbot trades on Hyperliquid."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from time import time
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    BotBase,
    ContractSpec,
    ExchangeId,
    FuturesPosition,
    OrderBookSnapshot,
    Position,
    SymbolModel,
)
from pybinbot.models.cvd import CvdSymbolResponse

from agent.api import factory
from agent.api.exceptions import EntryRiskHold
from agent.api.hyperliquid.api import HyperliquidProductionApi
from shared.hyperliquid_rankings import HyperliquidRankings
from agent.entry.rules import (
    entry_eligibility_deadline,
    open_interest_evidence,
    ranked_candidates,
    validate_ranking,
)
from agent.entry.sizing import estimate_entry_risk
from agent.shared.context import build_market_context
from agent.shared.models import MarketObservation

START = 1_800_000_000.0
MINUTE = 60


def symbol(id: str, name: str, **fields: Any) -> SymbolModel:
    values: dict[str, Any] = {
        "price_precision": 1,
        "price_significant_figures": 5,
        "futures_leverage": 1,
        "max_leverage": 40,
    }
    values.update(fields)
    return SymbolModel(
        id=id,
        symbol=name,
        exchange_id=ExchangeId.HYPERLIQUID,
        base_asset=name,
        quote_asset="USDC",
        **values,
    )


BTC = symbol("XBTUSDCM", "BTC", max_leverage=3)


def contexts(prices: dict[str, float]) -> dict[str, dict[str, str]]:
    return {
        name: {
            "markPx": str(price),
            "prevDayPx": "100",
            "dayNtlVlm": "1000",
            "openInterest": str(price * 10),
        }
        for name, price in prices.items()
    }


class Feed:
    """A clock and the main DEX prices at that time."""

    def __init__(self) -> None:
        self.now = START
        self.prices: dict[str, float] = {}
        self.market = Mock()
        self.market.get_asset_contexts.side_effect = lambda dex: (
            contexts(self.prices) if dex == "" else {}
        )

    def at(self, minutes: float, **prices: float) -> None:
        self.now = START + minutes * MINUTE
        self.prices = prices


def rankings(tmp_path, feed: Feed) -> HyperliquidRankings:
    return HyperliquidRankings(
        feed.market,
        tmp_path / "samples.sqlite",
        lambda: {"UP": "UPUSDCM", "DOWN": "DOWNUSDCM"},
        clock=lambda: feed.now,
    )


def test_rankings_need_an_hour_and_rank_only_tradeable_symbols(tmp_path):
    feed = Feed()
    store = rankings(tmp_path, feed)
    feed.at(0, UP=100, DOWN=100, BLOCKED=100)
    first = store.fastest_movers()

    assert first.comparison_at is None and first.gainers == []
    with pytest.raises(ValueError, match="one-hour comparison"):
        validate_ranking(first, feed.now)

    feed.at(60, UP=110, DOWN=95, BLOCKED=150)
    ranking = store.fastest_movers()

    validate_ranking(ranking, feed.now)
    assert [row.symbol for row in ranking.gainers] == ["UPUSDCM"]
    assert ranking.gainers[0].price_change_1h_percent == pytest.approx(10)
    assert [row.symbol for row in ranking.losers] == ["DOWNUSDCM"]
    breadth = store.market_breadth(size=1)
    # Breadth counts every market, including the one that cannot be traded.
    assert (breadth.advancers, breadth.decliners) == ([2], [1])
    [latest, _] = store.gainers_losers_series()
    assert latest.top_gainers[0].symbol == "UPUSDCM"
    assert latest.top_losers[0].symbol == "DOWNUSDCM"


def test_a_recent_sample_is_reused(tmp_path):
    feed = Feed()
    store = rankings(tmp_path, feed)
    feed.at(0, UP=100)
    first = store.fastest_movers()
    feed.at(4, UP=120)

    assert store.fastest_movers().recorded_at == first.recorded_at
    assert feed.market.get_asset_contexts.call_count == 2  # one per perp DEX


def test_a_sample_ranks_the_same_markets_after_a_cooldown_ends(tmp_path):
    feed = Feed()
    tradeable = {"UP": "UPUSDCM"}
    store = HyperliquidRankings(
        feed.market,
        tmp_path / "samples.sqlite",
        lambda: dict(tradeable),
        clock=lambda: feed.now,
    )
    feed.at(0, UP=100, COOLING=100)
    store.sample()
    feed.at(60, UP=110, COOLING=150)
    first = store.fastest_movers()

    tradeable["COOLING"] = "COOLINGUSDCM"
    feed.at(61, UP=110, COOLING=150)

    assert store.fastest_movers() == first
    # The next sample takes the newly tradeable market.
    feed.at(120, UP=120, COOLING=200)
    assert [row.symbol for row in store.fastest_movers().gainers] == [
        "COOLINGUSDCM",
        "UPUSDCM",
    ]


def test_boundary_samples_are_the_open_interest_history(tmp_path):
    feed = Feed()
    store = rankings(tmp_path, feed)
    # Taken 2 s after 5m boundaries, except one that missed its boundary.
    for minutes, price in ((0, 100), (5, 101), (12, 150), (15, 103), (20, 106)):
        feed.at(minutes + 2 / 60, UP=price)
        store.sample()

    points = store.open_interest_history("UP", 3)

    assert [(point.timestamp / 1000 - START) / 60 for point in points] == [20, 15, 5]
    assert [point.open_interest for point in points] == [1060, 1030, 1010]


def test_sampled_open_interest_can_support_an_entry(tmp_path):
    feed = Feed()
    store = rankings(tmp_path, feed)
    for minutes, price in ((0, 100), (5, 101), (10, 103)):
        feed.at(minutes, UP=price)
        store.sample()
    source = MarketObservation(
        observed_at=feed.now, data=store.open_interest_history("UP", 4)
    )
    candle = [int((START + 5 * MINUTE) * 1000), 10, 12, 9, 11, 5]
    evidence = {
        "contract": {"openInterest": 1031.0},
        "candles": {"5": {"recent_candles": [candle]}},
    }

    result = open_interest_evidence(source, evidence, "long", feed.now)

    assert result["status"] == "fresh" and result["agrees"]
    assert not open_interest_evidence(source, evidence, "short", feed.now)["agrees"]


def test_five_minute_samples_keep_the_leaderboard_and_breadth_spacing(tmp_path):
    feed = Feed()
    store = rankings(tmp_path, feed)
    for minutes in range(0, 65, 5):
        feed.at(minutes, UP=110, DOWN=90)
        store.sample()

    def ages(stamps):
        return [
            (feed.now - datetime.fromisoformat(stamp).timestamp()) / 60
            for stamp in stamps
        ]

    leaders = store.gainers_losers_series()
    assert ages(row.recorded_at for row in leaders) == [0, 30, 60]
    assert ages(store.market_breadth().timestamp) == [0, 15, 30, 45, 60]


def test_late_samples_do_not_stretch_the_breadth_series(tmp_path):
    """Dark Knight's chop check needs 25 points within 6h15m, and its higher
    low needs 40 points at most 30 minutes apart."""
    feed = Feed()
    store = rankings(tmp_path, feed)
    for index in range(12 * 12):
        # Each sample lands somewhere in its 5m interval.
        feed.at(index * 5 + (index * 7 % 48) / 10, UP=110, DOWN=90)
        store.sample()

    stamps = [
        datetime.fromisoformat(stamp).timestamp()
        for stamp in store.market_breadth(size=40).timestamp
    ]

    assert len(stamps) == 40
    assert stamps[0] == feed.now
    assert stamps[0] - stamps[24] == pytest.approx(6 * 60 * MINUTE, abs=15 * MINUTE)
    gaps = [newer - older for newer, older in zip(stamps, stamps[1:], strict=False)]
    assert 0 < min(gaps) and max(gaps) <= 30 * MINUTE


def test_samples_saved_before_open_interest_are_kept_and_upgraded(tmp_path):
    feed = Feed()
    with closing(sqlite3.connect(tmp_path / "samples.sqlite")) as database:
        with database:
            database.execute(
                "CREATE TABLE samples (recorded_at REAL, name TEXT, price REAL, "
                "change_24h REAL, turnover REAL, symbol TEXT, "
                "PRIMARY KEY (recorded_at, name))"
            )
            database.execute(
                "INSERT INTO samples VALUES (?, 'UP', 100, 0, 1000, 'UPUSDCM')",
                (START,),
            )
    store = rankings(tmp_path, feed)

    # Unknown open interest is not a history point.
    assert store.open_interest_history("UP", 5) == []

    feed.at(60, UP=110)
    ranking = store.fastest_movers()

    # The old price is still the one-hour comparison.
    assert ranking.gainers[0].price_change_1h_percent == pytest.approx(10)
    [point] = store.open_interest_history("UP", 5)
    assert point.open_interest == 1100


def test_the_tape_falls_back_to_rest_when_the_trades_channel_fails(
    tmp_path, monkeypatch
):
    instance = api(tmp_path)
    trade = {"px": "100", "sz": "1", "side": "B", "time": 1_000}
    instance.hyperliquid.call.return_value = [trade]
    monkeypatch.setattr(
        "agent.api.hyperliquid.api.recent_tape", Mock(side_effect=TimeoutError)
    )
    assert len(instance._trades("BTC")) == 1

    tape = Mock(return_value=[trade] * 30)
    monkeypatch.setattr("agent.api.hyperliquid.api.recent_tape", tape)
    assert len(instance._trades("BTC")) == 30
    instance.hyperliquid.call.assert_called_once()


def test_an_order_that_rounds_below_the_minimum_is_held(tmp_path):
    """10 USDC buys 0.00020 BTC at 49,500: an order worth only 9.90."""
    instance = api(tmp_path)
    bot = parameters(instance, leverage=1).model_copy(
        update={
            "fiat_order_size": 10,
            "entry_price": 49_500.0,
            "stop_loss": 2,
        }
    )
    instance.entry_executable_quote = Mock(return_value=49_500.0)

    with pytest.raises(EntryRiskHold, match="exchange minimum of 10"):
        estimate_entry_risk(instance, bot, 100, 48_000)

    # 10.395 USDC buys exactly 0.00021 BTC.
    estimate_entry_risk(
        instance, bot.model_copy(update={"fiat_order_size": 10.395}), 100, 48_000
    )


def test_hyperliquid_rankings_produce_entry_candidates(tmp_path):
    """The agent's own samples satisfy the same ranking rules as binbot's."""
    feed = Feed()
    names = [f"C{index}" for index in range(12)]
    store = HyperliquidRankings(
        feed.market,
        tmp_path / "samples.sqlite",
        lambda: {name: f"{name}USDCM" for name in names},
        clock=lambda: feed.now,
    )
    observed = []
    for minute in (0, 15, 60, 75):
        feed.at(
            minute,
            **{name: 100 + minute / 60 * index for index, name in enumerate(names, 1)},
        )
        observed.append(store.fastest_movers(limit=50))
    previous, current = observed[-2:]
    history = [row.model_dump(mode="json") for row in store.gainers_losers_series()]

    candidates = ranked_candidates(
        current, previous, history, {"position": Position.long}, feed.now
    )

    assert candidates and candidates[0]["symbol"].endswith("USDCM")


@pytest.fixture(autouse=True)
def no_login(monkeypatch):
    monkeypatch.setattr(
        "pybinbot.BinbotApi._login_service_account", lambda self: None, raising=True
    )


def api(tmp_path) -> Any:
    instance = HyperliquidProductionApi(
        cast(
            Any,
            SimpleNamespace(
                api_base_url="https://api.production.example",
                service_email="agent@example.com",
                service_password="secret",
                hyperliquid_wallet="0x" + "1" * 40,
            ),
        )
    )
    market = Mock()
    instance.hyperliquid = instance.futures_market = market
    binbot = cast(Any, instance.binbot)
    binbot.market = market
    binbot.rankings.path = tmp_path / "samples.sqlite"
    binbot.get_single_symbol = Mock(return_value=BTC)
    binbot.get_symbols = Mock(return_value=[BTC])
    binbot.get_active_pairs = Mock(return_value=[])
    binbot.get_autotrade_settings = Mock(
        return_value=AutotradeSettingsSchema(
            exchange_id="hyperliquid", fiat="USDC", base_order_size=10, autotrade=True
        )
    )
    spec = ContractSpec(
        symbol="BTC",
        settle_currency="USDC",
        multiplier=1,
        lot_size=0.00001,
        min_size=0.00001,
        tick_size=0.1,
        price_significant_figures=5,
        min_notional=10,
    )
    market.get_contract_spec.return_value = spec
    return instance


def parameters(instance: Any, leverage: int = 5) -> BotBase:
    return instance.entry_parameters(
        "XBTUSDCM",
        "long",
        49_431.7,
        48_000.4,
        futures_leverage=leverage,
        trailing_profit=3,
        trailing_deviation=1,
    )


def test_entry_terms_use_usdc_the_price_grid_and_the_leverage_limit(tmp_path):
    bot = parameters(api(tmp_path))

    assert (bot.fiat, bot.quote_asset) == ("USDC", "USDC")
    # Five significant figures: whole dollars at this price.
    assert bot.entry_price == 49_431
    assert bot.futures_leverage == 3


def test_an_order_under_the_exchange_minimum_is_held(tmp_path):
    instance = api(tmp_path)
    bot = parameters(instance, leverage=1).model_copy(update={"fiat_order_size": 5})
    instance.entry_executable_quote = Mock(return_value=49_500.0)

    with pytest.raises(EntryRiskHold, match="exchange minimum of 10"):
        estimate_entry_risk(instance, bot, 100, 48_000)


def test_positions_and_funds_come_from_hyperliquid(tmp_path):
    instance = api(tmp_path)
    short = FuturesPosition(
        symbol="BTC", side=Position.short, quantity=0.002, entry_price=50_000
    )
    instance.hyperliquid.list_positions.return_value = [short]
    instance.hyperliquid.get_position.return_value = None
    instance.hyperliquid.get_balance.return_value = SimpleNamespace(available=42.5)

    [row] = instance.client.get_futures_positions()

    assert (row.symbol, row.current_qty) == ("XBTUSDCM", -0.002)
    assert instance.client.get_futures_position("XBTUSDCM").current_qty == 0
    assert instance.available_funds() == 42.5
    instance.hyperliquid.get_balance.assert_called_once_with("USDC")


async def hyperliquid_evidence(tmp_path, monkeypatch, cvd=None) -> dict:
    """Prepare BTC's market context from a fake Hyperliquid."""
    instance = api(tmp_path)
    now = time()
    market = instance.hyperliquid
    market.get_asset_contexts.return_value = {
        "BTC": {
            "midPx": "100",
            "markPx": "100",
            "oraclePx": "100",
            "funding": "0.0000125",
            "openInterest": "10",
        }
    }
    market.get_order_book.return_value = OrderBookSnapshot(
        symbol="BTC",
        bids=[(99.9, 50.0)],
        asks=[(100.1, 40.0)],
        timestamp=int(now * 1000),
    )
    tape = [
        {"px": "100", "sz": "1", "side": "B", "time": int(now * 1000)},
        {"px": "100", "sz": "0.5", "side": "A", "time": int(now * 1000)},
    ]
    monkeypatch.setattr("agent.api.hyperliquid.api.recent_tape", lambda _: tape)

    def klines(_name, minutes, count, now_ms):
        step = minutes * 60_000
        first = now_ms // step * step - count * step
        return [
            [first + i * step, 90 + i / 100, 91 + i / 100, 89, 90.5 + i / 100, 5, 0]
            for i in range(count)
        ]

    market.get_completed_klines.side_effect = klines
    client = cast(Any, instance.client)
    client.get_cvd_symbol = AsyncMock(return_value=cvd)
    client.get_market_breadth = AsyncMock(return_value=None)
    client.get_fastest_movers = AsyncMock(side_effect=ValueError("warming up"))
    client.get_gainers_losers_series = AsyncMock(return_value=[])
    client.get_futures_positions = Mock(return_value=[])

    snapshot = instance.market_snapshot("XBTUSDCM")
    evidence = await build_market_context(instance, "XBTUSDCM", "long", snapshot)
    return {**evidence, "market": market}


@pytest.mark.asyncio
async def test_preparation_needs_no_cvd_and_reads_the_exchange_by_name(
    tmp_path, monkeypatch
):
    evidence = await hyperliquid_evidence(tmp_path, monkeypatch)
    market = evidence.pop("market")

    assert {call.args[0] for call in market.get_completed_klines.call_args_list} == {
        "BTC"
    }
    assert evidence["blockers"] == []
    assert evidence["symbol_cvd"] is None
    assert evidence["contract"]["symbol"] == "XBTUSDCM"
    assert evidence["liquidity"]["tape"]["imbalance"] == pytest.approx(1 / 3)
    assert evidence["exchange_position"] == {"symbol": "XBTUSDCM", "current_qty": 0}


@pytest.mark.parametrize(
    "exchange,expected",
    [("hyperliquid", HyperliquidProductionApi), ("kucoin", factory.ProductionApi)],
)
def test_the_account_setting_picks_the_entry_api(monkeypatch, exchange, expected):
    monkeypatch.setattr(
        "agent.api.bounded_binbot_api.BoundedBinbotApi.get_autotrade_settings",
        lambda self: AutotradeSettingsSchema(exchange_id=exchange, fiat="USDC"),
        raising=False,
    )
    config = SimpleNamespace(
        api_base_url="https://api.production.example",
        service_email="agent@example.com",
        service_password="secret",
        hyperliquid_wallet="0x" + "1" * 40,
    )

    instance = factory.exchange_api(cast(Any, config))

    assert type(instance) is expected
    # The settings' fiat decides the margin currency and the contract ids.
    assert (instance.fiat, instance.quote_asset) == ("USDC", "USDC")
    assert instance.contract_suffix == "USDCM"


@pytest.mark.asyncio
@pytest.mark.parametrize("age_seconds", [None, 120], ids=["empty", "stale"])
async def test_unusable_cvd_does_not_expire_a_hyperliquid_entry(
    tmp_path, monkeypatch, age_seconds
):
    """CVD is optional here: a snapshot that adds nothing must not hold it."""
    now = time()
    updated_at = None if age_seconds is None else datetime.fromtimestamp(now - 120, UTC)
    snapshot = CvdSymbolResponse(
        source="hyperliquid_futures",
        symbol="XBTUSDCM",
        data=[],
        reset_at=datetime.fromtimestamp(now - 3600, UTC),
        updated_at=updated_at,
        stale=True,
        partial=False,
    )
    evidence = await hyperliquid_evidence(tmp_path, monkeypatch, snapshot)
    evidence["candidate"] = {"snapshot_recorded_at": now}
    evidence["entry_breadth"] = {"observed_at": now}

    assert evidence["blockers"] == []
    assert evidence["symbol_cvd"]["stale"]
    assert entry_eligibility_deadline(evidence) > time()


def test_parallel_screens_read_little_and_share_the_price_request(
    tmp_path, monkeypatch
):
    """Every candle request uses the exchange's limit for the whole machine."""
    instance = api(tmp_path)
    market = instance.hyperliquid
    market.get_asset_contexts.side_effect = lambda _dex: {
        "BTC": {
            "midPx": "100",
            "markPx": "100",
            "oraclePx": "100",
            "funding": "0",
            "openInterest": "5",
        }
    }
    market.get_completed_klines.side_effect = lambda _name, minutes, *_: [[minutes]]
    monkeypatch.setattr("agent.api.hyperliquid.api.recent_tape", lambda _name: [])

    with ThreadPoolExecutor(max_workers=4) as pool:
        screens = list(pool.map(instance.entry_screen, ["XBTUSDCM"] * 4))

    assert market.get_asset_contexts.call_count == 1
    assert {call.args[1] for call in market.get_completed_klines.call_args_list} == {15}
    assert set(screens[0].sources) == {"contract", "candles_15"}

    market.get_completed_klines.reset_mock()
    candles = screens[0].sources["candles_15"]
    full = instance.market_snapshot("XBTUSDCM", {"candles_15": candles})

    requested = [call.args[1] for call in market.get_completed_klines.call_args_list]
    assert sorted(requested) == [3, 5, 30, 60]
    assert full.sources["candles_15"] is candles
    assert full.cvd_required is False
