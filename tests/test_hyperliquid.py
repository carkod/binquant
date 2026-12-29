"""What binquant does differently when binbot trades on Hyperliquid."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from pybinbot import (
    FastestMoversSnapshot,
    AutotradeSettingsSchema,
    ContractSpec,
    ExchangeId,
    HyperliquidFuturesPublic,
    KucoinKlineIntervals,
    MarketType,
    OrderBookSnapshot,
    SymbolModel,
)

from consumers.autotrade_consumer import AutotradeConsumer
from consumers.klines_provider import KlinesProvider
from producers.context_evaluator import ContextEvaluator
from shared.futures_market import cap_leverage, fifteen_minute_candles, is_hip3
from shared.hyperliquid_rankings import HyperliquidRankings
from shared.streaming.websocket_factory import WebsocketClientFactory
from shared.swing_protection import SwingProtection
from strategies.dark_knight import breadth_crossings_six_hours
from strategies.top_gainer_short import TopGainerShort
from tests.test_top_gainer_short import NOW, make_context

FIVE_MS = 5 * 60 * 1000
FIFTEEN_MS = 15 * 60 * 1000
START = 1_790_000_100_000 // FIFTEEN_MS * FIFTEEN_MS


def symbol(id: str, name: str, **fields: Any) -> SymbolModel:
    return SymbolModel(
        id=id,
        symbol=name,
        exchange_id=ExchangeId.HYPERLIQUID,
        base_asset=name,
        quote_asset="USDC",
        **fields,
    )


BTC = symbol("XBTUSDCM", "BTC", max_leverage=40)
TSLA = symbol("XYZTSLAUSDCM", "xyz:TSLA", max_leverage=20)


def candle(open_time: int, interval_ms: int, close: float = 100.0) -> list:
    return [
        open_time,
        close - 1,
        close + 1,
        close - 2,
        close,
        10.0,
        open_time + interval_ms - 1,
    ]


@pytest.mark.asyncio
async def test_only_enabled_contracts_are_streamed_under_their_exchange_name():
    factory = cast(Any, object.__new__(WebsocketClientFactory))
    factory.fiat = "USDC"
    factory.queue = asyncio.Queue()
    factory.exchange = ExchangeId.HYPERLIQUID
    factory.candlestick_interval = KucoinKlineIntervals.FIFTEEN_MINUTES
    disabled = TSLA.model_copy(update={"active": False})
    factory.binbot_api = Mock(get_symbols=Mock(return_value=[BTC, disabled]))

    [client] = await factory.create_connector()

    assert list(client._subscriptions.values()) == [
        {"type": "candle", "coin": "BTC", "interval": "15m"}
    ]


def provider(api: Any) -> Any:
    instance = cast(Any, object.__new__(KlinesProvider))
    instance.exchange = ExchangeId.HYPERLIQUID
    instance.api = api
    instance.feed_interval = KucoinKlineIntervals.FIVE_MINUTES
    instance.candlestick_interval = KucoinKlineIntervals.FIFTEEN_MINUTES
    instance._hyperliquid_candles = {}
    return instance


def test_later_triggers_read_only_the_missing_five_minute_candles():
    history_5m = [candle(START + i * FIVE_MS, FIVE_MS, 100 + i) for i in range(3)]
    history_15m = [candle(START, FIFTEEN_MS, 102)]
    api = Mock()
    api.get_ui_klines.side_effect = [history_5m, history_15m]
    instance = provider(api)
    now = START + FIFTEEN_MS + 1000

    with patch("consumers.klines_provider.time", return_value=now / 1000):
        instance._hyperliquid_intraday_candles("BTC")
        api.get_ui_klines.reset_mock(side_effect=True)
        # The last cached candle closed differently, and a new one opened.
        api.get_ui_klines.return_value = [
            candle(START + 2 * FIVE_MS, FIVE_MS, 110),
            candle(START + 3 * FIVE_MS, FIVE_MS, 111),
        ]
        candles_5m, candles_15m = instance._hyperliquid_intraday_candles("BTC")

    api.get_ui_klines.assert_called_once_with(symbol="BTC", interval="5min", limit=3)
    assert [row[4] for row in candles_5m] == [100, 101, 110, 111]
    # The finished 15m candle is corrected and the new one is started.
    assert candles_15m == [
        [START, 99, 111, 98, 110, 30.0, START + FIFTEEN_MS - 1],
        [
            START + FIFTEEN_MS,
            110,
            112,
            109,
            111,
            10.0,
            START + 2 * FIFTEEN_MS - 1,
        ],
    ]


def test_a_long_gap_reloads_both_intervals():
    api = Mock()
    api.get_ui_klines.return_value = [candle(START, FIVE_MS)]
    instance = provider(api)
    late = START + KlinesProvider.LIMIT * FIVE_MS

    with patch("consumers.klines_provider.time", return_value=late / 1000):
        instance._hyperliquid_intraday_candles("BTC")
        instance._hyperliquid_intraday_candles("BTC")

    assert api.get_ui_klines.call_count == 4


def test_five_minute_candles_build_the_fifteen_minute_candle():
    rows = [
        [START, 10, 15, 9, 12, 1.0, 0],
        [START + FIVE_MS, 12, 20, 11, 13, 2.0, 0],
        [START + 2 * FIVE_MS, 13, 14, 5, 6, 3.0, 0],
    ]
    assert fifteen_minute_candles(rows) == [
        [START, 10, 20, 5, 6, 6.0, START + FIFTEEN_MS - 1]
    ]


@pytest.mark.asyncio
async def test_a_kline_is_loaded_by_exchange_name_and_evaluated_by_binbot_id():
    instance = provider(Mock())
    instance._refresh_market_tape_for_bucket = AsyncMock()
    instance._refresh_fastest_movers_for_bucket = AsyncMock()
    instance.latest_market_context = None
    instance._last_calibration_bucket = None
    instance.all_symbols = [BTC, TSLA]
    instance._refresh_symbol_histories = Mock()
    for name in (
        "market_breadth_data gainers_losers_series fastest_movers "
        "previous_fastest_movers ac_api binbot_api telegram_notifier "
        "calculation_pool protection_candles strategy_cooldowns candles "
        "candles_15m candles_1h candles_1d btc_candles_15m"
    ).split():
        setattr(instance, name, None)
    payload = {
        "symbol": "xyz:TSLA",
        "open_time": str(START),
        "close_time": str(START + FIFTEEN_MS),
        "open_price": "1",
        "close_price": "1",
        "high_price": "1",
        "low_price": "1",
        "volume": 1,
        "market_type": MarketType.FUTURES,
    }

    with patch("consumers.klines_provider.ContextEvaluator") as evaluator:
        evaluator.return_value.process_data = AsyncMock()
        await instance.aggregate_data(payload)
        await instance.aggregate_data({**payload, "symbol": "UNKNOWN"})

    instance._refresh_symbol_histories.assert_called_once_with(
        "xyz:TSLA", MarketType.FUTURES, hyperliquid_symbol="XYZTSLAUSDCM"
    )
    evaluator.assert_called_once()
    assert evaluator.call_args.kwargs["symbol"] == "XYZTSLAUSDCM"


@pytest.mark.asyncio
async def test_liquidity_is_read_from_the_hyperliquid_book(monkeypatch):
    now = START / 1000
    monkeypatch.setattr("producers.context_evaluator.time", lambda: now)
    evaluator = cast(Any, object.__new__(ContextEvaluator))
    evaluator.symbol = "XBTUSDCM"
    evaluator.exchange = ExchangeId.HYPERLIQUID
    evaluator.market_type = MarketType.FUTURES
    evaluator.current_symbol_data = BTC
    evaluator.api = Mock(spec=HyperliquidFuturesPublic)
    evaluator.api.get_order_book.return_value = OrderBookSnapshot(
        symbol="BTC",
        bids=[(99.9, 100.0)],
        asks=[(100.1, 100.0)],
        timestamp=START,
    )
    evaluator._liquidity_book = None
    evaluator._liquidity_checked_at = float("-inf")

    result = await evaluator.assess_futures_liquidity(40)

    evaluator.api.get_order_book.assert_called_once_with("BTC")
    assert result.allowed
    assert result.bid_depth_usdt == pytest.approx(9_990)


def consumer(spec: ContractSpec) -> Any:
    instance = cast(Any, object.__new__(AutotradeConsumer))
    instance.exchange = ExchangeId.HYPERLIQUID
    instance.binbot_api = MagicMock()
    instance.binbot_api.get_single_symbol.return_value = BTC
    instance.futures_api = Mock(get_contract_spec=Mock(return_value=spec))
    return instance


@pytest.mark.parametrize("margin,expected", [(4, None), (5, 5)])
def test_margin_below_the_ten_usdc_order_minimum_is_skipped(margin, expected):
    """At 2x, 5 USDC of margin is the smallest order Hyperliquid takes."""
    instance = consumer(
        ContractSpec(
            symbol="BTC",
            settle_currency="USDC",
            multiplier=1,
            lot_size=0.00001,
            min_size=0.00001,
            tick_size=0.1,
            min_notional=10,
        )
    )

    size = instance._resolve_futures_order_size(
        symbol="XBTUSDCM",
        price=50_000.0,
        stop_loss=2.0,
        fiat_order_size=margin,
        available_balance=100.0,
        futures_leverage=2,
    )

    assert size == expected
    instance.futures_api.get_contract_spec.assert_called_once_with("BTC")


def test_the_minimum_order_rounds_up_to_whole_lots():
    """At 49,500 the 10 USDC minimum needs 0.00021 BTC: 10.395 USDC."""
    instance = consumer(
        ContractSpec(
            symbol="BTC",
            settle_currency="USDC",
            multiplier=1,
            lot_size=0.00001,
            min_size=0.00001,
            tick_size=1,
            min_notional=10,
        )
    )

    def size(margin: float) -> float | None:
        return instance._resolve_futures_order_size(
            symbol="XBTUSDCM",
            price=49_500.0,
            stop_loss=2.0,
            fiat_order_size=margin,
            available_balance=100.0,
            futures_leverage=1,
        )

    assert size(10) is None
    assert size(10.395) == 10.395


@pytest.mark.asyncio
async def test_hyperliquid_movers_reach_a_qualifying_short(tmp_path, monkeypatch):
    """The service's own samples pass the Falling gate and emit a short."""
    now = NOW.timestamp()
    prices = {"TEST": 140.0}
    market = Mock()
    market.get_asset_contexts.side_effect = lambda dex: (
        {
            name: {"markPx": str(price), "prevDayPx": "100", "dayNtlVlm": "1000"}
            for name, price in prices.items()
        }
        if dex == ""
        else {}
    )
    clock = [now - 62 * 60]
    listed = symbol("TESTUSDCM", "TEST", price_precision=4)
    provider_ = provider(Mock())
    provider_.autotrade_settings = AutotradeSettingsSchema(
        exchange_id="hyperliquid", fiat="USDC"
    )
    provider_.binbot_api = Mock(get_symbols=Mock(return_value=[listed]))
    provider_.rankings = HyperliquidRankings(
        market,
        tmp_path / "samples.sqlite",
        provider_._tradeable_symbol_ids,
        clock=lambda: clock[0],
    )
    provider_.rankings.sample()
    clock[0], prices["TEST"] = now - 60, 135.0
    provider_.fastest_movers = None
    provider_.previous_fastest_movers = None
    provider_._last_fastest_movers_bucket = None

    await provider_._refresh_fastest_movers_for_bucket(NOW)

    monkeypatch.setattr("strategies.top_gainer_short.time", lambda: now)
    protection = SwingProtection(
        interval_minutes=5,
        swing_open_time_ms=int(now * 1000) - 15 * 60_000,
        confirmation_time_ms=int(now * 1000) - 1,
        stop_price=138.4,
        distance_pct=2.5,
        candle_range_pct=1.0,
    )
    monkeypatch.setattr(
        "strategies.top_gainer_short.resolve_entry_protection",
        AsyncMock(return_value=protection),
    )
    context = make_context(environment="staging")
    context.api = Mock(spec=HyperliquidFuturesPublic)
    context.exchange = ExchangeId.HYPERLIQUID
    context.symbol = listed.id
    context.current_symbol_data = listed
    context.at_consumer.autotrade_settings = provider_.autotrade_settings
    context.fastest_movers = provider_.fastest_movers

    await TopGainerShort(cast(Any, context)).signal(
        current_price=135.0, bb_high=95.0, bb_mid=92.0, bb_low=87.0
    )

    signal = context.log_signal.call_args.kwargs["value"]
    assert signal.bot_params.pair == "TESTUSDCM"
    assert signal.bot_params.position == "short"
    assert signal.bot_params.fiat == "USDC"


def ranking_at(recorded_at: datetime) -> FastestMoversSnapshot:
    return FastestMoversSnapshot(
        source="hyperliquid_futures",
        recorded_at=recorded_at,
        comparison_at=recorded_at - timedelta(hours=1),
        gainers=[],
        losers=[],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("ahead_seconds,accepted", [(-1, True), (60, False)])
async def test_a_sample_taken_during_the_refresh_is_not_from_the_future(
    monkeypatch, ahead_seconds, accepted
):
    """The candle handler notes its time, then the sampler takes a sample."""
    handled_at = datetime(2026, 12, 1, 12, 15, 0, tzinfo=UTC)
    read_at = handled_at + timedelta(seconds=5)
    snapshot = ranking_at(read_at + timedelta(seconds=ahead_seconds))
    provider_ = provider(Mock())
    provider_.rankings = Mock(fastest_movers=Mock(return_value=snapshot))
    provider_.fastest_movers = None
    provider_.previous_fastest_movers = None
    provider_._last_fastest_movers_bucket = None
    monkeypatch.setattr("consumers.klines_provider.time", read_at.timestamp)

    await provider_._refresh_fastest_movers_for_bucket(handled_at)

    assert (provider_.fastest_movers is snapshot) is accepted


def test_one_missed_sample_does_not_hide_choppy_breadth(tmp_path):
    """Minute 60 has no sample, and the readings around the step at minute 62
    are both seven minutes from it. Dark Knight must still count the chop."""
    late = {45: 1, 65: 4, 75: 3}  # the others land 2 minutes into the interval
    prices: dict[str, float] = {}
    market = Mock()
    market.get_asset_contexts.side_effect = lambda dex: (
        {
            name: {"markPx": str(price), "prevDayPx": "100", "dayNtlVlm": "1000"}
            for name, price in prices.items()
        }
        if dex == ""
        else {}
    )
    clock = [0.0]
    store = HyperliquidRankings(
        market, tmp_path / "samples.sqlite", dict, clock=lambda: clock[0]
    )
    start = NOW.timestamp() // 900 * 900
    last = 405
    for minute in range(45, last + 5, 5):
        if minute == 60:
            continue
        at = minute + late.get(minute, 2)
        clock[0] = start + at * 60
        if minute == last:
            prices.update(A=110, B=90)  # flat breadth, between the two sides
        else:
            side = 110 if round((at - 2) / 15) % 2 else 90
            prices.update(A=side, B=side)
        store.sample()

    breadth = store.market_breadth(size=40)

    samples = [
        (datetime.fromisoformat(stamp).timestamp(), value)
        for stamp, value in zip(breadth.timestamp, breadth.market_breadth, strict=True)
    ]
    # Every one of the 24 earlier steps is on the other side of the last one.
    assert breadth_crossings_six_hours(samples, now_seconds=clock[0]) == 23


@pytest.mark.asyncio
async def test_the_signal_service_reads_enough_breadth_for_dark_knight():
    provider_ = provider(Mock())
    provider_.rankings = Mock()

    await provider_._refresh_market_tape()

    [size] = provider_.rankings.market_breadth.call_args.args
    assert size >= 40


def test_leverage_is_capped_at_the_symbol_limit():
    assert cap_leverage(5, BTC.model_copy(update={"max_leverage": 3})) == 3
    assert cap_leverage(2, BTC.model_copy(update={"max_leverage": 3})) == 2
    assert cap_leverage(5, BTC.model_copy(update={"max_leverage": None})) == 5


def test_only_builder_deployed_hyperliquid_markets_are_hip3():
    assert is_hip3(TSLA)
    assert not is_hip3(BTC)


def test_the_provider_starts_on_hyperliquid():
    with patch("consumers.klines_provider.BinbotApi") as binbot_api:
        binbot_api.return_value.get_autotrade_settings.return_value = (
            AutotradeSettingsSchema(exchange_id="hyperliquid", fiat="USDC")
        )
        instance = KlinesProvider(calculation_pool=Mock())

    assert isinstance(instance.api, HyperliquidFuturesPublic)
    # One client, so one request budget, across the pipeline.
    assert instance.ac_api.futures_api is instance.api
    assert instance._benchmark_api_symbol(MarketType.FUTURES) == "BTC"
    assert instance._get_benchmark_symbol(MarketType.FUTURES) == "XBTUSDCM"
