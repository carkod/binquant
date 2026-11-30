from datetime import UTC, datetime, timedelta
from asyncio import CancelledError
from threading import get_ident
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    EntryMode,
    ExchangeId,
    GainerLoserEntry,
    FastestMoverEntry,
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    KucoinKlineIntervals,
    KucoinFutures,
    MarketBreadthSeries,
    MarketType,
    SymbolModel,
)

from pybinbot.strategy.price_crossings import (
    CHOP_CROSSING_SCORE_PENALTY,
    CHOP_CROSSING_THRESHOLD,
    price_crossings_six_hours,
)

from pybinbot.strategy.swing_protection import SwingProtection

from shared.order_book_liquidity import LiquidityAssessment
from shared.calculation_pool import CalculationPool
from strategies.top_gainer_short import TopGainerShort
from tests.cvd_fixtures import cvd_snapshot

NOW = datetime(2026, 9, 23, 10, 20, tzinfo=UTC)
HIGHER_LOW_BREADTH = [-1 + i * 0.01 for i in range(30)] + [
    -0.1,
    -0.3,
    -0.5,
    -0.3,
    -0.1,
    0.0,
    -0.2,
    -0.3,
    -0.1,
    0.0,
]

BAR_MS = 15 * 60 * 1000
BASE_OPEN_TIME_MS = int(NOW.timestamp() * 1000) // BAR_MS * BAR_MS - 40 * BAR_MS


@pytest.fixture(autouse=True)
def entry_protection(monkeypatch):
    async def resolve(**kwargs):
        price = kwargs["current_price"]
        if price < 100:
            return None
        distance = 2.5
        return SwingProtection(
            interval_minutes=5,
            swing_open_time_ms=int(NOW.timestamp() * 1000) - 15 * 60_000,
            confirmation_time_ms=int(NOW.timestamp() * 1000) - 1,
            stop_price=price * (1 + distance / 100),
            distance_pct=distance,
            candle_range_pct=1.0,
        )

    resolver = AsyncMock(side_effect=resolve)
    monkeypatch.setattr(
        "strategies.top_gainer_short.resolve_entry_protection", resolver
    )
    monkeypatch.setattr("strategies.dark_knight.resolve_entry_protection", resolver)
    return resolver


def make_market_breadth(
    *,
    breadth: list[float] | None = None,
    breadth_ma: list[float] | None = None,
    latest_at: datetime | None = None,
) -> MarketBreadthSeries:
    breadth_values = breadth if breadth is not None else HIGHER_LOW_BREADTH
    breadth_ma_values = breadth_ma if breadth_ma is not None else breadth_values
    count = len(breadth_values)
    latest_timestamp = latest_at or NOW - timedelta(minutes=5)
    return MarketBreadthSeries(
        timestamp=[
            (latest_timestamp - timedelta(minutes=15 * offset)).isoformat()
            for offset in reversed(range(count))
        ],
        advancers=[500] * count,
        decliners=[500] * count,
        market_breadth=breadth_values,
        market_breadth_ma=breadth_ma_values,
        avg_gain=[0.03] * count,
        avg_loss=[-0.01] * count,
        total_volume=[1_000.0] * count,
        strength_index=[0.1] * count,
    )


def make_btc_df(*, downtrend: bool = True) -> pd.DataFrame:
    closes = (
        [120.0 - index for index in range(20)]
        if downtrend
        else [100.0 + index for index in range(20)]
    )
    return pd.DataFrame({"close": closes})


def make_btc_higher_low_df(lows: list[float] | None = None) -> pd.DataFrame:
    values = (
        lows if lows is not None else [100 + value * 30 for value in HIGHER_LOW_BREADTH]
    )
    end = int(NOW.timestamp() * 1000) // BAR_MS * BAR_MS
    open_times = [end - (len(values) - i) * BAR_MS for i in range(len(values))]
    return pd.DataFrame(
        {
            "open_time": open_times,
            "close_time": [timestamp + BAR_MS - 1 for timestamp in open_times],
            "low": values,
            "high": [value + 2 for value in values],
            "close": [value + 1 for value in values],
        }
    )


def make_lower_high_df(*, fresh: bool = True) -> pd.DataFrame:
    highs = [141.0 - index * 0.1 for index in range(30)]
    highs.extend([145.0, 132.0, 124.0, 120.0, 125.0, 130.0, 133.0, 136.0, 130.0, 124.0])
    lows = [high - 2 for high in highs]
    lows[20] = 115.0
    closes = [high - 1 for high in highs]
    open_times = [BASE_OPEN_TIME_MS + index * BAR_MS for index in range(len(highs))]
    frame = pd.DataFrame(
        {
            "high": highs,
            "low": lows,
            "close": closes,
            "open_time": open_times,
            "close_time": [open_time + BAR_MS - 1 for open_time in open_times],
        }
    )
    if fresh:
        return frame

    return pd.concat(
        [
            frame,
            pd.DataFrame(
                {
                    "high": [118.0],
                    "low": [116.0],
                    "close": [117.0],
                    "open_time": [BASE_OPEN_TIME_MS + len(highs) * BAR_MS],
                    "close_time": [BASE_OPEN_TIME_MS + (len(highs) + 1) * BAR_MS - 1],
                }
            ),
        ],
        ignore_index=True,
    )


def make_no_lower_high_df() -> pd.DataFrame:
    highs = [100.0 + index for index in range(40)]
    return pd.DataFrame(
        {
            "high": highs,
            "low": [high - 2 for high in highs],
            "close": [high - 1 for high in highs],
            "open_time": [BASE_OPEN_TIME_MS + index * BAR_MS for index in range(40)],
            "close_time": [
                BASE_OPEN_TIME_MS + (index + 1) * BAR_MS - 1 for index in range(40)
            ],
        }
    )


def make_top_gainers(
    *,
    symbol_rank: int | None = 4,
    recorded_at: datetime | None = None,
    snapshot_count: int = 7,
    price_change_percent: float = 23.0,
) -> list[GainersLosersSnapshot]:
    latest_at = recorded_at or NOW - timedelta(minutes=5)
    snapshots = []
    for hour_offset in range(snapshot_count):
        entries = [
            GainerLoserEntry(
                symbol=f"COIN{rank}USDTM",
                price_change_percent=float(30 - rank),
            )
            for rank in range(1, 13)
        ]
        if symbol_rank is not None:
            entries[symbol_rank - 1] = GainerLoserEntry(
                symbol="TESTUSDTM",
                price_change_percent=price_change_percent,
            )
        snapshots.append(
            GainersLosersSnapshot(
                source="kucoin_futures",
                recorded_at=(latest_at - timedelta(hours=hour_offset)).isoformat(),
                top_gainers=entries,
                top_losers=[],
            )
        )
    return snapshots


def make_falling_snapshot() -> FastestMoversSnapshot:
    return FastestMoversSnapshot(
        source="kucoin_futures",
        recorded_at=NOW - timedelta(minutes=20),
        comparison_at=NOW - timedelta(minutes=80),
        gainers=[],
        losers=[
            FastestMoverEntry(
                symbol="TESTUSDTM",
                price_change_1h_percent=-3.0,
                price_change_3h_percent=-5.0,
                price_change_percent=23.0,
                last_price=135.0,
                turnover_24h=1_000_000,
            )
        ],
    )


def make_context(
    *,
    breadth: MarketBreadthSeries | None = None,
    btc_df: pd.DataFrame | None = None,
    symbol_df: pd.DataFrame | None = None,
    symbol_rank: int = 4,
    market_type: MarketType = MarketType.FUTURES,
    gainers: list[GainersLosersSnapshot] | None = None,
    environment: str = "production",
) -> SimpleNamespace:
    if symbol_df is None:
        symbol_df = make_lower_high_df()
        # Keep both fractal peaks above a one-sided six-hour candle history.
        # The preceding swing low sits outside that gate's lookback window.
        symbol_df["high"] = symbol_df["high"].clip(lower=135.2)
        symbol_df["close"] = symbol_df["close"].clip(lower=135.1)
        symbol_df["low"] = symbol_df["low"].clip(lower=135.05)
        symbol_df.loc[10, "low"] = 105.0
        symbol_df.loc[37:39, "close"] = [135.8, 135.4, 135.1]
        symbol_df.loc[38, "high"] = 135.5

    return SimpleNamespace(
        api=Mock(spec=KucoinFutures),
        df_5m=pd.DataFrame(),
        protection_candles={},
        calculation_pool=SimpleNamespace(
            calculate=AsyncMock(
                side_effect=lambda operation, *args, **kwargs: operation(
                    *args, **kwargs
                )
            )
        ),
        config=SimpleNamespace(
            env=environment, frontend_domain="https://terminal.example.com/"
        ),
        symbol="TESTUSDTM",
        exchange=ExchangeId.KUCOIN,
        market_type=market_type,
        current_symbol_data=SymbolModel(
            id="TESTUSDTM",
            exchange_id=ExchangeId.KUCOIN,
            base_asset="TEST",
            quote_asset="USDT",
            price_precision=4,
        ),
        price_precision=4,
        telegram_notifier=SimpleNamespace(dispatch_signal=AsyncMock()),
        at_consumer=SimpleNamespace(
            autotrade_settings=AutotradeSettingsSchema(
                fiat="USDT",
                base_order_size=6.0,
            ),
            process_autotrade_restrictions=AsyncMock(),
        ),
        candlestick_interval=KucoinKlineIntervals.FIFTEEN_MINUTES,
        market_breadth_data=breadth or make_market_breadth(),
        df_btc_15m=btc_df if btc_df is not None else make_btc_df(),
        df_15m=symbol_df,
        df_1d=None,
        gainers_losers_series=(
            gainers
            if gainers is not None
            else make_top_gainers(symbol_rank=symbol_rank)
        ),
        fastest_movers=make_falling_snapshot(),
        strategy_cooldowns={},
        latest_market_context=None,
        regime_telegram_lines=Mock(return_value="- Regime measures: test"),
        finalize_signal_bot_params=Mock(),
        assess_futures_liquidity=AsyncMock(
            return_value=LiquidityAssessment(True, "sufficient_depth")
        ),
        dispatch_signal_record=AsyncMock(),
        binbot_api=SimpleNamespace(
            get_cvd_symbol=AsyncMock(
                return_value=cvd_snapshot([5, 4, 3, 2, 1, 0], now=NOW)
            ),
            get_cvd_aggregate=AsyncMock(
                return_value=cvd_snapshot(
                    [5, 4, 3, 2, 1, 0], now=NOW, interval_seconds=900
                )
            ),
        ),
    )


@pytest.fixture(autouse=True)
def fixed_strategy_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "strategies.top_gainer_short.time",
        lambda: NOW.timestamp(),
    )


def test_strategy_tracks_top_gainer_watch_duration() -> None:
    strategy = TopGainerShort(cast(Any, make_context()))

    watch = strategy._top_gainer_watch()

    assert watch is not None
    assert watch["top_gainer_watch_hours"] == 6.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_ranking",
    [
        "missing",
        "stale",
        "future",
        "wrong_source",
        "no_comparison",
        "wrong_comparison",
        "rising_only",
        "other_symbol",
        "non_falling",
        "outside_top_ten",
    ],
)
async def test_falling_ranking_requires_current_matching_top_ten_decliner(
    invalid_ranking,
):
    context = make_context()
    snapshot = context.fastest_movers
    if invalid_ranking == "missing":
        context.fastest_movers = None
    elif invalid_ranking == "stale":
        snapshot.recorded_at = NOW - timedelta(minutes=46)
        snapshot.comparison_at = snapshot.recorded_at - timedelta(hours=1)
    elif invalid_ranking == "future":
        snapshot.recorded_at = NOW + timedelta(minutes=1)
    elif invalid_ranking == "wrong_source":
        snapshot.source = "binance"
    elif invalid_ranking == "no_comparison":
        snapshot.comparison_at = None
    elif invalid_ranking == "wrong_comparison":
        snapshot.comparison_at = snapshot.recorded_at - timedelta(minutes=30)
    elif invalid_ranking == "rising_only":
        snapshot.gainers = snapshot.losers
        snapshot.losers = []
    elif invalid_ranking == "other_symbol":
        snapshot.losers[0].symbol = "OTHERUSDTM"
    elif invalid_ranking == "non_falling":
        snapshot.losers[0].price_change_1h_percent = 0.0
    else:
        match = snapshot.losers[0]
        snapshot.losers = [
            match.model_copy(update={"symbol": f"OTHER{i}USDTM"}) for i in range(10)
        ] + [match]

    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)

    context.dispatch_signal_record.assert_not_awaited()
    context.telegram_notifier.dispatch_signal.assert_not_awaited()
    context.assess_futures_liquidity.assert_not_awaited()
    assert context.strategy_cooldowns == {}


@pytest.mark.asyncio
async def test_falling_ranking_can_retry_when_a_matching_snapshot_arrives():
    context = make_context()
    context.fastest_movers = None
    strategy = TopGainerShort(cast(Any, context))
    await strategy.signal(135, 140, 132, 120)
    context.fastest_movers = make_falling_snapshot()
    await strategy.signal(135, 140, 132, 120)
    signal = context.dispatch_signal_record.await_args.kwargs
    context.dispatch_signal_record.assert_awaited_once()
    assert signal["indicators"]["falling_rank"] == 1
    assert signal["indicators"]["falling_price_change_1h_pct"] == -3.0
    assert (
        signal["indicators"]["falling_recorded_at"]
        == context.fastest_movers.recorded_at.isoformat()
    )
    assert (
        "Falling rank / 1h move: 1 / -3.0%"
        in context.telegram_notifier.dispatch_signal.await_args.args[0]
    )


@pytest.mark.parametrize(
    "second_peak,passes", [(143.56, False), (143.55, False), (143.54, True)]
)
def test_top_gainer_short_requires_peak_separation_strictly_above_one_percent(
    second_peak, passes
):
    frame = make_lower_high_df()
    frame.loc[37, "high"] = second_peak
    result = TopGainerShort._fresh_lower_high(frame, now_seconds=NOW.timestamp())
    assert (result is not None) is passes


def test_recent_lower_high_can_confirm_while_ten_hour_trend_still_rises():
    frame = make_lower_high_df()
    frame.loc[:29, "close"] = [100 + i for i in range(30)]
    frame["low"] = frame[["low", "close"]].min(axis=1) - 0.01
    pattern = TopGainerShort._fresh_lower_high(frame, now_seconds=NOW.timestamp())
    assert pattern is not None
    assert pattern["trend_slope_per_hour"] < 0


@pytest.mark.parametrize("closes", [[130, 130, 130], [120, 122, 123]])
def test_recent_lower_high_still_requires_declining_confirmation_closes(closes):
    frame = make_lower_high_df()
    frame.loc[37:39, "close"] = closes
    frame["low"] = frame[["low", "close"]].min(axis=1) - 0.01
    assert TopGainerShort._fresh_lower_high(frame, now_seconds=NOW.timestamp()) is None


@pytest.mark.asyncio
async def test_confirmed_lower_high_emits_protected_short_with_falling_cvd() -> None:
    context = make_context()
    del context.market_breadth_data
    del context.df_btc_15m

    await TopGainerShort(cast(Any, context)).signal(
        current_price=135.0,
        bb_high=95.0,
        bb_mid=92.0,
        bb_low=87.0,
    )

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert value.autotrade is True
    assert value.direction == "SHORT"
    assert value.bot_params.name == "top_gainer_short"
    assert value.bot_params.position == "short"
    assert value.bot_params.entry_mode == EntryMode.conditional_limit
    assert value.bot_params.entry_price == 135.0
    assert value.bot_params.entry_expires_at == (
        int(NOW.timestamp() * 1000) - 15 * 60000 + 3 * 60 * 60000
    )
    assert {"entry_mode", "entry_price"} <= value.bot_params.model_fields_set
    assert value.bot_params.stop_loss == 2.5
    assert value.bot_params.dynamic_trailing is False
    assert value.bot_params.dynamic_position_sizing is False
    assert value.bot_params.take_profit == 4.5
    assert value.bot_params.trailing is True
    assert value.bot_params.trailing_profit == 4.5
    assert value.bot_params.trailing_deviation == 2.5
    assert value.bot_params.recovery_params is None
    assert value.bot_params.recovery_params is None
    assert "recovery_params" in value.bot_params.model_fields_set
    assert indicators["entry_reason"] == "lower_high_breakdown"
    assert indicators["cvd_symbol"]["direction"] == "falling"
    assert indicators["cvd_aggregate"]["direction"] == "falling"
    assert indicators["top_gainer_watch_hours"] == 6.0
    assert indicators["current_top_gainer"] is True
    assert indicators["top_gainer_score_bonus"] == 2.0
    assert indicators["strong_gainer"] is True
    msg = context.telegram_notifier.dispatch_signal.call_args.args[0]
    assert (
        "Entry: conditional limit at 135.0; expires when the protection swing reaches three hours old"
        in msg
    )
    assert (
        "SHORT when a fresh lower high confirms for a symbol in the Falling top-10"
        in msg
    )
    assert indicators["lower_high_first_peak"] == 145.0
    assert indicators["lower_high_second_peak"] == 136.0
    assert indicators["price_crossings_six_hours"] == 0
    assert not any(key.startswith("weekly_") for key in indicators)
    assert indicators["stop_loss_source"] == "lower_high"
    assert indicators["lower_high_stop_buffer_pct"] == 2.0
    assert indicators["stop_loss_price_at_signal"] == 138.375
    assert indicators["protective_exit"] == "full_stop_loss"
    assert "no automatic reductions or increases" in msg
    assert "full-position stop on a confirmed 5m swing within 2.5% of entry" in msg
    assert value.score == 3.5
    context.regime_telegram_lines.assert_called_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(value)


@pytest.mark.asyncio
async def test_top_gainer_short_uses_full_autotrade_margin_without_risk_clamp():
    context = make_context(environment="staging")
    context.at_consumer.autotrade_settings.base_order_size = 10.0
    await TopGainerShort(cast(Any, context)).signal(135.0, 140.0, 132.0, 120.0)

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    params = value.bot_params
    assert params.fiat_order_size == 10.0
    assert params.stop_loss == 2.5
    assert params.dynamic_position_sizing is False
    assert params.take_profit == 4.5
    assert (
        "stop_risk_sizing"
        not in context.dispatch_signal_record.await_args.kwargs["indicators"]
    )
    msg = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert "Initial margin: 10.0 USDT" in msg
    context.finalize_signal_bot_params.assert_not_called()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "environment,autotrade_enabled",
    [
        ("staging", True),
        ("production", True),
        ("PRODUCTION", True),
        ("development", False),
    ],
)
async def test_signal_requests_autotrade_in_staging_and_production(
    environment: str, autotrade_enabled: bool
) -> None:
    context = make_context(environment=environment)

    await TopGainerShort(cast(Any, context)).signal(
        current_price=135.0,
        bb_high=95.0,
        bb_mid=92.0,
        bb_low=87.0,
    )

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    assert value.autotrade is autotrade_enabled
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(value)
    message = context.telegram_notifier.dispatch_signal.call_args.args[0]
    assert (
        "<a href='https://terminal.example.com/bots/futures/new/TESTUSDTM'>Dashboard trade</a>"
        in message
    )
    expected_status = "enabled" if autotrade_enabled else "disabled; notification only"
    assert f"Autotrade: {expected_status}" in message


@pytest.mark.asyncio
async def test_signal_uses_lower_high_stop_without_hourly_candles() -> None:
    context = make_context()

    await TopGainerShort(cast(Any, context)).signal(
        current_price=135.0,
        bb_high=92.0,
        bb_mid=90.0,
        bb_low=88.0,
    )

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert value.bot_params.stop_loss == 2.5
    assert indicators["stop_loss_source"] == "lower_high"
    assert indicators["stop_loss_price_at_signal"] == 138.375

    msg = context.telegram_notifier.dispatch_signal.call_args.args[0]
    assert "Initial stop: 138.375 (2.5%; 2.5% maximum)" in msg
    assert "Trailing fallback: arms after 4.5% profit with 2.5% deviation" in msg
    assert "Autotrade: enabled" in msg


@pytest.mark.asyncio
async def test_signal_requires_fresh_confirmed_lower_high() -> None:
    contexts = [
        make_context(symbol_df=make_no_lower_high_df()),
        make_context(
            symbol_df=make_lower_high_df(fresh=False).assign(
                open_time=lambda df: df.open_time - BAR_MS,
                close_time=lambda df: df.close_time - BAR_MS,
            )
        ),
    ]

    for context in contexts:
        await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)
        context.dispatch_signal_record.assert_not_awaited()
        context.at_consumer.process_autotrade_restrictions.assert_not_awaited()


@pytest.mark.asyncio
async def test_signal_uses_latest_completed_candle_for_lower_high() -> None:
    frame = make_context().df_15m.copy()
    live_open_time = int(frame["open_time"].iloc[-1]) + BAR_MS
    frame = pd.concat(
        [
            frame,
            pd.DataFrame(
                {
                    "high": [138.0],
                    "low": [122.0],
                    "close": [137.0],
                    "open_time": [live_open_time],
                    "close_time": [int(NOW.timestamp() * 1000) + BAR_MS],
                }
            ),
        ],
        ignore_index=True,
    )
    context = make_context(symbol_df=frame)

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert indicators["lower_high_confirmation_open_time"] == int(
        frame["open_time"].iloc[-2]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "gainers",
    [
        pytest.param([], id="missing"),
        pytest.param(make_top_gainers(symbol_rank=None), id="unranked"),
        pytest.param(make_top_gainers(symbol_rank=11), id="rank-eleven"),
        pytest.param(make_top_gainers(symbol_rank=12), id="rank-twelve"),
        pytest.param(
            make_top_gainers(
                recorded_at=NOW - timedelta(minutes=76), price_change_percent=23.0
            ),
            id="stale",
        ),
        pytest.param(
            make_top_gainers(recorded_at=NOW + timedelta(minutes=1)), id="future"
        ),
    ],
)
async def test_signal_emits_without_top_gainer_bonus_when_ranking_is_unavailable(
    gainers: list[GainersLosersSnapshot],
) -> None:
    context = make_context(gainers=gainers)

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    context.dispatch_signal_record.assert_awaited_once()
    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert value.score == 1.0
    assert indicators["current_top_gainer"] is False
    assert indicators["top_gainer_score_bonus"] == 0.0
    assert indicators["strong_gainer"] is False
    assert "top_gainer_rank" not in indicators
    msg = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert "Top-gainer context: no fresh top-10 membership" in msg
    assert "Top-gainer score bonus: +0.0" in msg
    assert "SHORT when a fresh lower high confirms" in msg
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(value)


@pytest.mark.asyncio
@pytest.mark.parametrize("symbol_rank", [1, 10])
async def test_signal_accepts_any_rank_in_top_gainers_snapshot(
    symbol_rank: int,
) -> None:
    context = make_context(symbol_rank=symbol_rank)

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert indicators["top_gainer_rank"] == symbol_rank


@pytest.mark.asyncio
async def test_current_top_gainer_scores_considerably_above_same_unranked_setup() -> (
    None
):
    ranked = make_context()
    unranked = make_context(gainers=make_top_gainers(symbol_rank=None))

    for context in (ranked, unranked):
        await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    ranked_signal = ranked.dispatch_signal_record.await_args.kwargs["value"]
    unranked_signal = unranked.dispatch_signal_record.await_args.kwargs["value"]
    assert ranked_signal.score - unranked_signal.score == 2.5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "snapshot_count",
    [1, 6, 7],
)
async def test_top_gainer_bonus_does_not_require_six_hour_watch(
    snapshot_count: int,
) -> None:
    context = make_context(gainers=make_top_gainers(snapshot_count=snapshot_count))

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert value.score == 3.5
    assert indicators["top_gainer_watch_hours"] == snapshot_count - 1
    assert indicators["top_gainer_score_bonus"] == 2.0
    msg = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert "Top-gainer score bonus: +2.0" in msg


@pytest.mark.asyncio
async def test_signal_emits_only_once_for_same_lower_high_confirmation() -> None:
    context = make_context()
    strategy = TopGainerShort(cast(Any, context))

    for _ in range(2):
        await strategy.signal(135.0, 95.0, 92.0, 87.0)

    context.dispatch_signal_record.assert_awaited_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()


@pytest.mark.asyncio
async def test_signal_tags_a_twenty_percent_gainer_as_high_priority() -> None:
    context = make_context(
        gainers=make_top_gainers(price_change_percent=23.0),
    )

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert indicators["strong_gainer"] is True
    assert indicators["top_gainer_watch_max_gain_24h_pct"] == 23.0
    assert value.score == 3.5


@pytest.mark.asyncio
@pytest.mark.parametrize("ranked", [False, True])
async def test_stretch_scores_price_history_without_inventing_missing_gainer_data(
    ranked: bool,
) -> None:
    context = make_context(
        gainers=make_top_gainers(price_change_percent=23.0) if ranked else []
    )
    context.df_1d = pd.DataFrame(
        {
            "open": [40.0] * 14,
            "high": [44.0] * 14,
            "close": [40.0] * 14,
            "close_time": [
                (NOW - timedelta(days=offset)).timestamp() * 1000
                for offset in range(8, 22)
            ],
        }
    )

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    # New high and extension still score without a ranking; record gain needs data.
    assert value.score == (5.0 if ranked else 2.0)
    msg = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert f"Stretch score: +{1.5 if ranked else 1.0}" in msg
    assert "weekly high above all prior daily highs: Yes" in msg
    assert (
        "record 24h gain: Yes (23.0%"
        if ranked
        else "record 24h gain: n/a (no fresh top-10 gain data)"
    ) in msg


@pytest.mark.asyncio
async def test_signal_ignores_non_futures_market() -> None:
    context = make_context(market_type=MarketType.SPOT)

    await TopGainerShort(cast(Any, context)).signal(135.0, 95.0, 92.0, 87.0)

    context.dispatch_signal_record.assert_not_awaited()


@pytest.mark.asyncio
async def test_signal_marks_emitted_even_when_autotrade_processing_raises() -> None:
    """The signal record may already be persisted by the time a later
    fallible step raises; the confirmation must still be marked emitted so
    the next tick doesn't see it as new and reprocess/duplicate it."""
    context = make_context()
    context.at_consumer.process_autotrade_restrictions = AsyncMock(
        side_effect=RuntimeError("boom")
    )
    strategy = TopGainerShort(cast(Any, context))

    with pytest.raises(RuntimeError):
        await strategy.signal(135.0, 95.0, 92.0, 87.0)

    await strategy.signal(135.0, 95.0, 92.0, 87.0)

    context.dispatch_signal_record.assert_awaited_once()


@pytest.mark.parametrize(
    ("closes", "expected"),
    [
        ([134.0] * 24, 0),
        ([134.0] * 12 + [136.0] * 12, 1),
        ([134.0] * 8 + [136.0] * 8 + [134.0] * 8, 2),
        ([134.0] * 6 + [136.0] * 6 + [134.0] * 6 + [136.0] * 6, 3),
        ([134.0, 136.0] * 12, 23),
        ([134.0, 135.0, 134.0, 135.0, 136.0, 135.0] * 4, 7),
        ([135.0] * 24, 0),
    ],
)
def test_crossings_count_side_changes_and_ignore_exact_touches(closes, expected):
    frame = make_lower_high_df()
    frame.loc[frame.index[-24:], "close"] = closes
    frame["high"] = frame["close"]
    frame["low"] = frame["close"]
    assert (
        price_crossings_six_hours(
            frame, 135.0, now_ms=NOW.timestamp() * 1000, interval_ms=BAR_MS
        )
        == expected
    )


@pytest.mark.parametrize(
    ("current_price", "prices", "expected_crossings"),
    [
        pytest.param(
            0.004248,
            [
                (0.004484, 0.004462, 0.004479),
                (0.004485, 0.00446, 0.00446),
                (0.004478, 0.004445, 0.004456),
                (0.004488, 0.00446, 0.004475),
                (0.004464, 0.004447, 0.004447),
                (0.004453, 0.004421, 0.004451),
                (0.004452, 0.004413, 0.004452),
                (0.004453, 0.004416, 0.004442),
                (0.004434, 0.004416, 0.004425),
                (0.004425, 0.004407, 0.004407),
                (0.004406, 0.004363, 0.004404),
                (0.004395, 0.004379, 0.004395),
                (0.004408, 0.004397, 0.004398),
                (0.004408, 0.004388, 0.004388),
                (0.004425, 0.004386, 0.004425),
                (0.004455, 0.004408, 0.004408),
                (0.004577, 0.004315, 0.004362),
                (0.004385, 0.004342, 0.004344),
                (0.004357, 0.004329, 0.004345),
                (0.004347, 0.004329, 0.00433),
                (0.00434, 0.004328, 0.004338),
                (0.004362, 0.004338, 0.004338),
                (0.004345, 0.004324, 0.004325),
                (0.004335, 0.00397, 0.00427),
            ],
            1,
            id="SOLVUSDTM-signal-195830",
        ),
        pytest.param(
            0.06515,
            [
                (0.06494, 0.06339, 0.06356),
                (0.06411, 0.06365, 0.06387),
                (0.06415, 0.06378, 0.0639),
                (0.06377, 0.06255, 0.06349),
                (0.06424, 0.06349, 0.06413),
                (0.06442, 0.06373, 0.06391),
                (0.0654, 0.06372, 0.0652),
                (0.06766, 0.06535, 0.06742),
                (0.06774, 0.06643, 0.06691),
                (0.06709, 0.06645, 0.0666),
                (0.06688, 0.06643, 0.06647),
                (0.06736, 0.06562, 0.06663),
                (0.06619, 0.06489, 0.06579),
                (0.06574, 0.06522, 0.06547),
                (0.06667, 0.06546, 0.06638),
                (0.06861, 0.06638, 0.06861),
                (0.06883, 0.06638, 0.06713),
                (0.06747, 0.06661, 0.06699),
                (0.06725, 0.06635, 0.06677),
                (0.06642, 0.06578, 0.06633),
                (0.06609, 0.06555, 0.06592),
                (0.06683, 0.06622, 0.06628),
                (0.06653, 0.06613, 0.06615),
                (0.06598, 0.06499, 0.06517),
            ],
            3,
            id="PHAUSDTM-signal-195828",
        ),
    ],
)
def test_staging_candle_ranges_include_wicks_at_entry(
    current_price, prices, expected_crossings
):
    # KuCoin's 24 completed 15m ranges and closes preceding the staging
    # signals on 2026-10-23. Rebase timestamps; preserve high, low, close.
    frame = make_lower_high_df().tail(24).copy()
    frame[["high", "low", "close"]] = prices
    moves = frame["close"].diff()
    assert (moves * moves.shift(1) < 0).sum() == 11

    crossings = price_crossings_six_hours(
        frame, current_price, now_ms=NOW.timestamp() * 1000, interval_ms=BAR_MS
    )

    assert crossings is not None
    assert crossings == expected_crossings
    # PHA now rejects at three; SOLV's single excursion still passes.
    assert (crossings >= CHOP_CROSSING_THRESHOLD) == (current_price == 0.06515)


@pytest.mark.asyncio
@pytest.mark.parametrize("crossings", [0, 1, 2, 3, 4])
async def test_chop_gate_penalizes_crossings_and_rejects_at_three(
    monkeypatch, crossings
):
    context = make_context()
    strategy = TopGainerShort(cast(Any, context))
    monkeypatch.setattr(
        "strategies.top_gainer_short.price_crossings_six_hours",
        lambda *args, **kwargs: crossings,
    )

    await strategy.signal(135.0, 140.0, 132.0, 120.0)

    if crossings >= 3:
        context.dispatch_signal_record.assert_not_awaited()
        context.telegram_notifier.dispatch_signal.assert_not_awaited()
        context.at_consumer.process_autotrade_restrictions.assert_not_awaited()
        assert context.strategy_cooldowns == {}
        return

    context.dispatch_signal_record.assert_awaited_once()
    context.telegram_notifier.dispatch_signal.assert_awaited_once()
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    value = context.dispatch_signal_record.await_args.kwargs["value"]
    expected_penalty = crossings * CHOP_CROSSING_SCORE_PENALTY
    assert indicators["price_crossings_six_hours"] == crossings
    assert indicators["chop_crossing_threshold"] == CHOP_CROSSING_THRESHOLD == 3
    assert indicators["chop_score_penalty"] == expected_penalty
    assert value.score == round(3.5 - expected_penalty, 4)
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()


@pytest.mark.asyncio
async def test_repeated_crossings_reject_a_real_confirmed_lower_high():
    context = make_context()
    context.df_15m = make_lower_high_df()
    strategy = TopGainerShort(cast(Any, context))
    assert (
        strategy._fresh_lower_high(strategy.ti.df_15m, now_seconds=NOW.timestamp())
        is not None
    )
    assert (
        price_crossings_six_hours(
            context.df_15m, 124.0, now_ms=NOW.timestamp() * 1000, interval_ms=BAR_MS
        )
        == 5
    )

    await strategy.signal(124.0, 140.0, 132.0, 120.0)

    context.dispatch_signal_record.assert_not_awaited()
    context.telegram_notifier.dispatch_signal.assert_not_awaited()
    context.at_consumer.process_autotrade_restrictions.assert_not_awaited()


@pytest.mark.parametrize(
    "invalid_history", ["short", "gap", "duplicate", "stale", "nan", "infinite", "zero"]
)
def test_chop_check_requires_complete_recent_valid_history(invalid_history):
    frame = make_lower_high_df()
    if invalid_history == "short":
        frame = frame.tail(23)
    elif invalid_history == "gap":
        frame = frame.drop(frame.index[-10])
    elif invalid_history == "duplicate":
        frame = pd.concat([frame, frame.tail(1)], ignore_index=True)
    elif invalid_history == "stale":
        frame["open_time"] -= BAR_MS
        frame["close_time"] -= BAR_MS
    else:
        frame.loc[frame.index[-10], "close"] = {
            "nan": float("nan"),
            "infinite": float("inf"),
            "zero": 0.0,
        }[invalid_history]
    assert (
        price_crossings_six_hours(
            frame, 135.0, now_ms=NOW.timestamp() * 1000, interval_ms=BAR_MS
        )
        is None
    )


def test_chop_check_ignores_old_and_forming_candles():
    frame = make_lower_high_df()
    frame.loc[frame.index[:-24], "close"] = [134.0, 136.0] * 8
    frame.loc[frame.index[-24:], "close"] = 134.0
    frame["high"] = frame["close"]
    frame["low"] = frame["close"]
    live_open = int(NOW.timestamp() * 1000) // BAR_MS * BAR_MS
    frame = pd.concat(
        [
            frame,
            pd.DataFrame(
                {
                    "open_time": [live_open],
                    "close_time": [live_open + BAR_MS - 1],
                    "high": [137.0],
                    "low": [133.0],
                    "close": [136.0],
                }
            ),
        ],
        ignore_index=True,
    )
    assert (
        price_crossings_six_hours(
            frame, 135.0, now_ms=NOW.timestamp() * 1000, interval_ms=BAR_MS
        )
        == 0
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "current_price", [136.0, 136.1, 0.0, float("nan"), float("inf")]
)
async def test_signal_rejects_reclaimed_lower_high_or_invalid_price(current_price):
    context = make_context()

    await TopGainerShort(cast(Any, context)).signal(current_price, 140.0, 132.0, 120.0)

    context.dispatch_signal_record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("current_price", [69.36, 69.1])
async def test_signal_rejects_stop_distance_outside_dynamic_sizing_range(
    monkeypatch, current_price
):
    context = make_context()
    monkeypatch.setattr(
        "strategies.top_gainer_short.price_crossings_six_hours",
        lambda *args, **kwargs: 0,
    )

    await TopGainerShort(cast(Any, context)).signal(current_price, 140.0, 132.0, 120.0)

    context.dispatch_signal_record.assert_not_awaited()
    context.at_consumer.process_autotrade_restrictions.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_recent_protection_blocks_entry_and_can_retry_same_signal(
    entry_protection,
):
    context = make_context()
    strategy = TopGainerShort(cast(Any, context))
    entry_protection.side_effect = None
    entry_protection.return_value = None
    await strategy.signal(135, 140, 132, 120)
    context.dispatch_signal_record.assert_not_awaited()
    context.at_consumer.process_autotrade_restrictions.assert_not_awaited()
    entry_protection.return_value = SwingProtection(
        1,
        int(NOW.timestamp() * 1000) - 180000,
        int(NOW.timestamp() * 1000) - 1,
        137.7,
        2.0,
        0.8,
    )
    await strategy.signal(135, 140, 132, 120)
    context.dispatch_signal_record.assert_awaited_once()
    assert (
        context.dispatch_signal_record.await_args.kwargs["value"].bot_params.stop_loss
        == 2.0
    )


@pytest.mark.parametrize(
    "score,expected_leverage",
    [
        (0.8, 1),
        (1.0, 1),
        (1.5, 2),
        (2.0, 2),
        (2.5, 3),
        (3.0, 3),
        (3.5, 4),
        (4.0, 4),
        (4.5, 5),
        (5.0, 5),
        (-1, 1),
        (6, 5),
    ],
)
def test_score_maps_possible_range_to_whole_futures_leverage(score, expected_leverage):
    assert TopGainerShort.MIN_SCORE == pytest.approx(0.8)
    assert TopGainerShort.MAX_SCORE == 5.0
    assert TopGainerShort.futures_leverage_for_score(score) == expected_leverage


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ranked,crossings,expected_score,expected_leverage",
    [
        (True, 0, 3.5, 4),
        (True, 1, 3.4, 3),
        (True, 2, 3.3, 3),
        (False, 2, 0.8, 1),
    ],
)
async def test_emitted_leverage_uses_final_score_after_crossing_penalty(
    monkeypatch,
    ranked,
    crossings,
    expected_score,
    expected_leverage,
):
    context = make_context(
        gainers=make_top_gainers(price_change_percent=23.0) if ranked else [],
    )
    monkeypatch.setattr(
        "strategies.top_gainer_short.price_crossings_six_hours",
        lambda *args, **kwargs: crossings,
    )

    await TopGainerShort(cast(Any, context)).signal(135.0, 140.0, 132.0, 120.0)

    value = context.dispatch_signal_record.await_args.kwargs["value"]
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    assert value.score == expected_score
    assert value.bot_params.futures_leverage == expected_leverage
    assert indicators["futures_leverage"] == expected_leverage
    assert indicators["futures_leverage_score_min"] == 0.8
    assert indicators["futures_leverage_score_max"] == 5.0
    message = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert f"Futures leverage: {expected_leverage}x" in message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "gain,qualifies", [(18.5, False), (20.0, False), (20.0001, True)]
)
async def test_top_gainer_bonus_requires_latest_gain_strictly_above_twenty_percent(
    gain, qualifies
):
    gainers = make_top_gainers(price_change_percent=30.0)
    gainers[0].top_gainers[3].price_change_percent = gain
    context = make_context(gainers=gainers)
    await TopGainerShort(cast(Any, context)).signal(135.0, 140.0, 132.0, 120.0)
    indicators = context.dispatch_signal_record.await_args.kwargs["indicators"]
    value = context.dispatch_signal_record.await_args.kwargs["value"]
    assert indicators["current_top_gainer"] is qualifies
    assert indicators["top_gainer_score_bonus"] == (2.0 if qualifies else 0.0)
    assert value.score == (3.5 if qualifies else 1.0)


@pytest.mark.asyncio
async def test_strategy_uses_refined_swing_distance_and_keeps_profit_trigger(
    entry_protection,
):
    entry_protection.side_effect = None
    entry_protection.return_value = SwingProtection(
        1,
        int(NOW.timestamp() * 1000) - 180000,
        int(NOW.timestamp() * 1000) - 1,
        137.7,
        2.0,
        0.8,
    )
    context = make_context()
    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)
    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["value"].bot_params.stop_loss == 2.0
    assert signal["value"].bot_params.trailing_deviation == 2.0
    assert signal["value"].bot_params.trailing_profit == 4.5
    assert signal["indicators"]["protection_interval_minutes"] == 1
    assert signal["indicators"]["stop_loss_price_at_signal"] == 137.7


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "symbol_values,market_values",
    [
        ([5, 4, 3, 2, 1, 0], [5, 4, 3, 2, 1, 0]),
        ([1000, 850, 900, 700, 600, 500], [500, 400, 450, 300, 200, 100]),
    ],
)
async def test_falling_symbol_and_market_cvd_allow_signal_with_evidence(
    symbol_values, market_values
):
    baseline_context = make_context()
    await TopGainerShort(cast(Any, baseline_context)).signal(135, 140, 132, 120)
    baseline = baseline_context.dispatch_signal_record.await_args.kwargs["value"]
    context = make_context()
    context.binbot_api.get_cvd_symbol.return_value = cvd_snapshot(
        symbol_values, now=NOW
    )
    context.binbot_api.get_cvd_aggregate.return_value = cvd_snapshot(
        market_values, now=NOW, interval_seconds=900
    )
    strategy = TopGainerShort(cast(Any, context))

    await strategy.signal(135, 140, 132, 120)

    signal = context.dispatch_signal_record.await_args.kwargs
    symbol, market = (
        signal["indicators"]["cvd_symbol"],
        signal["indicators"]["cvd_aggregate"],
    )
    assert symbol["direction"] == "falling"
    assert market["direction"] == "falling"
    assert symbol["slope_usdt_per_minute"] < 0
    assert market["slope_usdt_per_minute"] < 0
    assert symbol["pearson_r"] <= -0.70
    assert market["pearson_r"] <= -0.70
    assert symbol["interval_seconds"] == 60
    assert market["interval_seconds"] == 900
    assert signal["value"].score == baseline.score
    assert signal["value"].autotrade == baseline.autotrade
    generated_defaults = {"created_at", "updated_at", "entry_expires_at"}
    assert signal["value"].bot_params.model_dump(
        exclude=generated_defaults
    ) == baseline.bot_params.model_dump(exclude=generated_defaults)
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(
        signal["value"]
    )
    context.binbot_api.get_cvd_symbol.assert_awaited_once_with("TESTUSDTM", limit=15)
    context.binbot_api.get_cvd_aggregate.assert_awaited_once_with(limit=15)
    message = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert "Symbol CVD: falling" in message
    assert "Market CVD: falling" in message
    assert f"slope {symbol['slope_usdt_per_minute']:+.2f} USDT/min" in message
    assert f"Pearson r {market['pearson_r']:+.3f}" in message


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["get_cvd_symbol", "get_cvd_aggregate"])
async def test_failed_cvd_reduces_score_and_leverage_but_still_emits(endpoint):
    context = make_context()
    getattr(context.binbot_api, endpoint).side_effect = RuntimeError("API unavailable")

    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)

    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["value"].score == 2.5
    assert signal["value"].bot_params.futures_leverage == 3
    assert signal["indicators"]["soft_score_penalty"] == 1.0
    evidence = "cvd_aggregate" if endpoint == "get_cvd_aggregate" else "cvd_symbol"
    assert signal["indicators"][evidence]["reason"] == "request_failed"
    context.telegram_notifier.dispatch_signal.assert_awaited_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once_with(
        signal["value"]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("aggregate", [False, True], ids=["symbol", "market"])
@pytest.mark.parametrize(
    "values",
    [
        pytest.param([0, 1, 2, 3, 4, 5], id="rising"),
        pytest.param([0] * 6, id="flat"),
        pytest.param([0, 0, 0, 0, 0, -1], id="negative_slope_weak_pearson"),
        pytest.param([], id="missing"),
        pytest.param([3, 2, 1, 0], id="insufficient_coverage"),
    ],
)
async def test_non_falling_cvd_is_a_score_penalty(aggregate, values):
    context = make_context()
    snapshot = cvd_snapshot(values, now=NOW, interval_seconds=900 if aggregate else 60)
    endpoint = "get_cvd_aggregate" if aggregate else "get_cvd_symbol"
    getattr(context.binbot_api, endpoint).return_value = snapshot

    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)

    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["value"].score == 2.5
    assert signal["value"].bot_params.futures_leverage == 3
    assert signal["indicators"]["cvd_aggregate_score_penalty"] == float(aggregate)
    assert signal["indicators"]["cvd_symbol_score_penalty"] == float(not aggregate)
    context.telegram_notifier.dispatch_signal.assert_awaited_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["get_cvd_symbol", "get_cvd_aggregate"])
async def test_stale_cvd_emits_once_with_penalty_and_consumes_the_setup(endpoint):
    context = make_context()
    snapshot = getattr(context.binbot_api, endpoint).return_value
    snapshot.stale = True
    strategy = TopGainerShort(cast(Any, context))

    await strategy.signal(135, 140, 132, 120)
    snapshot.stale = False
    await strategy.signal(135, 140, 132, 120)

    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["value"].score == 2.5
    assert signal["indicators"]["soft_score_penalty"] == 1.0
    context.dispatch_signal_record.assert_awaited_once()
    context.telegram_notifier.dispatch_signal.assert_awaited_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()
    assert (TopGainerShort.ALGO, context.symbol) in context.strategy_cooldowns


@pytest.mark.asyncio
async def test_cvd_rejects_a_response_for_another_contract():
    context = make_context()
    context.binbot_api.get_cvd_symbol.return_value.symbol = "OTHERUSDTM"
    result = await TopGainerShort(cast(Any, context)).assess_cvd_direction()
    assert result.direction == "unavailable"
    assert result.reason == "symbol_mismatch"


@pytest.mark.asyncio
async def test_cvd_does_not_swallow_strategy_cancellation():
    context = make_context()
    context.binbot_api.get_cvd_symbol.side_effect = CancelledError
    with pytest.raises(CancelledError):
        await TopGainerShort(cast(Any, context)).assess_cvd_direction()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    ["insufficient_bid_depth", "order_book_unavailable", "order_book_stale_or_future"],
)
async def test_failed_liquidity_still_checks_cvd_and_emits_at_lower_leverage(reason):
    context = make_context()
    context.assess_futures_liquidity.return_value = LiquidityAssessment(False, reason)

    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)

    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["value"].score == 2.5
    assert signal["value"].bot_params.futures_leverage == 3
    assert signal["indicators"]["order_book_liquidity"]["reason"] == reason
    assert signal["indicators"]["liquidity_score_penalty"] == 1.0
    assert signal["indicators"]["liquidity_assessed_notional"] == 24.0
    context.assess_futures_liquidity.assert_awaited_once_with(24.0)
    context.binbot_api.get_cvd_symbol.assert_awaited_once()
    context.binbot_api.get_cvd_aggregate.assert_awaited_once()
    context.telegram_notifier.dispatch_signal.assert_awaited_once()
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()
    message = context.telegram_notifier.dispatch_signal.await_args.args[0]
    assert "Soft score penalties: liquidity 1.0" in message
    assert reason in message


@pytest.mark.asyncio
async def test_soft_penalties_stack_and_floor_score_at_minimum_leverage():
    context = make_context()
    context.assess_futures_liquidity.return_value = LiquidityAssessment(
        False, "spread_too_wide"
    )
    context.binbot_api.get_cvd_symbol.return_value.stale = True
    context.binbot_api.get_cvd_aggregate.return_value.stale = True
    await TopGainerShort(cast(Any, context)).signal(135, 140, 132, 120)
    signal = context.dispatch_signal_record.await_args.kwargs
    assert signal["indicators"]["score_before_soft_penalties"] == 3.5
    assert signal["indicators"]["soft_score_penalty"] == 3.0
    assert signal["value"].score == pytest.approx(0.8)
    assert signal["value"].bot_params.futures_leverage == 1
    assert signal["indicators"]["futures_leverage"] == 1
    context.at_consumer.process_autotrade_restrictions.assert_awaited_once()


@pytest.mark.asyncio
async def test_worker_calculations_preserve_signal_and_keep_dispatch_on_event_loop(
    monkeypatch,
):
    baseline_context = make_context()
    await TopGainerShort(cast(Any, baseline_context)).signal(135, 140, 132, 120)
    baseline = baseline_context.dispatch_signal_record.await_args.kwargs

    context = make_context()
    pool = CalculationPool(workers=2)
    context.calculation_pool = pool
    strategy = TopGainerShort(cast(Any, context))
    lower_high_calculation = strategy._fresh_lower_high
    stretch_calculation = strategy._stretch_context
    worker_threads: list[int] = []
    dispatch_threads: list[int] = []
    frames: list[pd.DataFrame] = []
    evaluation_times: list[float] = []

    def calculate_lower_high(frame, *, now_seconds):
        worker_threads.append(get_ident())
        evaluation_times.append(now_seconds)
        assert frame is not context.df_15m
        frames.append(frame)
        return lower_high_calculation(frame, now_seconds=now_seconds)

    def calculate_crossings(frame, current_price, *, now_ms, interval_ms):
        worker_threads.append(get_ident())
        evaluation_times.append(now_ms / 1000)
        assert frame is not context.df_15m
        assert frame is not frames[0]
        return price_crossings_six_hours(
            frame, current_price, now_ms=now_ms, interval_ms=interval_ms
        )

    def calculate_stretch(frame, max_gain, resistance, *, now_seconds):
        worker_threads.append(get_ident())
        evaluation_times.append(now_seconds)
        return stretch_calculation(frame, max_gain, resistance, now_seconds=now_seconds)

    def dispatch(*args, **kwargs):  # noqa: ARG001
        dispatch_threads.append(get_ident())

    monkeypatch.setattr(strategy, "_fresh_lower_high", calculate_lower_high)
    monkeypatch.setattr(strategy, "_stretch_context", calculate_stretch)
    monkeypatch.setattr(
        "strategies.top_gainer_short.price_crossings_six_hours", calculate_crossings
    )
    context.dispatch_signal_record.side_effect = dispatch
    context.telegram_notifier.dispatch_signal.side_effect = dispatch
    context.at_consumer.process_autotrade_restrictions.side_effect = dispatch
    try:
        await strategy.signal(135, 140, 132, 120)
    finally:
        pool.close()

    assert len(worker_threads) == 3
    assert 1 <= len(set(worker_threads)) <= 2
    assert get_ident() not in worker_threads
    assert dispatch_threads == [get_ident()] * 3
    assert evaluation_times == [NOW.timestamp()] * 3
    actual = context.dispatch_signal_record.await_args.kwargs
    generated_fields = {
        "date": True,
        "bot_params": {"created_at", "updated_at", "entry_expires_at"},
    }
    assert actual["value"].model_dump(exclude=generated_fields) == baseline[
        "value"
    ].model_dump(exclude=generated_fields)
    for value in (actual["value"], baseline["value"]):
        assert (
            value.bot_params.entry_expires_at - value.bot_params.created_at
            == (3 * 60 - 15) * 60 * 1000
        )
    assert actual["indicators"] == baseline["indicators"]
    assert context.strategy_cooldowns == baseline_context.strategy_cooldowns
    assert (
        context.telegram_notifier.dispatch_signal.await_args
        == baseline_context.telegram_notifier.dispatch_signal.await_args
    )
