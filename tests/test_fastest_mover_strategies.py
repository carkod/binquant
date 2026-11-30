import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    ExchangeId,
    FastestMoverEntry,
    FastestMoversSnapshot,
    MarketType,
    GainerLoserEntry,
    GainersLosersSnapshot,
    SymbolModel,
)

from producers.context_evaluator import ContextEvaluator
from notifiers.telegram_signal_notifier import TelegramSignalNotifier
from strategies.moonshot import Moonshot
from strategies.skyfall import Skyfall
from tests.test_lower_high_pattern import make_lower_high_df

SNAPSHOT_AT = datetime(2026, 11, 30, 12, tzinfo=UTC)
ARGS = {"current_price": 100.0, "bb_high": 110.0, "bb_mid": 100.0, "bb_low": 90.0}


def snapshot(at=SNAPSHOT_AT, rising=(), falling=()):
    def entries(symbols, sign):
        return [
            FastestMoverEntry(
                symbol=symbol,
                price_change_1h_percent=sign * 5,
                price_change_3h_percent=sign * 5,
                price_change_percent=0,
                last_price=100,
                turnover_24h=100000,
            )
            for symbol in symbols
        ]

    return FastestMoversSnapshot(
        source="kucoin_futures",
        recorded_at=at,
        comparison_at=at - timedelta(hours=1),
        gainers=entries(rising, 1),
        losers=entries(falling, -1),
    )


def pattern_candles(side="rising", at=SNAPSHOT_AT):
    frame = make_lower_high_df()
    frame["open_time"] = [
        int(at.timestamp() * 1000) - (len(frame) - i) * 900_000
        for i in range(len(frame))
    ]
    frame["close_time"] = frame["open_time"] + 900_000 - 1
    if side == "rising":
        frame["high"], frame["low"] = 200 - frame["low"], 200 - frame["high"]
        frame["close"] = 200 - frame["close"]
    return frame


def leader_ranking(at=SNAPSHOT_AT, gainers=(), losers=(), source="kucoin_futures"):
    return GainersLosersSnapshot(
        source=source,
        recorded_at=at.isoformat(),
        top_gainers=[
            GainerLoserEntry(symbol=s, price_change_percent=10) for s in gainers
        ],
        top_losers=[
            GainerLoserEntry(symbol=s, price_change_percent=-10) for s in losers
        ],
    )


def context(side="rising", environment="production") -> Any:
    return SimpleNamespace(
        strategy_type=Moonshot if side == "rising" else Skyfall,
        df_15m=pattern_candles(side),
        gainers_losers_series=[leader_ranking()],
        calculation_pool=SimpleNamespace(
            calculate=AsyncMock(
                side_effect=lambda operation, *args, **kwargs: operation(
                    *args, **kwargs
                )
            )
        ),
        symbol="SOLUSDTM",
        exchange=ExchangeId.KUCOIN,
        market_type=MarketType.FUTURES,
        config=SimpleNamespace(
            env=environment, frontend_domain="https://terminal.example.com/"
        ),
        current_symbol_data=SymbolModel(
            id="SOLUSDTM",
            exchange_id=ExchangeId.KUCOIN,
            quote_asset="USDT",
            futures_leverage=3,
        ),
        fastest_movers=snapshot(**{side: ("SOLUSDTM",)}),
        previous_fastest_movers=snapshot(SNAPSHOT_AT - timedelta(minutes=15)),
        strategy_cooldowns={},
        at_consumer=SimpleNamespace(
            autotrade_settings=AutotradeSettingsSchema(
                autotrade=True, base_order_size=15
            ),
            process_autotrade_restrictions=AsyncMock(),
        ),
        telegram_notifier=SimpleNamespace(dispatch_signal=AsyncMock(return_value=True)),
        dispatch_signal_record=AsyncMock(),
    )


def strategy(ctx):
    return ctx.strategy_type(cast(ContextEvaluator, ctx))


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    clock = {"now": SNAPSHOT_AT + timedelta(minutes=2)}
    monkeypatch.setattr(
        "shared.fastest_mover_strategy.time", lambda: clock["now"].timestamp()
    )
    monkeypatch.setattr(
        "shared.lower_high_pattern.time", lambda: clock["now"].timestamp()
    )
    return clock


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_shared_telegram_delivery_respects_the_global_toggle(
    enabled, monkeypatch
):
    ctx = context()
    notifier = TelegramSignalNotifier(is_enabled=enabled)
    send = AsyncMock(return_value=True)
    monkeypatch.setattr(notifier.delivery, "send", send)
    ctx.telegram_notifier = notifier
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_awaited_once()
    assert send.await_count == int(enabled)
    if enabled:
        call = send.await_args
        assert call is not None
        assert "#moonshot algorithm" in call.args[0]
        assert "https://www.kucoin.com/trade/futures/SOLUSDTM" in call.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["development", "staging", "production"])
@pytest.mark.parametrize("side,direction", [("rising", "LONG"), ("falling", "SHORT")])
async def test_new_members_persist_observations_with_autotrade_disabled(
    side, direction, environment
):
    ctx = context(side, environment)
    await strategy(ctx).signal(**ARGS)

    ctx.dispatch_signal_record.assert_awaited_once()
    value = ctx.dispatch_signal_record.await_args.kwargs["value"]
    assert value.autotrade is False
    assert value.direction == direction
    assert value.bot_params.name == ctx.strategy_type.ALGO
    assert value.bot_params.futures_leverage == 3
    assert value.bot_params.fiat_order_size == 15
    assert value.score == 5
    assert value.bb_spreads.bb_high == 110
    ctx.at_consumer.process_autotrade_restrictions.assert_not_awaited()
    ctx.telegram_notifier.dispatch_signal.assert_awaited_once()
    message = ctx.telegram_notifier.dispatch_signal.await_args.args[0]
    assert f"Action: {direction} OBSERVATION" in message
    assert "https://www.kucoin.com/trade/futures/SOLUSDTM" in message
    assert "https://terminal.example.com/bots/futures/new/SOLUSDTM" in message
    assert "Autotrade: disabled, notification only" in message
    indicators = ctx.dispatch_signal_record.await_args.kwargs["indicators"]
    assert indicators["snapshot_recorded_at"] == SNAPSHOT_AT.isoformat()
    assert indicators["score_source"] == "absolute_1h_price_change_percent"
    assert indicators["price_structure"] == (
        "higher_low" if side == "rising" else "lower_high"
    )
    assert (
        indicators["pattern"]["trend_slope_per_hour"] * (1 if side == "rising" else -1)
        > 0
    )


@pytest.mark.asyncio
async def test_rank_changes_inside_top_five_do_not_emit():
    ctx = context()
    ctx.previous_fastest_movers = snapshot(
        SNAPSHOT_AT - timedelta(minutes=15), rising=("OTHER", "SOLUSDTM")
    )
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()
    ctx.telegram_notifier.dispatch_signal.assert_not_awaited()


@pytest.mark.asyncio
async def test_promotion_from_sixth_to_fifth_is_new_membership():
    ctx = context()
    ctx.previous_fastest_movers = snapshot(
        SNAPSHOT_AT - timedelta(minutes=15),
        rising=("A", "B", "C", "D", "E", "SOLUSDTM"),
    )
    ctx.fastest_movers = snapshot(rising=("A", "B", "C", "D", "SOLUSDTM", "E"))
    await strategy(ctx).signal(**ARGS)
    indicators = ctx.dispatch_signal_record.await_args.kwargs["indicators"]
    assert indicators["fastest_mover_rank"] == 5


@pytest.mark.asyncio
async def test_sixth_rank_does_not_emit():
    ctx = context()
    ctx.fastest_movers = snapshot(rising=("A", "B", "C", "D", "E", "SOLUSDTM"))
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("side,sign", [("rising", 1), ("falling", -1)])
@pytest.mark.parametrize(
    "change,expected",
    [
        (None, False),
        (float("nan"), False),
        (-4, False),
        (2.9999, False),
        (3, False),
        (3.0001, True),
        (3.1, True),
    ],
)
async def test_three_hour_move_must_align_and_exceed_three_percent(
    side, sign, change, expected
):
    ctx = context(side)
    movers = (
        ctx.fastest_movers.gainers if side == "rising" else ctx.fastest_movers.losers
    )
    movers[0].price_change_3h_percent = change * sign if change is not None else None
    await strategy(ctx).signal(**ARGS)
    assert ctx.dispatch_signal_record.await_count == int(expected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "age", [timedelta(minutes=15), timedelta(minutes=16), timedelta(seconds=-1)]
)
async def test_expired_or_future_rankings_do_not_emit(age, clock):
    clock["now"] = SNAPSHOT_AT + age
    ctx = context()
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid",
    [
        "first_snapshot",
        "missing_hour",
        "gap",
        "out_of_order",
        "invalid_hour",
        "wrong_source",
        "spot",
        "binance",
    ],
)
async def test_only_complete_continuous_kucoin_futures_rankings_emit(invalid):
    ctx = context()
    if invalid == "first_snapshot":
        ctx.previous_fastest_movers = None
    elif invalid == "missing_hour":
        ctx.fastest_movers.comparison_at = None
    elif invalid == "gap":
        ctx.previous_fastest_movers = snapshot(SNAPSHOT_AT - timedelta(hours=1))
    elif invalid == "out_of_order":
        ctx.previous_fastest_movers = snapshot(SNAPSHOT_AT)
    elif invalid == "invalid_hour":
        ctx.fastest_movers.comparison_at = SNAPSHOT_AT - timedelta(minutes=30)
    elif invalid == "wrong_source":
        ctx.fastest_movers.source = "binance"
    elif invalid == "spot":
        ctx.market_type = MarketType.SPOT
    else:
        ctx.exchange = ExchangeId.BINANCE
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()


@pytest.mark.asyncio
async def test_same_snapshot_emits_once_across_evaluator_instances():
    ctx = context()
    await strategy(ctx).signal(**ARGS)
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_awaited_once()
    ctx.telegram_notifier.dispatch_signal.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_telegram_delivery_does_not_duplicate_the_signal():
    ctx = context()
    ctx.telegram_notifier.dispatch_signal.side_effect = RuntimeError("unavailable")
    with pytest.raises(RuntimeError, match="unavailable"):
        await strategy(ctx).signal(**ARGS)
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_awaited_once()
    ctx.telegram_notifier.dispatch_signal.assert_awaited_once()


@pytest.mark.asyncio
async def test_expiry_during_persistence_skips_telegram(clock):
    ctx = context()

    async def persist(**_kwargs):
        clock["now"] = SNAPSHOT_AT + timedelta(minutes=15)

    ctx.dispatch_signal_record.side_effect = persist
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_awaited_once()
    ctx.telegram_notifier.dispatch_signal.assert_not_awaited()


@pytest.mark.asyncio
async def test_exit_reentry_and_side_changes_can_emit_again(clock):
    ctx = context()
    await strategy(ctx).signal(**ARGS)
    outside = snapshot(SNAPSHOT_AT + timedelta(minutes=15))
    ctx.previous_fastest_movers = outside
    ctx.fastest_movers = snapshot(
        SNAPSHOT_AT + timedelta(minutes=30), rising=("SOLUSDTM",)
    )
    clock["now"] = SNAPSHOT_AT + timedelta(minutes=32)
    ctx.df_15m = pattern_candles(at=ctx.fastest_movers.recorded_at)
    await strategy(ctx).signal(**ARGS)
    ctx.previous_fastest_movers = ctx.fastest_movers
    ctx.fastest_movers = snapshot(
        SNAPSHOT_AT + timedelta(minutes=45), falling=("SOLUSDTM",)
    )
    clock["now"] = SNAPSHOT_AT + timedelta(minutes=47)
    ctx.strategy_type = Skyfall
    ctx.df_15m = pattern_candles("falling", ctx.fastest_movers.recorded_at)
    await strategy(ctx).signal(**ARGS)
    assert ctx.dispatch_signal_record.await_count == 3
    assert ctx.dispatch_signal_record.await_args.kwargs["value"].direction == "SHORT"


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["rising", "falling"])
@pytest.mark.parametrize("corresponding_list", [True, False])
async def test_only_membership_in_the_corresponding_leaderboard_blocks_entry(
    side, corresponding_list
):
    ctx = context(side)
    # Exclusion covers the entire list, including positions outside the top five.
    leaders = ("A", "B", "C", "D", "E", "SOLUSDTM")
    use_gainers = (side == "rising") == corresponding_list
    ctx.gainers_losers_series = [
        leader_ranking(
            gainers=leaders if use_gainers else (),
            losers=() if use_gainers else leaders,
        )
    ]
    await strategy(ctx).signal(**ARGS)
    assert ctx.dispatch_signal_record.await_count == int(not corresponding_list)
    assert ctx.calculation_pool.calculate.await_count == int(not corresponding_list)


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["rising", "falling"])
@pytest.mark.parametrize("listed_in_latest", [True, False])
async def test_exclusion_uses_latest_source_ranking_regardless_of_input_order(
    side, listed_in_latest
):
    ctx = context(side)
    key = "gainers" if side == "rising" else "losers"
    latest = leader_ranking(**{key: ("SOLUSDTM",) if listed_in_latest else ()})
    old = leader_ranking(
        SNAPSHOT_AT - timedelta(hours=1),
        **{key: () if listed_in_latest else ("SOLUSDTM",)},
    )
    wrong_source = leader_ranking(SNAPSHOT_AT + timedelta(minutes=1), source="binance")
    ctx.gainers_losers_series = [latest, wrong_source, old]
    await strategy(ctx).signal(**ARGS)
    assert ctx.dispatch_signal_record.await_count == int(not listed_in_latest)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid", ["missing", "stale", "future", "invalid_timestamp", "wrong_source"]
)
async def test_leader_exclusion_requires_a_fresh_usable_ranking(invalid):
    ctx = context()
    if invalid == "missing":
        ctx.gainers_losers_series = []
    elif invalid == "stale":
        ctx.gainers_losers_series = [
            leader_ranking(SNAPSHOT_AT - timedelta(minutes=75))
        ]
    elif invalid == "future":
        ctx.gainers_losers_series = [leader_ranking(SNAPSHOT_AT + timedelta(minutes=3))]
    elif invalid == "invalid_timestamp":
        ctx.gainers_losers_series[0].recorded_at = "invalid"
    else:
        ctx.gainers_losers_series[0].source = "binance"
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()
    ctx.calculation_pool.calculate.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["rising", "falling"])
@pytest.mark.parametrize(
    "invalid", ["opposite_structure", "insufficient_history", "unfinished"]
)
async def test_rejected_structure_can_become_eligible_within_the_same_snapshot(
    side, invalid
):
    ctx = context(side)
    if invalid == "opposite_structure":
        ctx.df_15m = pattern_candles("falling" if side == "rising" else "rising")
    elif invalid == "insufficient_history":
        ctx.df_15m = ctx.df_15m.iloc[-10:]
    else:
        ctx.df_15m["close_time"] += 24 * 60 * 60 * 1000
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()
    assert not ctx.strategy_cooldowns
    ctx.df_15m = pattern_candles(side)
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_awaited_once()


@pytest.mark.asyncio
async def test_expiry_during_pattern_detection_skips_observation_and_delivery(clock):
    ctx = context()

    def calculate(operation, *args):
        result = operation(*args)
        clock["now"] = SNAPSHOT_AT + timedelta(minutes=15)
        return result

    ctx.calculation_pool.calculate.side_effect = calculate
    await strategy(ctx).signal(**ARGS)
    ctx.dispatch_signal_record.assert_not_awaited()
    ctx.telegram_notifier.dispatch_signal.assert_not_awaited()


@pytest.mark.asyncio
async def test_concurrent_evaluations_claim_a_new_membership_once():
    ctx = context()
    ready = asyncio.Event()
    calculations = 0

    async def calculate(operation, *args):
        nonlocal calculations
        calculations += 1
        if calculations == 2:
            ready.set()
        await ready.wait()
        return operation(*args)

    ctx.calculation_pool.calculate.side_effect = calculate
    await asyncio.gather(strategy(ctx).signal(**ARGS), strategy(ctx).signal(**ARGS))
    ctx.dispatch_signal_record.assert_awaited_once()
    ctx.telegram_notifier.dispatch_signal.assert_awaited_once()
