import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from time import sleep
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from aiohttp import ClientConnectionError
import pytest
from pybinbot import (
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    MarketBreadthSeries,
    Position,
    BotBase,
)
from pydantic import ValidationError
from telegram.error import TimedOut

from agent.entry import worker
from agent.entry.decisions import EntryDecision
from agent.entry.proposals import EntryProposal, gate_description
from agent.entry.rules import (
    PRICE_ACTION_PENALTY,
    SPIKE_FADE_PCT,
    entry_breadth,
    entry_confirmation,
    entry_eligibility_deadline,
    entry_leverage_for_score,
    entry_structure,
    flow_liquidity_quality,
    leaderboard_score_adjustment,
    market_trend_score_adjustment,
    momentum_matches_any_timeframe,
    price_action_quality,
    ranked_candidates,
    trend_quality,
    weekly_report_score_adjustment,
)
from agent.shared.context import build_market_context, short_momentum
from agent.api.exceptions import ProductionApiError
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import market_snapshot, mock_production
from tests.test_lower_high_pattern import make_lower_high_df

NOW = datetime(2026, 12, 2, 12, tzinfo=UTC)
STAMP = NOW.timestamp()
SYMBOL = "SOLUSDTM"


@pytest.fixture(autouse=True)
def entry_proposal_clock(monkeypatch):
    monkeypatch.setattr("agent.entry.proposals.time", lambda: worker.time())


def mock_entry_parameters(api):
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.entry_parameters.side_effect = (
        lambda symbol, position, entry, invalidation, **protection: BotBase(
            pair=symbol,
            market_type="FUTURES",
            position=position,
            entry_price=entry,
            fiat="USDT",
            quote_asset="USDT",
            fiat_order_size=10,
            futures_leverage=protection.get("futures_leverage", 2),
            stop_loss=abs(entry - invalidation) / entry * 100,
            trailing=True,
            trailing_profit=protection["trailing_profit"],
            trailing_deviation=protection["trailing_deviation"],
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("available", [0, 9.99, None])
async def test_unfunded_preparation_skips_market_analysis_and_removes_old_evidence(
    tmp_path, monkeypatch, available
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    api = Mock()
    api.entry_required_margin.return_value = 10
    current = snapshot(falling=(SYMBOL,))
    api.client.get_fastest_movers = AsyncMock(return_value=current)
    if available is None:
        api.available_funds.side_effect = ProductionApiError("Unavailable")
    else:
        api.available_funds.return_value = available
    store = WorkflowStore(tmp_path / "entry.sqlite3")
    path = worker.evidence_path(SYMBOL)
    path.write_text("stale actionable evidence")

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "held"
    assert "funds" in result[0]["reason"]
    assert not path.exists()
    api.market_snapshot.assert_not_called()
    api.client.get_fastest_movers.assert_awaited_once_with(limit=10)
    assert store.observe(snapshot(NOW + timedelta(minutes=15))) == current
    api.client.get_market_breadth.assert_not_called()
    api.client.get_gainers_losers_series.assert_not_called()
    api.client.get_symbols.assert_not_called()


@pytest.mark.asyncio
async def test_rankings_stay_continuous_across_unfunded_cycles_and_restart(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    clock = [STAMP]
    monkeypatch.setattr(worker, "time", lambda: clock[0])
    monkeypatch.setattr("agent.shared.store.time", lambda: clock[0])
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 0
    api.client.get_fastest_movers = AsyncMock()
    database = tmp_path / "entry.sqlite3"
    for minutes in range(0, 61, 15):
        at = NOW + timedelta(minutes=minutes)
        clock[0] = at.timestamp()
        latest = snapshot(at, falling=(SYMBOL,))
        api.client.get_fastest_movers.return_value = latest
        result = await worker.prepare_entries(api, WorkflowStore(database))
        assert result[0]["status"] == "held"
        assert "funds" in result[0]["reason"]
    api.market_snapshot.assert_not_called()
    api.client.get_market_breadth.assert_not_called()

    at = NOW + timedelta(minutes=75)
    clock[0] = at.timestamp()
    api.available_funds.return_value = 10
    api.client.get_fastest_movers.return_value = snapshot(at, falling=(SYMBOL,))
    api.client.get_market_breadth = AsyncMock(
        return_value=MarketBreadthSeries.model_validate(breadth(at=at))
    )
    api.client.get_gainers_losers_series = AsyncMock(
        return_value=[GainersLosersSnapshot.model_validate(leader(at=at))]
    )
    api.client.get_symbols.return_value = [SimpleNamespace(id=SYMBOL)]
    api.active_futures_bots.return_value = [SimpleNamespace(pair=SYMBOL)]
    rank = Mock(wraps=worker.ranked_candidates)
    monkeypatch.setattr(worker, "ranked_candidates", rank)

    result = await worker.prepare_entries(api, WorkflowStore(database))

    assert rank.call_args.args[1] == latest
    assert result[0]["symbol"] == SYMBOL
    assert result[0]["reason"] == ["An active futures bot already uses this symbol"]


@pytest.mark.asyncio
async def test_stalled_weekly_report_still_lets_preparation_select_candidates(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr(worker, "WEEKLY_REPORT_DEADLINE_SECONDS", 0.05)
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.client.get_fastest_movers = AsyncMock(return_value=snapshot(falling=(SYMBOL,)))
    api.client.get_market_breadth = AsyncMock(
        return_value=MarketBreadthSeries.model_validate(breadth())
    )
    api.client.get_gainers_losers_series = AsyncMock(
        return_value=[GainersLosersSnapshot.model_validate(leader())]
    )
    api.client.get_symbols.return_value = [SimpleNamespace(id=SYMBOL)]
    api.active_futures_bots.return_value = [SimpleNamespace(pair=SYMBOL)]
    api.weekly_report.side_effect = lambda: sleep(0.3)
    rank = Mock(wraps=worker.ranked_candidates)
    monkeypatch.setattr(worker, "ranked_candidates", rank)

    store = WorkflowStore(tmp_path / "entry.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15), falling=(SYMBOL,)))

    result = await worker.prepare_entries(api, store)

    rank.assert_called_once()
    assert result[0]["symbol"] == SYMBOL


@pytest.mark.asyncio
@pytest.mark.parametrize("available", [0, 100, None])
@pytest.mark.parametrize("failure", ["stale", "unavailable", "timeout", "connection"])
async def test_ranking_failure_does_not_hide_funds_hold(
    tmp_path, monkeypatch, available, failure
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = available
    if available is None:
        api.available_funds.side_effect = ProductionApiError("Funds unavailable")
    api.client.get_fastest_movers = AsyncMock()
    error_type: type[Exception]
    if failure == "stale":
        api.client.get_fastest_movers.return_value = snapshot(
            NOW - timedelta(minutes=15)
        )
        error_type = ValueError
    else:
        errors = {
            "unavailable": ProductionApiError("Ranking unavailable"),
            "timeout": TimeoutError(),
            "connection": ClientConnectionError(),
        }
        error = errors[failure]
        error_type = type(error)
        api.client.get_fastest_movers.side_effect = error
    store = WorkflowStore(tmp_path / "entry.sqlite3")
    last_valid = snapshot(NOW - timedelta(minutes=1))
    store.observe(last_valid)

    if available == 100:
        with pytest.raises(error_type):
            await worker.prepare_entries(api, store)
    else:
        result = await worker.prepare_entries(api, store)
        assert result[0]["status"] == "held"
        assert "funds" in result[0]["reason"]
    api.available_funds.assert_called_once()
    api.client.get_fastest_movers.assert_awaited_once()
    api.client.get_market_breadth.assert_not_called()
    api.market_snapshot.assert_not_called()
    assert store.observe(snapshot(NOW)) == last_valid


def snapshot(at=NOW, rising=(), falling=()):
    def movers(symbols, direction):
        return [
            {
                "symbol": symbol,
                "price_change_1h_percent": direction * 4,
                "price_change_3h_percent": direction * 5,
                "price_change_percent": direction * 6,
                "last_price": 100,
                "turnover_24h": 100000,
            }
            for symbol in symbols
        ]

    return FastestMoversSnapshot.model_validate(
        {
            "source": "kucoin_futures",
            "recorded_at": at,
            "comparison_at": at - timedelta(hours=1),
            "gainers": movers(rising, 1),
            "losers": movers(falling, -1),
        }
    )


def leader(at=NOW, gainers=(), losers=()):
    return {
        "source": "kucoin_futures",
        "recorded_at": at.isoformat(),
        "top_gainers": [{"symbol": s, "price_change_percent": 10} for s in gainers],
        "top_losers": [{"symbol": s, "price_change_percent": -10} for s in losers],
    }


def breadth(up=20, down=30, at=NOW):
    return {
        "timestamp": [at.isoformat()],
        "advancers": [up],
        "decliners": [down],
        "market_breadth": [(up - down) / (up + down) if up + down else 0],
        "market_breadth_ma": [0],
        "avg_gain": [1],
        "avg_loss": [1],
        "total_volume": [100],
        "strength_index": [0],
    }


def trends(position: Position = Position.long):
    direction = 1 if position == Position.long else -1
    rows = [
        [
            i * 900000,
            100 + i * direction - 1.2 * direction,
            max(100 + i * direction, 100 + i * direction - 1.2 * direction) + 0.3,
            min(100 + i * direction, 100 + i * direction - 1.2 * direction) - 0.3,
            100 + i * direction,
            10,
        ]
        for i in range(13)
    ]
    context = {
        "bars": 120,
        "recent_coverage": 1,
        "last_closed_at": STAMP,
        "regime": {
            "directional": "UP" if direction > 0 else "DOWN",
            "oscillation_intensity": 0.1,
        },
        "recent_candles": rows,
    }
    return {"15": deepcopy(context), "60": deepcopy(context)}


@pytest.mark.parametrize(
    "up,down,side,position",
    [
        (20, 30, "Falling", Position.short),
        (30, 20, "Rising", Position.long),
        (25, 25, None, None),
    ],
)
def test_market_counts_select_falling_rising_or_hold(up, down, side, position):
    result = entry_breadth(breadth(up, down), STAMP)
    assert (result["side"], result["position"]) == (side, position)
    assert result["position"] is position
    assert json.loads(json.dumps(result))["position"] == (
        position.value if position is not None else None
    )


@pytest.mark.parametrize(
    "invalid", ["stale", "future", "empty", "unaligned", "negative", "invalid_time"]
)
def test_breadth_requires_fresh_aligned_nonnegative_counts(invalid):
    payload = breadth()
    if invalid == "stale":
        payload = breadth(at=NOW - timedelta(minutes=21))
    elif invalid == "future":
        payload = breadth(at=NOW + timedelta(seconds=1))
    elif invalid == "empty":
        payload = breadth(up=0, down=0)
    elif invalid == "unaligned":
        payload["decliners"] = []
    elif invalid == "negative":
        payload["advancers"] = [-1]
    else:
        payload["timestamp"] = ["invalid"]
    with pytest.raises(ValueError):
        entry_breadth(payload, STAMP)


def test_newest_breadth_observation_controls_side_regardless_of_array_order():
    payload = breadth(up=30, down=20, at=NOW - timedelta(minutes=15))
    latest = breadth()
    for key in payload:
        payload[key] += latest[key]
    assert entry_breadth(payload, STAMP)["side"] == "Falling"


def test_momentum_alignment_accepts_any_available_short_interval():
    candles = {
        "1": {"short_momentum": "NONE"},
        "3": {"short_momentum": "DOWN"},
        "5": {"short_momentum": "UP"},
    }
    assert momentum_matches_any_timeframe(candles, Position.short)
    assert momentum_matches_any_timeframe(candles, Position.long)


def test_native_short_momentum_uses_a_complete_one_hour_window():
    rows = [
        [index * 300_000, 100 + index, 102 + index, 99 + index, 101 + index, 10]
        for index in range(12)
    ]
    assert short_momentum(rows, 5) == "UP"
    del rows[-2]
    assert short_momentum(rows, 5) is None


@pytest.mark.parametrize("position,side", [("long", "rising"), ("short", "falling")])
def test_new_selected_top_five_member_is_an_entry_candidate(position, side):
    current = snapshot(**{side: ("OTHERUSDTM", SYMBOL)})
    previous = snapshot(NOW - timedelta(minutes=15), **{side: ("OTHERUSDTM",)})
    counts = entry_breadth(breadth(30, 20) if position == "long" else breadth(), STAMP)
    rows = ranked_candidates(current, previous, [leader()], counts, STAMP)
    assert rows[0]["soft_gates"] == ["Already in the previous top five"]
    assert rows[1]["soft_gates"] == []
    assert rows[1]["rank"] == 2
    assert rows[1]["position"] == position
    assert rows[1]["strategy"] == ("moonshot" if position == "long" else "skyfall")
    assert "price_change_3h_percent" not in rows[1]["mover"]


@pytest.mark.parametrize(
    "position,side,leader_field",
    [("long", "rising", "gainers"), ("short", "falling", "losers")],
)
@pytest.mark.parametrize(
    "leader_rank,expected_adjustment",
    [(1, 0), (3, 0), (4, 5), (10, 5), (11, -8), (None, -8)],
)
def test_directional_leaderboard_score_adjustment(
    position, side, leader_field, leader_rank, expected_adjustment
):
    symbol = "BILLUSDTM"
    movers = snapshot(**{side: (symbol,)})
    previous = snapshot(NOW - timedelta(minutes=15))
    if leader_rank is None:
        ranked_symbols: tuple[str, ...] = ()
    else:
        ranked_symbols = tuple(
            [f"OTHER{index}USDTM" for index in range(1, leader_rank)] + [symbol]
        )
    leaderboard = leader(**{leader_field: ranked_symbols})
    counts = breadth(30, 20) if position == "long" else breadth()

    candidate = ranked_candidates(
        movers,
        previous,
        [leaderboard],
        entry_breadth(counts, STAMP),
        STAMP,
    )[0]

    assert candidate["position"] == position
    assert candidate["leader_rank"] == leader_rank
    assert candidate["leader_score_adjustment"] == expected_adjustment


def weekly_report(report_date="2026-11-29", **asset):
    return {
        "report_date": report_date,
        "assets": [
            {
                "rank": 1,
                "category": "stronger_candidate",
                "contract_symbol": SYMBOL,
                "verdict": "Attractive now",
                "thesis": "Fee-funded buybacks.",
                "spot_price_usd": 1.29,
                **asset,
            }
        ],
    }


@pytest.mark.parametrize(
    "position,category,expected",
    [
        (Position.long, "stronger_candidate", 10),
        (Position.short, "stronger_candidate", -10),
        (Position.long, "very_speculative", 5),
        (Position.short, "very_speculative", -5),
    ],
)
def test_weekly_report_listing_supports_longs_and_opposes_shorts(
    position, category, expected
):
    result = weekly_report_score_adjustment(
        position, SYMBOL, weekly_report(category=category), STAMP
    )

    assert result["score_adjustment"] == expected
    assert result["report_date"] == "2026-11-29"
    assert f"({expected:+d})" in result["context"]
    # Report-date prices are not live data, so they stay out of the evidence.
    assert "spot_price_usd" not in result["asset"]
    assert result["asset"]["thesis"] == "Fee-funded buybacks."


def test_weekly_report_dated_seven_days_ago_is_still_fresh():
    result = weekly_report_score_adjustment(
        Position.long, SYMBOL, weekly_report(report_date="2026-11-25"), STAMP
    )

    assert result["score_adjustment"] == 10


@pytest.mark.parametrize(
    "symbol,report",
    [
        ("OTHERUSDTM", weekly_report()),
        (SYMBOL, weekly_report(report_date="2026-11-17")),
        (SYMBOL, weekly_report(report_date="2026-11-24")),
        (SYMBOL, weekly_report(report_date="2026-12-03")),
        (SYMBOL, None),
        (SYMBOL, {"report_date": "6 December", "assets": []}),
        (SYMBOL, {"report_date": "2026-11-29", "assets": None}),
    ],
    ids=[
        "unlisted",
        "stale",
        "eight-days-old",
        "future",
        "missing",
        "bad-date",
        "bad-assets",
    ],
)
def test_weekly_report_without_a_fresh_listing_costs_nothing(symbol, report):
    for position in (Position.long, Position.short):
        result = weekly_report_score_adjustment(position, symbol, report, STAMP)

        assert result["score_adjustment"] == 0
        assert "no adjustment" in result["context"]
        assert "asset" not in result


@pytest.mark.asyncio
async def test_unreadable_weekly_report_does_not_stop_the_assessment():
    api = Mock()
    api.weekly_report.side_effect = ProductionApiError("weekly report read failed")

    assert await worker.read_weekly_report(api) is None


@pytest.mark.asyncio
async def test_stalled_weekly_report_does_not_stop_the_assessment(monkeypatch):
    monkeypatch.setattr(worker, "WEEKLY_REPORT_DEADLINE_SECONDS", 0.05)
    api = Mock()
    api.weekly_report.side_effect = lambda: sleep(0.3)

    assert await worker.read_weekly_report(api) is None


def test_leaderboard_adjustment_is_smaller_than_other_soft_gates():
    assert leaderboard_score_adjustment(4)[0] == 5
    assert leaderboard_score_adjustment(10)[0] == 5
    assert leaderboard_score_adjustment(None)[0] == -8


@pytest.mark.parametrize(
    "position,beta,btc_trend,breadth_position,expected",
    [
        ("long", 1.2, "down", Position.short, -20),
        ("long", 1.2, "down", Position.long, -10),
        ("long", 1.2, "up", Position.long, 0),
        ("long", -1.2, "down", Position.short, -10),
        ("long", -1.2, "up", Position.short, -20),
        ("long", 0.2, "down", Position.short, -15),
        ("long", 0.2, "up", Position.long, 0),
        ("long", 0.2, "down", Position.long, -5),
        ("long", 1.2, "down", Position.long, -10),
    ],
)
def test_market_trend_adjustment_weights_btc_and_breadth_separately(
    position, beta, btc_trend, breadth_position, expected
):
    high_beta = abs(beta) >= 0.5
    btc_risk = {
        "status": "strong" if high_beta else "weak",
        "beta": beta,
        "correlation": 0.8,
        "consider_btc": high_beta,
        "btc_market_trend_1h": {"direction": btc_trend},
    }

    adjustment, _context = market_trend_score_adjustment(
        position, btc_risk, {"position": breadth_position}
    )

    assert adjustment == expected


def test_unavailable_beta_still_uses_independent_breadth_direction():
    adjustment, context = market_trend_score_adjustment(
        "long",
        {"status": "unavailable", "beta": None, "consider_btc": False},
        {"position": Position.short},
    )

    assert adjustment == -10
    assert "breadth opposes" in context
    assert "BTC direction unavailable" not in context


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "opposing,supporting,expected",
    [
        (501, 499, -10),
        (799, 201, -10),
        (800, 200, -20),
        (899, 101, -20),
        (900, 100, -25),
        (1000, 0, -25),
    ],
)
def test_breadth_penalty_scales_with_opposition_for_both_entry_directions(
    position, opposing, supporting, expected
):
    gainers, losers = (
        (opposing, supporting) if position == Position.short else (supporting, opposing)
    )
    market = entry_breadth(breadth(gainers, losers), STAMP)
    adjustment, context = market_trend_score_adjustment(position, {}, market)

    assert adjustment == expected
    assert f"{opposing / (opposing + supporting):.1%}" in context
    assert f"({expected} for opposition)" in context
    assert context in gate_description({"market_trend_context": context})
    aligned = Position.long if position == Position.short else Position.short
    assert market_trend_score_adjustment(aligned, {}, market)[0] == 0


@pytest.mark.parametrize(
    "counts",
    [
        {},
        {"gainers": None, "losers": 10},
        {"gainers": 0, "losers": 0},
        {"gainers": -1, "losers": 10},
        {"gainers": float("nan"), "losers": 10},
        {"gainers": 10, "losers": float("inf")},
        {"gainers": "90", "losers": 10},
        {"gainers": True, "losers": 10},
    ],
)
def test_invalid_breadth_strength_keeps_existing_direction_only_penalty(counts):
    adjustment, context = market_trend_score_adjustment(
        Position.short, {}, {"position": Position.long, **counts}
    )
    assert adjustment == -10
    assert "of market opposes entry" not in context


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "beta,correlation,expected", [(1.2, 0.8, -35), (0.2, 0.1, -30), (None, None, -25)]
)
def test_extreme_breadth_and_btc_penalties_remain_independent(
    position, beta, correlation, expected
):
    market = entry_breadth(
        breadth(90, 10) if position == Position.short else breadth(10, 90), STAMP
    )
    adjustment, _ = market_trend_score_adjustment(
        position,
        {
            "status": "unavailable" if beta is None else "available",
            "beta": beta,
            "correlation": correlation,
            "consider_btc": correlation == 0.8,
            "btc_market_trend_1h": {
                "direction": "up" if position == Position.short else "down"
            },
        },
        market,
    )
    assert adjustment == expected


@pytest.mark.parametrize(
    "gainers,losers,beta,btc_direction,base_score,expected_score",
    [(605, 117, -0.2359, "down", 75, 55), (687, 37, 0.1391, "up", 87, 57)],
)
def test_extreme_breadth_opposition_reduces_recent_short_setups_to_two_times(
    gainers, losers, beta, btc_direction, base_score, expected_score
):
    market = entry_breadth(breadth(gainers, losers), STAMP)
    adjustment, _ = market_trend_score_adjustment(
        Position.short,
        {
            "status": "weak",
            "beta": beta,
            "correlation": 0.1,
            "consider_btc": False,
            "btc_market_trend_1h": {"direction": btc_direction},
        },
        market,
    )
    score = base_score + adjustment
    assert score == expected_score
    assert entry_leverage_for_score(score) == 2


def test_unavailable_beta_and_market_direction_add_no_adjustment():
    adjustment, context = market_trend_score_adjustment(
        "long",
        {"status": "unavailable", "beta": None, "consider_btc": False},
        {"position": None},
    )

    assert adjustment == 0
    assert "direction unavailable" in context


def test_large_beta_with_weak_correlation_does_not_weight_btc_direction():
    adjustment, context = market_trend_score_adjustment(
        "long",
        {
            "status": "weak",
            "beta": 1.2,
            "correlation": 0.2,
            "consider_btc": False,
            "btc_market_trend_1h": {"direction": "down"},
        },
        {"position": Position.long},
    )

    assert adjustment == 0
    assert "unreliable beta; no weight" in context


def test_down_market_prioritizes_shorts_but_also_assesses_rising_longs():
    rows = ranked_candidates(
        snapshot(rising=("A", "B", "C"), falling=(SYMBOL,)),
        snapshot(NOW - timedelta(minutes=15)),
        [leader()],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )
    assert [row["symbol"] for row in rows] == [SYMBOL, "A", "B", "C"]
    assert rows[0]["strategy"] == "skyfall"
    assert rows[0]["breadth_alignment"] == "aligned"
    assert rows[1]["position"] == "long"
    assert rows[1]["breadth_alignment"] == "opposed"


def test_neutral_breadth_assesses_both_sides_without_inventing_market_direction():
    rows = ranked_candidates(
        snapshot(rising=("BILLUSDTM",), falling=(SYMBOL,)),
        snapshot(NOW - timedelta(minutes=15)),
        [leader()],
        entry_breadth(breadth(25, 25), STAMP),
        STAMP,
    )
    assert [row["position"] for row in rows] == ["long", "short"]
    assert all(row["breadth_alignment"] == "neutral" for row in rows)


@pytest.mark.parametrize(
    "change",
    [
        None,
        2.99,
        3,
        3.01,
        -5,
        float("nan"),
    ],
)
def test_three_hour_mover_change_is_not_an_entry_gate(change):
    current = snapshot(falling=(SYMBOL,))
    current.losers[0].price_change_3h_percent = -change if change is not None else None
    rows = ranked_candidates(
        current,
        snapshot(NOW - timedelta(minutes=15)),
        [leader()],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )
    assert "Aligned 1h move required" not in rows[0]["soft_gates"]


@pytest.mark.parametrize("move", [0, 4, float("nan")])
def test_opposing_or_unavailable_one_hour_move_adds_soft_penalty(move):
    current = snapshot(falling=(SYMBOL,))
    current.losers[0].price_change_1h_percent = move
    rows = ranked_candidates(
        current,
        snapshot(NOW - timedelta(minutes=15)),
        [leader()],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )
    assert rows[0]["soft_gates"] == ["Aligned 1h move required"]


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_new_fastest_mover_can_also_be_a_24h_leader_against_breadth(position):
    symbol = "BILLUSDTM"
    side = "rising" if position == Position.long else "falling"
    leaders = "gainers" if position == Position.long else "losers"
    counts = breadth() if position == Position.long else breadth(30, 20)
    rows = ranked_candidates(
        snapshot(**{side: (symbol,)}),
        snapshot(NOW - timedelta(minutes=15)),
        [leader(**{leaders: (symbol,)}), leader(NOW - timedelta(minutes=30))],
        entry_breadth(counts, STAMP),
        STAMP,
    )
    assert rows[0]["soft_gates"] == []
    assert rows[0]["position"] == position
    assert rows[0]["leader_rank"] == 1
    assert rows[0]["breadth_alignment"] == "opposed"


@pytest.mark.parametrize(
    "invalid",
    [
        "warmup",
        "gap",
        "same",
        "stale_current",
        "missing_comparison",
        "stale_leader",
        "future_leader",
        "source",
    ],
)
def test_entry_requires_fresh_continuous_production_rankings(invalid):
    current = snapshot(falling=(SYMBOL,))
    previous = snapshot(NOW - timedelta(minutes=15))
    history = [leader()]
    if invalid == "warmup":
        previous = None
    elif invalid == "gap":
        previous = snapshot(NOW - timedelta(minutes=46))
    elif invalid == "same":
        previous = current
    elif invalid == "stale_current":
        current = snapshot(NOW - timedelta(minutes=15), falling=(SYMBOL,))
    elif invalid == "missing_comparison":
        previous.comparison_at = None
    elif invalid == "stale_leader":
        history = [leader(NOW - timedelta(minutes=76))]
    elif invalid == "future_leader":
        history = [leader(NOW + timedelta(seconds=1))]
    else:
        current.source = "binance"
    with pytest.raises(ValueError):
        ranked_candidates(
            current, previous, history, entry_breadth(breadth(), STAMP), STAMP
        )


def test_observed_rankings_preserve_previous_across_repeats_and_processes(tmp_path):
    path = tmp_path / "entries.sqlite3"
    observed_at = datetime.now(UTC)
    old = snapshot(observed_at - timedelta(minutes=15))
    current = snapshot(observed_at, falling=(SYMBOL,))
    assert WorkflowStore(path).observe(old) is None
    assert WorkflowStore(path).observe(current) == old
    assert WorkflowStore(path).observe(current) == old
    with pytest.raises(ValueError, match="backwards"):
        WorkflowStore(path).observe(old)
    with pytest.raises(ValueError, match="Conflicting"):
        WorkflowStore(path).observe(snapshot(observed_at, rising=(SYMBOL,)))


@pytest.mark.parametrize("position", ["long", "short"])
@pytest.mark.parametrize("older_wick,recent_wick", [(0.90, 0.54), (0.0, 0.56)])
def test_one_hour_wick_penalty_uses_only_the_recent_path_candles(
    position, older_wick, recent_wick
):
    candles = trends(position)
    direction = 1 if position == Position.long else -1
    for index, row in enumerate(candles["15"]["recent_candles"]):
        wick = older_wick if index == 0 else recent_wick
        row[1] = row[4] - direction * (1 - wick)
        row[2] = max(row[1], row[4]) + wick / 2
        row[3] = min(row[1], row[4]) - wick / 2
    quality = trend_quality(candles, position, STAMP)
    assert quality["wick_share_1h"] == pytest.approx(recent_wick)
    assert quality["directional_efficiency_1h"] == 1
    assert len(quality["soft_penalties"]) == (1 if recent_wick > 0.55 else 0)


@pytest.mark.parametrize("position", ["long", "short"])
def test_large_directional_range_is_context_not_a_penalty(position):
    candles = trends(position)
    direction = 1 if position == "long" else -1
    rows = candles["15"]["recent_candles"]
    row = rows[-1]
    row[1] = rows[-2][4]
    row[4] = row[1] + 20 * direction
    row[2] = max(row[1], row[4]) + 0.5
    row[3] = min(row[1], row[4]) - 0.5
    quality = trend_quality(candles, position, STAMP)
    assert quality["max_range_vs_median_1h"] > 3
    assert quality["soft_penalties"] == []


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_orderly_directional_trend_is_preferred(position):
    quality = trend_quality(trends(position), position, STAMP)
    assert quality["soft_penalties"] == []
    assert quality["window_minutes"] == 60
    assert quality["source_interval_minutes"] == 15
    assert quality["directional_efficiency_1h"] == 1
    assert quality["largest_move_share_1h"] == pytest.approx(1.2 / 4.2)


@pytest.mark.parametrize("minutes", [5, 30])
@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize("first_body", [0.1, -20])
def test_one_hour_trend_includes_first_candle_wicks_and_reversals(
    minutes, position, first_body
):
    count = 60 // minutes
    direction = 1 if position == Position.long else -1
    price = 100.0
    rows = []
    for index in range(count):
        body = first_body if index == 0 else 1
        close = price + body * direction
        wick = (20 - abs(body)) / 2 if index == 0 else 0
        rows.append(
            [
                (STAMP - (count - index) * minutes * 60) * 1000,
                price,
                max(price, close) + wick,
                min(price, close) - wick,
                close,
                10,
            ]
        )
        price = close
    quality = trend_quality(
        {str(minutes): {"last_closed_at": STAMP, "recent_candles": rows}},
        position,
        STAMP,
    )
    assert quality["source_interval_minutes"] == minutes
    assert quality["max_range_vs_median_1h"] == pytest.approx(
        20 / (10.5 if minutes == 30 else 1)
    )
    assert quality["wick_share_1h"] == pytest.approx(
        (20 - abs(first_body)) / (20 + count - 1)
    )
    assert quality["directional_efficiency_1h"] == pytest.approx(
        (first_body + count - 1) / (abs(first_body) + count - 1)
    )
    penalty = "large-wick" if first_body > 0 else "directional"
    assert any(penalty in reason for reason in quality["soft_penalties"])


def test_one_hour_30m_path_uses_first_open_for_directional_return():
    rows = [
        [(STAMP - 3600) * 1000, 100, 100, 99.1, 99.1, 1],
        [(STAMP - 1800) * 1000, 99.1, 99.9, 99.1, 99.9, 1],
    ]
    quality = trend_quality(
        {"30": {"last_closed_at": STAMP, "recent_candles": rows}},
        "long",
        STAMP,
    )
    assert quality["directional_efficiency_1h"] < 0
    assert quality["directional_efficiency_1h"] == pytest.approx(-0.1 / 1.7)


@pytest.mark.parametrize("position", ["long", "short"])
def test_one_hour_path_ignores_longer_96_bar_regimes(position):
    candles = trends(position)
    candles["15"]["regime"]["directional"] = "DOWN" if position == "long" else "UP"
    candles["60"]["regime"]["directional"] = "DOWN" if position == "long" else "UP"
    assert trend_quality(candles, position, STAMP)["soft_penalties"] == []


@pytest.mark.parametrize("position", ["long", "short"])
def test_one_hour_trend_requires_a_contiguous_native_window(
    position,
):
    candles = trends(position)
    direction = 1 if position == Position.long else -1
    rows = [
        [
            i * 900_000,
            100 + i * direction,
            101 + i * direction,
            99 + i * direction,
            100 + i * direction,
            10,
        ]
        for i in range(14)
    ]
    del rows[-2]
    candles["15"]["recent_candles"] = rows
    candles["15"]["recent_coverage"] = 0.99
    quality = trend_quality(candles, position, STAMP)
    assert quality["soft_penalties"] == [
        "A contiguous one-hour path of short-interval candles is unavailable"
    ]


@pytest.mark.parametrize(
    "invalid",
    [
        "chop",
        "wide_wick",
        "large_wicks",
        "stale_short",
        "missing_short",
    ],
)
def test_entry_penalizes_choppy_unstable_or_unavailable_one_hour_trend(invalid):
    candles = trends()
    if invalid == "chop":
        for row, close in zip(
            candles["15"]["recent_candles"][-4:], [109, 112, 109, 111], strict=True
        ):
            row[4] = close
            row[1] = close
            row[2] = close + 0.2
            row[3] = close - 0.2
    elif invalid == "large_wicks":
        for row in candles["15"]["recent_candles"]:
            row[2] += 2
            row[3] -= 2
    elif invalid == "wide_wick":
        candles["15"]["recent_candles"][-1][2] = 150
    elif invalid == "stale_short":
        candles["15"]["last_closed_at"] -= 1000
    else:
        del candles["15"]
    assert trend_quality(candles, "long", STAMP)["soft_penalties"]


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_entry_structure_confirms_swings_smaller_than_five_percent(position):
    frame = make_lower_high_df(second_peak_high=136.6)
    if position == Position.long:
        frame["high"], frame["low"] = 400 - frame["low"], 400 - frame["high"]
        frame["close"] = 400 - frame["close"]
    raw: list[list] = [
        [
            (STAMP - (len(frame) - i) * 900) * 1000,
            row.close,
            row.high,
            row.low,
            row.close,
            10,
        ]
        for i, row in enumerate(frame.itertuples())
    ]
    pattern = entry_structure(raw, position, STAMP)
    assert pattern is not None
    assert pattern["pattern"] == (
        "higher_low" if position == Position.long else "lower_high"
    )
    assert abs(pattern["second_swing_price"] / pattern["first_swing_price"] - 1) < 0.05
    assert pattern["confirmed_at"] <= STAMP
    assert (
        entry_structure([[row[0] + 86400000, *row[1:]] for row in raw], position, STAMP)
        is None
    )


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "invalid",
    ["unconfirmed", "broken", "small_separation", "gap", "stale", "malformed"],
)
def test_entry_swing_requires_confirmation_material_separation_and_intact_structure(
    position, invalid
):
    frame = make_lower_high_df(
        second_peak_high=139.6 if invalid == "small_separation" else 136.6
    )
    raw: list[list] = [
        [
            (STAMP - (len(frame) - i) * 900) * 1000,
            row.close,
            row.high,
            row.low,
            row.close,
            10,
        ]
        for i, row in enumerate(frame.itertuples())
    ]
    if invalid == "unconfirmed":
        prefix = [
            [0, 90 + i * 0.5, 91 + i * 0.5, 89 + i * 0.5, 90 + i * 0.5, 10]
            for i in range(17)
        ]
        raw = prefix + raw[:23]
        for i, row in enumerate(raw):
            row[0] = (STAMP - (len(raw) - i) * 900) * 1000
    elif invalid == "broken":
        raw[-1][2] = 137
    elif invalid == "gap":
        raw[10][0] += 1
    elif invalid == "stale":
        for row in raw:
            row[0] -= 1800_000
    elif invalid == "malformed":
        raw[-1][3] = raw[-1][2] + 1
    if position == Position.long:
        raw = [
            [r[0], 400 - r[1], 400 - r[3], 400 - r[2], 400 - r[4], r[5]] for r in raw
        ]
    assert entry_structure(raw, position, STAMP) is None


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    evidence = {
        "symbol": SYMBOL,
        "captured_at": STAMP,
        "score": 80,
        "price_crossings": {"blocked": False},
        "source_times": dict.fromkeys(("contract", "book", "trades"), STAMP),
        "symbol_cvd": {"updated_at": (NOW - timedelta(seconds=20)).isoformat()},
        "liquidity": {"book": {"exchange_at": STAMP}, "tape": {"newest_at": STAMP}},
        "candles": {"15": {"last_closed_at": STAMP}, "60": {"last_closed_at": STAMP}},
        "blockers": [],
        "entry_breadth": {"observed_at": STAMP},
        "candidate": {
            "symbol": SYMBOL,
            "position": "long",
            "strategy": "moonshot",
            "side": "Rising",
            "rank": 1,
            "snapshot_recorded_at": STAMP,
        },
    }
    evidence["eligible_until"] = entry_eligibility_deadline(evidence)
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    api = Mock()
    api.active_futures_bots.return_value = []
    mock_entry_parameters(api)
    api.open_entry.return_value = SimpleNamespace(id=uuid4())
    store = WorkflowStore(tmp_path / "state.sqlite3")
    return api, store, evidence


def decision(action="ENTER", entry=100, invalidation=95):
    return EntryDecision(
        action=action,
        score=80,
        entry_price=entry,
        invalidation_price=invalidation,
        trailing_profit=3.6 if action == "ENTER" else None,
        trailing_deviation=1.2 if action == "ENTER" else None,
        methods=["structure", "CVD"],
        timeframes=["15m", "1h"],
        reason="Orderly higher low and sustained buying pressure.",
    )


@pytest.mark.parametrize(
    "score,leverage",
    [(20, 1), (30, 1), (40, 1), (41, 2), (60, 2), (61, 3), (80, 3), (81, 5), (100, 5)],
)
def test_entry_leverage_tiers_follow_final_score(score, leverage):
    assert entry_leverage_for_score(score) == leverage


@pytest.mark.parametrize("score", [-1, 0, 19, 101])
def test_entry_leverage_rejects_scores_outside_decision_range(score):
    with pytest.raises(ValueError, match="between 20 and 100"):
        entry_leverage_for_score(score)


@pytest.mark.parametrize(
    "profit,deviation", [(None, None), (3, 3), (2, 3), (0, 1), (float("nan"), 1)]
)
def test_entry_requires_valid_skill_trailing_parameters(profit, deviation):
    payload = decision().model_dump()
    payload.update(trailing_profit=profit, trailing_deviation=deviation)
    with pytest.raises(ValidationError):
        EntryDecision.model_validate(payload)


@pytest.mark.asyncio
async def test_entry_decision_records_prices_and_returns_manual_dashboard_link(
    config, prepared
):
    api, store, _ = prepared
    result = await worker.submit_entry(config, api, store, None, SYMBOL, decision())
    assert result["dashboard_url"] == f"{config.terminal_url}/bots/futures/new/{SYMBOL}"
    assert result["action"] == "ENTER"
    assert store.previous_decision(SYMBOL)["entry_price"] == 100


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source", ["cvd", "contract", "book", "trades", "book_exchange", "trade_execution"]
)
async def test_entry_rejects_expired_mandatory_sources_while_snapshot_is_still_fresh(
    config, prepared, monkeypatch, source
):
    api, store, evidence = prepared
    if source == "cvd":
        evidence["symbol_cvd"]["updated_at"] = (NOW - timedelta(seconds=80)).isoformat()
    elif source == "book_exchange":
        evidence["liquidity"]["book"]["exchange_at"] = STAMP - 170
    elif source == "trade_execution":
        evidence["liquidity"]["tape"]["newest_at"] = STAMP - 170
    else:
        evidence["source_times"][source] = STAMP - 170
    evidence["eligible_until"] = entry_eligibility_deadline(evidence)
    assert evidence["eligible_until"] == STAMP + 10
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    monkeypatch.setattr(worker, "time", lambda: STAMP + 11)
    with pytest.raises(ValueError, match="blocked or stale"):
        await worker.submit_entry(config, api, store, None, SYMBOL, decision())
    assert store.previous_decision(SYMBOL) is None


@pytest.mark.asyncio
async def test_entry_sources_must_remain_fresh_through_the_live_exposure_check(
    config, prepared, monkeypatch
):
    api, store, _ = prepared
    clock = [STAMP]
    monkeypatch.setattr(worker, "time", lambda: clock[0])

    def read_bots():
        clock[0] = STAMP + 71
        return []

    api.active_futures_bots.side_effect = read_bots
    with pytest.raises(ValueError, match="blocked or stale"):
        await worker.submit_entry(config, api, store, None, SYMBOL, decision())
    assert store.previous_decision(SYMBOL) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid",
    [
        "snapshot",
        "ranking",
        "breadth",
        "blocker",
        "existing_bot",
        "invalidation",
        "missing_deadline",
    ],
)
async def test_decide_checks_freshness_exposure_and_direction_before_recommending(
    config, prepared, invalid
):
    api, store, evidence = prepared
    choice = decision()
    if invalid == "snapshot":
        evidence["captured_at"] -= 181
    elif invalid == "ranking":
        evidence["candidate"]["snapshot_recorded_at"] -= 900
    elif invalid == "breadth":
        evidence["entry_breadth"]["observed_at"] -= 1201
    elif invalid == "blocker":
        evidence["blockers"] = ["Uncertain trend"]
    elif invalid == "existing_bot":
        api.active_futures_bots.return_value = [SimpleNamespace(pair=SYMBOL)]
    elif invalid == "missing_deadline":
        del evidence["eligible_until"]
    else:
        choice = decision(invalidation=101)
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    with pytest.raises(ValueError):
        await worker.submit_entry(config, api, store, None, SYMBOL, choice)
    assert store.previous_decision(SYMBOL) is None


@pytest.mark.asyncio
async def test_hold_records_reason_with_null_prices(config, prepared):
    api, store, _ = prepared
    result = await worker.submit_entry(
        config, api, store, None, SYMBOL, decision("HOLD", None, None)
    )
    assert result["action"] == "HOLD"
    assert store.previous_decision(SYMBOL)["invalidation_price"] is None


@pytest.mark.asyncio
async def test_score_below_twenty_is_held_without_telegram_or_bot_parameters(
    config, prepared
):
    api, store, evidence = prepared
    evidence["score"] = 19
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())
    low_score = decision().model_copy(update={"score": 19})

    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, low_score)

    assert result["status"] == "held"
    assert result["action"] == "HOLD"
    assert result["notified"] is False
    assert "below the minimum" in result["reason"]
    assert telegram.send_message.await_count == 0
    api.entry_parameters.assert_not_called()
    assert store.previous_decision(SYMBOL)["action"] == "HOLD"


@pytest.mark.asyncio
async def test_auto_approval_without_window_creates_bot_and_reports_status(
    config, prepared, monkeypatch
):
    api, store, evidence = prepared
    api.open_entry.return_value = SimpleNamespace(id=uuid4())
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    parameters = api.entry_parameters(
        SYMBOL,
        "long",
        100,
        95,
        trailing_profit=3.6,
        trailing_deviation=1.2,
        futures_leverage=3,
    )
    proposal = EntryProposal(
        symbol=SYMBOL,
        parameters=parameters,
        score=80,
        available_funds=100,
        entry_price=100,
        invalidation_price=95,
        expires_at=STAMP + 120,
    )
    telegram = Mock(send_message=AsyncMock())

    status = await worker.auto_approve_entry(
        config, api, store, telegram, proposal, evidence
    )

    assert status == "auto-approved"
    api.open_entry.assert_called_once()
    assert api.open_entry.call_args.args[1] == STAMP + 120
    message = telegram.send_message.await_args.kwargs
    assert "AUTO-APPROVED · bot activated" in message["text"]
    assert message["reply_markup"] is None
    assert store.previous_decision(SYMBOL)["action"] == "AUTO_APPROVED"


@pytest.mark.asyncio
async def test_cancelled_auto_entry_waits_for_write_and_settles_claim(config, prepared):
    api, store, evidence = prepared
    opened = SimpleNamespace(id=uuid4())

    def slow_open(*_args):
        sleep(0.05)
        return opened

    api.open_entry.side_effect = slow_open
    proposal = EntryProposal(
        symbol=SYMBOL,
        parameters=api.entry_parameters(
            SYMBOL, "long", 100, 95, trailing_profit=3.6, trailing_deviation=1.2
        ),
        score=80,
        available_funds=100,
        entry_price=100,
        invalidation_price=95,
        expires_at=STAMP + 120,
    )
    task = asyncio.create_task(
        worker.auto_approve_entry(
            config,
            api,
            store,
            Mock(send_message=AsyncMock()),
            proposal,
            evidence,
        )
    )
    # Cancel only once the write is running; a fixed delay raced the setup.
    for _ in range(400):
        if api.open_entry.called:
            break
        await asyncio.sleep(0.005)
    assert api.open_entry.called
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.recent_status()[0]["status"] == "applied"


@pytest.mark.asyncio
async def test_optional_telegram_recommendation_has_no_action_buttons(config, prepared):
    api, store, _ = prepared
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert result["notified"] is True
    message = telegram.send_message.await_args.kwargs
    assert config.bot_dashboard_url(api.open_entry.return_value.id) in message["text"]
    assert "AUTO-APPROVED" in message["text"]
    assert "<b>available funds</b>: 100 USDT" in message["text"]
    assert message["text"].index("available funds") < message["text"].index("Score")
    assert message["text"].startswith("<b>✅ AUTO-APPROVED · bot activated</b>")
    assert f">{SYMBOL}</a> · LONG</b>" in message["text"]
    assert "<b>Score</b>: 80/100" in message["text"]
    assert "<b>3x</b>" in message["text"]
    assert api.entry_parameters.call_args.kwargs["futures_leverage"] == 3
    assert decision().reason not in message["text"]
    assert message["reply_markup"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "score,leverage", [(20, 1), (30, 1), (40, 1), (60, 2), (61, 3), (81, 5)]
)
async def test_telegram_proposal_uses_score_selected_leverage(
    config, prepared, score, leverage
):
    api, store, evidence = prepared
    evidence["score"] = score
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    choice = decision().model_copy(update={"score": score})

    await worker.submit_entry(config, api, store, telegram, SYMBOL, choice)

    assert api.entry_parameters.call_args.kwargs["futures_leverage"] == leverage
    assert f"<b>{leverage}x</b>" in telegram.send_message.await_args.kwargs["text"]


@pytest.mark.asyncio
async def test_entry_rejects_score_that_differs_from_prepared_evidence(
    config, prepared
):
    api, store, _ = prepared
    with pytest.raises(ValueError, match="differs from prepared evidence"):
        await worker.submit_entry(
            config,
            api,
            store,
            None,
            SYMBOL,
            decision().model_copy(update={"score": 81}),
        )
    api.entry_parameters.assert_not_called()


@pytest.mark.asyncio
async def test_uncertain_delivery_keeps_record_and_requires_inspection_before_another_send(
    config, prepared
):
    api, store, _ = prepared
    telegram = Mock(send_message=AsyncMock(side_effect=TimedOut()))
    await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert store.previous_decision(SYMBOL)["action"] == "AUTO_APPROVED"
    assert store.recent_status()[0]["status"] == "applied"
    with pytest.raises(ValueError, match="prepare first"):
        await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert telegram.send_message.await_count == 1
    api.open_entry.assert_called_once()


def test_decision_prices_must_be_finite_and_match_action():
    for choice in [
        ("ENTER", None, None),
        ("HOLD", 100, 95),
        ("ENTER", float("nan"), 95),
    ]:
        with pytest.raises(ValidationError):
            decision(*choice)


def test_published_entry_schema_matches_validation_contract():
    from agent.shared.config import AGENT_DIR

    assert (
        json.loads((AGENT_DIR / "entry/response.schema.json").read_text())
        == EntryDecision.model_json_schema()
    )


@pytest.mark.asyncio
async def test_shared_context_supports_a_flat_entry_without_inventing_position_risk():
    api = Mock()
    mock_production(api, STAMP, SimpleNamespace(pair="XBTUSDTM"))
    api.client.get_futures_position.return_value.current_qty = 0
    snapshot = market_snapshot(STAMP)
    from unittest.mock import patch

    with patch("agent.shared.context.time", return_value=STAMP):
        evidence = await build_market_context(
            api, "XBTUSDTM", "long", snapshot, snapshot
        )
    assert evidence["blockers"] == []
    assert evidence["liquidity"]["book"]["position_vs_exit_depth_25bps"] is None


@pytest.mark.asyncio
async def test_entry_prepares_without_hourly_candles_when_short_history_is_valid(
    tmp_path, monkeypatch
):
    from agent.api.production import ProductionApi

    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    monkeypatch.setattr(worker, "entry_structure", lambda *_args: {"confirmed": True})

    current = snapshot(rising=(SYMBOL,))
    store = WorkflowStore(tmp_path / "entries.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    native_15m = market.sources.pop("candles_15").data
    market.sources.pop("candles_60")

    api = Mock(spec=ProductionApi)
    api.client = Mock()
    api.active_futures_bots.return_value = []
    api.market_snapshot.side_effect = lambda pair: (
        market if pair == SYMBOL else market_snapshot(STAMP)
    )
    api.market_candle_fallbacks.return_value = {
        15: {
            "observed_at": STAMP,
            "data": native_15m,
            "source_interval": "15min",
        },
        60: {"error": "Unavailable"},
    }
    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    api.client.get_futures_position.return_value.current_qty = 0
    api.client.get_fastest_movers.return_value = current
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        breadth(30, 20)
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    api.market_candle_fallbacks.assert_called_once_with(SYMBOL, {1, 15, 30, 60})
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candle_fallbacks"]["15"] == {
        "source": "kucoin_futures_uta",
        "interval": "15min",
        "observed_at": STAMP,
        "bars": 120,
    }
    assert "60" not in evidence["candles"]
    assert evidence["eligible_until"] == STAMP + 90
    assert evidence["blockers"] == []


@pytest.fixture
def flow_evidence():
    return {
        "candles": {"5": {"short_momentum": "UP"}},
        "symbol_cvd": {
            "stale": False,
            "windows": {"60": {"coverage": 1, "delta_usdt": -100}},
        },
        "liquidity": {
            "book": {
                "spread_bps": 100,
                "depth": {
                    "25": {"imbalance": -0.8},
                    "50": {"bid_usdt": 100, "ask_usdt": 100, "imbalance": -0.8},
                },
            },
            "tape": {
                "count": 20,
                "oldest_at": STAMP - 60,
                "newest_at": STAMP,
                "imbalance": -0.8,
            },
        },
    }


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "seconds,count,expected", [(60, 20, 8), (59, 20, 6), (60, 19, 6)]
)
def test_opposing_flow_is_bounded_and_brief_tape_is_context_only(
    flow_evidence, position, seconds, count, expected
):
    if position == Position.short:
        flow_evidence["symbol_cvd"]["windows"]["60"]["delta_usdt"] *= -1
        flow_evidence["liquidity"]["book"]["depth"]["25"]["imbalance"] *= -1
        flow_evidence["liquidity"]["tape"]["imbalance"] *= -1
    tape = flow_evidence["liquidity"]["tape"]
    tape.update(oldest_at=STAMP - seconds, count=count)
    quality = flow_liquidity_quality(flow_evidence, position)
    assert quality["flow_penalty_points"] == expected
    assert quality["tape_representative"] is (expected == 8)
    assert quality["tape_window_seconds"] == seconds


@pytest.mark.parametrize(
    "spread,depth,expected",
    [(100, 100, 0), (100.01, 100, 1), (100, 99.99, 1), (200, 0, 2)],
)
def test_relaxed_liquidity_tolerances_have_only_capped_score_penalties(
    flow_evidence, spread, depth, expected
):
    book = flow_evidence["liquidity"]["book"]
    book["spread_bps"] = spread
    book["depth"]["50"] = {"bid_usdt": depth, "ask_usdt": depth}
    assert (
        flow_liquidity_quality(flow_evidence, Position.long)["liquidity_penalty_points"]
        == expected
    )


def test_unknown_or_stale_optional_flow_is_not_assumed_opposing(flow_evidence):
    flow_evidence["symbol_cvd"]["stale"] = True
    flow_evidence["liquidity"]["tape"]["imbalance"] = 0
    flow_evidence["liquidity"]["book"]["depth"]["25"]["imbalance"] = None
    assert (
        flow_liquidity_quality(flow_evidence, Position.long)["flow_penalty_points"] == 0
    )


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "support",
    [
        (True, True, False),
        (True, False, True),
        (False, True, True),
        (True, False, False),
        (True, True, True),
    ],
)
def test_two_of_three_entry_confirmations_count_distinct_sources(
    flow_evidence, position, support
):
    direction = 1 if position == Position.long else -1
    values = [direction if matches else -direction for matches in support]
    flow_evidence["liquidity"]["book"]["depth"]["50"]["imbalance"] = values[0]
    flow_evidence["liquidity"]["tape"]["imbalance"] = values[1]
    flow_evidence["symbol_cvd"]["windows"]["15"] = {
        "coverage": 1,
        "delta_usdt": values[2],
    }
    flow_evidence["candles"]["5"]["short_momentum"] = (
        "UP" if position == Position.long else "DOWN"
    )
    result = entry_confirmation(flow_evidence, position)
    assert result["agreeing"] == sum(support)
    assert result["required"] == 2
    assert result["trend_aligned"] is True
    assert result["cvd_window_minutes"] == "15"
    flow_evidence["liquidity"]["tape"]["oldest_at"] = STAMP - 6
    assert entry_confirmation(flow_evidence, position)["votes"] == result["votes"]


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize("counter_breadth", [False, True])
@pytest.mark.parametrize("opposing_flow_and_thin_book", [False, True])
@pytest.mark.parametrize(
    "failed_gate", [None, "trend", "votes", "position", "inactive"]
)
async def test_prepare_entry_combines_production_context_with_directional_gates(
    tmp_path,
    monkeypatch,
    position,
    counter_breadth,
    opposing_flow_and_thin_book,
    failed_gate,
    config,
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    # Pattern calculation is covered above; here isolate pipeline eligibility.
    monkeypatch.setattr(worker, "entry_structure", lambda *_args: {"confirmed": True})
    side = "rising" if position == Position.long else "falling"
    current = snapshot(**{side: (SYMBOL,)})
    counts = breadth(30, 20) if position == Position.long else breadth()
    if counter_breadth:
        counts = breadth() if position == Position.long else breadth(30, 20)
    store = WorkflowStore(tmp_path / "entries.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    # Short wicks keep the shared fixture below the large-wick gate.
    for name, source in market.sources.items():
        if name.startswith("candles_"):
            source.data = [
                [
                    row[0],
                    row[1],
                    max(row[1], row[4]) + 0.2,
                    min(row[1], row[4]) - 0.2,
                    row[4],
                    row[5],
                ]
                for row in source.data
            ]
    if position == Position.short:
        for name, source in market.sources.items():
            if name.startswith("candles_"):
                source.data = [
                    [
                        row[0],
                        220 - row[1],
                        220 - row[3],
                        220 - row[2],
                        220 - row[4],
                        row[5],
                    ]
                    for row in source.data
                ]
    api = Mock()
    api.active_futures_bots.return_value = []
    api.market_snapshot.side_effect = lambda pair: (
        market if pair == SYMBOL else market_snapshot(STAMP)
    )

    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    market.sources["trades"].data[0]["side"] = (
        "buy" if position == Position.long else "sell"
    )
    if position == Position.short:
        for row in api.client.get_cvd_symbol.return_value.data:
            row.buy, row.sell = 100, 200
    if opposing_flow_and_thin_book:
        for row in api.client.get_cvd_symbol.return_value.data:
            row.buy = 100 if position == Position.long else 200
            row.sell = 200 if position == Position.long else 100
        market.sources["book"].data.update(
            bids=[[109.9, 0.003 if position == Position.long else 0.001]],
            asks=[[110.1, 0.001 if position == Position.long else 0.003]],
        )
        market.sources["trades"].data = [
            {
                "price": 110,
                "size": 10,
                "side": "buy" if position == Position.long else "sell",
                "ts": int((STAMP - i * 6) * 1e9),
            }
            for i in range(21)
        ]
    api.client.get_futures_position.return_value.current_qty = 0
    api.weekly_report.return_value = weekly_report()
    api.client.get_fastest_movers.return_value = current
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        counts
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]
    if failed_gate == "trend":
        for name, source in market.sources.items():
            if name.startswith("candles_"):
                source.data = [
                    [r[0], 220 - r[1], 220 - r[3], 220 - r[2], 220 - r[4], r[5]]
                    for r in source.data
                ]
    elif failed_gate == "votes":
        market.sources["book"].data.update(bids=[[109.9, 110.1]], asks=[[110.1, 109.9]])
        for trade in market.sources["trades"].data:
            trade["side"] = "sell" if position == Position.long else "buy"
    elif failed_gate == "position":
        api.client.get_futures_position.side_effect = RuntimeError("down")
    elif failed_gate == "inactive":
        # Delisted, scheduled, pre-market, blacklisted or in cooldown in Binbot.
        api.client.get_symbols.return_value = []
    result = await worker.prepare_entries(api, store)
    api.client.get_symbols.assert_called_once_with(active=True)
    if failed_gate:
        assert result[0]["status"] == "held"
        expected = {
            "trend": "completed-candle",
            "votes": "At least two",
            "position": "Exchange position unavailable",
            "inactive": "Not an active Binbot symbol",
        }[failed_gate]
        assert any(expected in reason for reason in result[0]["reason"])
        if failed_gate == "inactive":
            # Held before any market data is read for it.
            assert all(
                call.args != (SYMBOL,) for call in api.market_snapshot.call_args_list
            )
        assert not worker.evidence_path(SYMBOL).exists()
        return
    assert result[0]["status"] == "ready"
    assert result[0]["position"] == position
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candidate"]["strategy"] == (
        "moonshot" if position == Position.long else "skyfall"
    )
    assert evidence["blockers"] == []
    assert isinstance(evidence["market_trend_adjustment"], int)
    assert evidence["market_trend_context"]
    # The weekly report lists the symbol as a stronger long-term candidate.
    assert evidence["weekly_report"]["score_adjustment"] == (
        10 if position == Position.long else -10
    )
    assert evidence["weekly_report"]["asset"]["verdict"] == "Attractive now"
    assert evidence["weekly_report"]["context"] in gate_description(evidence)
    if opposing_flow_and_thin_book:
        assert evidence["flow_liquidity_quality"]["flow_penalty_points"] == 5
        assert evidence["flow_liquidity_quality"]["liquidity_penalty_points"] == 1
        # Both penalties come off the full score before the market, leaderboard
        # and weekly-report adjustments are added.
        assert evidence["score"] == min(
            100,
            100
            - 15 * len(evidence["candidate"]["soft_gates"])
            - 5
            - 1
            + evidence["market_trend_adjustment"]
            + evidence["candidate"]["leader_score_adjustment"]
            + evidence["weekly_report"]["score_adjustment"],
        )
    assert evidence["entry_confirmation"]["agreeing"] >= 2
    assert evidence["trend_quality"]["window_minutes"] == 60
    assert evidence["trend_quality"]["directional_efficiency_1h"] == 1
    assert evidence["symbol_cvd"]["windows"]["60"]["coverage"] == 1
    assert evidence["candidate"]["breadth_alignment"] == (
        "opposed" if counter_breadth else "aligned"
    )
    assert evidence["eligible_until"] == STAMP + 90
    mock_entry_parameters(api)
    api.open_entry.return_value = SimpleNamespace(id=uuid4())
    telegram = AsyncMock()
    telegram.send_message.return_value = SimpleNamespace(message_id=42)
    submitted = await worker.submit_entry(
        config,
        api,
        store,
        telegram,
        SYMBOL,
        decision(invalidation=95 if position == Position.long else 105).model_copy(
            update={"score": evidence["score"]}
        ),
    )
    assert submitted["action"] == "ENTER"
    assert submitted["notified"] is True
    telegram.send_message.assert_awaited_once()

    # Exposure emerging between assessments invalidates the previous evidence.
    api.active_futures_bots.return_value = [SimpleNamespace(pair=SYMBOL)]
    held = await worker.prepare_entries(api, store)
    assert held[0]["status"] == "held"
    assert "active futures bot" in held[0]["reason"][0]
    previous = store.previous_decision(SYMBOL)
    assert previous is not None
    assert previous["action"] == "HOLD"


@pytest.mark.asyncio
async def test_prepare_warmup_persists_snapshot_and_holds_for_next_observation(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    current = snapshot(falling=(SYMBOL,))
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.client.get_fastest_movers = AsyncMock(return_value=current)
    api.client.get_market_breadth = AsyncMock(
        return_value=MarketBreadthSeries.model_validate(breadth())
    )
    api.client.get_gainers_losers_series = AsyncMock(
        return_value=[GainersLosersSnapshot.model_validate(leader())]
    )
    api.client.get_symbols.return_value = [SimpleNamespace(id=SYMBOL)]
    store = WorkflowStore(tmp_path / "state.sqlite3")
    result = await worker.prepare_entries(api, store)
    assert result[0]["status"] == "held"
    assert "warm-up" in result[0]["reason"]
    assert store.observe(snapshot(NOW + timedelta(minutes=15))) == current


@pytest.mark.parametrize(
    "evidence",
    [
        {},
        {"candidate": {}},
        {
            "candidate": {"position": "long", "rank": 2},
            "entry_confirmation": {"agreeing": "two", "observations": {"x": 1}},
            "liquidity": {
                "tape": {"newest_at": 10},
                "book": {"spread_bps": 12.5, "depth": {"25": {}}},
            },
            "trend_quality": {"directional_efficiency_1h": 0.4},
            "entry_breadth": {"gainers": 30},
            "soft_gates": "not a list",
        },
        {
            "candidate": {"position": "short"},
            "entry_confirmation": {
                "observations": {"book_pressure": "NaN", "symbol_cvd": float("inf")}
            },
            "liquidity": {
                "tape": {"count": None, "newest_at": 10, "oldest_at": 2},
                "book": {"spread_bps": None, "depth": None},
            },
            "trend_quality": {"directional_efficiency_1h": True},
        },
    ],
)
def test_gate_description_never_fails_on_missing_or_malformed_fields(evidence):
    lines = gate_description(evidence)

    assert all(isinstance(line, str) for line in lines)
    assert "Optional score gates: no deductions" in lines


def test_gate_description_keeps_partial_lines_it_can_support():
    lines = gate_description(
        {
            "candidate": {"position": "long"},
            "liquidity": {"book": {"spread_bps": 12.5, "depth": {"25": {}}}},
            "trend_quality": {"directional_efficiency_1h": 0.4},
        }
    )

    assert "Liquidity: 12.5 bps spread (score only)" in lines
    assert "Trend quality: efficiency 0.40 (score only)" in lines


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,reason",
    [
        (
            ValueError("Symbol price precision does not fit the entry price"),
            "Symbol price precision does not fit the entry price",
        ),
        (
            ProductionApiError("Production entry settings read failed (Timeout)"),
            "Production entry settings read failed (Timeout)",
        ),
        (KeyError("private detail"), "KeyError"),
    ],
)
async def test_entry_that_cannot_be_built_is_recorded_as_not_executed(
    config, prepared, error, reason
):
    api, store, _ = prepared
    api.entry_parameters.side_effect = error
    telegram = Mock(send_message=AsyncMock())

    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())

    assert result["status"] == "not-executed"
    assert result["reason"] == reason and result["notified"] is False
    recorded = store.previous_decision(SYMBOL)
    assert recorded["action"] == "ENTRY_NOT_EXECUTED"
    assert recorded["decision"]["action"] == "ENTER"
    assert recorded["error"] == reason
    assert not worker.evidence_path(SYMBOL).exists()
    api.open_entry.assert_not_called()
    telegram.send_message.assert_not_called()


@pytest.mark.asyncio
async def test_validation_error_reason_keeps_only_its_type(config, prepared):
    api, store, _ = prepared
    try:
        EntryDecision.model_validate({"action": "ENTER"})
    except ValidationError as error:
        api.entry_parameters.side_effect = error

    result = await worker.submit_entry(
        config, api, store, Mock(send_message=AsyncMock()), SYMBOL, decision()
    )

    assert result["reason"] == "ValidationError"


@pytest.mark.asyncio
async def test_malformed_gate_evidence_does_not_stop_an_eligible_entry(
    config, prepared
):
    api, store, evidence = prepared
    evidence["liquidity"]["book"].update(spread_bps=12.5, depth={"25": {}})
    evidence["liquidity"]["tape"].update(oldest_at=STAMP - 5)
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))

    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())

    assert result["status"] == "recorded" and result["notified"] is True
    api.open_entry.assert_called_once()
    assert store.previous_decision(SYMBOL)["action"] == "AUTO_APPROVED"


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_ignores_a_price_at_the_last_close(position):
    candles = trends(position)
    live = candles["15"]["recent_candles"][-1][4]
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["soft_penalties"] == []
    assert quality["penalty_points"] == 0


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_penalizes_drift_against_the_entry(position):
    candles = trends(position)
    last_close = candles["15"]["recent_candles"][-1][4]
    against = -1 if position == Position.long else 1
    live = last_close * (1 + against * 0.006)
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["drift_vs_last_close_pct"] == pytest.approx(-0.6)
    assert len(quality["soft_penalties"]) == 1
    assert quality["penalty_points"] == PRICE_ACTION_PENALTY
    # The same distance in the entry direction is not a penalty.
    live = last_close * (1 - against * 0.006)
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["penalty_points"] == 0


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_penalizes_a_move_that_has_already_reversed(position):
    candles = trends(position)
    rows = candles["15"]["recent_candles"]
    # Spike: the last hour holds an extreme 10% beyond the current price.
    direction = 1 if position == Position.long else -1
    if direction > 0:
        rows[-2][2] = rows[-1][4] * 1.10
    else:
        rows[-2][3] = rows[-1][4] * 0.90
    live = rows[-1][4]
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["retreat_from_one_hour_extreme_pct"] > SPIKE_FADE_PCT
    assert len(quality["soft_penalties"]) == 1
    assert quality["penalty_points"] == PRICE_ACTION_PENALTY


def test_price_action_quality_costs_nothing_without_a_path_or_price():
    assert price_action_quality(
        {"candles": {}, "contract": {"lastTradePrice": 100}}, "long", STAMP
    ) == {"soft_penalties": [], "penalty_points": 0}
    assert (
        price_action_quality({"candles": trends(), "contract": {}}, "long", STAMP)[
            "penalty_points"
        ]
        == 0
    )
