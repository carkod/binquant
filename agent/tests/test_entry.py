import asyncio
import json
from copy import deepcopy
from contextlib import closing
from datetime import UTC, datetime, timedelta
from sqlite3 import connect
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
    OpenInterestHistoryPoint,
    Position,
    BotBase,
    EntryMode,
)
from pydantic import ValidationError
from telegram.error import TimedOut

from agent.entry import worker
from agent.entry.decisions import (
    EntryDecision,
    ModelEntryAssessment,
    ModelReason,
    ModelReasons,
    StopAnchor,
)
from agent.entry.proposals import EntryProposal, gate_description
from agent.entry.sizing import EntryRiskEstimate, estimate_entry_risk
from agent.api.constants import DECISION_WINDOW_SECONDS
from agent.shared.models import DecisionProvenance, MarketObservation
from agent.entry.rules import (
    ENTRY_QUOTE_SCORE_FACTOR,
    ENTRY_SCORING_REVISION,
    SPIKE_FADE_PCT,
    entry_breadth,
    entry_btc_trend,
    entry_confirmation,
    entry_eligibility_deadline,
    entry_leverage_for_score,
    entry_structure,
    entry_score_breakdown,
    open_interest_evidence,
    tape_sample_quality,
    weekly_report_evidence,
    price_action_quality,
    ranked_candidates,
    trend_quality,
)
from agent.shared.context import build_market_context, short_momentum
from agent.api.exceptions import ProductionApiError
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import (
    candle_rows,
    market_snapshot,
    mock_production,
    set_exchange_position,
)
from tests.test_lower_high_pattern import make_lower_high_df

NOW = datetime(2026, 12, 2, 12, tzinfo=UTC)
STAMP = NOW.timestamp()
SYMBOL = "SOLUSDTM"
ANCHOR_OPEN_MS = int((STAMP - 900) * 1000)


@pytest.fixture(autouse=True)
def entry_proposal_clock(monkeypatch):
    monkeypatch.setattr("agent.entry.proposals.time", lambda: worker.time())


def mock_entry_parameters(api, monkeypatch):
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    monkeypatch.setattr(
        worker,
        "estimate_entry_risk",
        Mock(return_value=EntryRiskEstimate(1.0, 0.01)),
    )
    api.allowed_leverage.side_effect = lambda _symbol, leverage: leverage
    api.entry_parameters.side_effect = (
        lambda symbol, position, entry, invalidation, **protection: BotBase(
            pair=symbol,
            market_type="FUTURES",
            position=position,
            entry_mode=protection.get("entry_mode", EntryMode.conditional_limit),
            entry_price=entry
            if protection.get("entry_mode") != EntryMode.immediate
            else None,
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
    current = entry_snapshot(falling=(SYMBOL,))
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
    api.client.get_fastest_movers.assert_awaited_once_with(limit=50)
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
        latest = entry_snapshot(at, falling=(SYMBOL,))
        api.client.get_fastest_movers.return_value = latest
        result = await worker.prepare_entries(api, WorkflowStore(database))
        assert result[0]["status"] == "held"
        assert "funds" in result[0]["reason"]
    api.market_snapshot.assert_not_called()
    api.client.get_market_breadth.assert_not_called()

    at = NOW + timedelta(minutes=75)
    clock[0] = at.timestamp()
    api.available_funds.return_value = 10
    api.client.get_fastest_movers.return_value = entry_snapshot(at, falling=(SYMBOL,))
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
    api.client.get_fastest_movers = AsyncMock(
        return_value=entry_snapshot(falling=(SYMBOL,))
    )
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


def open_interest_source(market, now, values=(100, 101, 110)):
    """5m history ending at the last completed 5m candle, oldest value first."""
    last_open = market.sources["candles_5"].data[-1][0]
    points = [
        OpenInterestHistoryPoint(
            timestamp=last_open + 300_000 - step * 300_000, open_interest=value
        )
        for step, value in enumerate(reversed(values))
    ]
    return MarketObservation(observed_at=now, data=points)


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


def entry_snapshot(at=NOW, rising=(), falling=()):
    rising_prefix = tuple(f"TOPRISE{i}USDTM" for i in range(1, 6))
    falling_prefix = tuple(f"TOPFALL{i}USDTM" for i in range(1, 6))
    return snapshot(
        at,
        rising=(*rising_prefix, *rising) if rising else (),
        falling=(*falling_prefix, *falling) if falling else (),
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


@pytest.mark.parametrize("context_interval, aligned", [(15, False), (30, True)])
def test_entry_momentum_uses_the_selected_candle_sequence(
    flow_evidence, context_interval, aligned
):
    flow_evidence["entry_context_interval"] = context_interval
    flow_evidence["candles"] = {
        "5": {"short_momentum": "UP"},
        "15": {"short_momentum": "DOWN"},
        "30": {"short_momentum": "UP"},
    }

    result = entry_confirmation(flow_evidence, Position.long)

    assert result["trend_interval_minutes"] == context_interval
    assert result["trend_aligned"] is aligned


def test_native_short_momentum_uses_a_complete_one_hour_window():
    rows = [
        [index * 300_000, 100 + index, 102 + index, 99 + index, 101 + index, 10]
        for index in range(12)
    ]
    assert short_momentum(rows, 5) == "UP"
    del rows[-2]
    assert short_momentum(rows, 5) is None


@pytest.mark.parametrize("position,side", [("long", "rising"), ("short", "falling")])
def test_new_selected_top_ten_member_is_an_entry_candidate(position, side):
    current = entry_snapshot(**{side: ("OTHERUSDTM", SYMBOL)})
    previous = snapshot(NOW - timedelta(minutes=15), **{side: ("OTHERUSDTM",)})
    counts = entry_breadth(breadth(30, 20) if position == "long" else breadth(), STAMP)
    rows = ranked_candidates(current, previous, [leader()], counts, STAMP)
    assert rows[0]["soft_gates"] == ["Already in the previous top ten"]
    assert rows[1]["soft_gates"] == []
    assert rows[1]["rank"] == 7
    assert rows[1]["position"] == position
    assert rows[1]["strategy"] == ("moonshot" if position == "long" else "skyfall")
    assert "price_change_3h_percent" not in rows[1]["mover"]


def test_entry_assesses_one_hour_ranks_six_through_twelve_on_both_sides():
    rising = tuple(f"RISE{i}USDTM" for i in range(1, 14))
    falling = tuple(f"FALL{i}USDTM" for i in range(1, 14))
    current = snapshot(rising=rising, falling=falling)
    previous = snapshot(NOW - timedelta(minutes=15))
    counts = entry_breadth(breadth(30, 20), STAMP)

    rows = ranked_candidates(current, previous, [leader()], counts, STAMP)

    assert [row["symbol"] for row in rows] == [*rising[5:12], *falling[5:12]]
    assert [row["rank"] for row in rows] == list(range(6, 13)) * 2


@pytest.mark.parametrize("side,position", [("rising", "long"), ("falling", "short")])
@pytest.mark.parametrize("fixed", [4, 12])
def test_rank_change_band_adds_candidates_and_preserves_one_hour_priority(
    side, position, fixed
):
    symbols = tuple(f"MOVER{i}USDTM" for i in range(1, 31))
    old_order = (*symbols[:fixed], *symbols[-4:], *symbols[fixed:-4])
    current = snapshot(**{side: symbols})
    previous = snapshot(NOW - timedelta(minutes=15), **{side: old_order})
    counts = entry_breadth(breadth(), STAMP)

    rows = ranked_candidates(current, previous, [leader()], counts, STAMP)

    ranked_by_move = symbols[5:12]
    ranked_by_change = symbols[fixed + 5 : fixed + 12]
    assert [row["symbol"] for row in rows] == [
        *ranked_by_move,
        *(symbol for symbol in ranked_by_change if symbol not in ranked_by_move),
    ]
    assert all(row["position"] == position for row in rows)
    assert all(row["rank_source"] == "one_hour" for row in rows[:7])
    assert all(row["rank_source"] == "rank_change" for row in rows[7:])
    assert {
        row["symbol"]: row["rank_change_rank"]
        for row in rows
        if row["rank_change_rank"] is not None
    } == {symbol: rank for rank, symbol in enumerate(ranked_by_change, 6)}
    assert "one-hour rank change" in "\n".join(
        gate_description({"candidate": rows[-1]})
    )


@pytest.mark.parametrize("returning,points", [(True, 2), (False, 3)])
def test_rank_eight_mover_earns_novelty_only_if_new(reward_evidence, returning, points):
    falling = tuple(f"FALL{i}USDTM" for i in range(1, 11))
    previous = falling if returning else (*falling[:7], "OTHERUSDTM", *falling[8:])
    candidates = ranked_candidates(
        snapshot(falling=falling),
        snapshot(NOW - timedelta(minutes=15), falling=previous),
        [leader()],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )
    reward_evidence["candidate"] = candidates[2]

    assert candidates[2]["rank"] == 8
    assert (
        entry_score_breakdown(reward_evidence)["Fresh one-hour mover"]["earned"]
        == points
    )


@pytest.mark.parametrize(
    "position,side,leader_field",
    [("long", "rising", "gainers"), ("short", "falling", "losers")],
)
@pytest.mark.parametrize(
    "leader_rank",
    [1, 3, 4, 10, 11, None],
)
def test_directional_leaderboard_rank(position, side, leader_field, leader_rank):
    symbol = "BILLUSDTM"
    movers = entry_snapshot(**{side: (symbol,)})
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


@pytest.mark.parametrize(
    "side,leader_field,opposite_field",
    [("rising", "gainers", "losers"), ("falling", "losers", "gainers")],
)
@pytest.mark.parametrize(
    "old_rank,new_rank,gap_minutes",
    [
        (8, 5, 30),
        (8, 9, 30),
        (None, 5, 30),
        (8, None, 30),
        (8, 5, 60),
    ],
)
def test_24h_rank_movement_remains_notice_context_without_points(
    reward_evidence,
    side,
    leader_field,
    opposite_field,
    old_rank,
    new_rank,
    gap_minutes,
):
    def symbols_at_rank(rank):
        if rank is None:
            return ()
        return tuple(f"OTHER{i}USDTM" for i in range(1, rank)) + (SYMBOL,)

    latest = leader(**{leader_field: symbols_at_rank(new_rank)})
    older = leader(
        NOW - timedelta(minutes=gap_minutes),
        **{
            leader_field: symbols_at_rank(old_rank),
            opposite_field: (SYMBOL,) if old_rank is None else (),
        },
    )
    candidate = ranked_candidates(
        entry_snapshot(**{side: (SYMBOL,)}),
        snapshot(NOW - timedelta(minutes=15)),
        [latest, older, latest],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )[0]
    reward_evidence["candidate"] = candidate

    assert "Directional rank climb" not in entry_score_breakdown(reward_evidence)
    details = gate_description(reward_evidence)
    if old_rank is not None and new_rank is not None and gap_minutes <= 45:
        assert f"Directional leaderboard: #{old_rank} → #{new_rank}" in details
    else:
        assert not any(line.startswith("Directional leaderboard") for line in details)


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


def test_weekly_report_includes_the_fresh_listing():
    result = weekly_report_evidence(SYMBOL, weekly_report(), STAMP)

    assert result["report_date"] == "2026-11-29"
    # Report-date prices are not live data, so they stay out of the evidence.
    assert "spot_price_usd" not in result["asset"]
    assert result["asset"]["thesis"] == "Fee-funded buybacks."


def test_weekly_report_dated_seven_days_ago_is_still_fresh():
    result = weekly_report_evidence(
        SYMBOL, weekly_report(report_date="2026-11-25"), STAMP
    )
    assert "asset" in result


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
def test_weekly_report_without_a_fresh_listing_has_no_asset(symbol, report):
    assert "asset" not in weekly_report_evidence(symbol, report, STAMP)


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


def test_down_market_prioritizes_shorts_but_also_assesses_rising_longs():
    rows = ranked_candidates(
        entry_snapshot(rising=("A", "B", "C"), falling=(SYMBOL,)),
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
        entry_snapshot(rising=("BILLUSDTM",), falling=(SYMBOL,)),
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
    current = entry_snapshot(falling=(SYMBOL,))
    current.losers[5].price_change_3h_percent = -change if change is not None else None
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
    current = entry_snapshot(falling=(SYMBOL,))
    current.losers[5].price_change_1h_percent = move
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
        entry_snapshot(**{side: (symbol,)}),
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
    current = entry_snapshot(falling=(SYMBOL,))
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


def test_deeper_fetch_extends_an_existing_observation_without_losing_ranks(tmp_path):
    store = WorkflowStore(tmp_path / "entries.sqlite3")
    now = datetime.now(UTC)
    movers = tuple(f"MOVER{i}USDTM" for i in range(50))
    short_snapshot = snapshot(now, rising=movers[:10])
    deep_snapshot = snapshot(now, rising=movers)
    store.observe(short_snapshot)
    store.observe(deep_snapshot)
    store.observe(short_snapshot)

    assert store.observe(snapshot(now + timedelta(minutes=15))) == deep_snapshot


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
        "entry_pullback": {"hold": False},
        "source_times": dict.fromkeys(("contract", "book", "trades"), STAMP),
        "symbol_cvd": {
            "updated_at": (NOW - timedelta(seconds=20)).isoformat(),
            "stale": False,
            "windows": {"15": {"coverage": 1.0, "delta_usdt": 1.0}},
        },
        "liquidity": {"book": {"exchange_at": STAMP}, "tape": {"newest_at": STAMP}},
        "candles": {
            "5": {
                "recent_candles": [
                    [ANCHOR_OPEN_MS, 100, 102, 96, 101, 100],
                    [ANCHOR_OPEN_MS + 300_000, 101, 103, 96, 102, 100],
                    [ANCHOR_OPEN_MS + 600_000, 102, 104, 98, 103, 100],
                ]
            },
            "15": {"last_closed_at": STAMP},
            "60": {"last_closed_at": STAMP},
        },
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
    mock_entry_parameters(api, monkeypatch)
    api.open_entry.return_value = SimpleNamespace(
        id=uuid4(), entry_expires_at=(STAMP + 900) * 1000
    )
    store = WorkflowStore(tmp_path / "state.sqlite3")
    return api, store, evidence


def model_assessment(
    *, supporting: int, reason: str = "Assessed setup"
) -> ModelEntryAssessment:
    """Notes at their longest, to test the full length of a notice."""
    return ModelEntryAssessment(
        reasons=ModelReasons(
            **{
                name: ModelReason(supports=index < supporting, note="n" * 80)
                for index, name in enumerate(ModelReasons.model_fields)
            }
        ),
        reason=reason,
    )


def decision(action="ENTER", entry=100, invalidation=95, mode="conditional_limit"):
    return EntryDecision(
        action=action,
        score=80,
        entry_mode=mode if action == "ENTER" else None,
        entry_price=entry,
        entry_expires_at=None,
        invalidation_price=invalidation,
        stop_anchor=StopAnchor(interval_minutes=5, open_time_ms=ANCHOR_OPEN_MS)
        if action == "ENTER"
        else None,
        trailing_profit=3.6 if action == "ENTER" else None,
        trailing_deviation=1.2 if action == "ENTER" else None,
        methods=["structure", "CVD"],
        timeframes=["15m", "1h"],
        reason="Orderly higher low and sustained buying pressure.",
    )


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_old_stop_anchor_is_eligible_until_a_completed_close_breaks_it(position):
    stamp = int(STAMP * 1000)
    opened_at = stamp - 7_200_000
    anchor = StopAnchor(interval_minutes=5, open_time_ms=opened_at)
    buy = position == Position.long
    proposal = decision(invalidation=95 if buy else 105).model_copy(
        update={"stop_anchor": anchor}
    )
    anchor_row = [opened_at, 100, 104, 96, 100, 1]
    retest = [stamp - 300_000, 100, 104, 96, 100, 1]
    later = [
        stamp - 180_000,
        100,
        104.5 if not buy else 104,
        95.5 if buy else 96,
        100,
        1,
    ]
    evidence = {
        "captured_at": STAMP,
        "candles": {
            "5": {"recent_candles": [anchor_row, retest]},
            "3": {"recent_candles": [later]},
        },
    }
    assert worker.stop_anchor_issue(evidence, position, proposal) is None
    # A candle can open beyond the anchor and recover by its close.
    later[1] = 95.5 if buy else 104.5
    later[4] = 96 if buy else 104
    assert worker.stop_anchor_issue(evidence, position, proposal) is None
    later[1] = 100
    later[4] = 95.5 if buy else 104.5
    assert "closed beyond the stop anchor" in (
        worker.stop_anchor_issue(evidence, position, proposal) or ""
    )
    # The same price on a forming candle cannot break the anchor.
    later[0] += 60_000
    assert worker.stop_anchor_issue(evidence, position, proposal) is None


@pytest.mark.asyncio
async def test_broken_stop_anchor_holds_before_entry_creation(config, prepared):
    api, store, evidence = prepared
    evidence["candles"]["5"]["recent_candles"][-1][3:5] = [95.5, 95.75]
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())

    outcome = await worker.submit_entry(
        config, api, store, telegram, SYMBOL, decision()
    )

    assert outcome["action"] == "HOLD"
    assert "closed beyond the stop anchor" in outcome["reason"]
    assert store.previous_decision(SYMBOL)["action"] == "HOLD"
    api.entry_parameters.assert_not_called()
    api.open_entry.assert_not_called()
    telegram.send_message.assert_not_called()


@pytest.mark.parametrize("short", [False, True])
def test_stretched_entry_waits_for_closed_pullback_and_unchased_resume(short):
    rows = [
        [int((STAMP - (4 - index) * 300) * 1000), *prices, 100]
        for index, prices in enumerate(
            [
                (98, 100, 97, 99),
                (99, 102, 98, 102),
                (102, 102, 99, 100),
                (100, 103, 100, 102.5),
            ]
        )
    ]
    if short:
        rows = [
            [at, 200 - op, 200 - lo, 200 - hi, 200 - close, volume]
            for at, op, hi, lo, close, volume in rows
        ]
    position = Position.short if short else Position.long
    side = "bid" if short else "ask"
    evidence: dict = {
        "candles": {
            "5": {
                "indicators": {"rsi": 25 if short else 75},
                "recent_candles": rows,
            },
        },
        "liquidity": {"book": {side: 97.5 if short else 102.5}},
    }
    assert worker.entry_pullback(evidence, position, STAMP - 1)["hold"]
    plan = worker.entry_pullback(evidence, position, STAMP)
    assert not plan["hold"]
    assert plan["initial_stop"] > 101 if short else plan["initial_stop"] < 99
    evidence["liquidity"]["book"][side] = 94 if short else 106
    assert worker.entry_pullback(evidence, position, STAMP)["hold"]


@pytest.mark.parametrize(
    ("position", "side", "quote", "limit"),
    [(Position.long, "ask", 100.5, 101), (Position.short, "bid", 99.5, 99)],
)
def test_unconfirmed_entry_keeps_the_stretch_boundary_it_passed(
    position, side, quote, limit
):
    """A 100 close with a typical 2.0 range stretches beyond half a range."""
    rows = [
        [int((STAMP - (4 - i) * 300) * 1000), 100, 101, 99, 100, 100] for i in range(4)
    ]
    evidence: dict = {
        "candles": {"5": {"recent_candles": rows}},
        "liquidity": {"book": {side: quote}},
    }
    plan = worker.entry_pullback(evidence, position, STAMP)
    assert not plan["hold"]
    assert "trigger" not in plan
    assert plan["stretch_limit"] == limit


@pytest.mark.parametrize(
    ("position", "side", "limit"),
    [(Position.long, "ask", 100 / 0.99), (Position.short, "bid", 100 / 1.01)],
)
def test_stretch_limit_follows_an_atr_range_that_scales_with_the_quote(
    position, side, limit
):
    """A 100 close with 2% ATR and a 0.50 median range stays unstretched to the limit."""
    rows = [
        [int((STAMP - (4 - i) * 300) * 1000), 100, 100.25, 99.75, 100, 100]
        for i in range(4)
    ]
    evidence: dict = {
        "candles": {"5": {"recent_candles": rows, "atr_pct": {"14": 2}}},
        "liquidity": {"book": {side: 100}},
    }
    plan = worker.entry_pullback(evidence, position, STAMP)
    assert plan["stretch_limit"] == pytest.approx(limit)

    direction = 1 if position == Position.long else -1
    for offset, stretched in ((-1e-6, False), (1e-6, True)):
        evidence["liquidity"]["book"][side] = limit + direction * offset
        plan = worker.entry_pullback(evidence, position, STAMP)
        assert plan["stretched"] is stretched


@pytest.mark.asyncio
async def test_entry_proposal_estimates_risk_at_initial_stop_with_a_wider_15m_swing(
    prepared,
    monkeypatch,
):
    api, _, evidence = prepared
    estimate_entry_risk = Mock(return_value=EntryRiskEstimate(1.0, 0.01))
    monkeypatch.setattr(worker, "estimate_entry_risk", estimate_entry_risk)
    evidence["entry_structure"] = {"second_swing_price": 94}
    evidence["entry_pullback"] = {
        "hold": False,
        "initial_stop": 98,
        "trigger": 99.5,
        "max_chase": 1,
        "buffer": 1,
    }
    proposal = await worker.build_entry_proposal(
        api,
        SYMBOL,
        "long",
        decision(invalidation=98).model_copy(update={"stop_anchor": None}),
        evidence,
    )
    assert proposal.invalidation_price == 98
    assert proposal.risk_stop == 98
    assert proposal.parameters.fiat_order_size == 10
    assert proposal.risk_budget == worker.ENTRY_RISK_USDT
    estimate_entry_risk.assert_called_once_with(
        api,
        proposal.parameters,
        100,
        98,
        trigger=99.5,
        max_chase=1,
        stretch_limit=None,
        requires_pullback=False,
        stop_boundary=None,
        tick_size=None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "interval,wick,stop",
    [(3, 98, 97.5), (5, 96, 95), (15, 93, 92), (30, 91, 90)],
)
async def test_entry_sends_buffered_swing_stop_for_the_selected_timeframe(
    config, prepared, interval, wick, stop
):
    api, store, evidence = prepared
    opened_at = int((STAMP - 1800) * 1000)
    evidence["candles"].setdefault(str(interval), {}).setdefault(
        "recent_candles", []
    ).insert(0, [opened_at, 99, 100, wick, 99, 100])
    evidence["stop_anchors"] = {
        str(interval): [{"open_time": opened_at, "price": wick}]
    }
    if interval == 3:
        evidence["entry_pullback"]["initial_stop"] = 95
        evidence["entry_pullback"]["anchor_open_time_ms"] = ANCHOR_OPEN_MS
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())
    choice = decision(invalidation=stop).model_copy(
        update={
            "stop_anchor": StopAnchor(interval_minutes=interval, open_time_ms=opened_at)
        }
    )

    await worker.submit_entry(config, api, store, telegram, SYMBOL, choice)

    assert api.entry_parameters.call_args.args[3] == stop
    api.open_entry.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("later_close", [95.5, 96.5])
async def test_alternate_stop_cannot_bypass_a_broken_5m_setup(
    config, prepared, later_close
):
    api, store, evidence = prepared
    opened_at = int((STAMP - 1800) * 1000)
    evidence["entry_pullback"] = {
        "hold": False,
        "stretched": True,
        "anchor_open_time_ms": ANCHOR_OPEN_MS,
        "initial_stop": 95,
        "trigger": 99.5,
        "max_chase": 1,
    }
    evidence["candles"]["15"]["recent_candles"] = [[opened_at, 99, 100, 94, 99, 100]]
    evidence["candles"]["1"] = {
        "recent_candles": [[int((STAMP - 120) * 1000), 97, 98, 95, later_close, 100]]
    }
    evidence["stop_anchors"] = {"15": [{"open_time": opened_at, "price": 94}]}
    api.entry_executable_quote.return_value = 100
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    choice = decision(invalidation=93).model_copy(
        update={"stop_anchor": StopAnchor(interval_minutes=15, open_time_ms=opened_at)}
    )

    result = await worker.submit_entry(
        config, api, store, Mock(send_message=AsyncMock()), SYMBOL, choice
    )

    if later_close < 96:
        assert result["action"] == "HOLD"
        assert "1m candle closed beyond the stop anchor at 96" in result["reason"]
        api.entry_parameters.assert_not_called()
        api.open_entry.assert_not_called()
    else:
        assert result["action"] == "ENTER"
        assert api.entry_parameters.call_args.args[3] == 93
        api.open_entry.assert_called_once()


@pytest.mark.asyncio
async def test_entry_holds_without_a_stop_anchor(config, prepared):
    api, store, _ = prepared

    result = await worker.submit_entry(
        config,
        api,
        store,
        Mock(),
        SYMBOL,
        decision().model_copy(update={"stop_anchor": None}),
    )

    assert result["action"] == "HOLD"
    assert "verifiable stop anchor" in result["reason"]
    api.open_entry.assert_not_called()


@pytest.mark.asyncio
async def test_entry_holds_when_the_selected_candle_is_not_a_confirmed_anchor(
    config, prepared
):
    api, store, evidence = prepared
    evidence["stop_anchors"] = {"5": [], "15": []}
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))

    result = await worker.submit_entry(config, api, store, Mock(), SYMBOL, decision())

    assert result["action"] == "HOLD"
    assert "intact swing or range" in result["reason"]
    api.open_entry.assert_not_called()


def test_continuation_requires_intact_5m_swing_inside_confirmed_15m_structure():
    lows = [98, 100, 101, 99, 100, 101, 102, 103]
    rows = [
        [
            int((STAMP - (len(lows) - index) * 300) * 1000),
            low + 1,
            low + 2,
            low,
            low + 1,
            100,
        ]
        for index, low in enumerate(lows)
    ]
    evidence: dict = {
        "candles": {
            "5": {
                "indicators": {"rsi": 80},
                "short_momentum": "UP",
                "recent_candles": rows,
            },
            "15": {"short_momentum": "UP"},
        },
        "entry_structure": {"second_swing_price": 98},
        "liquidity": {"book": {"ask": 104.2}},
    }
    plan = worker.entry_pullback(evidence, Position.long, STAMP)
    assert plan["stretched"] and not plan["hold"]
    assert 98 < plan["initial_stop"] < 99
    evidence["entry_structure"]["second_swing_price"] = 100
    assert worker.entry_pullback(evidence, Position.long, STAMP)["hold"]


@pytest.mark.parametrize(
    "score,leverage",
    [
        (0, 1),
        (19, 1),
        (20, 1),
        (30, 1),
        (40, 1),
        (41, 2),
        (60, 2),
        (61, 3),
        (80, 3),
        (81, 5),
        (100, 5),
    ],
)
def test_entry_leverage_tiers_follow_final_score(score, leverage):
    assert entry_leverage_for_score(score) == leverage


@pytest.mark.parametrize("score", [-1, 101])
def test_entry_leverage_rejects_scores_outside_decision_range(score):
    with pytest.raises(ValueError, match="between 0 and 100"):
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
@pytest.mark.parametrize("source", ["contract", "book", "trades"])
async def test_entry_rejects_expired_mandatory_sources_while_snapshot_is_still_fresh(
    config, prepared, monkeypatch, source
):
    api, store, evidence = prepared
    evidence["source_times"][source] = STAMP - 290
    evidence["eligible_until"] = entry_eligibility_deadline(evidence)
    assert evidence["eligible_until"] == STAMP + 10
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    monkeypatch.setattr(worker, "time", lambda: STAMP + 11)
    with pytest.raises(ValueError, match="blocked or stale"):
        await worker.submit_entry(config, api, store, None, SYMBOL, decision())
    assert store.previous_decision(SYMBOL) is None


def test_flow_that_was_fresh_at_preparation_lasts_for_the_decision_window(prepared):
    """A slow model decision must not expire a book or CVD that passed its check."""
    _, _, evidence = prepared
    evidence["symbol_cvd"]["updated_at"] = (NOW - timedelta(seconds=80)).isoformat()
    evidence["liquidity"]["book"]["exchange_at"] = STAMP - 170
    evidence["liquidity"]["tape"]["newest_at"] = STAMP - 590

    assert entry_eligibility_deadline(evidence) == STAMP + DECISION_WINDOW_SECONDS


@pytest.mark.asyncio
@pytest.mark.parametrize("agrees,expires", [(True, STAMP + 10), (False, STAMP + 100)])
async def test_open_interest_vote_expires_with_its_exchange_point(
    config, prepared, monkeypatch, agrees, expires
):
    api, store, evidence = prepared
    # Every other source stays valid for 100 seconds after the preparation.
    for name in ("contract", "book", "trades"):
        evidence["source_times"][name] = STAMP - 200
    evidence["candidate"]["snapshot_recorded_at"] = STAMP - 800
    evidence["entry_breadth"]["observed_at"] = STAMP - 1100
    evidence["candles"].pop("60", None)
    baseline = entry_eligibility_deadline(evidence)
    # A delayed exchange point 590 seconds old, fetched moments ago.
    evidence["open_interest"] = {
        "status": "fresh",
        "agrees": agrees,
        "observed_at": STAMP,
        "latest_point_at": (STAMP - 590) * 1000,
    }
    assert entry_eligibility_deadline(evidence) == min(baseline, expires)
    evidence["eligible_until"] = entry_eligibility_deadline(evidence)
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    monkeypatch.setattr(worker, "time", lambda: STAMP + 11)
    if agrees:
        with pytest.raises(ValueError, match="blocked or stale"):
            await worker.submit_entry(config, api, store, None, SYMBOL, decision())
    else:
        assert evidence["eligible_until"] > STAMP + 11


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes", [15, 30])
@pytest.mark.parametrize("submit_offset", [-1, 0, 20])
async def test_entry_expires_at_the_next_selected_momentum_close(
    config, prepared, monkeypatch, minutes, submit_offset
):
    api, store, evidence = prepared
    prepared_at = STAMP - 15
    evidence["captured_at"] = prepared_at
    evidence["candidate"]["snapshot_recorded_at"] = prepared_at
    evidence["entry_breadth"]["observed_at"] = prepared_at
    evidence["entry_context_interval"] = minutes
    evidence["candles"][str(minutes)] = {"last_closed_at": STAMP - minutes * 60}
    assert entry_eligibility_deadline(evidence) == STAMP
    # Simulate an evidence file saved before the old one-minute grace was removed.
    evidence["eligible_until"] = STAMP + 60
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    monkeypatch.setattr(worker, "time", lambda: STAMP + submit_offset)

    if submit_offset < 0:
        outcome = await worker.submit_entry(
            config, api, store, None, SYMBOL, decision()
        )
        assert outcome["action"] == "ENTER"
    else:
        with pytest.raises(ValueError, match="blocked or stale; prepare again"):
            await worker.submit_entry(config, api, store, None, SYMBOL, decision())
        api.active_futures_bots.assert_not_called()
        assert store.previous_decision(SYMBOL) is None


@pytest.mark.asyncio
async def test_entry_sources_must_remain_fresh_through_the_live_exposure_check(
    config, prepared, monkeypatch
):
    api, store, _ = prepared
    clock = [STAMP]
    monkeypatch.setattr(worker, "time", lambda: clock[0])

    def read_bots():
        clock[0] = STAMP + DECISION_WINDOW_SECONDS + 1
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
        evidence["captured_at"] -= 301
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
async def test_turnover_only_evidence_cannot_open_a_bot(config, prepared):
    api, store, evidence = prepared
    evidence["candidate"]["side"] = "Relative turnover"
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))

    with pytest.raises(ValueError, match="candidate source is no longer eligible"):
        await worker.submit_entry(config, api, store, AsyncMock(), SYMBOL, decision())

    api.open_entry.assert_not_called()


@pytest.mark.asyncio
async def test_prepared_entry_with_retired_scoring_cannot_open_a_bot(config, prepared):
    api, store, evidence = prepared
    evidence["scoring_revision"] = "entry-v5"
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))

    with pytest.raises(ValueError, match="Entry scoring has changed"):
        await worker.submit_entry(config, api, store, AsyncMock(), SYMBOL, decision())

    api.open_entry.assert_not_called()


@pytest.mark.asyncio
async def test_hold_records_reason_with_null_prices(config, prepared):
    api, store, _ = prepared
    result = await worker.submit_entry(
        config, api, store, None, SYMBOL, decision("HOLD", None, None)
    )
    assert result["action"] == "HOLD"
    assert store.previous_decision(SYMBOL)["invalidation_price"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("action,score", [("ENTER", 5), ("HOLD", 95)])
async def test_the_model_action_decides_the_entry_not_the_rule_score(
    config, prepared, monkeypatch, action, score
):
    api, store, evidence = prepared
    evidence["score"] = score
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    mock_entry_parameters(api, monkeypatch)
    api.open_entry.return_value = SimpleNamespace(
        id=uuid4(), entry_expires_at=(STAMP + 900) * 1000
    )
    choice = decision() if action == "ENTER" else decision("HOLD", None, None)

    result = await worker.submit_entry(
        config,
        api,
        store,
        Mock(send_message=AsyncMock()),
        SYMBOL,
        choice.model_copy(update={"score": score}),
    )

    assert result["action"] == action
    assert api.open_entry.call_count == (action == "ENTER")
    if action == "ENTER":
        assert api.entry_parameters.call_args.kwargs["futures_leverage"] == 1


@pytest.mark.asyncio
async def test_entry_opens_a_bot_and_reports_status(config, prepared, monkeypatch):
    api, store, evidence = prepared
    api.open_entry.return_value = SimpleNamespace(
        id=uuid4(), entry_expires_at=(STAMP + 900) * 1000
    )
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

    status = await worker.open_bot(config, api, store, telegram, proposal, evidence)

    assert status == "opened"
    api.open_entry.assert_called_once()
    assert api.open_entry.call_args.args[1] == STAMP + 120
    message = telegram.send_message.await_args.kwargs
    assert "BOT OPENED · conditional limit submitted" in message["text"]
    assert "• <b>Entry expires</b>: 2026-12-02 12:15:00 UTC" in message["text"]
    assert message["reply_markup"] is None
    assert store.previous_decision(SYMBOL)["action"] == "BOT_OPENED"


@pytest.mark.asyncio
async def test_cancelled_auto_entry_waits_for_write_and_settles_claim(config, prepared):
    api, store, evidence = prepared
    opened = SimpleNamespace(id=uuid4(), entry_expires_at=(STAMP + 900) * 1000)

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
        worker.open_bot(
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
    assert "BOT OPENED" in message["text"]
    assert "• <b>Available funds</b>: 100 USDT" in message["text"]
    assert message["text"].index("Score") < message["text"].index("Available funds")
    assert message["text"].startswith(
        "<b>✅ BOT OPENED · conditional limit submitted</b>"
    )
    assert f">{SYMBOL}</a> · LONG</b>" in message["text"]
    assert "<b>Score</b>: 80/100" in message["text"]
    assert "<b>3x</b>" in message["text"]
    assert api.entry_parameters.call_args.kwargs["futures_leverage"] == 3
    assert decision().reason not in message["text"]
    assert message["reply_markup"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "position,bid,ask,tick,expected",
    [
        ("long", 99, 100.20, 0.01, 1),
        ("long", 99, 100.50, 0.01, 0),
        ("long", 99, None, 0.01, 0),
        ("short", 99, 100, 0.01, 0),
        ("short", 99.50, 100, 0.50, 1),
    ],
)
async def test_proposed_entry_quote_bonus_is_optional_and_uses_executable_side(
    prepared, position, bid, ask, tick, expected
):
    api, _, evidence = prepared
    api.entry_executable_quote.return_value = bid if position == "short" else ask
    evidence["contract"] = {"tickSize": tick}
    evidence["score_breakdown"] = {
        ENTRY_QUOTE_SCORE_FACTOR: {"earned": 0, "possible": 1},
    }
    invalidation = 95 if position == "long" else 105
    proposal = await worker.build_entry_proposal(
        api, SYMBOL, position, decision(invalidation=invalidation), evidence
    )

    assert proposal.score == evidence["proposal_score"] == 80 + expected
    assert proposal.score_breakdown[ENTRY_QUOTE_SCORE_FACTOR]["earned"] == expected
    assert proposal.parameters.futures_leverage == (5 if expected else 3)
    api.entry_executable_quote.assert_called_once_with(SYMBOL, position)
    assert any(
        line.startswith("Entry quote gap:") for line in proposal.gate_analysis
    ) == ((bid if position == "short" else ask) is not None)
    assert evidence["score"] == 80


@pytest.mark.asyncio
@pytest.mark.parametrize("position,invalidation", [("long", 95), ("short", 105)])
async def test_quote_bonus_leverage_sets_estimated_risk_at_configured_margin(
    config, prepared, monkeypatch, position, invalidation
):
    api, store, evidence = prepared
    monkeypatch.setattr(worker, "estimate_entry_risk", estimate_entry_risk)
    api.entry_executable_quote.return_value = 100
    api.contract_spec.return_value = SimpleNamespace(
        symbol=SYMBOL, multiplier=0.01, lot_size=1, min_notional=0
    )
    evidence["contract"] = {"tickSize": 0.01}
    evidence["score_breakdown"] = {
        ENTRY_QUOTE_SCORE_FACTOR: {"earned": 0, "possible": 1},
    }

    evidence["candidate"]["position"] = position
    if position == "short":
        evidence["candles"]["5"]["recent_candles"][0][2] = 104
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())

    await worker.submit_entry(
        config, api, store, telegram, SYMBOL, decision(invalidation=invalidation)
    )

    parameters = api.open_entry.call_args.args[0]
    assert parameters.futures_leverage == 5
    assert parameters.fiat_order_size == 10
    assert parameters.stop_loss == 5
    assert (
        f"Estimated loss at {invalidation:g}</b>: 2.50 USDT"
        in (telegram.send_message.await_args.kwargs["text"])
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("position", ["long", "short"])
@pytest.mark.parametrize(
    "distance,quote_bonus,held",
    [(9.96, False, False), (10.01, False, True), (9.96, True, True)],
)
async def test_entry_caps_tick_rounded_stop_risk_at_final_leverage(
    config, prepared, monkeypatch, position, distance, quote_bonus, held
):
    api, store, evidence = prepared
    monkeypatch.setattr(worker, "estimate_entry_risk", estimate_entry_risk)
    api.entry_executable_quote.return_value = 100
    api.contract_spec.return_value = SimpleNamespace(
        symbol=SYMBOL, multiplier=0.01, lot_size=1, min_notional=0
    )
    evidence["contract"] = {"tickSize": 0.1}
    evidence["candidate"]["position"] = position
    if position == "short":
        evidence["candles"]["5"]["recent_candles"][0][2] = 104
    if quote_bonus:
        evidence["score_breakdown"] = {
            ENTRY_QUOTE_SCORE_FACTOR: {"earned": 0, "possible": 1}
        }
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())
    invalidation = 100 - distance if position == "long" else 100 + distance

    outcome = await worker.submit_entry(
        config, api, store, telegram, SYMBOL, decision(invalidation=invalidation)
    )

    if held:
        assert outcome["action"] == "HOLD"
        assert "exceeds the entry risk cap (3.00 USDT)" in outcome["reason"]
        api.open_entry.assert_not_called()
        telegram.send_message.assert_not_called()
    else:
        assert outcome["action"] == "ENTER"
        parameters = api.open_entry.call_args.args[0]
        assert parameters.fiat_order_size == 10
        assert parameters.futures_leverage == 3
        assert "3.00 USDT" in telegram.send_message.await_args.kwargs["text"]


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
    assert store.previous_decision(SYMBOL)["action"] == "BOT_OPENED"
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

    schema = EntryDecision.model_json_schema()
    # Structured output requires every key, including nullable fields.
    schema["required"] = list(schema["properties"])
    # A supplied decision file can leave the assessment out; the model cannot.
    schema["properties"]["model_assessment"] = {"$ref": "#/$defs/ModelEntryAssessment"}
    assert json.loads((AGENT_DIR / "entry/response.schema.json").read_text()) == schema


@pytest.mark.asyncio
async def test_shared_context_supports_a_flat_entry_without_inventing_position_risk():
    api = Mock()
    mock_production(api, STAMP, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    snapshot = market_snapshot(STAMP)
    from unittest.mock import patch

    with patch("agent.shared.context.time", return_value=STAMP):
        evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)
    assert evidence["blockers"] == []
    assert evidence["liquidity"]["book"]["position_vs_exit_depth_25bps"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("sparse_5m", [False, True])
async def test_entry_prepares_without_hourly_candles_when_short_history_is_valid(
    tmp_path, monkeypatch, sparse_5m
):
    from agent.api.production import ProductionApi
    from agent.shared import context

    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    monkeypatch.setattr(worker, "entry_pullback", lambda *_: {"hold": False})
    monkeypatch.setattr(
        worker, "entry_structure", lambda *_args: {"second_swing_price": 109.5}
    )
    build_candle_context = context.candle_context

    def candle_context_with_known_indicators(raw, minutes, now, position):
        result = build_candle_context(raw, minutes, now, position)
        result["indicators"].update(rsi=75 if minutes == 3 else 55)
        if minutes == 5:
            result["indicators"]["14_ATR"] = 1
        return result

    monkeypatch.setattr(context, "candle_context", candle_context_with_known_indicators)

    current = entry_snapshot(rising=(SYMBOL,))
    store = WorkflowStore(tmp_path / "entries.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    native_15m = market.sources.pop("candles_15").data
    native_5m = market.sources.pop("candles_5").data
    market.sources.pop("candles_60")

    api = Mock(spec=ProductionApi)
    api.client = Mock()
    api.active_futures_bots.return_value = []
    api.market_snapshot.side_effect = lambda pair, known=None: (
        market if pair == SYMBOL else market_snapshot(STAMP)
    )
    api.entry_screen.side_effect = lambda _pair: market
    api.market_candle_fallbacks.return_value = {
        5: {
            "observed_at": STAMP,
            "data": native_5m[-1::-2][::-1]
            if sparse_5m
            else [bar for i, bar in enumerate(native_5m) if i % 5 != 0],
            "source_interval": "5min",
        },
        15: {
            "observed_at": STAMP,
            "data": native_15m,
            "source_interval": "15min",
        },
        60: {"error": "Unavailable"},
    }
    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    set_exchange_position(api, SYMBOL, 0)
    api.client.get_fastest_movers.return_value = current
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        breadth(30, 20)
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    api.market_candle_fallbacks.assert_called_once_with(SYMBOL, {1, 5, 15, 30, 60})
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candle_fallbacks"]["15"] == {
        "source": "kucoin_futures_uta",
        "interval": "15min",
        "observed_at": STAMP,
        "bars": 120,
    }
    assert "60" not in evidence["candles"]
    assert evidence["candles"]["5"]["indicators"]["rsi"] == 55
    assert evidence["candles"]["5"]["indicators"]["14_ATR"] == 1
    points = evidence["score_breakdown"]
    assert "Room before momentum stretches" not in points
    assert "Estimated swing stop distance" not in points
    assert evidence["eligible_until"] == STAMP + DECISION_WINDOW_SECONDS
    assert evidence["blockers"] == []


@pytest.mark.asyncio
async def test_prepare_refreshes_btc_breadth_after_hourly_close(tmp_path, monkeypatch):
    before = STAMP - 2
    after = STAMP + 10
    now = before
    symbols = (SYMBOL, "ETHUSDTM", "XRPUSDTM")
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: now)
    monkeypatch.setattr("agent.shared.context.time", lambda: now)
    monkeypatch.setattr(worker, "entry_pullback", lambda *_: {"hold": False})
    store = WorkflowStore(tmp_path / "entries.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    at = datetime.fromtimestamp(before, UTC)
    api = Mock()
    mock_production(api, before, SimpleNamespace(pair=SYMBOL))
    set_exchange_position(api, SYMBOL, 0)
    api.active_futures_bots.return_value = []
    api.client.get_symbols.return_value = [SimpleNamespace(id=pair) for pair in symbols]
    api.client.get_fastest_movers.return_value = entry_snapshot(at, rising=symbols)
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        breadth(30, 20, at)
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader(at))
    ]

    def snapshot_for(pair):
        nonlocal now
        now = before if pair == SYMBOL else after
        market = market_snapshot(now)
        market.symbol = pair
        market.sources["contract"].data["symbol"] = pair
        return market

    api.market_snapshot.side_effect = snapshot_for
    # The clock follows the candidates, so prepare them in order.
    monkeypatch.setattr(worker, "MAX_PARALLEL_PREPARATIONS", 1)
    api.futures_market.get_completed_klines.side_effect = (
        lambda _symbol, minutes, count, cutoff_ms: candle_rows(
            cutoff_ms / 1000, minutes, count
        )
    )

    results = await worker.prepare_entries(api, store)

    assert [(row["symbol"], row["status"]) for row in results] == [
        (pair, "ready") for pair in symbols
    ]
    for pair, close in zip(symbols, (STAMP - 3600, STAMP, STAMP), strict=True):
        evidence = json.loads(worker.evidence_path(pair).read_text())["evidence"]
        assert evidence["score_breakdown"]["Market breadth"]["earned"] == 14
        assert evidence["btc_trend"]["closed_at"] == close
    assert api.futures_market.get_completed_klines.call_count == 2


@pytest.fixture
def flow_evidence():
    return {
        "candles": {"15": {"short_momentum": "UP"}},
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


@pytest.mark.parametrize(
    "seconds,count,representative", [(60, 20, True), (59, 20, False), (60, 19, False)]
)
def test_tape_sample_quality(flow_evidence, seconds, count, representative):
    tape = flow_evidence["liquidity"]["tape"]
    tape.update(oldest_at=STAMP - seconds, count=count)
    quality = tape_sample_quality(flow_evidence)
    assert quality["tape_representative"] is representative
    assert quality["tape_window_seconds"] == seconds


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "support",
    [
        (True, True, False, False),
        (True, False, True, False),
        (False, True, True, False),
        (True, False, False, True),
        (False, False, True, True),
        (True, False, False, False),
        (False, False, False, True),
        (True, True, True, True),
    ],
)
def test_two_of_four_entry_confirmations_count_distinct_sources(
    flow_evidence, position, support
):
    direction = 1 if position == Position.long else -1
    values = [direction if matches else -direction for matches in support[:3]]
    flow_evidence["liquidity"]["book"]["depth"]["50"]["imbalance"] = values[0]
    flow_evidence["liquidity"]["tape"]["imbalance"] = values[1]
    flow_evidence["symbol_cvd"]["windows"]["15"] = {
        "coverage": 1,
        "delta_usdt": values[2],
    }
    flow_evidence["candles"]["15"]["short_momentum"] = (
        "UP" if position == Position.long else "DOWN"
    )
    flow_evidence["open_interest"] = {"agrees": support[3], "oi_growth_5m": 1.5}
    result = entry_confirmation(flow_evidence, position)
    assert set(result["votes"]) == {
        "book_pressure",
        "recent_tape",
        "symbol_cvd",
        "open_interest",
    }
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
    "failed_gate",
    [None, "trend", "votes", "position", "inactive", "pullback", "pullback_wait"],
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
    monkeypatch.setattr(
        worker,
        "entry_pullback",
        lambda *_: {
            "hold": failed_gate in {"pullback", "pullback_wait"},
            **({"stretch_limit": 110} if failed_gate == "pullback_wait" else {}),
        },
    )
    monkeypatch.setattr(worker, "stop_anchor_issue", lambda *_: None)
    side = "rising" if position == Position.long else "falling"
    current = entry_snapshot(**{side: (SYMBOL,)})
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
    api.btc_contract = "XBTUSDTM"
    api.active_futures_bots.return_value = []
    api.market_snapshot.side_effect = lambda pair, known=None: (
        market if pair == SYMBOL else market_snapshot(STAMP)
    )
    api.entry_screen.side_effect = lambda _pair: market

    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    market.sources["trades"].data[0]["side"] = (
        "buy" if position == Position.long else "sell"
    )
    btc_candles = candle_rows(STAMP, 60, count=2)
    if position == Position.short:
        btc_candles[-1][4] = btc_candles[0][4] - 1
    api.futures_market.get_completed_klines.return_value = btc_candles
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
    set_exchange_position(api, SYMBOL, 0)
    api.weekly_report.return_value = weekly_report()
    market.sources["contract"].data["openInterest"] = 125
    market.sources["open_interest"] = open_interest_source(market, STAMP)
    api.client.get_fastest_movers.return_value = current
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        counts
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]
    if failed_gate == "trend":
        source = market.sources["candles_15"]
        source.data = [
            [r[0], 220 - r[1], 220 - r[3], 220 - r[2], 220 - r[4], r[5]]
            for r in source.data
        ]
    elif failed_gate == "votes":
        # Book, tape and open interest all fail to support the entry.
        del market.sources["open_interest"]
        market.sources["book"].data.update(bids=[[109.9, 110.1]], asks=[[110.1, 109.9]])
        for trade in market.sources["trades"].data:
            trade["side"] = "sell" if position == Position.long else "buy"
    elif failed_gate == "position":
        api.client.get_futures_positions.side_effect = RuntimeError("down")
    elif failed_gate == "inactive":
        # Delisted, scheduled, pre-market, blacklisted or in cooldown in Binbot.
        api.client.get_symbols.return_value = []
    result = await worker.prepare_entries(api, store)
    api.client.get_symbols.assert_called_once_with(active=True)
    if failed_gate and failed_gate != "pullback_wait":
        assert result[0]["status"] == "held"
        expected = {
            "trend": "completed 15m candle sequence",
            "votes": "At least two",
            "position": "Exchange position unavailable",
            "inactive": "Not an active Binbot symbol",
            "pullback": "completed 5m pullback",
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
    api.market_snapshot.assert_called_once_with(SYMBOL)
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candidate"]["strategy"] == (
        "moonshot" if position == Position.long else "skyfall"
    )
    assert evidence["blockers"] == []
    assert evidence["entry_modes"] == (
        ["conditional_limit"]
        if failed_gate == "pullback_wait"
        else ["immediate", "conditional_limit"]
    )
    breakdown = evidence["score_breakdown"]
    assert evidence["scoring_revision"] == ENTRY_SCORING_REVISION
    assert sum(item["possible"] for item in breakdown.values()) == 100
    assert breakdown["Open interest"] == {"earned": 3, "possible": 3}
    assert "market_activity" not in evidence
    assert evidence["open_interest"]["agrees"] is True
    assert evidence["entry_confirmation"]["votes"]["open_interest"] is True
    assert evidence["contract"]["openInterest"] == 125
    assert evidence["score"] == sum(item["earned"] for item in breakdown.values())
    assert breakdown["Market breadth"]["earned"] == (0 if counter_breadth else 14)
    assert evidence["btc_trend"]["position"] == position
    api.futures_market.get_completed_klines.assert_called_once_with(
        "XBTUSDTM", 60, 2, int(STAMP * 1000)
    )
    assert breakdown["Weekly report"]["earned"] == (
        2 if position == Position.long else 0
    )
    assert evidence["weekly_report"]["asset"]["verdict"] == "Attractive now"
    if opposing_flow_and_thin_book:
        assert breakdown["Symbol CVD"]["earned"] == 0
        assert breakdown["Displayed depth"]["earned"] == 0
        assert breakdown["Book pressure"]["earned"] == 9
    assert evidence["entry_confirmation"]["agreeing"] >= 2
    assert evidence["trend_quality"]["window_minutes"] == 60
    assert evidence["trend_quality"]["directional_efficiency_1h"] == 1
    assert evidence["symbol_cvd"]["windows"]["60"]["coverage"] == 1
    assert evidence["candidate"]["breadth_alignment"] == (
        "opposed" if counter_breadth else "aligned"
    )
    assert evidence["eligible_until"] == STAMP + DECISION_WINDOW_SECONDS
    mock_entry_parameters(api, monkeypatch)
    bot_id = uuid4()

    def open_entry(_parameters, _expires_at, remember_created, **_kwargs):
        remember_created(bot_id)
        return SimpleNamespace(id=bot_id, entry_expires_at=(STAMP + 900) * 1000)

    api.open_entry.side_effect = open_entry
    telegram = AsyncMock()
    telegram.send_message.return_value = SimpleNamespace(message_id=42)
    provenance = DecisionProvenance(model="gpt-6-luna", reasoning_effort="low")
    submitted = await worker.submit_entry(
        config,
        api,
        store,
        telegram,
        SYMBOL,
        decision(invalidation=95 if position == Position.long else 105).model_copy(
            update={"score": evidence["score"]}
        ),
        provenance=provenance,
    )
    assert submitted["action"] == "ENTER"
    assert submitted["notified"] is True
    telegram.send_message.assert_awaited_once()
    message = telegram.send_message.await_args.kwargs["text"]
    _, details = message.split("<blockquote expandable>")
    assert f"Scoring revision · {ENTRY_SCORING_REVISION}" in details
    with closing(connect(store.path)) as db:
        (payload,) = db.execute(
            "SELECT payload FROM proposals WHERE status = 'applied' "
            "AND json_extract(payload, '$.created_bot_id') = ?",
            (str(bot_id),),
        ).fetchone()
    saved_proposal = EntryProposal.model_validate_json(payload)
    assert saved_proposal.contract_multiplier == 0.01
    assert saved_proposal.scoring_revision == ENTRY_SCORING_REVISION
    assert saved_proposal.decision_provenance == provenance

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
    current = entry_snapshot(falling=(SYMBOL,))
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
    assert store.previous_decision(SYMBOL)["action"] == "BOT_OPENED"


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_at_the_last_close(position):
    candles = trends(position)
    live = candles["15"]["recent_candles"][-1][4]
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["drift_vs_last_close_pct"] == 0


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_directional_drift(position):
    candles = trends(position)
    last_close = candles["15"]["recent_candles"][-1][4]
    against = -1 if position == Position.long else 1
    live = last_close * (1 + against * 0.006)
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["drift_vs_last_close_pct"] == pytest.approx(-0.6)
    # The same distance in the entry direction is positive.
    live = last_close * (1 - against * 0.006)
    quality = price_action_quality(
        {"candles": candles, "contract": {"lastTradePrice": live}}, position, STAMP
    )
    assert quality["drift_vs_last_close_pct"] == pytest.approx(0.6)


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_price_action_quality_measures_reversal(position):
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


def test_price_action_quality_is_unknown_without_a_path_or_price():
    assert (
        price_action_quality(
            {"candles": {}, "contract": {"lastTradePrice": 100}}, "long", STAMP
        )
        == {}
    )
    assert (
        price_action_quality({"candles": trends(), "contract": {}}, "long", STAMP) == {}
    )


@pytest.fixture
def reward_evidence(flow_evidence):
    return {
        **flow_evidence,
        "candidate": {
            "position": "long",
            "leader_rank": 7,
            "mover": {"price_change_1h_percent": 2},
        },
        "entry_breadth": {"position": "long"},
        "btc_trend": {"position": "long"},
        "entry_confirmation": {
            "trend_aligned": True,
            "votes": dict.fromkeys(
                ("book_pressure", "recent_tape", "symbol_cvd", "open_interest"), True
            ),
        },
        "price_crossings": {"counts": {"15": 0, "5": 1, "3": 2}},
        "entry_structure": {"second_swing_price": 98},
        "trend_quality": {"directional_efficiency_1h": 0.7, "wick_share_1h": 0.35},
        "price_action_quality": {
            "drift_vs_last_close_pct": 0.2,
            "retreat_from_one_hour_extreme_pct": 0.2,
        },
        "candles": {
            "3": {"indicators": {"rsi": 55}},
            "5": {
                "indicators": {"rsi": 60, "14_ATR": 1},
                "recent_candles": candle_rows(STAMP, 5, count=20),
            },
        },
        "weekly_report": {"asset": {"category": "stronger_candidate"}},
        "liquidity": {
            **flow_evidence["liquidity"],
            "book": {
                **flow_evidence["liquidity"]["book"],
                "ask": 100,
                "spread_bps": 25,
            },
        },
    }


def test_supported_setup_factors_earn_99_before_the_entry_quote_bonus(
    reward_evidence,
):
    score = entry_score_breakdown(reward_evidence)
    assert sum(row["earned"] for row in score.values()) == 99
    assert sum(row["possible"] for row in score.values()) == 100
    assert score["15m crossings"] == {"earned": 13, "possible": 13}
    assert score["Market breadth"] == {"earned": 14, "possible": 14}
    assert score["Book pressure"] == {"earned": 9, "possible": 9}
    assert score["Recent tape"] == {"earned": 8, "possible": 8}
    assert score["Symbol CVD"] == {"earned": 3, "possible": 3}
    assert score["Open interest"] == {"earned": 3, "possible": 3}
    assert score["Flow agreement"] == {"earned": 16, "possible": 16}
    assert score["Completed candle trend"] == {"earned": 5, "possible": 5}
    assert score["Confirmed swing"] == {"earned": 3, "possible": 3}
    assert score["One-hour trend quality"] == {"earned": 4, "possible": 4}


@pytest.mark.parametrize("position,opposite", [("long", "short"), ("short", "long")])
def test_market_breadth_scores_joint_btc_direction(reward_evidence, position, opposite):
    reward_evidence["candidate"]["position"] = position
    for breadth_position, btc_position, points in (
        (position, position, 14),
        (position, opposite, 7),
        (opposite, position, 0),
        (opposite, opposite, 0),
        (position, None, 0),
        (None, position, 0),
    ):
        reward_evidence["entry_breadth"]["position"] = breadth_position
        reward_evidence["btc_trend"]["position"] = btc_position
        score = entry_score_breakdown(reward_evidence)
        assert score["Market breadth"] == {"earned": points, "possible": 14}


def test_btc_trend_requires_current_consecutive_hourly_closes():
    candles = candle_rows(STAMP, 60, count=3)
    latest = candles[-1].copy()
    incomplete = latest.copy()
    incomplete[0] += 3_600_000
    incomplete[4] = 1
    trend = entry_btc_trend([*candles, incomplete], STAMP)
    assert trend is not None and trend["position"] == Position.long
    assert entry_btc_trend(candles[:-1], STAMP) is None
    assert entry_btc_trend([candles[0], latest], STAMP) is None
    latest[4] = candles[-2][4]
    flat = entry_btc_trend([candles[-2], latest], STAMP)
    assert flat is not None and flat["position"] is None


@pytest.mark.parametrize("votes,points", [(0, 0), (1, 0), (2, 4), (3, 16), (4, 16)])
def test_flow_agreement_points_follow_the_number_of_supporting_votes(
    reward_evidence, votes, points
):
    flow_votes = reward_evidence["entry_confirmation"]["votes"]
    for index, name in enumerate(flow_votes):
        flow_votes[name] = index < votes
    score = entry_score_breakdown(reward_evidence)
    assert score["Flow agreement"] == {"earned": points, "possible": 16}


def test_unsupported_factors_do_not_earn_points(reward_evidence):
    reward_evidence["price_crossings"]["counts"] = {"15": None}
    reward_evidence["price_action_quality"]["drift_vs_last_close_pct"] = -0.1
    reward_evidence["entry_breadth"]["position"] = "short"
    reward_evidence["entry_confirmation"]["votes"]["book_pressure"] = False
    reward_evidence["liquidity"]["tape"]["count"] = 19
    reward_evidence["candidate"]["leader_rank"] = 3
    reward_evidence["weekly_report"] = {}
    score = entry_score_breakdown(reward_evidence)
    assert score["Recent tape"]["earned"] == 2
    for factor in (
        "15m crossings",
        "Live price alignment",
        "Market breadth",
        "Book pressure",
        "Directional leaderboard",
        "Weekly report",
    ):
        assert score[factor]["earned"] == 0


@pytest.mark.parametrize(
    "drift,points",
    [(0.0, 5), (-0.1, 0), (0.1, 5), (None, 0)],
)
def test_live_price_alignment_requires_supportive_drift(reward_evidence, drift, points):
    reward_evidence["price_crossings"]["counts"] = {"15": None}
    reward_evidence["price_action_quality"]["drift_vs_last_close_pct"] = drift
    score = entry_score_breakdown(reward_evidence)
    assert score["Live price alignment"]["earned"] == points


def open_interest_inputs(market, position, live=125, aligned=True):
    """Evidence whose last 5m candle moves with (or against) the position."""
    last = market.sources["candles_5"].data[-1]
    move = 1 if (position == Position.long) == aligned else -1
    candle = [last[0], last[1], last[2], last[3], last[1] * (1 + 0.01 * move)]
    return {
        "contract": {"openInterest": live},
        "candles": {"5": {"recent_candles": [candle]}},
    }


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "values,live,aligned,agrees",
    [
        ((100, 101, 110), 125, True, True),
        ((100, 101, 110), 110, True, True),
        ((100, 101, 110), 109, True, False),  # growth already given back live
        ((100, 110, 111), 125, True, False),  # growth slowing, not accelerating
        ((100, 101, 100), 125, True, False),  # open interest falling
        ((100, 101, 110), 125, False, False),  # same 5m candle against the trade
    ],
)
def test_open_interest_agrees_when_growth_accelerates_with_the_trade(
    position, values, live, aligned, agrees
):
    market = market_snapshot(STAMP)
    source = open_interest_source(market, STAMP, values)
    evidence = open_interest_inputs(market, position, live, aligned)

    result = open_interest_evidence(source, evidence, position, STAMP)

    assert result["status"] == "fresh"
    assert result["agrees"] is agrees


@pytest.mark.parametrize(
    "mutate,status",
    [
        (
            lambda src: MarketObservation(observed_at=STAMP, error="Timeout"),
            "unavailable",
        ),
        (lambda src: None, "unavailable"),
        (
            lambda src: MarketObservation(observed_at=STAMP, data=src.data[:2]),
            "unavailable",
        ),
        (
            lambda src: MarketObservation(
                observed_at=STAMP,
                data=[
                    src.data[0],
                    src.data[1],
                    src.data[2].model_copy(update={"timestamp": 5}),
                ],
            ),
            "unavailable",
        ),
        (
            lambda src: MarketObservation(
                observed_at=STAMP,
                data=[
                    p.model_copy(update={"timestamp": p.timestamp - 3_600_000})
                    for p in src.data
                ],
            ),
            "stale",
        ),
    ],
)
def test_open_interest_gives_no_vote_without_fresh_consecutive_5m_history(
    mutate, status
):
    market = market_snapshot(STAMP)
    source = open_interest_source(market, STAMP)
    evidence = open_interest_inputs(market, Position.long)

    result = open_interest_evidence(mutate(source), evidence, Position.long, STAMP)

    assert result == {"status": status}
