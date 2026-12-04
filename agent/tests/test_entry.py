import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import (
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    MarketBreadthSeries,
    Position,
)
from pydantic import ValidationError
from telegram.error import TimedOut

from agent.entry import worker
from agent.entry.decisions import EntryDecision
from agent.entry.rules import (
    entry_breadth,
    entry_eligibility_deadline,
    entry_structure,
    ranked_candidates,
    trend_quality,
)
from agent.shared.context import build_market_context
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import market_snapshot, mock_production
from tests.test_lower_high_pattern import make_lower_high_df

NOW = datetime(2026, 12, 2, 12, tzinfo=UTC)
STAMP = NOW.timestamp()
SYMBOL = "SOLUSDTM"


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


@pytest.mark.parametrize(
    "position,side", [(Position.long, "rising"), (Position.short, "falling")]
)
def test_new_selected_top_five_member_is_an_entry_candidate(position, side):
    current = snapshot(**{side: ("OTHERUSDTM", SYMBOL)})
    previous = snapshot(NOW - timedelta(minutes=15), **{side: ("OTHERUSDTM",)})
    counts = entry_breadth(
        breadth(30, 20) if position == Position.long else breadth(), STAMP
    )
    rows = ranked_candidates(current, previous, [leader()], counts, STAMP)
    assert rows[0]["soft_gates"] == ["Already in the previous top five"]
    assert rows[1]["soft_gates"] == []
    assert rows[1]["rank"] == 2
    assert rows[1]["position"] is position
    assert json.loads(json.dumps(rows))[1]["position"] == position.value
    assert rows[1]["strategy"] == (
        "moonshot" if position == Position.long else "skyfall"
    )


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
    "change,eligible",
    [
        (None, False),
        (2.99, False),
        (3, False),
        (3.01, True),
        (-5, False),
        (float("nan"), False),
    ],
)
def test_three_hour_directional_change_must_strictly_exceed_three_percent(
    change, eligible
):
    current = snapshot(falling=(SYMBOL,))
    current.losers[0].price_change_3h_percent = -change if change is not None else None
    rows = ranked_candidates(
        current,
        snapshot(NOW - timedelta(minutes=15)),
        [leader()],
        entry_breadth(breadth(), STAMP),
        STAMP,
    )
    assert (
        "Aligned 1h move and strictly greater than 3% 3h move required"
        in rows[0]["soft_gates"]
    ) is (not eligible)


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


@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize("older_wick,recent_wick", [(0.90, 0.54), (0.0, 0.56)])
def test_three_hour_wick_penalty_uses_only_the_latest_twelve_candles(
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
    assert quality["wick_share_3h"] == pytest.approx(recent_wick)
    assert quality["directional_efficiency_3h"] == 1
    assert len(quality["blockers"]) == (1 if recent_wick > 0.55 else 0)


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_three_hour_range_expansion_excludes_the_return_anchor_candle(position):
    candles = trends(position)
    candles["15"]["recent_candles"][0][2] += 20
    quality = trend_quality(candles, position, STAMP)
    assert quality["max_range_vs_median_3h"] == pytest.approx(1)
    assert quality["blockers"] == []


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_orderly_directional_trend_is_preferred(position):
    quality = trend_quality(trends(position), position, STAMP)
    assert quality["blockers"] == []
    assert quality["directional_efficiency_3h"] == 1
    assert quality["largest_move_share_3h"] == pytest.approx(1 / 12)


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_emerging_three_hour_trend_can_precede_the_24h_regime(position):
    candles = trends(position)
    candles["15"]["regime"]["directional"] = "NONE"
    candles["60"]["regime"]["directional"] = "NONE"
    assert trend_quality(candles, position, STAMP)["blockers"] == []


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_three_hour_trend_requires_consecutive_candles_even_with_good_overall_coverage(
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
    del rows[5]
    candles["15"]["recent_candles"] = rows
    candles["15"]["recent_coverage"] = 0.99
    quality = trend_quality(candles, position, STAMP)
    assert quality["blockers"] == [
        "13 consecutive completed 15m candles are required for the three-hour trend"
    ]


@pytest.mark.parametrize(
    "invalid",
    [
        "chop",
        "wide_wick",
        "large_wicks",
        "opposing_15m",
        "opposing_hour",
        "stale_hour",
        "missing_hour",
    ],
)
def test_entry_rejects_chop_wide_ranges_and_opposing_or_missing_macro_trend(invalid):
    candles = trends()
    if invalid == "chop":
        for i, row in enumerate(candles["15"]["recent_candles"]):
            row[4] = 100 + i % 2
    elif invalid == "large_wicks":
        for row in candles["15"]["recent_candles"]:
            row[2] += 2
            row[3] -= 2
    elif invalid == "wide_wick":
        candles["15"]["recent_candles"][-1][2] = 150
    elif invalid == "opposing_hour":
        candles["60"]["regime"]["directional"] = "DOWN"
    elif invalid == "opposing_15m":
        candles["15"]["regime"]["directional"] = "DOWN"
    elif invalid == "stale_hour":
        candles["60"]["last_closed_at"] -= 3721
    else:
        del candles["60"]
    assert trend_quality(candles, Position.long, STAMP)["blockers"]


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
    store = WorkflowStore(tmp_path / "state.sqlite3")
    return api, store, evidence


def decision(action="ENTER", entry=100, invalidation=95):
    return EntryDecision(
        action=action,
        score=80,
        entry_price=entry,
        invalidation_price=invalidation,
        methods=["structure", "CVD"],
        timeframes=["15m", "1h"],
        reason="Orderly higher low and sustained buying pressure.",
    )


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
async def test_optional_telegram_recommendation_uses_dashboard_button(config, prepared):
    api, store, _ = prepared
    telegram = Mock(send_message=AsyncMock())
    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert result["notified"] is True
    message = telegram.send_message.await_args.kwargs
    assert "LONG entry recommendation" in message["text"]
    assert message["reply_markup"].inline_keyboard[0][0].url == result["dashboard_url"]


@pytest.mark.asyncio
async def test_uncertain_delivery_keeps_record_and_requires_inspection_before_another_send(
    config, prepared
):
    api, store, _ = prepared
    telegram = Mock(send_message=AsyncMock(side_effect=TimedOut()))
    with pytest.raises(RuntimeError, match="uncertain"):
        await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert store.previous_decision(SYMBOL)["action"] == "ENTER"
    with pytest.raises(ValueError, match="prepare first"):
        await worker.submit_entry(config, api, store, telegram, SYMBOL, decision())
    assert telegram.send_message.await_count == 1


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
async def test_entry_replaces_inadequate_binbot_candles_with_native_kucoin_bars(
    tmp_path, monkeypatch
):
    from agent.shared.production import ProductionApi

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
        }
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
    api.market_candle_fallbacks.assert_called_once_with(SYMBOL, {15})
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candle_fallbacks"]["15"] == {
        "source": "kucoin_futures_uta",
        "interval": "15min",
        "observed_at": STAMP,
        "bars": 120,
    }
    assert evidence["blockers"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize("counter_breadth", [False, True])
async def test_prepare_entry_combines_production_context_with_directional_gates(
    tmp_path, monkeypatch, position, counter_breadth, config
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
    api.client.get_futures_position.return_value.current_qty = 0
    api.client.get_fastest_movers.return_value = current
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        counts
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]
    result = await worker.prepare_entries(api, store)
    assert result[0]["status"] == "ready"
    assert result[0]["position"] == position
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["candidate"]["strategy"] == (
        "moonshot" if position == Position.long else "skyfall"
    )
    assert evidence["blockers"] == []
    assert evidence["trend_quality"]["directional_efficiency_3h"] == 1
    assert evidence["symbol_cvd"]["windows"]["60"]["coverage"] == 1
    assert evidence["candidate"]["breadth_alignment"] == (
        "opposed" if counter_breadth else "aligned"
    )
    assert evidence["eligible_until"] == STAMP + 90
    submitted = await worker.submit_entry(
        config,
        api,
        store,
        None,
        SYMBOL,
        decision(invalidation=95 if position == Position.long else 105),
    )
    assert submitted["action"] == "ENTER"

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
    api.client.get_fastest_movers = AsyncMock(return_value=current)
    api.client.get_market_breadth = AsyncMock(
        return_value=MarketBreadthSeries.model_validate(breadth())
    )
    api.client.get_gainers_losers_series = AsyncMock(
        return_value=[GainersLosersSnapshot.model_validate(leader())]
    )
    store = WorkflowStore(tmp_path / "state.sqlite3")
    result = await worker.prepare_entries(api, store)
    assert result[0]["status"] == "held"
    assert "warm-up" in result[0]["reason"]
    assert store.observe(snapshot(NOW + timedelta(minutes=15))) == current
