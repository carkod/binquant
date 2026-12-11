from copy import deepcopy
from datetime import timedelta
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import GainersLosersSnapshot, MarketBreadthSeries

from agent.entry import worker
from agent.entry.proposals import gate_description
from agent.entry.rules import price_crossing_quality
from agent.shared import decision_runner
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import candle_rows, market_snapshot, mock_production
from agent.tests.test_entry import NOW, STAMP, SYMBOL, breadth, leader, snapshot
from agent.tests.test_entry import prepared as prepared
from agent.tests.test_entry import decision, mock_entry_parameters


def candles(minutes, count):
    rows = candle_rows(STAMP, minutes, count=360 // minutes)
    for row in rows[:count]:
        row[1:5] = [110, 111, 109, 110]
    return rows


@pytest.mark.parametrize(
    "count,blocked", [(0, False), (2, False), (3, True), (4, True)]
)
def test_fifteen_minute_threshold(count, blocked):
    result = price_crossing_quality({15: candles(15, count)}, 110, STAMP)
    assert result["counts"]["15"] == count
    assert result["blocked"] is blocked


@pytest.mark.parametrize(
    "count,points",
    [(2, 0), (3, 5), (4, 10), (5, 20), (6, 40), (7, 40), (8, 40), (120, 40)],
)
def test_short_interval_penalties_are_exponential_and_capped(count, points):
    result = price_crossing_quality(
        {15: candles(15, 2), 5: candles(5, min(count, 72)), 3: candles(3, count)},
        110,
        STAMP,
    )
    assert not result["blocked"]
    assert result["penalty_points"] == points * 2


def test_short_interval_deductions_are_independent_and_appear_in_gate_text():
    result = price_crossing_quality(
        {15: candles(15, 2), 5: candles(5, 4), 3: candles(3, 5)}, 110, STAMP
    )
    assert not result["blocked"]
    assert result["penalty_points"] == 30
    assert result["soft_penalties"] == [
        "5m six-hour price crossings: 4 (-10 score)",
        "3m six-hour price crossings: 5 (-20 score)",
    ]
    assert result["summary"] in gate_description({"price_crossings": result})


@pytest.mark.parametrize("missing", ["gap", "stale", "empty"])
def test_unknown_fifteen_minute_crossings_cost_one_soft_gate(missing):
    """The hard 15m block cannot be checked, so the entry pays for not knowing."""
    rows = candles(15, 0)
    if missing == "gap":
        del rows[10]
    elif missing == "stale":
        rows = [[row[0] - 900_000, *row[1:]] for row in rows]
    else:
        rows = []
    result = price_crossing_quality({15: rows}, 110, STAMP)
    assert result["counts"]["15"] is None
    assert not result["blocked"] and result["blockers"] == []
    assert result["penalty_points"] == 15
    assert result["soft_penalties"] == [
        "15m six-hour price crossings: unavailable (incomplete history; -15 score)"
    ]
    assert "failed 15m (no complete history, -15 score)" in result["summary"]


def test_unknown_short_intervals_cost_nothing():
    result = price_crossing_quality({15: candles(15, 2)}, 110, STAMP)
    assert result["counts"] == {"15": 2, "5": None, "3": None}
    assert result["penalty_points"] == 0 and not result["blocked"]


def test_a_gap_that_closes_on_the_price_is_undercounted_never_overcounted():
    """An open-aware count would see one crossing here; the helper sees none.

    The history sits at 98, then a candle opens at 101 (across the 100
    reference), peaks at 102 and closes exactly at its low of 100. The wick does
    not straddle 100 and a close on the price has no side, so nothing counts.
    The error is towards undercounting, which never blocks a valid entry.
    """
    rows = candles(15, 0)
    for row in rows:
        row[1:5] = [98, 98.5, 97.5, 98]
    rows[-1][1:5] = [101, 102, 100, 100]

    result = price_crossing_quality({15: rows}, 100, STAMP)

    assert result["counts"]["15"] == 0
    assert not result["blocked"]


def test_forming_candles_are_excluded_and_input_is_preserved():
    rows = candles(15, 2)
    rows.append([STAMP * 1000, 110, 111, 109, 110, 20])
    original = deepcopy(rows)
    result = price_crossing_quality({15: rows}, 110, STAMP)
    assert result["counts"]["15"] == 2
    assert not result["blocked"]
    assert rows == original


def preparation(tmp_path, monkeypatch, counts, *, remove=()):
    """An API whose final six hours hold `counts` crossings per interval."""
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.active_futures_bots.return_value = []
    mock_entry_parameters(api)
    api.open_entry.return_value = SimpleNamespace(id="bot")
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    # Keep the 100-bar preparation minimum and replace the final six hours.
    for minutes, count in counts.items():
        rows = market.sources[f"candles_{minutes}"].data
        rows[-360 // minutes :] = candles(minutes, count)
    for minutes, index in remove:
        del market.sources[f"candles_{minutes}"].data[index]
    api.market_snapshot.return_value = market
    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    api.client.get_futures_position.return_value.current_qty = 0
    api.client.get_fastest_movers.return_value = snapshot(rising=(SYMBOL,))
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        breadth(30, 20)
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]
    store = WorkflowStore(tmp_path / "entry.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    return api, store


def saved_evidence():
    return json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]


@pytest.mark.asyncio
async def test_a_passing_candidate_saves_its_crossing_result_and_can_be_submitted(
    config, tmp_path, monkeypatch
):
    """Prepare then submit: the saved result must not block a healthy entry."""
    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 0, 3: 0})

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    crossings = saved_evidence()["price_crossings"]
    assert crossings["counts"]["15"] == 2
    assert crossings["blocked"] is False and crossings["penalty_points"] == 0
    chosen = decision().model_copy(update={"score": saved_evidence()["score"]})
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, chosen)
    assert outcome["status"] == "recorded" and outcome["action"] == "ENTER"


@pytest.mark.asyncio
async def test_the_fifteen_minute_threshold_holds_the_candidate_without_a_notice(
    tmp_path, monkeypatch
):
    api, store = preparation(tmp_path, monkeypatch, {15: 3, 5: 0, 3: 0})

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "held"
    assert any("3 >= 3" in reason for reason in result[0]["reason"])
    assert "crossing_notice" not in result[0]
    assert not worker.evidence_path(SYMBOL).exists()
    recorded = store.previous_decision(SYMBOL)
    assert recorded is not None and recorded["action"] == "HOLD"


@pytest.mark.asyncio
async def test_short_interval_crossings_lower_the_score_and_are_saved(
    tmp_path, monkeypatch
):
    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 0, 3: 0})
    await worker.prepare_entries(api, store)
    baseline = saved_evidence()["score"]

    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 6, 3: 0})
    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    evidence = saved_evidence()
    crossings = evidence["price_crossings"]
    assert crossings["penalty_points"] == 40  # six 5m crossings: 5 * 2 ** 3
    assert evidence["score"] == baseline - 40
    assert "5m six-hour price crossings: 6 (-40 score)" in evidence["soft_gates"]


@pytest.mark.asyncio
async def test_combined_crossing_penalties_can_hold_an_otherwise_eligible_entry(
    tmp_path, monkeypatch
):
    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 6, 3: 6})

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "held"
    assert any("score below minimum" in reason for reason in result[0]["reason"])
    assert not any("repeated trading" in reason for reason in result[0]["reason"])
    assert not worker.evidence_path(SYMBOL).exists()
    api.open_entry.assert_not_called()


@pytest.mark.asyncio
async def test_a_gap_in_the_fifteen_minute_history_is_not_enforced(
    config, tmp_path, monkeypatch
):
    """Missing data must not block: the entry still prepares and submits."""
    api, store = preparation(
        tmp_path, monkeypatch, {15: 0, 5: 0, 3: 0}, remove=[(15, -10)]
    )

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    crossings = saved_evidence()["price_crossings"]
    assert crossings["counts"]["15"] is None
    assert crossings["blocked"] is False
    chosen = decision().model_copy(update={"score": saved_evidence()["score"]})
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, chosen)
    assert outcome["status"] == "recorded"


def test_crossings_are_one_line_in_the_proposal_text():
    quality = price_crossing_quality(
        {15: candles(15, 2), 5: candles(5, 6), 3: candles(3, 7)}, 110, STAMP
    )
    lines = gate_description({"price_crossings": quality})
    assert [line for line in lines if "crossings" in line] == [quality["summary"]]


@pytest.mark.parametrize(
    "counts,summary",
    [
        ({15: 2, 5: 1, 3: 0}, "Price crossings (6h): all passed"),
        (
            {15: 2, 5: 4, 3: 0},
            "Price crossings (6h): passed 15m, 3m; failed 5m (4 crossings, -10 score)",
        ),
        (
            {15: 3, 5: 1, 3: 6},
            "Price crossings (6h): passed 5m; failed 15m (3 crossings, blocks entry), "
            "3m (6 crossings, -40 score)",
        ),
        (
            {15: 2},
            "Price crossings (6h): passed 15m; not checked 5m, 3m (no complete history)",
        ),
    ],
)
def test_crossing_summary_names_what_passed_and_what_did_not(counts, summary):
    result = price_crossing_quality(
        {minutes: candles(minutes, count) for minutes, count in counts.items()},
        110,
        STAMP,
    )
    assert result["summary"] == summary


@pytest.mark.asyncio
async def test_submission_does_not_depend_on_a_separate_crossing_result(
    config, prepared
):
    """Crossing blockers already live in evidence["blockers"], which submit checks."""
    api, store, evidence = prepared
    evidence.pop("price_crossings")
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))

    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, decision())

    assert outcome["status"] == "recorded"


@pytest.mark.asyncio
async def test_a_blocked_candidate_is_still_rejected_at_submission(config, prepared):
    api, store, evidence = prepared
    evidence["blockers"] = ["15m six-hour price crossings: 3 >= 3"]
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))

    with pytest.raises(ValueError, match="blocked or stale"):
        await worker.submit_entry(config, api, store, Mock(), SYMBOL, decision())
    api.open_entry.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_runner_sends_no_telegram_notice_for_a_crossing_hold(
    config, monkeypatch, enabled
):
    row = {
        "symbol": SYMBOL,
        "status": "held",
        "reason": ["15m six-hour price crossings: 3 >= 3"],
    }
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.telegram_delivery_enabled.return_value = enabled
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(decision_runner, "WorkflowStore", Mock())
    monkeypatch.setattr(
        decision_runner, "prepare_entries", AsyncMock(return_value=[row])
    )
    telegram = AsyncMock()
    telegram.__aenter__.return_value = telegram
    monkeypatch.setattr(decision_runner, "Bot", lambda _: telegram)
    decide = AsyncMock()
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)

    results = await decision_runner.assess_once("entry")

    assert results == [row]
    telegram.send_message.assert_not_awaited()
    decide.assert_not_awaited()
