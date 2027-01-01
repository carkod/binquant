from copy import deepcopy
from datetime import timedelta
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import GainersLosersSnapshot, MarketBreadthSeries

from agent.entry import worker
from agent.entry.decisions import StopAnchor
from agent.entry.proposals import gate_description
from agent.entry.rules import price_crossing_quality, stop_anchor_issue
from agent.shared import decision_runner
from agent.shared.context import has_recent_candles
from agent.shared.models import MarketObservation
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import (
    candle_rows,
    market_snapshot,
    mock_production,
    set_exchange_position,
)
from agent.tests.test_entry import (
    NOW,
    STAMP,
    SYMBOL,
    breadth,
    entry_snapshot,
    leader,
    snapshot,
)
from agent.tests.test_entry import prepared as prepared
from agent.tests.test_entry import decision, mock_entry_parameters


def candles(minutes, count):
    rows = candle_rows(STAMP, minutes, count=360 // minutes)
    for row in rows[:count]:
        row[1:5] = [110, 111, 109, 110]
    return rows


@pytest.mark.parametrize(
    "count,blocked", [(0, False), (2, False), (3, False), (4, True)]
)
def test_fifteen_minute_threshold(count, blocked):
    result = price_crossing_quality(candles(15, count), 110, STAMP)
    assert result["counts"]["15"] == count
    assert result["blocked"] is blocked


@pytest.mark.parametrize("missing", ["gap", "stale", "empty"])
def test_unknown_fifteen_minute_crossings_are_recorded_as_unknown(missing):
    rows = candles(15, 0)
    if missing == "gap":
        del rows[10]
    elif missing == "stale":
        rows = [[row[0] - 900_000, *row[1:]] for row in rows]
    else:
        rows = []
    result = price_crossing_quality(rows, 110, STAMP)
    assert result["counts"]["15"] is None
    assert not result["blocked"] and result["blockers"] == []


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

    result = price_crossing_quality(rows, 100, STAMP)

    assert result["counts"]["15"] == 0
    assert not result["blocked"]


def test_forming_candles_are_excluded_and_input_is_preserved():
    rows = candles(15, 2)
    rows.append([STAMP * 1000, 110, 111, 109, 110, 20])
    original = deepcopy(rows)
    result = price_crossing_quality(rows, 110, STAMP)
    assert result["counts"]["15"] == 2
    assert not result["blocked"]
    assert rows == original


def preparation(tmp_path, monkeypatch, counts, *, remove=(), public_fallback=False):
    """An API whose final six hours hold `counts` crossings per interval."""
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    monkeypatch.setattr(worker, "entry_pullback", lambda *_: {"hold": False})
    monkeypatch.setattr(worker, "stop_anchor_issue", lambda *_: None)
    api = Mock(spec=worker.ProductionApi) if public_fallback else Mock()
    api.client = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.active_futures_bots.return_value = []
    mock_entry_parameters(api, monkeypatch)
    api.open_entry.return_value = SimpleNamespace(
        id="bot", entry_expires_at=(STAMP + 900) * 1000
    )
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    # Keep the 100-bar preparation minimum and replace the final six hours.
    for minutes, count in counts.items():
        rows = market.sources[f"candles_{minutes}"].data
        rows[-360 // minutes :] = candles(minutes, count)
    for minutes, index in remove:
        del market.sources[f"candles_{minutes}"].data[index]
    api.market_snapshot.return_value = market
    # The early check must give the same result as the full preparation.
    api.entry_screen.side_effect = lambda _pair: api.market_snapshot.return_value
    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    set_exchange_position(api, SYMBOL, 0)
    api.client.get_fastest_movers.return_value = entry_snapshot(rising=(SYMBOL,))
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
@pytest.mark.parametrize("count,points", [(2, 13), (3, 0)])
async def test_a_passing_candidate_saves_its_crossing_result_and_can_be_submitted(
    config, tmp_path, monkeypatch, count, points
):
    """Prepare then submit: the saved result must not block a healthy entry."""
    api, store = preparation(tmp_path, monkeypatch, {15: count, 5: 0, 3: 0})

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    crossings = saved_evidence()["price_crossings"]
    assert crossings["counts"]["15"] == count
    assert crossings["blocked"] is False
    assert saved_evidence()["score_breakdown"]["15m crossings"]["earned"] == points
    chosen = decision().model_copy(update={"score": saved_evidence()["score"]})
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, chosen)
    assert outcome["status"] == "recorded" and outcome["action"] == "ENTER"


@pytest.mark.asyncio
async def test_the_fifteen_minute_threshold_holds_the_candidate_without_a_notice(
    tmp_path, monkeypatch
):
    api, store = preparation(tmp_path, monkeypatch, {15: 4, 5: 0, 3: 0})

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "held"
    assert any("4 >= 4" in reason for reason in result[0]["reason"])
    assert "crossing_notice" not in result[0]
    assert not worker.evidence_path(SYMBOL).exists()
    recorded = store.previous_decision(SYMBOL)
    assert recorded is not None and recorded["action"] == "HOLD"


@pytest.mark.asyncio
async def test_short_interval_crossings_do_not_change_scoring(tmp_path, monkeypatch):
    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 0, 3: 0})
    await worker.prepare_entries(api, store)
    baseline = saved_evidence()["score"]

    api, store = preparation(tmp_path, monkeypatch, {15: 2, 5: 6, 3: 6})
    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    evidence = saved_evidence()
    assert evidence["price_crossings"]["counts"] == {"15": 2}
    assert evidence["score"] == baseline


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
    assert saved_evidence()["score_breakdown"]["15m crossings"]["earned"] == 0
    chosen = decision().model_copy(update={"score": saved_evidence()["score"]})
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, chosen)
    assert outcome["status"] == "recorded"


@pytest.mark.asyncio
async def test_15m_fallback_can_block_entry_without_replacing_context(
    tmp_path, monkeypatch
):
    api, store = preparation(
        tmp_path, monkeypatch, {15: 0}, remove=[(15, -10)], public_fallback=True
    )
    api.market_candle_fallbacks.return_value = {
        15: {
            "observed_at": STAMP,
            "data": candles(15, 4),
            "source_interval": "15min",
        }
    }

    result = await worker.prepare_entries(api, store)

    assert 15 in api.market_candle_fallbacks.call_args.args[1]
    assert len(api.market_snapshot.return_value.sources["candles_15"].data) == 119
    assert result[0]["status"] == "held"
    assert any("4 >= 4" in reason for reason in result[0]["reason"])
    api.open_entry.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes", [15, 30])
async def test_complementary_candle_gaps_clear_entry_history_gate(
    tmp_path, monkeypatch, minutes
):
    api, store = preparation(tmp_path, monkeypatch, {}, public_fallback=True)
    market = api.market_snapshot.return_value
    rows = candle_rows(STAMP, minutes)
    primary = deepcopy(rows)
    del primary[-1]
    primary[-1][5] = 1000
    fallback = deepcopy(rows)
    del fallback[-3 if minutes == 15 else -2]
    fallback[-2][5] = 2000
    market.sources[f"candles_{minutes}"] = market.sources["candles_15"].model_copy(
        update={"data": primary}
    )
    if minutes == 30:
        del market.sources["candles_15"]
    api.market_candle_fallbacks.return_value = {
        minutes: {
            "observed_at": STAMP,
            "data": fallback,
            "source_interval": f"{minutes}min",
        }
    }

    results = await worker.prepare_entries(api, store)

    assert results[0]["status"] == "ready"
    evidence = saved_evidence()
    interval = str(minutes)
    assert evidence["entry_context_interval"] == minutes
    assert evidence["candle_fallbacks"][interval]["source"] == "kucoin_futures_and_uta"
    assert evidence["candles"][interval]["bars"] == len(rows)
    assert evidence["candles"][interval]["recent_candles"][-2:] == [
        primary[-1],
        rows[-1],
    ]
    if minutes == 15:
        assert evidence["price_crossings"]["source"] == "kucoin_futures_and_uta"


@pytest.mark.asyncio
async def test_merged_crossings_can_block_an_entry_with_usable_primary_momentum(
    tmp_path, monkeypatch
):
    api, store = preparation(
        tmp_path, monkeypatch, {15: 4}, remove=[(15, -10)], public_fallback=True
    )
    fallback = candles(15, 4)
    del fallback[-12]
    api.market_candle_fallbacks.return_value = {
        15: {"observed_at": STAMP, "data": fallback, "source_interval": "15min"}
    }

    results = await worker.prepare_entries(api, store)

    assert results[0]["status"] == "held"
    assert any("4 >= 4" in reason for reason in results[0]["reason"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "missing,gap,ready",
    [(13, None, True), (18, None, False), (13, -2, False), (13, -1, False)],
)
async def test_30m_entry_fallback_uses_lower_coverage_with_a_contiguous_hour(
    tmp_path, monkeypatch, missing, gap, ready
):
    api, store = preparation(tmp_path, monkeypatch, {})
    now = STAMP + 30
    monkeypatch.setattr(worker, "time", lambda: now)
    monkeypatch.setattr("agent.shared.context.time", lambda: now)
    market = api.market_snapshot.return_value
    primary = market.sources["candles_15"]
    del primary.data[-35:-22]
    fallback = candle_rows(STAMP, 30)
    del fallback[-35 : -35 + missing]
    if gap is not None:
        del fallback[gap]
    market.sources["candles_30"] = primary.model_copy(update={"data": fallback})
    assert has_recent_candles(market, 30, now, entry_use="momentum") == ready

    result = await worker.prepare_entries(api, store)

    if ready:
        assert result[0]["status"] == "ready"
        evidence = saved_evidence()
        assert evidence["entry_context_interval"] == 30
        assert 0.85 <= evidence["candles"]["30"]["recent_coverage"] < 0.90
        assert evidence["entry_confirmation"]["trend_aligned"]
        assert evidence["stop_anchors"]["30"]
    else:
        assert result[0]["status"] == "held"
        assert (
            "Recent, sufficiently complete 15m or 30m candles are required"
            in result[0]["reason"]
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("momentum_15m", ["gap", "flat", "opposed"])
async def test_30m_fallback_requires_missing_15m_momentum(
    tmp_path, monkeypatch, momentum_15m
):
    api, store = preparation(tmp_path, monkeypatch, {}, public_fallback=True)
    api.market_candle_fallbacks.return_value = {}
    market = api.market_snapshot.return_value
    primary = market.sources["candles_15"]
    market.sources["candles_30"] = primary.model_copy(
        update={"data": candle_rows(STAMP, 30)}
    )
    if momentum_15m == "gap":
        del primary.data[-2]
    else:
        first_open = primary.data[-4][1]
        primary.data[-1][4] = first_open if momentum_15m == "flat" else first_open - 0.1

    result = await worker.prepare_entries(api, store)

    if momentum_15m == "gap":
        assert 15 in api.market_candle_fallbacks.call_args.args[1]
        assert result[0]["status"] == "ready"
        evidence = saved_evidence()
        assert evidence["candles"]["15"]["recent_coverage"] > 0.90
        assert evidence["entry_context_interval"] == 30
        assert evidence["entry_confirmation"]["trend_aligned"]
    else:
        assert result[0]["status"] == "held"
        assert any(
            "completed 15m candle sequence" in reason for reason in result[0]["reason"]
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes", [15, 30])
@pytest.mark.parametrize("fallback_case", ["intact", "broken", "forming", "invalid"])
async def test_merged_candles_can_invalidate_a_retained_primary_swing(
    config, tmp_path, monkeypatch, minutes, fallback_case
):
    api, store = preparation(tmp_path, monkeypatch, {}, public_fallback=True)
    monkeypatch.setattr(worker, "stop_anchor_issue", stop_anchor_issue)
    now = STAMP + 30
    monkeypatch.setattr(worker, "time", lambda: now)
    monkeypatch.setattr("agent.shared.context.time", lambda: now)
    market = api.market_snapshot.return_value
    rows = candle_rows(STAMP, minutes)[:-1]
    if minutes == 30:
        del rows[-35:-22]
    pivot = rows[-7]
    pivot[3] = 98
    source = market.sources["candles_15"]
    market.sources["candles_30"] = source.model_copy(
        update={"data": candle_rows(STAMP, 30)}
    )
    market.sources[f"candles_{minutes}"] = source.model_copy(update={"data": rows})
    fallback = candle_rows(STAMP, minutes)[-10:]
    if fallback_case == "broken":
        fallback[-1][3:5] = [96, 97]
    elif fallback_case == "forming":
        fallback.append([STAMP * 1000, 100, 101, 96, 97, 10])
    elif fallback_case == "invalid":
        fallback[-1][4] = 97  # Below the reported low.
    api.market_candle_fallbacks.return_value = {
        minutes: {
            "observed_at": now,
            "data": fallback,
            "source_interval": f"{minutes}min",
        }
    }

    assert not has_recent_candles(market, minutes, now, entry_use="momentum")
    assert has_recent_candles(market, minutes, now, entry_use="stop")

    result = await worker.prepare_entries(api, store)

    assert minutes in api.market_candle_fallbacks.call_args.args[1]
    if minutes == 15 and fallback_case == "broken":
        assert result[0]["status"] == "held"
        assert any("15m candle sequence" in reason for reason in result[0]["reason"])
        return
    assert result[0]["status"] == "ready"
    evidence = saved_evidence()
    expected_interval = 30 if minutes == 15 and fallback_case == "invalid" else 15
    assert evidence["entry_context_interval"] == expected_interval
    context = evidence["candles"][str(minutes)]
    if fallback_case == "invalid":
        assert context["last_closed_at"] == STAMP - minutes * 60
        assert str(minutes) not in evidence.get("fallback_stop_closes", {})
    else:
        assert context["last_closed_at"] == STAMP
        assert context["recent_candles"][-1] == fallback[9]

    anchor = {"open_time": pivot[0], "price": 98}
    assert (anchor in evidence["stop_anchors"][str(minutes)]) == (
        fallback_case != "broken"
    )
    choice = decision(invalidation=97).model_copy(
        update={
            "score": evidence["score"],
            "stop_anchor": StopAnchor(interval_minutes=minutes, open_time_ms=pivot[0]),
        }
    )
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, choice)

    if fallback_case == "broken":
        assert outcome["action"] == "HOLD"
        assert (
            f"A later completed {minutes}m candle closed beyond the stop anchor at 98"
            in outcome["reason"]
        )
    else:
        assert outcome["action"] == "ENTER"


@pytest.mark.asyncio
@pytest.mark.parametrize("primary_has_close", [False, True])
async def test_older_merged_close_is_checked_against_a_30m_stop(
    config, tmp_path, monkeypatch, primary_has_close
):
    api, store = preparation(tmp_path, monkeypatch, {}, public_fallback=True)
    monkeypatch.setattr(worker, "stop_anchor_issue", stop_anchor_issue)
    market = api.market_snapshot.return_value
    primary = market.sources["candles_15"]
    fallback = deepcopy(primary.data)
    older_bar = fallback[-48]
    primary_close = older_bar[4]
    older_bar[1:5] = [100, 102, 96, 97]
    del fallback[-3]
    if not primary_has_close:
        del primary.data[-48]
    del primary.data[-1]
    api.market_candle_fallbacks.return_value = {
        15: {"observed_at": STAMP, "data": fallback, "source_interval": "15min"}
    }
    rows_30m = candle_rows(STAMP, 30)
    pivot = rows_30m[-28]
    pivot[3] = 98
    market.sources["candles_30"] = primary.model_copy(update={"data": rows_30m})

    results = await worker.prepare_entries(api, store)

    assert results[0]["status"] == "ready"
    evidence = saved_evidence()
    assert evidence["entry_context_interval"] == 15
    assert all(
        row[0] != older_bar[0] for row in evidence["candles"]["15"]["recent_candles"]
    )
    anchor = {"open_time": pivot[0], "price": 98}
    assert (anchor in evidence["stop_anchors"]["30"]) is primary_has_close
    closes = dict(evidence["fallback_stop_closes"]["15"])
    assert closes[older_bar[0] + 900_000] == (
        primary_close if primary_has_close else 97
    )

    choice = decision(invalidation=97).model_copy(
        update={
            "score": evidence["score"],
            "stop_anchor": StopAnchor(interval_minutes=30, open_time_ms=pivot[0]),
        }
    )
    outcome = await worker.submit_entry(config, api, store, None, SYMBOL, choice)

    if primary_has_close:
        assert outcome["action"] == "ENTER"
    else:
        assert outcome["action"] == "HOLD"
        assert (
            "A later completed 15m candle closed beyond the stop anchor at 98"
            in (outcome["reason"])
        )
        api.open_entry.assert_not_called()


@pytest.mark.asyncio
async def test_fresh_range_can_anchor_stop_despite_older_candle_gaps(
    tmp_path, monkeypatch
):
    api, store = preparation(tmp_path, monkeypatch, {15: 2}, remove=[(3, -30)] * 16)

    result = await worker.prepare_entries(api, store)

    assert result[0]["status"] == "ready"
    evidence = saved_evidence()
    assert evidence["candles"]["3"]["recent_coverage"] < 0.9
    anchors = evidence["stop_anchors"]["3"]
    assert len(anchors) == 1
    assert anchors[0]["range_fallback"] is True
    assert anchors[0]["price"] == 98


def test_crossings_are_one_line_in_the_proposal_text():
    quality = price_crossing_quality(candles(15, 2), 110, STAMP)
    lines = gate_description({"price_crossings": quality})
    assert [line for line in lines if "crossings" in line] == [
        "Six-hour 15m crossings: 2"
    ]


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
    evidence["blockers"] = ["15m six-hour price crossings: 4 >= 4"]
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
        "reason": ["15m six-hour price crossings: 4 >= 4"],
    }
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.telegram_delivery_enabled.return_value = enabled
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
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


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["crossings", "trend"])
async def test_a_weak_candidate_is_rejected_before_the_full_market_read(
    tmp_path, monkeypatch, failure
):
    """The exchange's request limit is the slowest part of a run."""
    api, store = preparation(
        tmp_path,
        monkeypatch,
        {15: 4} if failure == "crossings" else {},
        public_fallback=True,
    )
    api.market_candle_fallbacks.return_value = {}
    screened = api.market_snapshot.return_value
    if failure == "trend":
        rows = screened.sources["candles_15"].data
        rows[-1][4] = rows[-4][1] - 0.1
    api.entry_screen.side_effect = lambda _pair: screened

    [result] = await worker.prepare_entries(api, store)

    assert result["status"] == "held"
    assert any(
        ("4 >= 4" if failure == "crossings" else "completed 15m candle sequence")
        in reason
        for reason in result["reason"]
    )
    api.market_snapshot.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True])
async def test_screened_candles_are_reused_unless_their_read_failed(
    tmp_path, monkeypatch, failed
):
    api, store = preparation(tmp_path, monkeypatch, {}, public_fallback=True)
    api.market_candle_fallbacks.return_value = {}
    screened = api.market_snapshot.return_value.model_copy(deep=True)
    if failed:
        screened.sources["candles_15"] = MarketObservation(
            observed_at=STAMP, error="Timeout"
        )
    api.entry_screen.side_effect = lambda _pair: screened

    [result] = await worker.prepare_entries(api, store)

    assert result["status"] == "ready"
    known = api.market_snapshot.call_args.kwargs.get("known", {})
    assert set(known) == (set() if failed else {"candles_15"})
