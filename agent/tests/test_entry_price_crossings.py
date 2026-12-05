from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import GainersLosersSnapshot, MarketBreadthSeries

from agent.entry import worker
from agent.entry.proposals import gate_description, send_crossing_block_notice
from agent.entry.rules import price_crossing_quality
from agent.shared import decision_runner
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import config as config
from agent.tests.test_agent_runtime import candle_rows, market_snapshot, mock_production
from agent.tests.test_entry import NOW, STAMP, SYMBOL, breadth, leader, snapshot
from agent.tests.test_entry import decision, prepared as prepared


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
    [(2, 0), (3, 1), (4, 2), (5, 4), (6, 8), (7, 16), (8, 20), (120, 20)],
)
def test_short_interval_penalties_are_exponential_and_capped(count, points):
    result = price_crossing_quality(
        {15: candles(15, 2), 5: candles(5, min(count, 72)), 3: candles(3, count)},
        110,
        STAMP,
    )
    assert not result["blocked"]
    assert result["penalty_points"] == points * 2


@pytest.mark.parametrize("missing", ["gap", "stale", "empty"])
def test_missing_fifteen_minute_history_is_unknown_and_blocks(missing):
    rows = candles(15, 0)
    if missing == "gap":
        del rows[10]
    elif missing == "stale":
        rows = [[row[0] - 900_000, *row[1:]] for row in rows]
    else:
        rows = []
    result = price_crossing_quality({15: rows}, 110, STAMP)
    assert result["counts"]["15"] is None
    assert result["blocked"]
    assert not result["crossing_limit_exceeded"]
    assert result["penalty_points"] == 0


def test_forming_candles_are_excluded_and_input_is_preserved():
    rows = candles(15, 2)
    rows.append([STAMP * 1000, 110, 111, 109, 110, 20])
    original = deepcopy(rows)
    result = price_crossing_quality({15: rows}, 110, STAMP)
    assert result["counts"]["15"] == 2
    assert not result["blocked"]
    assert rows == original


@pytest.mark.asyncio
async def test_preparation_records_hold_and_deduplicates_crossing_notice(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    api = Mock()
    api.active_futures_bots.return_value = []
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data["symbol"] = SYMBOL
    # Preserve the 100-bar preparation minimum and replace its final six hours.
    for minutes, count in ((15, 3), (5, 6), (3, 7)):
        rows = market.sources[f"candles_{minutes}"].data
        rows[-360 // minutes :] = candles(minutes, count)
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
    from datetime import timedelta

    store.observe(snapshot(NOW - timedelta(minutes=15)))
    first = await worker.prepare_entries(api, store)
    assert first[0]["status"] == "held"
    assert any("3 >= 3" in reason for reason in first[0]["reason"])
    assert first[0]["crossing_notice"]["penalty_points"] == 24
    recorded = store.previous_decision(SYMBOL)
    assert recorded is not None and recorded["price_crossing_blocked"]
    assert not worker.evidence_path(SYMBOL).exists()
    second = await worker.prepare_entries(api, store)
    assert "crossing_notice" not in second[0]


@pytest.mark.asyncio
async def test_crossing_counts_and_reason_appear_in_telegram(config):
    quality = price_crossing_quality(
        {15: candles(15, 3), 5: candles(5, 6), 3: candles(3, 7)}, 110, STAMP
    )
    telegram = Mock(send_message=AsyncMock())
    await send_crossing_block_notice(telegram, config, SYMBOL, quality)
    message = telegram.send_message.await_args.kwargs
    assert "ENTRY BLOCKED" in message["text"]
    assert "3 &gt;= 3" in message["text"]
    assert "5m six-hour price crossings: 6 (-8 score)" in message["text"]
    assert "3m six-hour price crossings: 7 (-16 score)" in message["text"]
    assert message["reply_markup"] is None
    assert all(
        line in gate_description({"price_crossings": quality})
        for line in quality["analysis"]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("crossings", [None, {"blocked": True}])
async def test_submission_rejects_missing_or_blocked_crossing_gate(
    config, prepared, crossings
):
    api, store, evidence = prepared
    if crossings is None:
        evidence.pop("price_crossings")
    else:
        evidence["price_crossings"] = crossings
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    with pytest.raises(ValueError, match="blocked or stale"):
        await worker.submit_entry(config, api, store, Mock(), SYMBOL, decision())
    api.open_entry.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_runner_notifies_crossing_holds_only_when_delivery_enabled(
    config, monkeypatch, enabled
):
    quality = price_crossing_quality({15: candles(15, 3)}, 110, STAMP)
    row = {"symbol": SYMBOL, "status": "held", "crossing_notice": quality}
    api = Mock()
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
    await decision_runner.assess_once("entry")
    assert telegram.send_message.await_count == int(enabled)
    decide.assert_not_awaited()
