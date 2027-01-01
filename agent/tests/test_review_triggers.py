"""The model reviews an open position only when something changed."""

import json
from copy import deepcopy
from time import time
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from agent.exit.proposals import ExitDecision
from agent.exit.triggers import MAX_REVIEW_INTERVAL_SECONDS, review_trigger
from agent.shared import decision_runner
from agent.tests.test_agent import config as config, store as store

NOW = 1_800_000_000.0
PARAMETERS = {"stop_loss": 3.0, "trailing_profit": 4.0, "trailing_deviation": 2.0}


def review(captured_at=NOW - 900):
    """A quiet long position: 15m ATR of 2, and swings at 95 and 94."""
    opened_at = int((captured_at - 300) * 1000)
    return {
        "captured_at": captured_at,
        "bot": {
            "position": "long",
            "deal": {
                "opening_timestamp": (NOW - 7200) * 1000,
                "opening_price": 100.0,
                "current_position_qty": 1.0,
                "stop_loss_price": 97.0,
            },
        },
        "contract": {"lastTradePrice": 101.0},
        "candles": {
            "5": {
                "short_momentum": "UP",
                "recent_candles": [[opened_at, 100, 102, 99, 101, 1]],
            },
            "15": {
                "short_momentum": "UP",
                "indicators": {"14_ATR": 2.0},
                "recent_candles": [],
            },
        },
        "stop_anchors": {"5": [{"price": 95.0}], "15": [{"price": 94.0}]},
        "chop_review": {"triggered": False},
    }


def decided(action="HOLD"):
    return {"action": action, "parameters": PARAMETERS, "methods": ["Structure"]}


def trigger(evidence, *, parameters=PARAMETERS, last=None):
    last = last or (NOW - 900, review(), decided())
    return review_trigger({"evidence": evidence, "parameters": parameters}, last, NOW)


def test_a_quiet_position_needs_no_review():
    assert trigger(review(NOW)) is None


def test_a_small_price_move_needs_no_review():
    evidence = review(NOW)
    evidence["contract"]["lastTradePrice"] = 102.9
    assert trigger(evidence) is None


@pytest.mark.parametrize("price", [103.0, 99.0])
def test_a_price_move_of_one_atr_in_either_direction_is_reviewed(price):
    evidence = review(NOW)
    evidence["contract"]["lastTradePrice"] = price
    assert "price moved" in trigger(evidence)


@pytest.mark.parametrize("minutes", ["5", "15"])
def test_a_momentum_change_is_reviewed(minutes):
    evidence = review(NOW)
    evidence["candles"][minutes]["short_momentum"] = "DOWN"
    assert f"{minutes}m momentum" in trigger(evidence)


@pytest.mark.parametrize("close,broken", [(94.9, True), (95.0, False)])
def test_a_completed_close_through_the_last_swing_is_reviewed(close, broken):
    evidence = review(NOW)
    evidence["candles"]["5"]["recent_candles"].append(
        [int((NOW - 300) * 1000), 101, 102, 94, close, 1]
    )
    result = trigger(evidence)
    assert (result is not None and "broke the 5m swing" in result) is broken


@pytest.mark.parametrize(
    "key,value", [("current_position_qty", 2.0), ("stop_loss_price", 101.0)]
)
def test_a_changed_position_or_armed_trail_is_reviewed(key, value):
    evidence = review(NOW)
    evidence["bot"]["deal"][key] = value
    assert trigger(evidence) is not None


def test_a_young_or_choppy_position_is_reviewed():
    young = review(NOW)
    young["bot"]["deal"]["opening_timestamp"] = (NOW - 600) * 1000
    assert "30 minutes" in trigger(young)
    choppy = review(NOW)
    choppy["chop_review"]["triggered"] = True
    assert "choppy" in trigger(choppy)


def test_a_review_never_waits_longer_than_an_hour():
    last = (NOW - MAX_REVIEW_INTERVAL_SECONDS, review(), decided())
    assert "one hour" in trigger(review(NOW), last=last)


@pytest.mark.parametrize("action", ["CLOSE", "TAKE_PROFIT"])
def test_a_decision_that_did_not_take_effect_is_reviewed_again(action):
    last = (NOW - 900, review(), decided(action))
    assert action in trigger(review(NOW), last=last)


def test_an_update_is_reviewed_again_only_if_it_was_not_saved():
    last = (NOW - 900, review(), decided("UPDATE"))
    assert trigger(review(NOW), last=last) is None
    unsaved = {**PARAMETERS, "stop_loss": 5.0}
    assert "settings differ" in trigger(review(NOW), parameters=unsaved, last=last)


def test_missing_data_asks_for_a_review():
    evidence = review(NOW)
    del evidence["candles"]["5"]
    assert "cannot be compared" in trigger(evidence)
    assert review_trigger({"evidence": review(NOW)}, None, NOW) is not None


def test_holds_made_by_the_worker_are_not_model_reviews(store):
    bot_id = uuid4()
    assert store.last_model_review(bot_id) is None
    store.record_assessment(bot_id, {"run": 1}, decided())
    store.record_assessment(bot_id, {"run": 2}, {"action": "HOLD", "reason": ["x"]})

    _, evidence, decision = store.last_model_review(bot_id)

    assert evidence == {"run": 1}
    assert decision == decided()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [False, True])
async def test_the_runner_calls_the_model_only_for_a_changed_position(
    tmp_path, monkeypatch, config, store, changed
):
    bot_id = uuid4()
    now = time()
    before = review(now - 900)
    before["bot"]["deal"]["opening_timestamp"] = (now - 7200) * 1000
    store.record_assessment(bot_id, before, decided())
    evidence = deepcopy(before)
    evidence["captured_at"] = now
    if changed:
        evidence["contract"]["lastTradePrice"] = 110.0
    path = tmp_path / "evidence.json"
    path.write_text(json.dumps({"evidence": evidence, "parameters": PARAMETERS}))
    row = {"bot_id": str(bot_id), "status": "ready", "evidence_file": str(path)}
    decide = AsyncMock(
        return_value=ExitDecision.model_validate({**HOLD, "parameters": PARAMETERS})
    )
    submit = AsyncMock(return_value={"status": "recorded", "action": "HOLD"})
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    monkeypatch.setattr(decision_runner, "submit_decision", submit)

    [result] = await decision_runner.assess_exits(config, Mock(), store, [row], None)

    assert decide.await_count == submit.await_count == int(changed)
    assert result["status"] == ("recorded" if changed else "unchanged")
    if changed:
        assert "price moved" in result["review_trigger"]
        assert result["model_seconds"] >= 0
    assert not path.exists()


HOLD = {
    "action": "HOLD",
    "methods": ["Structure"],
    "timeframes": ["15m"],
    "reason": "No supported change",
    "target_price": None,
}
