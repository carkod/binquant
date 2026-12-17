from copy import deepcopy
from datetime import UTC, datetime
from time import time
from unittest.mock import AsyncMock, Mock

import pytest

from agent.exit.worker import prepare_assessments
from agent.shared.context_features import (
    derivatives_context,
    leadership_context,
)
from agent.tests.test_agent import (
    bot as bot,
)
from agent.tests.test_agent import (
    config as config,
)
from agent.tests.test_agent import (
    no_service_login as no_service_login,
)
from agent.tests.test_agent import (
    store as store,
)
from agent.tests.test_agent_runtime import market_snapshot


def signal(now, **features):
    return {
        "id": 1,
        "symbol": "ALTUSDTM",
        "indicators": {
            "derivatives_positioning": {
                "timestamp": now * 1000,
                "oi_change_15m": 0.02,
                **features,
            }
        },
    }


def test_derivatives_reuse_feed_timestamp_and_disclose_sampled_liquidation_gaps():
    now = time()
    result = derivatives_context(
        {"markPrice": 101, "indexPrice": 100},
        [signal(now, long_liquidation_notional=0, short_liquidation_notional=20)],
        "ALTUSDTM",
        now,
    )
    assert result["mark_index_basis_bps"] == pytest.approx(100)
    assert result["positioning"]["oi_change_15m"] == 0.02
    assert result["positioning"]["long_liquidation_notional"] is None
    assert result["positioning"]["short_liquidation_notional"] == 20
    assert result["positioning_observed_at"] == pytest.approx(now, rel=0, abs=1e-6)


def test_old_positioning_is_unavailable_even_when_signal_was_just_saved():
    now = time()
    row = signal(now - 901)
    row["generated_at"] = datetime.fromtimestamp(now, UTC).isoformat()
    result = derivatives_context({}, [row], "ALTUSDTM", now)
    assert result["positioning"] is None
    assert "OI changes" in result["missing"]


def test_entry_omits_stored_open_interest_and_preserves_non_overlapping_positioning():
    now = time()
    original = signal(
        now,
        open_interest=123,
        oi_change_5m=0.01,
        oi_change_1h=0.03,
        current_funding_rate=0.002,
        short_liquidation_notional=20,
    )
    result = derivatives_context(
        {"openInterest": 125},
        [original],
        "ALTUSDTM",
        now,
        for_entry=True,
    )

    assert "open_interest" not in result
    assert result["positioning"] == {
        "timestamp": now * 1000,
        "current_funding_rate": 0.002,
        "short_liquidation_notional": 20,
    }
    assert original["indicators"]["derivatives_positioning"]["open_interest"] == 123
    assert (
        "OI changes"
        not in derivatives_context({}, [], "ALTUSDTM", now, for_entry=True)["missing"]
    )


@pytest.mark.parametrize(
    "states",
    [
        ("NEW_LEVERAGE_LONG", "NEW_LEVERAGE_SHORT"),
        ("NEW_LEVERAGE_SHORT", "NEW_LEVERAGE_LONG"),
        ("NEUTRAL", None),
    ],
)
def test_candle_classifications_preserve_the_same_derivatives_observation(states):
    now = time()
    signals = [
        signal(now, **({"positioning_state": state} if state is not None else {}))
        for state in states
    ]
    original_signals = deepcopy(signals)

    result = derivatives_context({}, signals, "ALTUSDTM", now)

    assert result["positioning"] == {"timestamp": now * 1000, "oi_change_15m": 0.02}
    assert result["positioning_observed_at"] == pytest.approx(now, rel=0, abs=1e-6)
    assert result["missing"] == []
    assert signals == original_signals


@pytest.mark.parametrize(
    "field,first,second",
    [
        ("oi_change_15m", 0.02, -0.02),
        ("current_funding_rate", 0.001, -0.001),
        ("long_liquidation_notional", 10, 20),
    ],
)
def test_conflicting_equal_timestamp_positioning_is_not_arbitrarily_selected(
    field, first, second
):
    now = time()
    result = derivatives_context(
        {},
        [
            signal(now, positioning_state="NEW_LEVERAGE_LONG", **{field: first}),
            signal(now, positioning_state="NEW_LEVERAGE_SHORT", **{field: second}),
        ],
        "ALTUSDTM",
        now,
    )
    assert result["positioning"] is None
    assert "Conflicting" in result["missing"][0]


def test_leadership_keeps_actual_ranks_and_original_snapshot_times():
    now = time()
    stamp = datetime.fromtimestamp(now - 60, UTC).isoformat()
    result = leadership_context(
        "ALTUSDTM",
        {
            "recorded_at": stamp,
            "gainers": [{"symbol": "OTHER"}, {"symbol": "ALTUSDTM"}],
        },
        [{"recorded_at": stamp, "top_gainers": [{"symbol": "ALTUSDTM"}]}],
        now,
    )
    assert result["fastest_one_hour_rank"][0]["rank"] == 2
    assert result["appearances"][0]["observed_at"] == pytest.approx(now - 60)
    assert result["stale"] is False


@pytest.mark.asyncio
async def test_multiple_bots_share_one_fresh_asset_snapshot(
    bot, store, monkeypatch, tmp_path
):
    from uuid import uuid4

    from agent.exit import worker

    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(
        worker,
        "build_market_context",
        AsyncMock(return_value={"blockers": [], "candles": {}}),
    )
    api = Mock()
    bot.pair = "ALTUSDTM"
    another = deepcopy(bot)
    another.id = uuid4()
    api.active_futures_bots.return_value = [bot, another]
    api.market_snapshot.side_effect = lambda symbol: market_snapshot(time()).model_copy(
        update={"symbol": symbol}
    )
    results = await prepare_assessments(api, store)
    assert [r["status"] for r in results] == ["ready", "ready"]
    api.market_snapshot.assert_called_once_with(bot.pair)
