from copy import deepcopy
import json
from datetime import UTC, datetime
from math import exp, sin
from time import time
from unittest.mock import Mock

import pytest
from pybinbot import FuturesMarketSnapshot, MarketObservation

from agent.context_features import (
    btc_relationship,
    derivatives_context,
    leadership_context,
)
from agent.production import ProductionApi
from agent.worker import prepare_assessments
from tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
    store as store,
)
from tests.test_agent_runtime import market_snapshot


def hourly_pair(beta=2.0):
    now = time()
    end = int(now * 1000) // 3_600_000 * 3_600_000
    prices = [100 * exp(0.01 * sin(i / 3) + i * 0.0001) for i in range(169)]
    snapshots = []
    for symbol, values in (
        ("ALTUSDTM", [price**beta for price in prices]),
        ("XBTUSDTM", prices),
    ):
        snapshots.append(
            FuturesMarketSnapshot(
                symbol=symbol,
                captured_at=now,
                sources={
                    "candles_60": MarketObservation(
                        observed_at=now,
                        data=[
                            [end - (169 - i) * 3_600_000, value, value, value, value, 1]
                            for i, value in enumerate(values)
                        ],
                    )
                },
            )
        )
    return now, *snapshots


@pytest.mark.parametrize("beta", [2, -1])
def test_strong_btc_relationship_uses_published_beta_and_preserves_direction(beta):
    now, asset, btc = hourly_pair(beta)
    result = btc_relationship(asset, btc, now)
    assert result["beta"] == pytest.approx(beta, abs=0.01)
    assert result["consider_btc"] is True
    assert result["relationship"] == ("inverse" if beta < 0 else "same_direction")
    assert result["return_observations"] == 168
    assert result["relative_strength"]["24"]["asset_return_pct"] is not None
    assert json.loads(json.dumps(result, allow_nan=False))["consider_btc"] is True


def test_weak_beta_excludes_btc_from_exit_drivers():
    now, asset, btc = hourly_pair(0.1)
    result = btc_relationship(asset, btc, now)
    assert result["status"] == "weak"
    assert result["consider_btc"] is False
    assert result["relative_strength"] is None


def test_btc_evidence_reports_close_times_for_the_aligned_completed_hourly_candles():
    now, asset, btc = hourly_pair()
    btc.sources["candles_60"].data = btc.sources["candles_60"].data[-160:]
    current_hour = int(now) // 3600 * 3600
    for snapshot in (asset, btc):
        snapshot.sources["candles_60"].data.append(
            [current_hour * 1000, 999, 999, 999, 999, 1]
        )

    result = btc_relationship(asset, btc, now)

    assert result["status"] == "strong"
    assert result["return_observations"] == 159
    assert result["first_close_at"] == current_hour - 159 * 3600
    assert result["last_close_at"] == current_hour


@pytest.mark.parametrize(
    "problem", ["gap", "stale", "flat", "short", "missing", "bad_price"]
)
def test_unknown_btc_risk_does_not_become_zero_beta(problem):
    now, asset, btc = hourly_pair()
    source = btc.sources["candles_60"]
    if problem == "gap":
        del source.data[50]
    elif problem == "stale":
        source.observed_at = now - 181
    elif problem == "flat":
        for row in source.data:
            row[4] = 100
    elif problem == "short":
        source.data = source.data[-144:]
    elif problem == "bad_price":
        source.data[-1][4] = float("nan")
    else:
        btc = None
    result = btc_relationship(asset, btc, now)
    assert result["status"] == "unavailable"
    assert result["beta"] is None
    assert result["consider_btc"] is False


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
    assert result["positioning_observed_at"] == now


def test_old_positioning_is_unavailable_even_when_signal_was_just_saved():
    now = time()
    row = signal(now - 901)
    row["generated_at"] = datetime.fromtimestamp(now, UTC).isoformat()
    result = derivatives_context({}, [row], "ALTUSDTM", now)
    assert result["positioning"] is None
    assert "OI changes" in result["missing"]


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
    assert result["positioning_observed_at"] == now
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


def test_context_reads_are_reused_but_live_positions_are_always_refreshed(config):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.request = Mock(
        side_effect=lambda **kwargs: {"data": {"original_time": 123}}
    )
    for path in ("/charts/cvd-aggregate", "/order/kucoin/futures/position/ALTUSDTM"):
        first = api.get(path)
        first["data"]["original_time"] = 999
        second = api.get(path)
        assert second["data"]["original_time"] == 123
    assert api.client.request.call_count == 3


def test_context_cache_expires_without_refreshing_the_original_observation(
    config, monkeypatch
):
    clock = [1000.0]
    monkeypatch.setattr("agent.production.time", lambda: clock[0])
    api = ProductionApi(config)
    api.client = Mock()
    api.client.request.side_effect = [
        {"data": {"observed_at": 990}},
        {"data": {"observed_at": 1025}},
    ]
    assert api.get("/charts/cvd-aggregate")["data"]["observed_at"] == 990
    clock[0] += 29
    assert api.get("/charts/cvd-aggregate")["data"]["observed_at"] == 990
    clock[0] += 1
    assert api.get("/charts/cvd-aggregate")["data"]["observed_at"] == 1025
    assert api.client.request.call_count == 2


@pytest.mark.asyncio
async def test_multiple_bots_share_one_fresh_asset_and_btc_snapshot(
    bot, store, monkeypatch, tmp_path
):
    from uuid import uuid4
    from agent import worker

    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "build_market_context", lambda *args: {"blockers": []})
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
    assert api.market_snapshot.call_count == 2
