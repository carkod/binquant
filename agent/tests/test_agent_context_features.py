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


def test_derivatives_come_from_the_live_contract():
    contract = {"markPrice": 101, "indexPrice": 100, "openInterest": 5}

    entry = derivatives_context(contract, for_entry=True)

    assert entry["mark_index_basis_bps"] == pytest.approx(100)
    assert "open_interest" not in entry
    assert derivatives_context(contract)["open_interest"] == 5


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
        AsyncMock(
            return_value={
                "blockers": [],
                "candles": {},
                "contract": {"lastTradePrice": 100},
            }
        ),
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


@pytest.mark.parametrize(
    "period_ms,hours", [(3_600_000, 1), (28_800_000, 8), (None, None)]
)
def test_funding_rate_states_its_period(period_ms, hours):
    result = derivatives_context(
        {"fundingFeeRate": 0.0001, "fundingRateGranularity": period_ms}
    )

    assert result["funding_interval_hours"] == hours
