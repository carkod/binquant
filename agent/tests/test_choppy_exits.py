"""A choppy market may free margin with a fixed take profit, under guards."""

import json
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import BotResponse, Position, round_numbers_ceiling

from agent.exit import chop, worker
from agent.exit.chop import chop_review
from agent.shared.chop import breadth_flips
from agent.shared.market_wide import MarketWideCache
from agent.shared.models import MarketObservation
from agent.tests.test_agent import bot as bot, config as config, store as store
from agent.tests.test_agent_runtime import (
    GetPositionDetailsResp,
    candle_rows,
    market_snapshot,
    mock_production,
)
from agent.tests.test_fading_exits import NOW, api as api, decision
from agent.tests.test_local_exit_commands import entry_store as entry_store

PRICE = 99


def candles(crossings):
    """Six hours of 15m candles, `crossings` of which straddle the price."""
    start = int(NOW) // 900 * 900 - 24 * 900
    rows = [[(start + i * 900) * 1000, 100, 101, 99.5, 100, 10] for i in range(24)]
    for row in rows[:crossings]:
        row[3] = 98
    return rows


def market(crossings):
    return SimpleNamespace(
        captured_at=NOW,
        sources={
            "candles_15": MarketObservation(observed_at=NOW, data=candles(crossings))
        },
    )


def evidence(momentum="DOWN"):
    return {
        "contract": {"lastTradePrice": PRICE},
        "candles": {"15": {"short_momentum": momentum}},
        "exchange_position": {
            "current_qty": 1,
            "avg_entry_price": 100,
            "realised_pnl": -0.1,
        },
        "breadth": None,
    }


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    monkeypatch.setattr(chop, "time", lambda: NOW)


@pytest.fixture(autouse=True)
def old_position(bot, api):
    bot.deal.opening_timestamp = int((NOW - 6 * 3600) * 1000)
    api.btc_contract = "XBTUSDTM"
    api.futures_market.get_completed_klines.return_value = candles(5)


async def review(api, bot, crossings=4, **changes):
    return await chop_review(
        api, bot, market(crossings), evidence(**changes), MarketWideCache()
    )


@pytest.mark.asyncio
async def test_the_entry_crossing_limit_triggers_a_review_with_a_target(api, bot):
    result = await review(api, bot)

    assert result["triggered"] and result["crossings"] == 4
    assert result["btc_crossings"] is not None
    assert result["target_price"] == api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )


@pytest.mark.asyncio
async def test_crossings_below_the_limit_do_not_trigger(api, bot):
    result = await review(api, bot, crossings=3)

    assert result["crossings"] == 3 and not result["triggered"]
    assert "target_price" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize("guard", ["armed", "momentum", "unknown-momentum", "passed"])
async def test_crossings_alone_do_not_offer_a_take_profit(api, bot, guard):
    momentum: str | None = "DOWN"
    if guard == "armed":
        bot.deal.stop_loss_price = bot.deal.opening_price + 1
    elif guard == "momentum":
        momentum = "UP"
    elif guard == "unknown-momentum":
        momentum = None
    target_evidence = evidence(momentum)
    if guard == "passed":
        target_evidence["contract"]["lastTradePrice"] = 100.5

    result = await chop_review(api, bot, market(4), target_evidence, MarketWideCache())

    assert result["triggered"] and "target_price" not in result
    assert result["unavailable"]


def test_breadth_flips_count_changes_of_leadership_in_time_order():
    series = {
        "timestamp": [f"2026-12-29T1{hour}:00:00+00:00" for hour in (3, 2, 1, 0)],
        "advancers": [30, 25, 10, 30],
        "decliners": [10, 25, 30, 10],
        **{
            key: [0, 0, 0, 0]
            for key in (
                "market_breadth",
                "market_breadth_ma",
                "avg_gain",
                "avg_loss",
                "total_volume",
                "strength_index",
            )
        },
    }

    assert breadth_flips(series) == {"flips": 2, "samples": 4, "hours": 3}


@pytest.mark.asyncio
async def test_an_old_position_can_receive_the_choppy_take_profit(
    api, bot, config, store, entry_store, tmp_path, monkeypatch
):
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    worker.evidence_path(bot.id).write_text(
        json.dumps(
            {
                "parameters": worker.exit_parameters(bot).model_dump(),
                "evidence": {
                    "captured_at": NOW,
                    "bot": bot.model_dump(mode="json", exclude={"logs", "orders"}),
                    "chop_review": {"target_price": target},
                },
            }
        )
    )
    bot.position = Position.long
    # The entry is 100, so the price distance is also the percentage.
    pct = round_numbers_ceiling(Decimal(str(target)) - 100, 2)
    saved = bot.model_copy(update={"trailing": False, "take_profit": pct})
    api.client.get_bot.side_effect = [bot, bot, bot, bot, saved, saved]
    api.client.edit_bot.return_value = BotResponse(message="Saved")
    api.client.activate_bot.return_value = BotResponse(message="Activated")
    api.log = Mock()

    result = await worker.submit_decision(
        config,
        api,
        store,
        Mock(send_message=AsyncMock()),
        bot.id,
        decision(bot, target=target),
    )

    assert result["status"] == "take-profit-set", result.get("error")
    assert saved.stop_loss == bot.stop_loss
    api.client.activate_bot.assert_called_once_with(str(bot.id))


@pytest.mark.asyncio
@pytest.mark.parametrize("latest_close,offered", [(None, True), (112.0, False)])
async def test_the_fallback_close_reaches_momentum_before_a_target_is_offered(
    bot, store, tmp_path, monkeypatch, latest_close, offered
):
    """The primary feed lags by one bar; KuCoin's UTA feed supplies it."""
    now = int(time.time()) // 900 * 900 + 30
    monkeypatch.setattr(chop, "time", lambda: now)
    monkeypatch.setattr(worker, "time", lambda: now)
    monkeypatch.setattr("agent.shared.context.time", lambda: now)
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    bot.deal.opening_timestamp = int((now - 6 * 3600) * 1000)
    bot.deal.opening_price = 120
    bot.deal.stop_loss_price = 0
    bot.position = Position.long
    market = market_snapshot(now)
    # A falling hour that trades through the current price of 110.
    full = candle_rows(now, 15)
    for index, row in enumerate(full[-5:]):
        close = 111.5 - index * 0.5
        row[1:5] = [close + 0.5, 112.5, 107.0, close]
    if latest_close is not None:
        full[-1][1:5] = [109.5, 112.5, 107.0, latest_close]
    market.sources["candles_15"] = MarketObservation(observed_at=now, data=full[:-1])
    api = Mock(spec=worker.ProductionApi)
    api.client = Mock()
    api.futures_market = Mock()
    api.btc_contract = "XBTUSDTM"
    api.position_model = GetPositionDetailsResp
    api.active_futures_bots.return_value = [bot]
    api.market_snapshot.return_value = market
    api.market_candle_fallbacks.return_value = {
        15: {"observed_at": now, "data": full, "source_interval": "15min"}
    }
    api.fading_take_profit_price.return_value = 120.5
    mock_production(api, now, bot)

    result = await worker.prepare_assessments(api, store)

    assert result[0]["status"] == "ready", result
    evidence = json.loads(worker.evidence_path(bot.id).read_text())["evidence"]
    assert evidence["candles"]["15"]["recent_candles"][-1] == full[-1]
    assert evidence["candle_fallbacks"]["15"]["source"] == "kucoin_futures_uta"
    assert evidence["chop_review"]["triggered"]
    assert evidence["chop_review"]["momentum_lost"] is offered
    assert ("target_price" in evidence["chop_review"]) is offered
