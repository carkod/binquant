import asyncio
import json
from datetime import UTC, datetime
from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from kucoin_universal_sdk.generate.futures.positions.model_get_position_details_resp import (
    GetPositionDetailsResp,
)
from kucoin_universal_sdk.generate.futures.positions.model_get_position_list_data import (
    GetPositionListData,
)
from agent.shared.models import FuturesMarketSnapshot, MarketObservation
from pybinbot import (
    AutotradeSettingsSchema,
    ContractSpec,
    ExchangeId,
    Position,
    QuoteAssets,
)
from requests import HTTPError, Timeout

from agent.exit import worker
from agent.exit.proposals import ExitDecision, ExitParameters
from agent.exit.risk import check_stop_widening
from agent.exit.worker import decision_proposal, prepare_assessments, submit_decision
from agent.shared import config as agent_config
from agent.shared import context as market_context
from agent.shared.config import AGENT_DIR, Config
from agent.shared.context import (
    build_market_context,
    candle_context,
    cvd_context,
    has_recent_candles,
    liquidity_context,
    regime_measures,
)
from agent.api.exceptions import EntryRiskHold
from agent.api.factory import exchange_api
from agent.api.hyperliquid.api import HyperliquidPosition, HyperliquidProductionApi
from agent.api.production import ProductionApi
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


@pytest.fixture(autouse=True)
def evidence_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)


async def cycle(config, api, store, transport, decision):
    prepared = await prepare_assessments(api, store)
    submitted = [
        await submit_decision(
            config, api, store, transport, UUID(result["bot_id"]), decision
        )
        for result in prepared
        if result["status"] == "ready"
    ]
    return prepared, submitted


def candle_rows(now, minutes=15, count=120):
    interval = minutes * 60_000
    end = int(now * 1000) // interval * interval
    return [
        [
            end - (count - i) * interval,
            100 + i / 100,
            101 + i / 100,
            99 + i / 100,
            100.5 + i / 100,
            10 + i,
        ]
        for i in range(count)
    ]


def cvd_payload(now):
    step = 60
    end = int(now) // step * step
    rows = []
    for index in range(720):
        stamp = end - (index + 1) * step
        rows.append(
            {
                "timestamp": datetime.fromtimestamp(stamp, UTC).isoformat(),
                "buy": 200.0,
                "sell": 100.0,
                "cvd": 100.0,
                "expected_symbols": 1,
                "covered_symbols": 1,
                "observed_minutes": 1,
                "complete": True,
                "gap": False,
                "current": False,
                "universe_changed": False,
            }
        )
    return {
        "symbol": "XBTUSDTM",
        "source": "production",
        "data": list(reversed(rows)),
        "reset_at": rows[-1]["timestamp"],
        "updated_at": datetime.fromtimestamp(now, UTC).isoformat(),
        "stale": False,
        "partial": False,
    }


def market_snapshot(now):
    sources = {
        "contract": MarketObservation(
            observed_at=now,
            data={"symbol": "XBTUSDTM", "multiplier": 0.01, "lastTradePrice": 110},
        ),
        "book": MarketObservation(
            observed_at=now,
            data={"bids": [[109.9, 100]], "asks": [[110.1, 100]], "ts": int(now * 1e9)},
        ),
        "trades": MarketObservation(
            observed_at=now,
            data=[{"price": 110, "size": 10, "side": "buy", "ts": int(now * 1e9)}],
        ),
    }
    for minutes in (3, 5, 15, 60, 1440):
        sources[f"candles_{minutes}"] = MarketObservation(
            observed_at=now, data=candle_rows(now, minutes)
        )
    sources["candles_3"].data[-5][3] = 98
    return FuturesMarketSnapshot(symbol="XBTUSDTM", captured_at=now, sources=sources)


def set_exchange_position(api, symbol: str, current_qty: int) -> None:
    """Fake one KuCoin position, as both the cycle's position list and a
    write's per-symbol read see it. A flat symbol is not in the list."""
    api.client.get_futures_position.return_value = GetPositionDetailsResp(
        current_qty=current_qty, symbol=symbol
    )
    api.client.get_futures_positions.return_value = (
        [GetPositionListData(current_qty=current_qty, symbol=symbol)]
        if current_qty
        else []
    )


def mock_production(api, now, bot):
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    from pybinbot import FastestMoversSnapshot
    from pybinbot.models.cvd import CvdSymbolResponse

    api.client.get_cvd_symbol = AsyncMock(
        return_value=CvdSymbolResponse.model_validate(cvd_payload(now))
    )
    api.client.get_market_breadth = AsyncMock(return_value=None)
    api.client.get_fastest_movers = AsyncMock(
        return_value=FastestMoversSnapshot(
            source="kucoin_futures",
            recorded_at=datetime.fromtimestamp(now, UTC),
            comparison_at=datetime.fromtimestamp(now - 3600, UTC),
            gainers=[],
            losers=[],
        )
    )
    api.client.get_gainers_losers_series = AsyncMock(return_value=[])
    api.client.get_single_symbol = Mock(side_effect=ValueError("Metadata unavailable"))
    set_exchange_position(api, bot.pair, 2)
    # No weekly research report is stored unless a test says otherwise.
    api.weekly_report.return_value = None
    # The candidate is a tradeable Binbot symbol unless a test says otherwise.
    api.client.get_symbols.return_value = [SimpleNamespace(id=bot.pair)]


@pytest.mark.parametrize("minutes", [3, 5, 15])
def test_candle_context_calculates_multiple_indicators_from_completed_bars(minutes):
    now = time()
    rows = candle_rows(now, minutes)
    rows.append([int(now * 1000), 999, 1000, 998, 999, 1])
    evidence = candle_context(rows, minutes, now, "long")
    assert evidence["bars"] == 120
    assert evidence["indicators"]["14_ATR"] == pytest.approx(2)
    assert evidence["indicators"]["bb_lower"] < evidence["indicators"]["bb_upper"]
    assert evidence["recent_candles"][-1] == rows[-2]
    assert evidence["recent_coverage"] == 1
    assert len(evidence["recent_candles"]) == 40


def test_recent_candle_check_requires_complete_fresh_history():
    now = time()
    market = market_snapshot(now)

    assert has_recent_candles(market, 15, now)

    market.sources["candles_15"].data = market.sources["candles_15"].data[:-30]
    assert not has_recent_candles(market, 15, now)


@pytest.mark.parametrize(
    "invalid", [None, "invalid", "NaN", float("inf"), float("-inf")]
)
def test_invalid_exchange_candle_values_cannot_be_used_as_market_evidence(invalid):
    now = time()
    rows = candle_rows(now)
    rows[-1][4] = invalid
    with pytest.raises(ValueError, match="finite numbers"):
        candle_context(rows, 15, now, "long")


def test_numeric_exchange_strings_produce_the_same_candle_evidence():
    now = time()
    rows = candle_rows(now)
    strings = [[str(value) for value in row] for row in rows]
    assert candle_context(strings, 15, now, "long") == candle_context(
        rows, 15, now, "long"
    )


def test_direction_and_oscillation_match_trending_and_flat_business_cases():
    assert regime_measures([100] * 96) == {
        "directional": "NONE",
        "oscillation_intensity": 0,
    }
    assert regime_measures([100 + index for index in range(96)])["directional"] == "UP"
    oscillating = regime_measures([100, 101] * 48)
    assert oscillating["directional"] == "NONE"
    assert oscillating["oscillation_intensity"] > 0.9


def test_cvd_uses_wall_clock_windows_and_preserves_missing_coverage():
    now = time()
    payload = cvd_payload(now)
    payload["data"] = payload["data"][:-60]
    result = cvd_context(payload, now)
    assert result["windows"]["60"]["coverage"] == 0
    assert result["windows"]["60"]["buy_usdt"] is None
    assert result["windows"]["180"]["coverage"] == pytest.approx(2 / 3)


def test_liquidity_uses_contract_multiplier_and_the_correct_exit_side():
    now = time()
    book = {"bids": [[99.9, 10]], "asks": [[100.1, 20]], "ts": now * 1e9}
    trades = [
        {"price": 100, "size": 1, "side": "buy", "ts": now * 1e9},
        {"price": 100, "size": 2, "side": "sell", "ts": now * 1e9},
    ]
    short = liquidity_context(book, trades, 0.01, "short", notional=10)
    long = liquidity_context(book, trades, 0.01, "long", notional=10)
    assert short["book"]["depth"]["25"]["ask_usdt"] == pytest.approx(20.02)
    assert short["book"]["position_vs_exit_depth_25bps"] == pytest.approx(10 / 20.02)
    assert long["book"]["position_vs_exit_depth_25bps"] == pytest.approx(10 / 9.99)
    assert short["tape"]["buy_usdt"] == 1
    assert short["tape"]["sell_usdt"] == 2


@pytest.mark.asyncio
async def test_production_context_includes_live_position_risk_and_all_available_flow(
    bot,
):
    now = time()
    api = Mock()
    mock_production(api, now, bot)
    snapshot = market_snapshot(now)
    evidence = await build_market_context(
        api, bot.pair, bot.position, snapshot, bot=bot
    )
    assert evidence["blockers"] == []
    assert evidence["symbol_cvd"]["windows"]["60"]["imbalance"] == pytest.approx(1 / 3)
    assert evidence["position_metrics"]["notional_usdt"] == pytest.approx(
        2 * 0.01 * 110
    )
    assert evidence["position_metrics"]["loss_at_stop_usdt"] == pytest.approx(
        2 * 0.01 * 100 * 0.03
    )
    assert set(evidence["candles"]) == {"3", "5", "15", "60", "1440"}
    assert {
        "exchange_position",
        "symbol_cvd",
        "symbol_metadata",
        "derivatives",
        "liquidity",
        "breadth",
    } <= evidence.keys()


@pytest.mark.asyncio
async def test_fractional_margin_fields_keep_an_integer_contract_risk(bot):
    # KuCoin's position list types pos_cross_margin and risk_limit as floats;
    # only current_qty sizes the risk, and it stays a whole number of contracts.
    now = time()
    api = Mock()
    mock_production(api, now, bot)
    api.client.get_futures_positions.return_value = [
        GetPositionListData(
            symbol=bot.pair, current_qty=2, pos_cross_margin=0.5, risk_limit=2500.5
        )
    ]

    evidence = await build_market_context(
        api, bot.pair, bot.position, market_snapshot(now), bot=bot
    )

    assert evidence["blockers"] == []
    assert evidence["position_metrics"]["contracts"] == 2
    assert isinstance(evidence["position_metrics"]["contracts"], int)
    assert evidence["position_metrics"]["loss_at_stop_usdt"] == pytest.approx(
        2 * 0.01 * 100 * 0.03
    )


@pytest.mark.asyncio
async def test_wide_spread_and_thin_valid_book_are_not_entry_blockers():
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    snapshot = market_snapshot(now)
    snapshot.sources["book"].data = {
        "bids": [[109.3, 0.001]],
        "asks": [[110.7, 0.001]],
        "ts": int(now * 1e9),
    }

    evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)

    assert evidence["blockers"] == []
    assert evidence["liquidity"]["book"]["spread_bps"] > 100
    assert evidence["liquidity"]["book"]["depth"]["25"]["bid_usdt"] == 0
    assert evidence["liquidity"]["book"]["depth"]["25"]["ask_usdt"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source,age,blocked",
    [
        ("book", 180, False),
        ("book", 181, True),
        ("trades", 600, False),
        ("trades", 601, True),
    ],
)
async def test_entry_checks_order_book_and_tape_against_separate_age_limits(
    monkeypatch, source, age, blocked
):
    now = int(time())
    monkeypatch.setattr(market_context, "time", lambda: now)
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    snapshot = market_snapshot(now)
    data = snapshot.sources[source].data
    payload = data if source == "book" else data[0]
    payload["ts"] = (now - age) * 10**9

    evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)

    assert (
        "Order book or trade tape is stale or future-dated" in evidence["blockers"]
    ) is blocked


@pytest.mark.asyncio
@pytest.mark.parametrize("fresh_30m", [True, False])
async def test_entry_context_can_fall_back_to_30m_when_15m_is_missing(fresh_30m):
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    snapshot = market_snapshot(now)
    del snapshot.sources["candles_15"]
    snapshot.sources["candles_30"] = MarketObservation(
        observed_at=now,
        data=candle_rows(now if fresh_30m else now - 3600, 30),
    )

    evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)

    if fresh_30m:
        assert evidence["entry_context_interval"] == 30
        assert evidence["blockers"] == []
    else:
        assert "entry_context_interval" not in evidence
        assert (
            "Recent, sufficiently complete 15m or 30m candles are required"
            in (evidence["blockers"])
        )


@pytest.mark.asyncio
async def test_configured_hyperliquid_exit_can_tighten_a_fractional_position(
    config, bot, store, monkeypatch
):
    monkeypatch.setitem(agent_config.environ, "HYPERLIQUID_WALLET", "0x" + "1" * 40)
    config = Config()
    monkeypatch.setattr(
        "agent.api.bounded_binbot_api.BoundedBinbotApi.get_autotrade_settings",
        lambda self: AutotradeSettingsSchema(
            exchange_id=ExchangeId.HYPERLIQUID, fiat="USDC"
        ),
    )
    api = exchange_api(config)
    assert isinstance(api, HyperliquidProductionApi)
    hyperliquid_bot = bot.model_copy(
        update={
            "pair": "XBTUSDCM",
            "exchange_id": ExchangeId.HYPERLIQUID,
            "fiat": "USDC",
            "quote_asset": QuoteAssets.USDC,
        }
    )
    wrong_exchange = hyperliquid_bot.model_copy(
        update={"exchange_id": ExchangeId.KUCOIN}
    )
    wrong_fiat = hyperliquid_bot.model_copy(update={"fiat": "USDT"})
    now = time()
    market = market_snapshot(now)
    market.symbol = hyperliquid_bot.pair
    market.sources["contract"].data.update(symbol=hyperliquid_bot.pair, multiplier=1)
    market.cvd_required = False
    monkeypatch.setattr(api, "market_snapshot", Mock(return_value=market))
    monkeypatch.setattr(api, "weekly_report", Mock(return_value=None))
    update_deal = Mock()
    monkeypatch.setattr(api, "update_deal", update_deal)
    monkeypatch.setattr(api, "get_bot", Mock(return_value=hyperliquid_bot))
    api.client = Mock(
        get_single_symbol=Mock(side_effect=ValueError("Metadata unavailable")),
        get_cvd_symbol=AsyncMock(return_value=None),
        get_market_breadth=AsyncMock(return_value=None),
        get_fastest_movers=AsyncMock(return_value=None),
        get_gainers_losers_series=AsyncMock(return_value=[]),
    )
    api.client.get_bots.return_value = [wrong_exchange, wrong_fiat, hyperliquid_bot]
    api.client.get_futures_positions.return_value = [
        HyperliquidPosition(symbol=hyperliquid_bot.pair, current_qty=2.5)
    ]

    ready = await prepare_assessments(api, store)

    assert [(row["status"], row["symbol"]) for row in ready] == [("ready", "XBTUSDCM")]
    saved = json.loads(worker.evidence_path(hyperliquid_bot.id).read_text())["evidence"]
    assert saved["position_metrics"]["contracts"] == 2.5
    assert saved["position_metrics"]["notional_usdc"] == 275
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=2.5, trailing_profit=4, trailing_deviation=2
        ),
        methods=["confirmed swings"],
        timeframes=["15m"],
        reason="A confirmed swing supports tightening the emergency stop.",
    )
    telegram = Mock(send_message=AsyncMock())
    result = await submit_decision(
        config, api, store, telegram, hyperliquid_bot.id, decision
    )

    assert result["status"] == "auto-approved"
    update_deal.assert_called_once()
    assert update_deal.call_args.kwargs["bot_id"] == hyperliquid_bot.id
    assert update_deal.call_args.kwargs["after"]["stop_loss"] == 2.5


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes", [3, 5, 15])
@pytest.mark.parametrize(
    "invalid", ["missing", "failed", "future", "stale", "short_history", "gapped"]
)
async def test_exit_assessment_falls_back_when_short_candles_are_unavailable(
    bot, store, minutes, invalid
):
    now = time()
    api = Mock()
    mock_production(api, now, bot)
    snapshot = market_snapshot(now)
    name = f"candles_{minutes}"
    if invalid == "missing":
        del snapshot.sources[name]
    elif invalid == "failed":
        snapshot.sources[name].error = "Timeout"
    elif invalid == "future":
        snapshot.sources[name].observed_at = now + 60
    elif invalid == "stale":
        for row in snapshot.sources[name].data:
            row[0] -= (minutes * 60 + 61) * 1000
    elif invalid == "short_history":
        snapshot.sources[name].data = candle_rows(now, minutes, count=90)
    else:
        del snapshot.sources[name].data[-80:-60]
    api.active_futures_bots.return_value = [bot]
    api.market_snapshot.return_value = snapshot
    result = await prepare_assessments(api, store)
    if minutes != 15:
        assert result[0]["status"] == "ready"
        evidence = json.loads(worker.evidence_path(bot.id).read_text())["evidence"]
        assert str(minutes) not in evidence["candles"]
        assert list(evidence["stop_anchors"]) == [
            str(interval) for interval in (3, 5, 15) if interval != minutes
        ]
        return
    assert result[0]["status"] == "held"
    assert (
        f"Recent, sufficiently complete {minutes}m candles are required"
        in result[0]["reason"]
    )
    assert store.previous_decision(bot.id)["action"] == "HOLD"
    assert not worker.evidence_path(bot.id).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "intact_swing,trailing_deviation,expected",
    [(True, 2, "auto-approved"), (True, 1.5, "held"), (False, 2, "held")],
)
async def test_exit_with_only_15m_data_can_update_only_the_emergency_stop(
    config, bot, store, intact_swing, trailing_deviation, expected
):
    now = time()
    api = Mock()
    mock_production(api, now, bot)
    snapshot = market_snapshot(now)
    del snapshot.sources["candles_3"], snapshot.sources["candles_5"]
    if intact_swing:
        snapshot.sources["candles_15"].data[-5][3] = 98
    api.active_futures_bots.return_value = [bot]
    api.get_bot.return_value = bot
    api.market_snapshot.return_value = snapshot
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=2.5,
            trailing_profit=bot.trailing_profit,
            trailing_deviation=trailing_deviation,
        ),
        methods=["confirmed swing"],
        timeframes=["15m"],
        reason="Review the emergency stop using available 15m data.",
    )
    telegram = Mock(send_message=AsyncMock())

    _, submitted = await cycle(config, api, store, telegram, decision)

    assert submitted[0]["status"] == expected
    if expected == "auto-approved":
        api.update_deal.assert_called_once()
        assert api.update_deal.call_args.kwargs["require_unarmed_trail"] is True
    else:
        api.update_deal.assert_not_called()


@pytest.mark.asyncio
async def test_stale_core_data_holds_without_preparing_evidence_for_a_decision(
    bot, store, monkeypatch
):
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.market_snapshot.return_value = market_snapshot(time())
    monkeypatch.setattr(
        worker,
        "build_market_context",
        AsyncMock(return_value={"blockers": ["stale CVD"]}),
    )
    results = await prepare_assessments(api, store)
    assert results[0]["status"] == "held"
    assert "evidence_file" not in results[0]
    assert store.previous_decision(bot.id)["action"] == "HOLD"


@pytest.mark.asyncio
async def test_full_assessment_automatically_applies_and_notifies(config, bot, store):
    now = time()
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.get_bot.return_value = bot
    api.market_snapshot.return_value = market_snapshot(now)
    mock_production(api, now, bot)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=2.5, trailing_profit=4, trailing_deviation=1
        ),
        methods=["ATR", "symbol CVD"],
        timeframes=["3m", "5m", "15m", "1h", "1d"],
        reason="Volatility and adverse flow support tighter protection.",
    )
    transport = Mock(
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=42))
    )
    _, first = await cycle(config, api, store, transport, decision)
    second, submitted = await cycle(config, api, store, transport, decision)
    assert first[0]["status"] == "auto-approved"
    assert first[0]["proposal"] is not None
    assert second[0]["status"] == "ready"
    assert submitted[0]["status"] == "auto-approved"
    assert submitted[0]["proposal"] is not None
    assert len(submitted) == 1
    assert transport.send_message.await_count == 2
    assert (
        store.previous_decision(bot.id)["parameters"]
        == decision.parameters.model_dump()
    )
    assert api.update_deal.call_count == 2


@pytest.mark.asyncio
async def test_hold_decision_must_preserve_current_parameters(config, bot, store):
    now = time()
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.market_snapshot.return_value = market_snapshot(now)
    mock_production(api, now, bot)
    decision = ExitDecision(
        action="HOLD",
        parameters=ExitParameters(
            stop_loss=2.5, trailing_profit=4, trailing_deviation=1
        ),
        methods=["ATR"],
        timeframes=["15m"],
        reason="Test",
    )
    with pytest.raises(ValueError, match="HOLD decision must preserve"):
        await cycle(config, api, store, None, decision)


@pytest.mark.asyncio
async def test_decision_without_prepared_evidence_is_rejected(config, bot, store):
    decision = ExitDecision(
        action="HOLD",
        parameters=ExitParameters(stop_loss=3, trailing_profit=4, trailing_deviation=2),
        methods=["ATR"],
        timeframes=["15m"],
        reason="Test",
    )
    with pytest.raises(RuntimeError, match="run 'prepare' first"):
        await submit_decision(config, Mock(), store, None, bot.id, decision)


def test_response_schema_matches_the_decision_model():
    published = json.loads((AGENT_DIR / "exit" / "response.schema.json").read_text())
    assert published == ExitDecision.model_json_schema()


@pytest.mark.parametrize(
    "position,current_price,armed_stop",
    [("long", 90, 0), ("short", 110, 0), ("long", 110, 105), ("short", 90, 95)],
)
@pytest.mark.parametrize(
    "field,new_value",
    [("stop_loss", 4), ("trailing_profit", 5), ("trailing_deviation", 3)],
)
def test_wider_exit_parameters_can_be_proposed_for_losing_or_armed_bots(
    bot, position, current_price, armed_stop, field, new_value
):
    bot.position = position
    bot.deal.current_price = current_price
    bot.deal.opening_price = 100
    bot.deal.stop_loss_price = armed_stop
    parameters = {"stop_loss": 3, "trailing_profit": 4, "trailing_deviation": 2}
    parameters[field] = new_value
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(**parameters),
        methods=["ATR", "confirmed swings", "CVD"],
        timeframes=["5m", "15m", "1h"],
        reason="Expanding completed candle ranges and favorable flow support more room around the confirmed swing; increased giveback requires approval.",
    )
    proposal = decision_proposal(bot, decision, time(), time())
    assert proposal is not None
    assert proposal.changes == {field: new_value}
    assert proposal.after == decision.parameters
    assert bot.stop_loss == 3
    assert bot.trailing_profit == 4
    assert bot.trailing_deviation == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("current_stop", [3, 0])
async def test_supported_widening_is_automatically_applied(
    config, bot, store, monkeypatch, current_stop
):
    bot = bot.model_copy(update={"stop_loss": current_stop})
    monkeypatch.setattr(worker, "ENTRY_DATABASE_PATH", store.path)
    now = time()
    store.create(
        {
            "id": "entry",
            "bot_id": bot.pair,
            "expires_at": now + 120,
            "risk_budget": 1.25,
        },
        config.chat_id,
    )
    assert store.begin_auto_approval(
        "entry", chat_id=config.chat_id, user_id=config.approver_id, now=now
    )
    store.pin_created_entry("entry", bot.id)
    store.finish("entry", applied=True)
    api = Mock()
    risk_check = Mock()
    monkeypatch.setattr(worker, "check_stop_widening", risk_check)
    api.active_futures_bots.return_value = [bot]
    api.get_bot.return_value = bot
    now = time()
    api.market_snapshot.return_value = market_snapshot(now)
    mock_production(api, now, bot)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(stop_loss=4, trailing_profit=6, trailing_deviation=3),
        methods=["ATR", "confirmed swings", "CVD"],
        timeframes=["5m", "15m", "1h"],
        reason="Fresh completed swings and supporting pressure justify more room, with increased risk and armed-trail giveback subject to approval.",
    )
    transport = Mock(
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=42))
    )
    _, submitted = await cycle(config, api, store, transport, decision)
    assert submitted[0]["proposal"] is not None
    assert submitted[0]["status"] == "auto-approved"
    assert (
        store.previous_decision(bot.id)["parameters"]
        == decision.parameters.model_dump()
    )
    transport.send_message.assert_awaited_once()
    api.update_deal.assert_called_once()
    if current_stop == 0:
        # Setting the first stop adds protection; there is nothing to widen.
        assert "validate_risk" not in api.update_deal.call_args.kwargs
        risk_check.assert_not_called()
        return
    api.update_deal.call_args.kwargs["validate_risk"](bot)
    risk_check.assert_called_once_with(api, bot, stop_loss=4, risk_budget=1.25)


def test_stop_widening_uses_original_budget_and_live_position(bot):
    api = Mock()
    bot.deal.current_position_qty = 10
    bot.deal.stop_loss_price = 97
    api.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=10, avg_entry_price=100, mark_price=99
    )
    api.tick_at.return_value = 0.01
    api.live_priced_contract.return_value = SimpleNamespace(
        multiplier=0.01, tick_size=0.01, taker_fee_rate=0.0006
    )
    check_stop_widening(api, bot, 5, 0.75)
    with pytest.raises(EntryRiskHold, match="Wider stop risks"):
        check_stop_widening(api, bot, 10, 0.75)
    api.client.get_futures_position.return_value.mark_price = 96
    with pytest.raises(EntryRiskHold, match="stop has been reached"):
        check_stop_widening(api, bot, 5, 0.75)


@pytest.mark.parametrize("planned", [False, True])
def test_stop_widening_measures_a_planned_bot_from_its_entry_price(bot, planned):
    """Filled at 101.5: a 5% stop is 96.43 from the fill but 95 from a 100 plan."""
    bot = bot.model_copy(
        update={"entry_price": 100 if planned else None, "stop_loss": 3}
    )
    bot.deal.opening_price = 101.5
    bot.deal.current_position_qty = 10
    bot.deal.stop_loss_price = 97
    api = Mock()
    api.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=10, avg_entry_price=101.5, mark_price=99
    )
    api.tick_at.return_value = 0.01
    api.live_priced_contract.return_value = SimpleNamespace(
        multiplier=0.01, tick_size=0.01, taker_fee_rate=0.0006
    )
    if planned:
        with pytest.raises(EntryRiskHold, match="Wider stop risks 0.71"):
            check_stop_widening(api, bot, 5, 0.65)
    else:
        check_stop_widening(api, bot, 5, 0.65)


def test_wider_proposal_still_requires_fresh_evidence_and_valid_trailing_values(bot):
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(stop_loss=4, trailing_profit=6, trailing_deviation=3),
        methods=["ATR"],
        timeframes=["15m"],
        reason="Wider swings",
    )
    now = time()
    with pytest.raises(ValueError, match="too old"):
        decision_proposal(bot, decision, now - 181, now)
    invalid = decision.model_copy(
        update={
            "parameters": ExitParameters(
                stop_loss=4, trailing_profit=3, trailing_deviation=3
            )
        }
    )
    with pytest.raises(ValueError, match="below trailing profit"):
        decision_proposal(bot, invalid, now, now)


def test_market_snapshot_reads_kucoin_public_data_through_pybinbot(config, monkeypatch):
    api = ProductionApi(config)
    gets = []

    def public_get(url, params, endpoint):
        gets.append((url, params, endpoint))
        data = {"symbol": "XBTUSDTM"} if endpoint == "contract" else [endpoint]
        return {"code": "200000", "data": data}

    candles = Mock(side_effect=lambda symbol, minutes, count, now_ms: [[minutes]])
    monkeypatch.setattr(api.futures_market, "public_get", public_get)
    monkeypatch.setattr(api.futures_market, "get_completed_klines", candles)
    open_interest = Mock(return_value=["5m points"])
    monkeypatch.setattr(api.futures_market, "get_open_interest_history", open_interest)
    before = time()

    snapshot = api.market_snapshot("XBTUSDTM")

    assert snapshot.symbol == "XBTUSDTM"
    assert snapshot.sources["contract"].data == {"symbol": "XBTUSDTM"}
    assert snapshot.sources["book"].data == ["book"]
    assert snapshot.sources["trades"].data == ["trades"]
    open_interest.assert_called_once_with("XBTUSDTM", "5min", 4)
    assert snapshot.sources["open_interest"].data == ["5m points"]
    assert sorted(gets) == [
        (
            "https://api-futures.kucoin.com/api/v1/contracts/XBTUSDTM",
            {},
            "contract",
        ),
        (
            "https://api-futures.kucoin.com/api/v1/level2/depth100",
            {"symbol": "XBTUSDTM"},
            "book",
        ),
        (
            "https://api-futures.kucoin.com/api/v1/trade/history",
            {"symbol": "XBTUSDTM"},
            "trades",
        ),
    ]
    windows = {(c.args[1], c.args[2]) for c in candles.call_args_list}
    assert windows == {(3, 120), (5, 120), (15, 672), (60, 168), (1440, 100)}
    # Every window is read as of the same moment.
    assert len({c.args[3] for c in candles.call_args_list}) == 1
    for minutes in (3, 5, 15, 60, 1440):
        source = snapshot.sources[f"candles_{minutes}"]
        assert source.data == [[minutes]]
        assert source.observed_at >= before


@pytest.mark.parametrize(
    "failure,error_type",
    [
        (HTTPError("private request details"), "HTTPError"),
        (Timeout("private request details"), "Timeout"),
        ({"code": "400100", "msg": "private"}, "ValueError"),
    ],
)
def test_failed_market_source_keeps_its_error_type_and_the_other_sources(
    config, monkeypatch, failure, error_type
):
    api = ProductionApi(config)

    def public_get(_url, _params, endpoint):
        if endpoint != "book":
            return {"code": "200000", "data": {"symbol": "XBTUSDTM"}}
        if isinstance(failure, Exception):
            raise failure
        return failure

    monkeypatch.setattr(api.futures_market, "public_get", public_get)
    monkeypatch.setattr(
        api.futures_market, "get_completed_klines", Mock(return_value=[])
    )

    snapshot = api.market_snapshot("XBTUSDTM")

    assert snapshot.sources["book"].error == error_type
    assert snapshot.sources["book"].data is None
    assert snapshot.sources["contract"].data == {"symbol": "XBTUSDTM"}


def test_kucoin_candle_fallback_uses_native_uta_futures_intervals(config, monkeypatch):
    api = ProductionApi(config)
    rows = [
        [120, "100", "102", "99", "101", "5", "505"],
        [60, "99", "101", "98", "100", "4", "400"],
    ]
    response = Mock(data={"list": rows})
    request = Mock(return_value=response)
    monkeypatch.setattr(api.kucoin_uta_market, "get_klines", request)

    result = api.market_candle_fallbacks("ZECUSDTM", {1, 3, 5, 15, 30, 60, 1440})

    assert result[3]["source_interval"] == "3min"
    assert result[3]["data"] == [
        [60_000, 99, 101, 98, 100, 4],
        [120_000, 100, 102, 99, 101, 5],
    ]
    assert [call.kwargs["interval"] for call in request.call_args_list] == [
        "1min",
        "3min",
        "5min",
        "15min",
        "30min",
        "1hour",
        "1day",
    ]
    assert all(
        call.kwargs["tradeType"] == "FUTURES"
        and call.kwargs["klineType"] == "TRADE"
        and call.kwargs["symbol"] == "ZECUSDTM"
        for call in request.call_args_list
    )


def test_uncovered_cvd_minutes_are_not_treated_as_usable_flow():
    now = time()
    payload = cvd_payload(now)
    for row in payload["data"]:
        row["covered_symbols"] = 0
        row["gap"] = True
        row["complete"] = False
    assert cvd_context(payload, now)["windows"]["60"]["coverage"] == 0


@pytest.mark.asyncio
async def test_auto_update_settles_without_pending_manual_approval_state(
    config, bot, store, monkeypatch
):
    clock = [time()]
    for module in (worker, market_context):
        monkeypatch.setattr(module, "time", lambda: clock[0])
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.get_bot.return_value = bot
    api.market_snapshot.return_value = market_snapshot(clock[0])
    mock_production(api, clock[0], bot)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=2.5, trailing_profit=4, trailing_deviation=1
        ),
        methods=["ATR"],
        timeframes=["15m"],
        reason="Fresh evidence supports tightening.",
    )
    transport = Mock(send_message=AsyncMock(), edit_message_reply_markup=AsyncMock())
    _, submitted = await cycle(config, api, store, transport, decision)
    assert submitted[0]["status"] == "auto-approved"
    assert store.recent_status()[0]["status"] == "applied"
    assert not store.awaiting_response(bot.id, clock[0])
    assert "AUTO-APPROVED" in transport.send_message.await_args.kwargs["text"]
    api.update_deal.assert_called_once()


def test_production_api_uses_binquant_service_login_not_backend_domain(
    tmp_path, monkeypatch
):
    from agent.shared import config as config_module

    monkeypatch.setattr(config_module, "REPOSITORY_DIR", tmp_path)
    monkeypatch.setattr(config_module, "AGENT_DIR", tmp_path / "agent")
    monkeypatch.setattr(
        config_module,
        "environ",
        {
            "BINBOT_API_BASE": "https://api.terminal.example.test",
            "BACKEND_DOMAIN": "http://localhost:8008",
            "SERVICE_EMAIL": "service@example.test",
            "SERVICE_PASSWORD": "service-password",
            "TELEGRAM_AGENT_BOT_KEY": "telegram-token",
            "TELEGRAM_USER_ID": "42",
        },
    )
    loaded = Config()
    api = ProductionApi(loaded)
    assert api.client.bb_bot_url == "https://api.terminal.example.test/bot"
    assert loaded.terminal_url == "https://terminal.example.test"


@pytest.mark.asyncio
async def test_context_sources_are_fetched_concurrently():
    import threading

    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    lock = threading.Lock()
    state = {"active": 0, "peak": 0}

    def track(start: bool) -> None:
        with lock:
            state["active"] += 1 if start else -1
            state["peak"] = max(state["peak"], state["active"])

    def slow_async(mock):
        original = mock.side_effect or mock.return_value

        async def call(*_args, **_kwargs):
            track(True)
            await asyncio.sleep(0.05)
            track(False)
            return original

        mock.side_effect = call

    def slow_sync(mock):
        original = mock.return_value

        def call(*_args, **_kwargs):
            track(True)
            threading.Event().wait(0.05)
            track(False)
            return original

        mock.side_effect = call

    for name in (
        "get_cvd_symbol",
        "get_market_breadth",
        "get_fastest_movers",
        "get_gainers_losers_series",
    ):
        slow_async(getattr(api.client, name))
    slow_sync(api.client.get_futures_positions)
    snapshot = market_snapshot(now)

    evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)

    assert state["peak"] >= 4
    assert evidence["blockers"] == []


@pytest.mark.asyncio
async def test_one_failing_context_source_only_warns_for_that_source():
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    api.client.get_cvd_symbol = AsyncMock(side_effect=RuntimeError("down"))
    api.client.get_fastest_movers = AsyncMock(side_effect=TimeoutError())
    snapshot = market_snapshot(now)

    evidence = await build_market_context(api, "XBTUSDTM", "long", snapshot)

    assert evidence["symbol_cvd"] is None
    assert evidence["leadership"] is None
    assert evidence["exchange_position"] is not None
    assert "symbol_cvd unavailable: RuntimeError" in evidence["warnings"]
    assert "Market leadership unavailable: TimeoutError" in evidence["warnings"]


@pytest.mark.asyncio
async def test_cancellation_is_not_swallowed_by_context_reads():
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    api.client.get_cvd_symbol = AsyncMock(side_effect=asyncio.CancelledError())
    snapshot = market_snapshot(now)

    with pytest.raises(asyncio.CancelledError):
        await build_market_context(api, "XBTUSDTM", "long", snapshot)


@pytest.mark.asyncio
async def test_failed_notice_delivery_does_not_hide_a_failed_exit_write(
    config, bot, store
):
    from telegram.error import NetworkError

    now = time()
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.get_bot.return_value = bot
    api.market_snapshot.return_value = market_snapshot(now)
    api.update_deal.side_effect = Timeout("private request details")
    mock_production(api, now, bot)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=2.5, trailing_profit=4, trailing_deviation=1
        ),
        methods=["ATR"],
        timeframes=["15m"],
        reason="Test",
    )
    transport = Mock(send_message=AsyncMock(side_effect=NetworkError("down")))

    _, submitted = await cycle(config, api, store, transport, decision)

    assert submitted[0]["status"] == "auto-approval-failed"


@pytest.mark.asyncio
async def test_slow_market_wide_reads_are_shared_but_fast_sources_stay_fresh():
    from agent.shared.market_wide import MarketWideCache

    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    # An empty read is never cached, so give breadth a real value.
    api.client.get_market_breadth = AsyncMock(
        return_value=Mock(model_dump=Mock(return_value={"advancers": [1]}))
    )
    snapshot = market_snapshot(now)
    shared = MarketWideCache()

    for _ in range(3):
        await build_market_context(api, "XBTUSDTM", "long", snapshot, shared=shared)

    # Sampled every 15 minutes: one read serves every candidate in the cycle.
    assert api.client.get_market_breadth.await_count == 1
    assert api.client.get_fastest_movers.await_count == 1
    assert api.client.get_gainers_losers_series.await_count == 1
    # One KuCoin position list serves every candidate in the cycle.
    assert api.client.get_futures_positions.call_count == 1
    # Fast-moving or per-symbol sources are read again for every candidate.
    assert api.client.get_cvd_symbol.await_count == 3


@pytest.mark.asyncio
async def test_symbol_missing_from_the_position_list_is_flat_and_others_are_ignored():
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    api.client.get_futures_positions.return_value = [
        GetPositionListData(symbol="ETHUSDTM", current_qty=5),
    ]

    evidence = await build_market_context(api, "XBTUSDTM", "long", market_snapshot(now))

    assert evidence["exchange_position"] == {"symbol": "XBTUSDTM", "current_qty": 0}


@pytest.mark.asyncio
async def test_without_a_shared_cache_every_call_reads_everything():
    now = time()
    api = Mock()
    mock_production(api, now, SimpleNamespace(pair="XBTUSDTM"))
    set_exchange_position(api, "XBTUSDTM", 0)
    snapshot = market_snapshot(now)

    for _ in range(2):
        await build_market_context(api, "XBTUSDTM", "long", snapshot)

    assert api.client.get_market_breadth.await_count == 2
    assert api.client.get_fastest_movers.await_count == 2
    assert api.client.get_futures_positions.call_count == 2


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_hyperliquid_break_even_covers_fill_costs_and_the_taker_close(bot, position):
    bot.pair = "XBTUSDCM"
    bot.position = position
    bot.deal.opening_price = 50000
    bot.orders = [SimpleNamespace(timestamp=2000), SimpleNamespace(timestamp=1000)]
    api = HyperliquidProductionApi.__new__(HyperliquidProductionApi)
    api.hyperliquid = Mock()
    api.hyperliquid.get_contract_spec.return_value = ContractSpec(
        symbol="BTC",
        settle_currency="USDC",
        multiplier=1,
        lot_size=0.00001,
        min_size=0.00001,
        tick_size=0.1,
        price_significant_figures=5,
    )
    api.hyperliquid.get_position_realised_pnl.return_value = -0.5
    api.client = api.binbot = Mock()
    api.binbot.exchange_symbol.return_value = "BTC"
    api.client.get_single_symbol.return_value.taker_fee_rate = 0.00045
    live = HyperliquidPosition(
        symbol=bot.pair,
        current_qty=0.01 if position == Position.long else -0.01,
        avg_entry_price=50000,
    )

    # Five significant figures allow whole dollars only at this price.
    assert api.break_even_price(bot, live) == (
        50073 if position == Position.long else 49927
    )
    api.hyperliquid.get_position_realised_pnl.assert_called_once_with("BTC", 1000)


def banded_hyperliquid_api() -> HyperliquidProductionApi:
    """A market with five significant figures and a 0.0001 minimum tick."""
    api = HyperliquidProductionApi.__new__(HyperliquidProductionApi)
    api.hyperliquid = Mock()
    api.hyperliquid.get_contract_spec.return_value = ContractSpec(
        symbol="ABC",
        settle_currency="USDC",
        multiplier=1,
        lot_size=0.1,
        min_size=0.1,
        tick_size=0.0001,
        price_significant_figures=5,
    )
    api.hyperliquid.get_position_realised_pnl.return_value = 0.0
    api.client = api.binbot = Mock()
    api.binbot.exchange_symbol.return_value = "ABC"
    api.client.get_single_symbol.return_value.taker_fee_rate = 0.00045
    return api


@pytest.mark.parametrize(
    "position,entry,pnl,break_even,fading",
    [
        # The short has already paid its opening fee.
        (Position.short, 10.005, -10.005 * 0.00045, 9.9959, 9.9958),
        (Position.long, 9.999, 0.0, 10.004, 10.005),
    ],
)
def test_hyperliquid_targets_use_the_tick_of_their_own_price_band(
    bot, monkeypatch, position, entry, pnl, break_even, fading
):
    bot.position = position
    bot.deal.opening_price = entry
    bot.orders = [SimpleNamespace(timestamp=1000)]
    api = banded_hyperliquid_api()
    monkeypatch.setattr(api, "position_realised_pnl", Mock(return_value=pnl))
    live = HyperliquidPosition(
        symbol=bot.pair,
        current_qty=1 if position == Position.long else -1,
        avg_entry_price=entry,
    )

    assert api.break_even_price(bot, live) == break_even
    assert api.fading_take_profit_price(bot, live) == fading


def test_a_short_fading_target_steps_into_the_finer_band_below(bot, monkeypatch):
    bot.position = Position.short
    api = banded_hyperliquid_api()
    monkeypatch.setattr(api, "break_even_price", Mock(return_value=10.0))

    assert api.fading_take_profit_price(bot, Mock()) == 9.9999


def test_hyperliquid_stop_widening_reads_the_current_fee(bot, monkeypatch):
    api = banded_hyperliquid_api()
    monkeypatch.setattr(
        api.hyperliquid, "get_taker_fee_rate", Mock(return_value=0.0007)
    )

    assert api.live_priced_contract(bot.pair).taker_fee_rate == 0.0007
    assert api.priced_contract(bot.pair).taker_fee_rate == 0.00045


def test_stop_widening_prices_the_limit_that_binbot_places(bot):
    """Across a price band: a raw stop of 998.0998 rests at 998.09, limit 993.09."""
    bot.deal.opening_price = 1000.10
    bot.deal.current_position_qty = 0.1899
    bot.deal.stop_loss_price = 998.19
    api = Mock()
    api.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=0.1899, avg_entry_price=1000.10, mark_price=999.5
    )
    api.tick_at.return_value = 0.01
    api.live_priced_contract.return_value = SimpleNamespace(
        multiplier=1, tick_size=0.01, taker_fee_rate=0.00045
    )

    with pytest.raises(EntryRiskHold, match="Wider stop risks"):
        check_stop_widening(api, bot, 0.20, 1.50)
    check_stop_widening(api, bot, 0.19, 1.50)


def test_hyperliquid_accepts_an_average_entry_within_its_price_step(bot):
    """Binbot averages the fills; Hyperliquid rounds to its own step."""
    bot.position = Position.short
    bot.deal.opening_price = 10.00512345
    bot.orders = [SimpleNamespace(timestamp=1000)]
    api = banded_hyperliquid_api()

    def live(average):
        return HyperliquidPosition(
            symbol=bot.pair, current_qty=-1, avg_entry_price=average
        )

    assert api.break_even_price(bot, live(10.005)) > 0
    with pytest.raises(ValueError, match="does not match"):
        api.break_even_price(bot, live(10.01))
