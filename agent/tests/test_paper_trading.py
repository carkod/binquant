"""Paper bots measure every agent entry without touching the live bot set."""

import json
import sqlite3
from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    ContractSpec,
    ExchangeId,
    GainersLosersSnapshot,
    MarketBreadthSeries,
    Position,
)

from agent.api.exceptions import EntryRiskHold
from agent.api.paper import PaperBinbotApi, PaperBook, PaperProductionApi
from agent.entry import worker
from agent.entry.decisions import ModelEntryAssessment, ModelReason, ModelReasons
from agent.entry.proposals import EntryProposal, entry_message_text
from agent.entry.rules import paper_entry_score_breakdown
from agent.shared import decision_runner
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot
from agent.tests.test_agent import config as config
from agent.tests.test_agent import no_service_login as no_service_login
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
    decision,
    entry_snapshot,
    leader,
    mock_entry_parameters,
    open_interest_source,
    snapshot,
)
from agent.tests.test_entry import entry_proposal_clock as entry_proposal_clock


def paper_settings(**changes):
    return AutotradeSettingsSchema(
        autotrade=True, max_active_autotrade_bots=2, **changes
    )


@pytest.fixture
def paper(tmp_path, config):
    api = Mock()
    api.client.get_autotrade_settings.return_value = paper_settings()
    api.client.get_paper_active_pairs.return_value = []
    api.client.get_bots.return_value = []
    return PaperBook(
        api,
        config.paper(),
        WorkflowStore(tmp_path / "paper_entry.sqlite3"),
        WorkflowStore(tmp_path / "paper.sqlite3"),
    )


@pytest.fixture
def live(tmp_path, monkeypatch):
    """A live account with one eligible long candidate."""
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(worker, "time", lambda: STAMP)
    monkeypatch.setattr("agent.shared.context.time", lambda: STAMP)
    monkeypatch.setattr(worker, "entry_structure", lambda *_: {"confirmed": True})
    monkeypatch.setattr(worker, "entry_pullback", lambda *_: {"hold": False})
    monkeypatch.setattr(worker, "stop_anchor_issue", lambda *_: None)
    store = WorkflowStore(tmp_path / "entry.sqlite3")
    store.observe(snapshot(NOW - timedelta(minutes=15)))
    market = market_snapshot(STAMP).model_copy(update={"symbol": SYMBOL}, deep=True)
    market.sources["contract"].data.update(symbol=SYMBOL, openInterest=125)
    for name, source in market.sources.items():
        if name.startswith("candles_"):
            source.data = [
                [r[0], r[1], max(r[1], r[4]) + 0.2, min(r[1], r[4]) - 0.2, r[4], r[5]]
                for r in source.data
            ]
    market.sources["open_interest"] = open_interest_source(market, STAMP)
    api = Mock()
    api.btc_contract = "XBTUSDTM"
    api.active_futures_bots.return_value = []
    api.market_snapshot.return_value = market
    mock_production(api, STAMP, SimpleNamespace(pair=SYMBOL))
    set_exchange_position(api, SYMBOL, 0)
    api.futures_market.get_completed_klines.return_value = candle_rows(STAMP, 60, 2)
    api.client.get_fastest_movers.return_value = entry_snapshot(rising=(SYMBOL,))
    api.client.get_market_breadth.return_value = MarketBreadthSeries.model_validate(
        breadth(30, 20)
    )
    api.client.get_gainers_losers_series.return_value = [
        GainersLosersSnapshot.model_validate(leader())
    ]
    return api, store


def opening(api):
    bot_id = uuid4()

    def open_entry(_parameters, _expires_at, remember_created, **_kwargs):
        remember_created(bot_id)
        return SimpleNamespace(id=bot_id, entry_expires_at=(STAMP + 900) * 1000)

    api.open_entry.side_effect = open_entry
    return bot_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "live_limit", ["funds", "open bot", "autotrade off", "at capacity"]
)
async def test_paper_takes_the_entry_that_live_cannot(
    live, paper, config, monkeypatch, live_limit
):
    api, store = live
    if live_limit == "funds":
        api.available_funds.return_value = 0
    elif live_limit == "autotrade off":
        api.entry_required_margin.side_effect = EntryRiskHold("Autotrade is disabled")
    elif live_limit == "at capacity":
        api.entry_required_margin.side_effect = EntryRiskHold(
            "Active bot limit reached (1/1)"
        )
    else:
        api.active_futures_bots.return_value = [SimpleNamespace(pair=SYMBOL)]
        set_exchange_position(api, SYMBOL, 2)

    [row] = await worker.prepare_entries(api, store, paper=paper)

    assert row["status"] == "ready" and row["paper"] and row["live_hold"]
    if live_limit == "autotrade off":
        assert row["live_hold"] == "Autotrade is disabled"
    if live_limit == "at capacity":
        assert row["live_hold"] == "Active bot limit reached (1/1)"
    evidence = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]
    assert evidence["exchange_position"]["current_qty"] == 0

    mock_entry_parameters(paper.api, monkeypatch)
    bot_id = opening(paper.api)
    choice = decision().model_copy(update={"score": evidence["score"]})

    result = await worker.submit_entry(
        config, api, store, None, SYMBOL, choice, paper=paper
    )

    assert result["paper"] == {"status": "opened"}
    api.open_entry.assert_not_called()
    api.entry_parameters.assert_not_called()
    # The budget stays with the paper bot, out of every live risk lookup.
    assert paper.entry_store.entry_risk_budget(bot_id) == 1.5
    assert store.entry_risk_budget(bot_id) is None


def model_reasons(*, supporting: int) -> ModelReasons:
    """Notes at their longest, to test the full length of a notice."""
    return ModelReasons(
        **{
            name: ModelReason(supports=index < supporting, note="n" * 80)
            for index, name in enumerate(ModelReasons.model_fields)
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("model_score", [True, False])
async def test_paper_copies_the_live_decision_at_the_paper_order_size(
    live, paper, config, monkeypatch, model_score
):
    api, store = live
    [row] = await worker.prepare_entries(api, store, paper=paper)
    mock_entry_parameters(api, monkeypatch)
    paper.api.entry_required_margin.return_value = 40
    paper.api.available_funds.return_value = 1_000_000
    live_id, paper_id = opening(api), opening(paper.api)
    score = json.loads(worker.evidence_path(SYMBOL).read_text())["evidence"]["score"]
    telegram = AsyncMock()
    monkeypatch.setattr(worker.PaperNotifier, "send_message", AsyncMock())

    model_assessment = (
        ModelEntryAssessment(
            reasons=model_reasons(supporting=3),
            verdict="SKIP",
            reason="Thin tape weakens the setup.",
        )
        if model_score
        else None
    )
    await worker.submit_entry(
        config,
        api,
        store,
        telegram,
        SYMBOL,
        decision().model_copy(
            update={"score": score, "model_assessment": model_assessment}
        ),
        paper=paper,
        provenance=decision_runner.decision_provenance() if model_score else None,
    )

    # A SKIP verdict is measured, so it must not stop either bot.
    live_terms = api.open_entry.call_args.args[0]
    paper_terms = paper.api.open_entry.call_args.args[0]
    assert paper_terms == live_terms.model_copy(update={"fiat_order_size": 40})
    with closing(sqlite3.connect(store.path)) as db:
        live_proposal = json.loads(
            db.execute("SELECT payload FROM proposals").fetchone()[0]
        )
    with closing(sqlite3.connect(paper.entry_store.path)) as db:
        paper_proposal = json.loads(
            db.execute("SELECT payload FROM proposals").fetchone()[0]
        )

    assert live_proposal["scoring_revision"] == "entry-v6"
    assert paper_proposal["baseline_score"] == live_proposal["score"]
    baseline = live_proposal["score_breakdown"]
    assert sum(factor["possible"] for factor in baseline.values()) == 100
    rule_score = sum(
        factor["earned"] for factor in paper_entry_score_breakdown(baseline).values()
    )
    if model_score:
        # Live records the same assessment, but its rule score stays in control.
        assert live_proposal["model_verdict"] == "SKIP"
        assert live_proposal["model_score"] == 30
        assert live_proposal["score"] >= score
        live_notice = entry_message_text(
            config, EntryProposal.model_validate(live_proposal)
        )
        assert "Model verdict (not applied) · SKIP" in live_notice
        assert f"<b>Score</b>: {live_proposal['score']}/100" in live_notice
        assert "<b>Reasons for the trade</b> · 3/10" in live_notice
        assert "Thin tape weakens the setup." in live_notice
        # Telegram rejects longer text, and live entries send both lists.
        assert len(live_notice) < 4096
        assert paper_proposal["scoring_revision"] == "paper-model-v2"
        assert paper_proposal["score"] == 30
        assert paper_proposal["baseline_paper_score"] == rule_score
        assert paper_proposal["score_breakdown"] == {}
        assert paper_proposal["model_score_reason"] == "Thin tape weakens the setup."
        assert paper_proposal["model_verdict"] == "SKIP"
        notice = entry_message_text(
            paper.config, EntryProposal.model_validate(paper_proposal)
        )
        assert "<b>Score</b>: 30/100" in notice.splitlines()[1]
        details = notice.split("<blockquote expandable>", 1)[1]
        assert "Thin tape weakens the setup." in details
        assert "Model verdict (not applied) · SKIP" in details
        assert "<b>Reasons for the trade</b> · 3/10" in details
        assert details.count("✅") == 3
        assert details.count("❌") == 7
        assert f"Rule-based paper score · {rule_score}/100" in details
        assert (
            paper_proposal["decision_provenance"]
            == decision_runner.decision_provenance().model_dump()
        )
    else:
        assert paper_proposal["scoring_revision"] == "entry-v6-paper-v1"
        assert paper_proposal["score"] == rule_score
        assert (
            sum(
                factor["possible"]
                for factor in paper_proposal["score_breakdown"].values()
            )
            == 100
        )
    paper.api.entry_parameters.assert_not_called()
    assert store.entry_risk_budget(live_id) == 1.5
    assert store.entry_risk_budget(paper_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("live_delivery", [True, False])
async def test_scheduler_ranks_candidates_by_the_score_for_their_destination(
    tmp_path, monkeypatch, config, paper, live, live_delivery
):
    api, store = live
    api.telegram_delivery_enabled.return_value = live_delivery
    paper.api.entry_enabled.return_value = True
    rows = []
    for symbol, score, flow, paper_eligible in (
        ("FIRSTUSDCM", 60, 16, True),
        ("SECONDUSDCM", 58, 4, True),
        ("LIVEONLYUSDCM", 90, 16, False),
    ):
        path = tmp_path / f"{symbol}.json"
        path.write_text(
            json.dumps(
                {
                    "evidence": {
                        "symbol": symbol,
                        "score": score,
                        "score_breakdown": {
                            "Flow agreement": {"earned": flow, "possible": 16},
                            "15m crossings": {"earned": 13, "possible": 13},
                            "Entry quote proximity": {"earned": 0, "possible": 1},
                            "Other factors": {
                                "earned": score - flow - 13,
                                "possible": 70,
                            },
                        },
                    }
                }
            )
        )
        rows.append(
            {
                "symbol": symbol,
                "status": "ready",
                "evidence_file": str(path),
                "paper": paper_eligible,
            }
        )

    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(decision_runner, "WorkflowStore", lambda _: store)
    monkeypatch.setattr(decision_runner, "paper_book", lambda *_: paper)
    monkeypatch.setattr(
        decision_runner, "prepare_entries", AsyncMock(return_value=rows)
    )
    assess = AsyncMock(return_value=[])
    monkeypatch.setattr(decision_runner, "assess_rows", assess)

    await decision_runner.assess_once("entry")

    assert assess.await_args is not None
    ordered, live_notifier = assess.await_args.args[4:6]
    assert [row["symbol"] for row in ordered] == (
        ["LIVEONLYUSDCM", "FIRSTUSDCM", "SECONDUSDCM"]
        if live_delivery
        else ["SECONDUSDCM", "FIRSTUSDCM", "LIVEONLYUSDCM"]
    )
    assert (live_notifier is not None) == live_delivery
    for row, baseline in zip(rows, (60, 58, 90), strict=True):
        with open(str(row["evidence_file"])) as evidence_file:
            assert json.load(evidence_file)["evidence"]["score"] == baseline


@pytest.mark.asyncio
async def test_a_full_paper_book_leaves_the_live_funds_hold(live, paper):
    api, store = live
    api.available_funds.return_value = 0
    paper.api.client.get_paper_active_pairs.return_value = ["AUSDCM", "BUSDCM"]

    [row] = await worker.prepare_entries(api, store, paper=paper)

    assert row["status"] == "held" and "funds" in row["reason"]
    api.market_snapshot.assert_not_called()


@pytest.mark.asyncio
async def test_an_open_paper_bot_does_not_stop_the_live_entry(live, paper):
    api, store = live
    paper.api.client.get_paper_active_pairs.return_value = [SYMBOL]

    [row] = await worker.prepare_entries(api, store, paper=paper)

    assert row["status"] == "ready"
    assert row["live_hold"] is None and not row["paper"]


def test_paper_bot_changes_use_only_the_paper_routes(bot):
    api: Any = PaperBinbotApi(
        Mock(),
        base_url="https://api.example",
        service_email="agent@example.com",
        service_password="secret",
    )
    api.request = Mock(
        return_value={"message": "ok", "data": bot.model_dump(mode="json")}
    )

    api.get_bot(str(bot.id))
    api.edit_bot(bot.id, stop_loss=2.5)
    api.activate_bot(str(bot.id))
    api.deactivate_bot(str(bot.id))

    urls = [
        call.kwargs.get("url", call.args[0] if call.args else "")
        for call in api.request.call_args_list
    ]
    assert len(urls) == 4
    assert all(url.startswith("https://api.example/paper-trading") for url in urls)

    api.request.return_value = {"data": [bot.pair]}
    assert api.get_active_pairs() == [bot.pair]
    api.request.assert_called_with(
        url="https://api.example/paper-trading/active-pairs", authenticate=True
    )


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_paper_break_even_uses_the_bot_position_and_entry_fee(bot, position):
    bot.position = position
    bot.deal.current_position_qty = 2
    client: Any = PaperBinbotApi.__new__(PaperBinbotApi)
    client.get_bots = Mock(return_value=[bot])
    client.market = Mock()
    client.market.get_ticker_price.return_value = 101
    client._names = {bot.pair: "BTC"}
    api: Any = PaperProductionApi.__new__(PaperProductionApi)
    api.priced_contract = Mock(return_value=SimpleNamespace(taker_fee_rate=0.001))

    row = client.get_futures_position(bot.pair)

    assert row.current_qty == (-2 if position == Position.short else 2)
    assert row.mark_price == 101
    assert api.position_realised_pnl(bot, row) == pytest.approx(-0.2)


@pytest.mark.asyncio
@pytest.mark.parametrize("live_on,paper_on", [(True, False), (False, True)])
async def test_live_exits_are_decided_before_paper_exits(
    tmp_path, monkeypatch, config, paper, live_on, paper_on
):
    calls = []
    live_api = Mock(exchange_id=ExchangeId.HYPERLIQUID)
    live_api.active_futures_bots.return_value = []
    paper.api.active_futures_bots.return_value = []
    live_store = WorkflowStore(tmp_path / "state.sqlite3")

    async def prepare(_api, _store, **_kwargs):
        identifier = uuid4()
        path = tmp_path / f"{identifier}.json"
        path.write_text(json.dumps({"evidence": {"captured_at": STAMP}}))
        return [{"bot_id": str(identifier), "status": "ready", "evidence_file": path}]

    delivery = {}

    async def submit(config_, api, store, telegram, _bot_id, _decision, **kwargs):
        calls.append((api, store, config_.bot_page, kwargs))
        delivery[api] = telegram
        return {"status": "recorded"}

    monkeypatch.setattr(decision_runner, "time", lambda: STAMP)
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: live_api)
    monkeypatch.setattr(decision_runner, "paper_book", lambda *_: paper)
    monkeypatch.setattr(decision_runner, "WorkflowStore", lambda _: live_store)
    monkeypatch.setattr(decision_runner, "prepare_assessments", prepare)
    monkeypatch.setattr(decision_runner, "submit_decision", submit)
    monkeypatch.setattr(
        decision_runner,
        "decide_from_evidence",
        AsyncMock(return_value=Mock(model_dump=Mock(return_value={}))),
    )
    live_api.telegram_delivery_enabled.return_value = live_on
    paper.api.telegram_delivery_enabled.return_value = paper_on
    live_telegram = AsyncMock()
    monkeypatch.setattr(decision_runner, "Bot", lambda _: live_telegram)

    results = await decision_runner.assess_once("exit")

    assert calls == [
        (live_api, live_store, "bots/futures/edit", {}),
        (
            paper.api,
            paper.exit_store,
            "paper-trading",
            {"entry_database_path": paper.entry_store.path},
        ),
    ]
    assert [row.get("paper", False) for row in results] == [False, True]
    # Each set follows its own Telegram switch; the paper write happens anyway.
    assert (delivery[live_api] is not None) is live_on
    assert delivery[paper.api].deliver is paper_on


def test_paper_stop_risk_uses_the_simulator_fee_not_the_wallet_fee(bot):
    api: Any = PaperProductionApi.__new__(PaperProductionApi)
    api.client = Mock()
    api.client.get_single_symbol.return_value = SimpleNamespace(taker_fee_rate=0.001)
    api.contract_spec = Mock(
        return_value=ContractSpec(
            symbol=bot.pair,
            settle_currency="USDC",
            multiplier=1,
            lot_size=0.01,
            min_size=0.01,
            tick_size=0.01,
        )
    )
    api.hyperliquid = Mock()
    api.hyperliquid.get_taker_fee_rate.return_value = 0.0001

    assert api.live_priced_contract(bot.pair).taker_fee_rate == 0.001
