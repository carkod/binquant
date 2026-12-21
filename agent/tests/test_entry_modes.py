"""Entry execution follows the skill's immediate or pullback-limit decision."""

import json
from argparse import Namespace
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError
from pybinbot import EntryMode
from pybinbot.models.bot_base import DEFAULT_ENTRY_EXPIRY_MS

from agent.api.exceptions import EntryRiskHold, UnconfirmedWriteError
from agent.entry import worker
from agent.entry import main as entry_cli
from agent.entry.decisions import EntryDecision
from agent.entry.sizing import estimate_entry_risk, recheck_entry_price
from agent.tests.test_agent import config as config
from agent.tests.test_entry import STAMP, SYMBOL, decision, prepared as prepared
from agent.tests.test_entry_approvals import (
    entry_api as entry_api,
    entry_proposal as entry_proposal,
    risk_api as risk_api,
)
from agent.tests.test_agent import bot as bot


@pytest.mark.parametrize(
    "mode,price,valid",
    [
        ("immediate", None, True),
        ("conditional_limit", 100, True),
        ("immediate", 100, False),
        ("conditional_limit", None, False),
        (None, None, False),
    ],
)
def test_enter_requires_a_price_only_for_a_conditional_limit(mode, price, valid):
    payload = decision().model_dump(exclude_unset=True)
    payload.update(entry_mode=mode, entry_price=price)
    if valid:
        assert EntryDecision.model_validate(payload).entry_mode == mode
    else:
        with pytest.raises(ValidationError):
            EntryDecision.model_validate(payload)


def test_hold_clears_execution_mode():
    payload = decision("HOLD", None, None).model_dump()
    payload["entry_mode"] = "immediate"
    with pytest.raises(ValidationError, match="HOLD must use null entry mode"):
        EntryDecision.model_validate(payload)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["conditional_limit", "immediate", None])
async def test_decide_accepts_a_file_without_an_expiry(
    config, prepared, tmp_path, monkeypatch, mode
):
    api, store, _ = prepared
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(entry_cli, "Config", lambda: config)
    monkeypatch.setattr(entry_cli, "ProductionApi", lambda _: api)
    monkeypatch.setattr(entry_cli, "WorkflowStore", lambda _: store)
    monkeypatch.setattr("agent.entry.decisions.timestamp", lambda: int(STAMP * 1000))
    if mode is None:
        choice = decision("HOLD", None, None)
    else:
        choice = decision(entry=100 if mode == "conditional_limit" else None, mode=mode)
    payload = choice.model_dump()
    del payload["entry_expires_at"]
    path = tmp_path / "decision.json"
    path.write_text(json.dumps(payload))

    await entry_cli.run(Namespace(command="decide", symbol=SYMBOL, decision_file=path))

    recorded = store.previous_decision(SYMBOL)
    assert recorded["action"] == choice.action
    expected = (
        int(STAMP * 1000) + DEFAULT_ENTRY_EXPIRY_MS
        if mode == "conditional_limit"
        else None
    )
    assert recorded["entry_expires_at"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("notify", [False, True])
async def test_expired_conditional_decision_is_held_regardless_of_telegram(
    config, prepared, notify
):
    api, store, _ = prepared
    payload = decision().model_dump()
    payload["entry_expires_at"] = int(STAMP * 1000) - 1
    telegram = Mock(send_message=AsyncMock()) if notify else None
    result = await worker.submit_entry(
        config, api, store, telegram, SYMBOL, EntryDecision.model_validate(payload)
    )
    assert result["action"] == "HOLD"
    assert "conditional entry deadline has passed" in result["reason"]
    assert store.previous_decision(SYMBOL)["action"] == "HOLD"
    api.entry_parameters.assert_not_called()
    api.open_entry.assert_not_called()


@pytest.mark.parametrize("position,stop", [("long", 97), ("short", 103)])
def test_immediate_payload_omits_the_quote_reference(entry_api, position, stop):
    parameters = entry_api.entry_parameters(
        SYMBOL,
        position,
        100,
        stop,
        entry_mode=EntryMode.immediate,
        trailing_profit=4,
        trailing_deviation=1,
    )
    payload = parameters.model_dump(mode="json", exclude_unset=True)
    assert payload["entry_mode"] == "immediate"
    assert "entry_price" not in payload
    assert parameters.stop_loss == 3


@pytest.mark.parametrize(
    "position,price,stop,expected",
    [("long", 100.129, 97, 100.12), ("short", 100.121, 103, 100.13)],
)
def test_conditional_payload_preserves_the_price_and_leaves_expiry_to_binbot(
    entry_api, position, price, stop, expected
):
    parameters = entry_api.entry_parameters(
        SYMBOL,
        position,
        price,
        stop,
        entry_mode=EntryMode.conditional_limit,
        trailing_profit=4,
        trailing_deviation=1,
    )
    payload = parameters.model_dump(mode="json", exclude_unset=True)
    assert payload["entry_mode"] == "conditional_limit"
    assert payload["entry_price"] == expected
    assert "entry_expires_at" not in payload


def test_conditional_payload_sends_an_explicit_expiry(entry_api, monkeypatch):
    monkeypatch.setattr("agent.api.production.time", lambda: STAMP)
    expiry = int((STAMP + 600) * 1000)
    parameters = entry_api.entry_parameters(
        SYMBOL,
        "long",
        100,
        97,
        entry_expires_at=expiry,
        trailing_profit=4,
        trailing_deviation=1,
    )
    assert (
        parameters.model_dump(mode="json", exclude_unset=True)["entry_expires_at"]
        == expiry
    )


@pytest.mark.asyncio
async def test_conditional_proposal_forwards_the_selected_expiry(prepared):
    api, _, evidence = prepared
    payload = decision().model_dump()
    expiry = int((STAMP + 600) * 1000)
    payload["entry_expires_at"] = expiry
    await worker.build_entry_proposal(
        api, SYMBOL, "long", EntryDecision.model_validate(payload), evidence
    )
    assert api.entry_parameters.call_args.kwargs["entry_expires_at"] == expiry


@pytest.mark.parametrize(
    "position,price,stop", [("long", 100.09, 100.01), ("short", 100.01, 100.09)]
)
def test_conditional_tick_rounding_cannot_remove_the_stop_distance(
    entry_api, position, price, stop
):
    entry_api.client.get_single_symbol.return_value.price_precision = 1
    with pytest.raises(ValueError, match="coincide after tick rounding"):
        entry_api.entry_parameters(
            SYMBOL, position, price, stop, trailing_profit=4, trailing_deviation=1
        )


@pytest.mark.asyncio
async def test_actionable_immediate_decision_uses_a_quote_without_sending_a_price(
    config, prepared
):
    api, store, _ = prepared
    api.entry_executable_quote.return_value = 100
    telegram = Mock(send_message=AsyncMock())
    choice = decision(entry=None, mode="immediate")

    result = await worker.submit_entry(config, api, store, telegram, SYMBOL, choice)

    assert result["action"] == "ENTER"
    parameters = api.open_entry.call_args.args[0]
    assert parameters.entry_mode == "immediate"
    assert parameters.entry_price is None
    assert api.entry_parameters.call_args.args[2] == 100
    assert store.previous_decision(SYMBOL)["action"] == "AUTO_APPROVED"
    text = telegram.send_message.await_args.kwargs["text"]
    assert "Entry reference</b>: 100 (immediate)" in text
    assert "Entry expires" not in text


@pytest.mark.asyncio
async def test_stretched_setup_requires_a_conditional_limit(prepared):
    api, _, evidence = prepared
    evidence["entry_pullback"] = {"hold": True, "stretch_limit": 100}
    with pytest.raises(EntryRiskHold, match="choose a conditional limit"):
        await worker.build_entry_proposal(
            api, SYMBOL, "long", decision(entry=None, mode="immediate"), evidence
        )
    api.entry_parameters.assert_not_called()


@pytest.mark.asyncio
async def test_waiting_pullback_submits_a_limit_before_the_evidence_deadline(
    config, prepared
):
    api, store, evidence = prepared
    evidence["entry_pullback"] = {"hold": True, "stretch_limit": 100}
    worker.evidence_path(SYMBOL).write_text(json.dumps({"evidence": evidence}))
    telegram = Mock(send_message=AsyncMock())

    result = await worker.submit_entry(
        config, api, store, telegram, SYMBOL, decision(entry=99)
    )

    assert result["action"] == "ENTER"
    parameters = api.open_entry.call_args.args[0]
    assert parameters.entry_mode == "conditional_limit"
    assert parameters.entry_price == 99
    assert api.open_entry.call_args.args[1] == evidence["eligible_until"]
    assert api.entry_parameters.call_args.kwargs["entry_expires_at"] is None
    assert "Entry limit</b>: 99" in telegram.send_message.await_args.kwargs["text"]


@pytest.mark.parametrize(
    "position,quote,target,stop,stretch_limit",
    [("long", 103, 99, 95, 100), ("short", 97, 101, 105, 100)],
)
def test_resting_pullback_limit_can_wait_while_the_live_quote_is_stretched(
    risk_api, position, quote, target, stop, stretch_limit
):
    risk_api.entry_executable_quote.return_value = quote
    parameters = risk_api.entry_parameters(
        SYMBOL,
        position,
        target,
        stop,
        trailing_profit=4,
        trailing_deviation=1,
    )
    risk_api.kucoin_futures.get_symbol_info.return_value.symbol = SYMBOL
    estimate = estimate_entry_risk(
        risk_api,
        parameters,
        100,
        stop,
        stretch_limit=stretch_limit,
        requires_pullback=True,
    )
    assert estimate.loss_usdt == pytest.approx(10 * 2 * parameters.stop_loss / 100)
    # A quote already at or through the target would no longer wait for a pullback.
    risk_api.entry_executable_quote.return_value = target
    with pytest.raises(EntryRiskHold, match="resting limit better"):
        estimate_entry_risk(
            risk_api,
            parameters,
            100,
            stop,
            stretch_limit=stretch_limit,
            requires_pullback=True,
        )


@pytest.mark.parametrize("position,stop", [("long", 95), ("short", 105)])
def test_immediate_risk_uses_the_fill_relative_percentage(risk_api, position, stop):
    parameters = risk_api.entry_parameters(
        SYMBOL,
        position,
        100,
        stop,
        entry_mode=EntryMode.immediate,
        trailing_profit=4,
        trailing_deviation=1,
    )
    risk_api.kucoin_futures.get_symbol_info.return_value.symbol = SYMBOL
    assert estimate_entry_risk(
        risk_api, parameters, 100, stop
    ).loss_usdt == pytest.approx(1)


def test_creation_must_preserve_the_selected_mode(entry_api):
    parameters = entry_api.client.create_bot.return_value.data
    entry_api.client.create_bot.return_value.data = parameters.model_copy(
        update={"entry_mode": "immediate"}
    )
    with pytest.raises(UnconfirmedWriteError, match="terms differ"):
        entry_api.open_entry(parameters, 2_000_000_000, Mock())
    entry_api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize("position,direction", [("long", 1), ("short", -1)])
def test_confirmed_limit_rechecks_the_quote_when_it_becomes_marketable(
    risk_api, entry_proposal, position, direction
):
    parameters = entry_proposal.parameters.model_copy(
        update={
            "position": position,
            "entry_price": 100 + direction * 0.2,
            "stop_loss": 2,
        }
    )
    stop = 100 - direction * 2
    proposal = entry_proposal.model_copy(
        update={
            "parameters": parameters,
            "risk_stop": stop,
            "trigger": 100,
            "max_chase": 1,
        }
    )
    resting_quote = 100 + direction * 2
    crossed_quote = 100 - direction * 0.2

    risk_api.entry_executable_quote.return_value = crossed_quote
    with pytest.raises(EntryRiskHold, match="Live price left the 5m pullback"):
        estimate_entry_risk(risk_api, parameters, 100, stop, trigger=100, max_chase=1)

    created = risk_api.client.create_bot.return_value.data
    risk_api.client.create_bot.return_value.data = created.model_copy(
        update=parameters.model_dump(exclude={"status"})
    )
    risk_api.entry_executable_quote.side_effect = [resting_quote, crossed_quote]
    with pytest.raises(UnconfirmedWriteError):
        risk_api.open_entry(
            parameters,
            proposal.expires_at,
            Mock(),
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    risk_api.client.create_bot.assert_called_once()
    risk_api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize("position,direction", [("long", 1), ("short", -1)])
def test_immediate_activation_holds_when_projected_stop_crosses_the_swing(
    risk_api, entry_proposal, position, direction
):
    parameters = entry_proposal.parameters.model_copy(
        update={
            "entry_mode": EntryMode.immediate,
            "entry_price": None,
            "position": position,
            "stop_loss": 1,
        }
    )
    proposal = entry_proposal.model_copy(
        update={
            "parameters": parameters,
            "risk_stop": 100 - direction,
            "stop_boundary": 100 - direction * 0.9,
            "tick_size": 0.01,
        }
    )
    created = risk_api.client.create_bot.return_value.data
    risk_api.client.create_bot.return_value.data = created.model_copy(
        update=parameters.model_dump(exclude={"status"})
    )
    risk_api.entry_executable_quote.side_effect = [100, 100 + direction * 0.2]
    with pytest.raises(UnconfirmedWriteError):
        risk_api.open_entry(
            parameters,
            proposal.expires_at,
            Mock(),
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    risk_api.client.create_bot.assert_called_once()
    risk_api.client.activate_bot.assert_not_called()
    risk_api.entry_executable_quote.side_effect = None
    risk_api.entry_executable_quote.return_value = 100 + direction * 0.2
    with pytest.raises(EntryRiskHold, match="beyond the verified swing"):
        recheck_entry_price(risk_api, proposal)


@pytest.mark.parametrize(
    "tick,expected",
    [(0.001, 3), (0.01, 100 * (100.1 - 97.09) / 100.1)],
)
def test_immediate_risk_projects_stop_from_the_refreshed_quote(
    risk_api, entry_proposal, tick, expected
):
    parameters = entry_proposal.parameters.model_copy(
        update={
            "entry_mode": EntryMode.immediate,
            "entry_price": None,
            "stop_loss": 3,
            "fiat_order_size": 50,
            "futures_leverage": 2,
        }
    )
    risk_api.entry_executable_quote.return_value = 100.1
    risk_api.kucoin_futures.get_symbol_info.return_value.tick_size = tick
    assert estimate_entry_risk(
        risk_api, parameters, 100, 97, stop_boundary=98
    ).loss_usdt == pytest.approx(expected)


def test_immediate_activation_holds_when_tick_rounding_exceeds_risk_cap(
    risk_api, entry_proposal
):
    parameters = entry_proposal.parameters.model_copy(
        update={
            "entry_mode": EntryMode.immediate,
            "entry_price": None,
            "position": "long",
            "stop_loss": 3,
            "fiat_order_size": 48.7,
            "futures_leverage": 2,
        }
    )
    sizing_quote = 100.70
    activation_quote = 100.50
    proposal = entry_proposal.model_copy(
        update={
            "parameters": parameters,
            "risk_stop": 97.60,
            "stop_boundary": 97.80,
            "tick_size": 0.1,
            "trigger": 100,
            "max_chase": 1,
        }
    )
    risk_api.entry_executable_quote.return_value = sizing_quote
    estimate = estimate_entry_risk(
        risk_api,
        parameters,
        100,
        97.60,
        stop_boundary=97.80,
        tick_size=0.1,
        trigger=100,
        max_chase=1,
    )
    assert estimate.loss_usdt == pytest.approx(97.4 * 3.1 / 100.7)
    assert estimate.loss_usdt < 3

    created = risk_api.client.create_bot.return_value.data
    risk_api.client.create_bot.return_value.data = created.model_copy(
        update=parameters.model_dump(exclude={"status"})
    )
    risk_api.entry_executable_quote.side_effect = [sizing_quote, activation_quote]
    with pytest.raises(UnconfirmedWriteError, match="EntryRiskHold"):
        risk_api.open_entry(
            parameters,
            proposal.expires_at,
            Mock(),
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    risk_api.client.create_bot.assert_called_once()
    risk_api.client.activate_bot.assert_not_called()
    risk_api.entry_executable_quote.side_effect = None
    risk_api.entry_executable_quote.return_value = activation_quote
    with pytest.raises(
        EntryRiskHold, match=r"3\.0044 USDT.*exceeds the entry risk cap"
    ):
        recheck_entry_price(risk_api, proposal)
