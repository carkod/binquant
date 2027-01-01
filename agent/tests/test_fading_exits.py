"""Guarded model targets share the existing configuration/notification pipeline."""

import json
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import BotResponse, Position, Status

from agent.exit import worker
from agent.exit.proposals import ExitDecision, exit_parameters
from agent.api.exceptions import (
    ProductionApiError,
    UnconfirmedWriteError,
)
from agent.api.production import ProductionApi
from agent.api.utils import checked_write
from agent.shared.models import FuturesMarketSnapshot
from agent.tests.test_agent import bot as bot, config as config, store as store
from agent.tests.test_local_exit_commands import entry_store as entry_store

NOW = 1_800_000_000.0


@pytest.fixture
def api(bot, monkeypatch):
    monkeypatch.setattr("agent.api.production.time", lambda: NOW)
    monkeypatch.setattr(worker, "time", lambda: NOW)
    bot.trailing = True
    bot.position = Position.long
    bot.deal.current_position_qty = 1
    bot.deal.stop_loss_price = 0
    bot.deal.opening_timestamp = int((NOW - 600) * 1000)
    result = ProductionApi.__new__(ProductionApi)
    result.client = Mock()
    result.client.get_bot.return_value = bot
    result.futures_market = Mock()
    result.futures_market.get_contract_spec.return_value = SimpleNamespace(
        multiplier=1, taker_fee_rate=0.001, tick_size=0.01
    )
    result.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=1, avg_entry_price=100, realised_pnl=-0.1
    )
    monkeypatch.setattr(result, "current_price", Mock(return_value=99))
    return result


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_fee_adjusted_target_is_exactly_one_outward_tick(api, bot, position):
    bot.position = position
    api.client.get_futures_position.return_value.current_qty = (
        -1 if position == Position.short else 1
    )
    be = Decimal(
        str(api.break_even_price(bot, api.client.get_futures_position.return_value))
    )
    target = Decimal(
        str(
            api.fading_take_profit_price(
                bot, api.client.get_futures_position.return_value
            )
        )
    )
    assert target - be == (
        Decimal("-0.01") if position == Position.short else Decimal("0.01")
    )
    # Incurred cost and taker close are covered, before adding the extra tick.
    profit = (
        (Decimal("100") - target)
        if position == Position.short
        else (target - Decimal("100"))
    )
    assert profit > Decimal("0.1") + target * Decimal("0.001")


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_fading_target_preserves_parameters_and_uses_edit_activate(api, bot, position):
    bot.position = position
    api.client.get_futures_position.return_value.current_qty = (
        -1 if position == Position.short else 1
    )
    api.current_price.return_value = 101 if position == Position.short else 99
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    before = exit_parameters(bot)
    api.configure_fixed_take_profit = Mock(return_value=bot)
    assert api.configure_assessed_take_profit(bot, target, NOW, young_only=True) == bot
    assert exit_parameters(bot) == before
    args, kwargs = api.configure_fixed_take_profit.call_args
    assert args == (bot, target)
    kwargs["eligibility_check"]()


@pytest.mark.parametrize(
    "failure",
    [
        "old",
        "unknown",
        "future",
        "stale",
        "arbitrary",
        "fee-change",
        "armed",
        "reached",
        "closed",
        "flat",
        "replaced",
        "size-change",
        "fixed",
    ],
)
def test_direct_model_writer_cannot_bypass_live_constraints(api, bot, failure):
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    expected = bot.model_copy(deep=True)
    captured = NOW
    if failure == "old":
        bot.deal.opening_timestamp = int((NOW - 1801) * 1000)
    elif failure == "unknown":
        bot.deal.opening_timestamp = 0
    elif failure == "future":
        bot.deal.opening_timestamp = int((NOW + 1) * 1000)
    elif failure == "stale":
        captured -= 301
    elif failure == "arbitrary":
        target += 1
    elif failure == "fee-change":
        api.futures_market.get_contract_spec.return_value.taker_fee_rate = 0.002
    elif failure == "armed":
        bot.deal.stop_loss_price = bot.deal.opening_price + 1
    elif failure == "reached":
        api.current_price.return_value = 101
    elif failure == "closed":
        bot.status = Status.completed
    elif failure == "flat":
        bot.deal.current_position_qty = 0
        expected.deal.current_position_qty = 0
    elif failure == "replaced":
        bot.deal.opening_timestamp += 1
    elif failure == "size-change":
        bot.deal.current_position_qty = 2
    elif failure == "fixed":
        bot.trailing = False
        bot.take_profit = 1
    with pytest.raises(ValueError):
        api.configure_assessed_take_profit(expected, target, captured, young_only=True)
    api.client.edit_bot.assert_not_called()
    api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize("stage", ["before-edit", "before-activate"])
def test_deadline_crossing_suppresses_write_and_marks_saved_edit_uncertain(
    api, bot, monkeypatch, stage
):
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    saved = bot.model_copy(update={"trailing": False, "take_profit": 0.23})
    clock = [NOW]
    monkeypatch.setattr("agent.api.production.time", lambda: clock[0])
    calls = [0]

    def read(_id):
        calls[0] += 1
        if calls[0] == (2 if stage == "before-edit" else 3):
            clock[0] += 301
        return saved if calls[0] >= 3 else bot

    api.client.get_bot.side_effect = read
    api.client.edit_bot.return_value = BotResponse(message="saved")
    with pytest.raises(
        UnconfirmedWriteError if stage == "before-activate" else ValueError
    ):
        api.configure_assessed_take_profit(bot, target, NOW, young_only=True)
    assert api.client.edit_bot.call_count == (stage == "before-activate")
    api.client.activate_bot.assert_not_called()


def decision(bot, action="TAKE_PROFIT", target=100.23):
    return ExitDecision(
        action=action,
        target_price=target,
        parameters=exit_parameters(bot),
        methods=["completed candle structure"],
        timeframes=["5m", "3m"],
        reason="Failed extensions and countertrend closes confirm fading; completed support permits recovery.",
    )


def prepare(tmp_path, bot, monkeypatch, target=100.23):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    worker.evidence_path(bot.id).write_text(
        json.dumps(
            {
                "parameters": exit_parameters(bot).model_dump(),
                "evidence": {
                    "captured_at": NOW,
                    "bot": bot.model_dump(mode="json", exclude={"logs", "orders"}),
                    "fading_take_profit": {"target_price": target},
                },
            }
        )
    )


@pytest.mark.asyncio
async def test_model_activation_failure_notifies_safe_backend_detail_and_retains_lock(
    api, bot, config, store, entry_store, tmp_path, monkeypatch
):
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    api.configure_assessed_take_profit = Mock(
        side_effect=UnconfirmedWriteError(
            "Fixed take-profit activation is unconfirmed: exchange rejected limit"
        )
    )
    telegram = Mock(send_message=AsyncMock())
    result = await worker.submit_decision(
        config, api, store, telegram, bot.id, decision(bot)
    )
    assert result["status"] == "uncertain"
    assert store.awaiting_response(bot.id, NOW)
    assert store.recent_panic_commands()[0]["operation_kind"] == "take_profit_config"
    text = telegram.send_message.await_args.kwargs["text"]
    assert "activation is unconfirmed: exchange rejected limit" in text
    assert "countertrend closes" in text and "disable trailing" in text
    assert config.bot_dashboard_url(bot.id) in text
    prepare(tmp_path, bot, monkeypatch)
    again = await worker.submit_decision(
        config, api, store, telegram, bot.id, decision(bot)
    )
    assert again["status"] == "write-in-progress"
    api.configure_assessed_take_profit.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed",
    [
        "opening_price",
        "current_position_qty",
        "opening_timestamp",
        "stop_loss",
        "target",
        "no-notifier",
    ],
)
async def test_prepared_model_target_rejects_superseded_state_or_unnotified_write(
    api, bot, config, store, entry_store, tmp_path, monkeypatch, changed
):
    original = decision(bot)
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    if changed in {"opening_price", "current_position_qty", "opening_timestamp"}:
        setattr(bot.deal, changed, getattr(bot.deal, changed) + 1)
    elif changed == "stop_loss":
        bot.stop_loss += 1
    elif changed == "target":
        original = original.model_copy(update={"target_price": 101})
    if changed == "target":
        with pytest.raises(ValueError, match="prepared"):
            await worker.submit_decision(config, api, store, Mock(), bot.id, original)
    else:
        result = await worker.submit_decision(
            config,
            api,
            store,
            None if changed == "no-notifier" else Mock(),
            bot.id,
            original,
        )
        assert result["status"] == (
            "recorded" if changed == "no-notifier" else "superseded"
        )
    api.client.edit_bot.assert_not_called()


@pytest.mark.parametrize(
    "action,target", [("HOLD", 101), ("UPDATE", 101), ("TAKE_PROFIT", None)]
)
def test_only_fixed_target_action_accepts_target(bot, action, target):
    with pytest.raises(ValueError, match="target"):
        decision(bot, action, target)


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_profitable_sub_three_percent_update_has_no_profit_checkpoint(bot, position):
    bot.position = position
    bot.deal.current_price = 98 if position == Position.short else 102
    d = decision(bot, "UPDATE", None).model_copy(
        update={
            "parameters": exit_parameters(bot).model_copy(
                update={"trailing_profit": 1.5, "trailing_deviation": 0.75}
            )
        }
    )
    assert worker.decision_proposal(bot, d, NOW, NOW) is not None
    small = d.model_copy(
        update={
            "parameters": exit_parameters(bot).model_copy(
                update={"trailing_deviation": bot.trailing_deviation - 0.24}
            )
        }
    )
    assert worker.decision_proposal(bot, small, NOW, NOW) is None


@pytest.mark.parametrize(
    "message",
    [
        '{"password": "a secret with spaces"}',
        "Authorization: Bearer private value",
        "token=123:private",
        "https://api.telegram.org/bot123:private/sendMessage",
    ],
)
def test_rejection_notices_redact_credential_payloads(message):
    with pytest.raises(ProductionApiError) as error:
        checked_write(
            BotResponse(error=1, message=message), "fixed take-profit activation"
        )
    assert "private" not in str(error.value) and "a secret" not in str(error.value)


def test_safe_backend_rejection_keeps_action_and_message():
    with pytest.raises(
        ProductionApiError,
        match="fixed take-profit activation: Invalid reduce-only order",
    ):
        checked_write(
            BotResponse(error=1, message="Invalid reduce-only order"),
            "fixed take-profit activation",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [Position.long, Position.short])
async def test_model_take_profit_success_confirms_save_activation_and_notifies(
    api, bot, config, store, entry_store, tmp_path, monkeypatch, position
):
    bot.position = position
    api.client.get_futures_position.return_value.current_qty = (
        -1 if position == Position.short else 1
    )
    api.current_price.return_value = 101 if position == Position.short else 99
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    prepare(tmp_path, bot, monkeypatch, target)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    from pybinbot import round_numbers_ceiling

    pct = round_numbers_ceiling(abs(Decimal(str(target)) / Decimal("100") - 1) * 100, 2)
    saved = bot.model_copy(update={"trailing": False, "take_profit": pct})
    api.client.get_bot.side_effect = [bot, bot, bot, bot, saved, saved]
    api.client.edit_bot.return_value = BotResponse(message="Saved")
    api.client.activate_bot.return_value = BotResponse(message="Activated")
    api.log = Mock()
    telegram = Mock(send_message=AsyncMock())
    before = exit_parameters(bot)
    result = await worker.submit_decision(
        config, api, store, telegram, bot.id, decision(bot, target=target)
    )
    assert result["status"] == "take-profit-set"
    assert result["saved_take_profit_pct"] == pct
    assert exit_parameters(saved) == before
    assert not store.awaiting_response(bot.id, NOW)
    assert store.recent_panic_commands()[0]["status"] == "completed"
    api.client.edit_bot.assert_called_once_with(bot.id, trailing=False, take_profit=pct)
    api.client.activate_bot.assert_called_once_with(str(bot.id))
    text = telegram.send_message.await_args.kwargs["text"]
    assert "saved and activated" in text and f"{pct:g}%" in text
    assert "native outward tick rounding" in text
    assert "countertrend closes" in text


@pytest.mark.asyncio
async def test_prepare_supplies_only_young_positions_with_fee_adjusted_target(
    api, bot, store, tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    api.active_futures_bots = Mock(return_value=[bot])
    api.market_snapshot = Mock(
        return_value=FuturesMarketSnapshot(symbol=bot.pair, captured_at=NOW, sources={})
    )
    monkeypatch.setattr(worker, "has_recent_candles", lambda *_: True)
    position = {"current_qty": 1, "avg_entry_price": 100, "realised_pnl": -0.1}
    context = {
        "captured_at": NOW,
        "blockers": [],
        "contract": {"lastTradePrice": 99},
        "bot": bot.model_dump(mode="json", exclude={"logs", "orders"}),
        "exchange_position": position,
        "candles": {
            str(minutes): {
                "recent_candles": [],
                "structure": {"confirmed_highs": [], "confirmed_lows": []},
            }
            for minutes in (3, 5, 15)
        },
    }
    monkeypatch.setattr(
        worker,
        "build_market_context",
        AsyncMock(side_effect=lambda *args, **kwargs: dict(context)),
    )
    result = await worker.prepare_assessments(api, store)
    assert result[0]["status"] == "ready"
    evidence = json.loads(worker.evidence_path(bot.id).read_text())["evidence"]
    assert evidence["fading_take_profit"][
        "target_price"
    ] == api.fading_take_profit_price(bot, api.client.get_futures_position.return_value)
    # The target reuses the position the assessment already read.
    api.client.get_futures_position.assert_not_called()
    bot.deal.opening_timestamp = int((NOW - 1801) * 1000)
    await worker.prepare_assessments(api, store)
    assert (
        "fading_take_profit"
        not in json.loads(worker.evidence_path(bot.id).read_text())["evidence"]
    )


@pytest.mark.asyncio
async def test_model_fixed_target_is_blocked_by_entry_operation(
    api, bot, config, store, entry_store, tmp_path, monkeypatch
):
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    entry_store.create(
        {"id": "entry", "bot_id": bot.pair, "expires_at": NOW + 60}, config.chat_id
    )
    assert entry_store.claim_proposal("entry", chat_id=config.chat_id, now=NOW)
    result = await worker.submit_decision(
        config, api, store, Mock(send_message=AsyncMock()), bot.id, decision(bot)
    )
    assert result["status"] == "write-in-progress"
    api.client.edit_bot.assert_not_called()


@pytest.mark.parametrize("stage", ["before-edit", "before-activate"])
@pytest.mark.parametrize(
    "changed", ["opening_price", "current_position_qty", "stop_loss_price"]
)
def test_final_live_read_detects_position_or_protection_race(api, bot, stage, changed):
    target = api.fading_take_profit_price(
        bot, api.client.get_futures_position.return_value
    )
    fresh = bot.model_copy(deep=True)
    # For the stop price, the race that matters is a trail arming.
    base = "opening_price" if changed == "stop_loss_price" else changed
    setattr(fresh.deal, changed, getattr(fresh.deal, base) + 1)
    if stage == "before-activate":
        fresh.trailing = False
        fresh.take_profit = 0.23
    api.client.get_bot.side_effect = (
        [bot, fresh] if stage == "before-edit" else [bot, bot, fresh]
    )
    api.client.edit_bot.return_value = BotResponse(message="saved")
    with pytest.raises(
        UnconfirmedWriteError if stage == "before-activate" else ValueError,
        match="changed",
    ):
        api.configure_assessed_take_profit(bot, target, NOW, young_only=True)
    assert api.client.edit_bot.call_count == (stage == "before-activate")
    api.client.activate_bot.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize("outcome", ["closed", "uncertain"])
async def test_model_close_uses_the_confirmed_market_close_once(
    api, bot, config, store, entry_store, tmp_path, monkeypatch, position, outcome
):
    bot.position = position
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    api.panic_close = Mock(
        return_value=bot,
        side_effect=None
        if outcome == "closed"
        else ProductionApiError("Panic close could not be confirmed"),
    )
    api.log = Mock()
    telegram = Mock(send_message=AsyncMock())

    result = await worker.submit_decision(
        config, api, store, telegram, bot.id, decision(bot, "CLOSE", None)
    )

    assert result["status"] == outcome
    api.panic_close.assert_called_once()
    assert api.panic_close.call_args.args == (bot.id, bot.pair)
    api.client.edit_bot.assert_not_called()
    # An unconfirmed close keeps the bot locked, so it is never sent twice.
    assert store.awaiting_response(bot.id, NOW) is (outcome == "uncertain")
    text = telegram.send_message.await_args.kwargs["text"]
    assert ("BOT CLOSED" if outcome == "closed" else "CLOSE NOT CONFIRMED") in text
    assert position.value.upper() in text and "countertrend closes" in text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed", ["position", "settings", "stale", "partial-candles", "no-notifier"]
)
async def test_model_close_needs_fresh_complete_evidence_for_the_same_position(
    api, bot, config, store, entry_store, tmp_path, monkeypatch, changed
):
    choice = decision(bot, "CLOSE", None)
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    api.panic_close = Mock()
    path = worker.evidence_path(bot.id)
    prepared = json.loads(path.read_text())
    if changed == "position":
        bot.deal.current_position_qty += 1
    elif changed == "settings":
        bot.stop_loss += 1
    elif changed == "stale":
        prepared["evidence"]["captured_at"] -= 301
    elif changed == "partial-candles":
        prepared["evidence"]["stop_anchors"] = {"15": []}
    path.write_text(json.dumps(prepared))
    telegram = None if changed == "no-notifier" else Mock()

    if changed == "stale":
        with pytest.raises(ValueError, match="too old"):
            await worker.submit_decision(config, api, store, telegram, bot.id, choice)
    else:
        result = await worker.submit_decision(
            config, api, store, telegram, bot.id, choice
        )
        assert (
            result["status"]
            == {
                "position": "superseded",
                "settings": "superseded",
                "partial-candles": "held",
                "no-notifier": "recorded",
            }[changed]
        )
    api.panic_close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["position", "expired"])
async def test_model_close_is_rejected_by_the_last_read_before_the_write(
    api, bot, config, store, entry_store, tmp_path, monkeypatch, changed
):
    """Claiming the close can outlast the checks that were made before it."""
    prepare(tmp_path, bot, monkeypatch)
    monkeypatch.setattr(worker, "WorkflowStore", lambda _path: entry_store)
    clock = [NOW]
    monkeypatch.setattr(worker, "time", lambda: clock[0])
    claim = store.begin_panic_close

    def slow_claim(*args):
        if changed == "expired":
            clock[0] += 301
        else:
            bot.deal.current_position_qty += 1
        return claim(*args)

    monkeypatch.setattr(store, "begin_panic_close", slow_claim)
    telegram = Mock(send_message=AsyncMock())

    result = await worker.submit_decision(
        config, api, store, telegram, bot.id, decision(bot, "CLOSE", None)
    )

    assert result["status"] == "rejected"
    api.client.deactivate_bot.assert_not_called()
    # Nothing was sent, so the bot is not locked and can be reviewed again.
    assert not store.awaiting_response(bot.id, NOW)
    assert "CLOSE NOT SENT" in telegram.send_message.await_args.kwargs["text"]
