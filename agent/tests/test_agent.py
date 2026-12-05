import asyncio
from copy import deepcopy
from dataclasses import replace
import json
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest
from pybinbot import BinbotApi, BotModel, BotResponse, DealType, MarketType, OrderStatus
from telegram.error import TimedOut

from agent.exit.approvals import ApprovalHandler, cleanup_proposals, send_proposal
from agent.exit.proposals import (
    ExitDecision,
    ExitParameters,
    ExitProposal,
    exit_parameters,
)
from agent.exit import worker as exit_worker
from agent.shared.config import Config
from agent.shared.production import (
    ProductionApi,
    ProductionApiError,
    validate_manual_bot,
)
from agent.shared.store import WorkflowStore


@pytest.fixture(autouse=True)
def no_service_login():
    """BinbotApi logs in when constructed; tests must never reach production."""
    with patch.object(BinbotApi, "_login_service_account"):
        yield


@pytest.fixture
def config(monkeypatch):
    from agent.shared import config as config_module

    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    monkeypatch.setattr(
        config_module,
        "environ",
        {
            "BINBOT_API_BASE": "https://api.production.example",
            "BINBOT_TERMINAL_URL": "https://production.example",
            "SERVICE_EMAIL": "service@production.example",
            "SERVICE_PASSWORD": "private-service-password",
            "TELEGRAM_AGENT_BOT_KEY": "private-telegram-token",
            "TELEGRAM_USER_ID": "123",
        },
    )
    return Config()


def test_auto_approval_expiry_is_loaded_as_timezone_aware_iso8601(monkeypatch):
    import agent.shared.config as config_module

    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    monkeypatch.setattr(
        config_module,
        "environ",
        {
            "BINBOT_API_BASE": "https://api.production.example",
            "SERVICE_EMAIL": "service@example.com",
            "SERVICE_PASSWORD": "password",
            "TELEGRAM_AGENT_BOT_KEY": "token",
            "TELEGRAM_USER_ID": "123",
            "AI_WORKFLOW_AUTO_APPROVE_UNTIL": "2026-12-05T06:42:36Z",
        },
    )

    loaded = config_module.Config()

    assert loaded.auto_approve_until is not None
    assert loaded.auto_approval_active(loaded.auto_approve_until - 1)
    assert not loaded.auto_approval_active(loaded.auto_approve_until)


@pytest.fixture
def bot():
    return BotModel(
        id=uuid4(),
        pair="XBTUSDTM",
        market_type=MarketType.FUTURES,
        name="terminal",
        status="active",
        stop_loss=3,
        trailing_profit=4,
        trailing_deviation=2,
        fiat_order_size=20,
        futures_leverage=3,
        deal={"opening_price": 100, "trailing_stop_loss_price": 102},
        orders=[
            {
                "order_type": "market",
                "time_in_force": "GTC",
                "order_id": "entry-1",
                "order_side": "buy",
                "pair": "XBTUSDTM",
                "qty": 1,
                "price": 100,
                "deal_type": DealType.base_order,
                "status": OrderStatus.FILLED,
            }
        ],
    )


@pytest.fixture
def proposal(bot):
    return ExitProposal(
        bot_id=bot.id,
        symbol=bot.pair,
        before=exit_parameters(bot),
        after=ExitParameters(stop_loss=2.5, trailing_profit=4, trailing_deviation=1),
        expires_at=time() + 900,
    )


@pytest.fixture
def store(tmp_path):
    return WorkflowStore(tmp_path / "state.sqlite3")


def callback(proposal, *, action="approve", user_id=123, chat_id=123, message_id=42):
    query = SimpleNamespace(
        data=f"exit:{proposal.id}:{action}",
        from_user=SimpleNamespace(id=user_id),
        message=SimpleNamespace(
            chat=SimpleNamespace(id=chat_id), message_id=message_id
        ),
        answer=AsyncMock(),
        edit_message_reply_markup=AsyncMock(),
    )
    return SimpleNamespace(callback_query=query)


def test_configuration_loads_production_service_login_with_shell_precedence(
    tmp_path, monkeypatch
):
    from agent.shared import config as config_module

    repository = tmp_path / "binquant"
    agent_dir = repository / "agent"
    agent_dir.mkdir(parents=True)
    (repository / ".env").write_text(
        "BINBOT_API_BASE=https://api.binfile.example\n"
        "BINBOT_TERMINAL_URL=https://dashboard.production.example\n"
        "TELEGRAM_AGENT_BOT_KEY=test-agent-token\n"
        "TELEGRAM_USER_ID=123\n"
        "SERVICE_EMAIL=service@production.example\n"
        "SERVICE_PASSWORD=base-password\n"
    )
    (repository / ".env.local").write_text(
        "BINBOT_API_BASE=https://api.production.example/\nSERVICE_PASSWORD=from-file\n"
    )
    monkeypatch.setattr(config_module, "REPOSITORY_DIR", repository)
    (agent_dir / ".env").write_text("SERVICE_PASSWORD=wrong-agent-password\n")
    monkeypatch.setattr(config_module, "environ", {"SERVICE_PASSWORD": "shell-pass"})
    loaded = Config()
    assert loaded.api_base_url == "https://api.production.example"
    assert loaded.service_password == "shell-pass"
    assert loaded.terminal_url == "https://dashboard.production.example"
    assert loaded.approver_id == 123
    assert loaded.telegram_token == "test-agent-token"
    assert "shell-pass" not in repr(loaded)
    assert "test-agent-token" not in repr(loaded)
    monkeypatch.setattr(config_module, "environ", {})
    assert Config().service_password == "from-file"


@pytest.mark.parametrize("agent_token", [None, ""])
def test_configuration_requires_a_dedicated_agent_telegram_token(
    tmp_path, monkeypatch, agent_token
):
    from agent.shared import config as config_module

    monkeypatch.setattr(config_module, "REPOSITORY_DIR", tmp_path)
    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    values = {
        "BINBOT_API_BASE": "https://api.production.example",
        "SERVICE_EMAIL": "service@production.example",
        "SERVICE_PASSWORD": "service-password",
        "TELEGRAM_BOT_KEY": "signal-token",
        "TELEGRAM_USER_ID": "123",
    }
    if agent_token is not None:
        values["TELEGRAM_AGENT_BOT_KEY"] = agent_token
    monkeypatch.setattr(config_module, "environ", values)

    with pytest.raises(
        ValueError, match="Missing configuration: TELEGRAM_AGENT_BOT_KEY"
    ):
        Config()


def test_config_builds_bot_dashboard_link_from_its_terminal_url(config):
    assert (
        config.bot_dashboard_url("bot-123")
        == "https://production.example/bots/futures/edit/bot-123"
    )


@pytest.mark.asyncio
async def test_telegram_proposal_contains_only_changes_link_and_approval_buttons(
    config, proposal, store
):
    telegram_bot = Mock(
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=42))
    )
    api = Mock()
    await send_proposal(telegram_bot, config, store, api, proposal)
    bot_id, message = api.log.call_args.args
    assert bot_id == proposal.bot_id
    assert f"Telegram proposal {proposal.id} sent for approval" in message
    kwargs = telegram_bot.send_message.await_args.kwargs
    assert kwargs["text"] == (
        f'<b>🔔 <a href="https://production.example/bots/futures/edit/{proposal.bot_id}">XBTUSDTM</a></b>\n\n'
        "<b>stop_loss</b>: 3 → <b>2.5</b>\n<b>trailing_deviation</b>: 2 → <b>1</b>"
    )
    buttons = kwargs["reply_markup"].inline_keyboard[0]
    assert [button.text for button in buttons] == ["✅ Approve", "❌ Deny"]
    assert [button.style for button in buttons] == ["success", "danger"]
    assert buttons[0].callback_data == f"exit:{proposal.id}:approve"
    assert kwargs["link_preview_options"].is_disabled is True


@pytest.mark.asyncio
async def test_only_the_configured_user_can_approve(config, proposal, store):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    api = Mock()
    handler = ApprovalHandler(config, store, api)
    update = callback(proposal, user_id=999)
    await handler.handle(update, Mock(bot=Mock()))
    api.update_deal.assert_not_called()
    update.callback_query.answer.assert_awaited_once_with(
        "Only the configured approver can decide.", show_alert=True
    )
    authorized_update = callback(proposal)
    await handler.handle(
        authorized_update,
        Mock(bot=Mock(send_message=AsyncMock())),
    )
    api.update_deal.assert_called_once_with(
        bot_id=proposal.bot_id,
        symbol=proposal.symbol,
        before=proposal.before.model_dump(),
        after=proposal.after.model_dump(),
        expires_at=proposal.expires_at,
    )


@pytest.mark.parametrize("chat_id,message_id", [(999, 42), (123, 99)])
def test_approval_is_bound_to_its_original_telegram_message(
    config, proposal, store, chat_id, message_id
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    assert (
        store.decide(
            proposal.id,
            approve=True,
            chat_id=chat_id,
            message_id=message_id,
            user_id=123,
            now=time(),
        )
        is None
    )


@pytest.mark.asyncio
async def test_duplicate_approvals_apply_the_exact_proposal_once(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    # A listener restart reloads the original proposal from SQLite.
    reloaded_store = WorkflowStore(store.path)
    api = Mock()
    handler = ApprovalHandler(config, reloaded_store, api)
    context = Mock(bot=Mock(send_message=AsyncMock()))
    await handler.handle(callback(proposal), context)
    await handler.handle(callback(proposal), context)
    api.update_deal.assert_called_once_with(
        bot_id=proposal.bot_id,
        symbol=proposal.symbol,
        before=proposal.before.model_dump(),
        after=proposal.after.model_dump(),
        expires_at=proposal.expires_at,
    )
    context.bot.send_message.assert_awaited_once()


@pytest.mark.asyncio
async def test_denial_is_final_and_does_not_apply_an_update(config, proposal, store):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    api = Mock()
    handler = ApprovalHandler(config, store, api)
    context = Mock(bot=Mock(send_message=AsyncMock()))
    await handler.handle(callback(proposal, action="deny"), context)
    await handler.handle(callback(proposal), context)
    api.update_deal.assert_not_called()


def test_new_proposal_supersedes_old_buttons_and_expired_proposals_cannot_apply(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    replacement = proposal.model_copy(update={"id": uuid4().hex})
    store.create(replacement.model_dump(mode="json"), config.chat_id)
    store.attach_message(replacement.model_dump(mode="json"), 43)
    for target, message_id, now in (
        (proposal, 42, time()),
        (replacement, 43, replacement.expires_at + 1),
    ):
        assert (
            store.decide(
                target.id,
                approve=True,
                chat_id=123,
                message_id=message_id,
                user_id=123,
                now=now,
            )
            is None
        )


@pytest.mark.asyncio
async def test_failed_production_write_is_not_retried_by_repeated_approval(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    api = Mock()
    api.update_deal.side_effect = TimeoutError("write outcome unknown")
    handler = ApprovalHandler(config, store, api)
    context = Mock(bot=Mock(send_message=AsyncMock()))
    await handler.handle(callback(proposal), context)
    await handler.handle(callback(proposal), context)
    api.update_deal.assert_called_once()
    assert (
        "could not be confirmed" in context.bot.send_message.await_args.kwargs["text"]
    )


@pytest.mark.asyncio
async def test_failed_telegram_delivery_cannot_be_approved(config, proposal, store):
    telegram_bot = Mock(send_message=AsyncMock(side_effect=TimedOut()))
    api = Mock()
    with pytest.raises(RuntimeError, match="Telegram delivery failed"):
        await send_proposal(telegram_bot, config, store, api, proposal)
    assert "could not be delivered" in api.log.call_args.args[1]
    assert (
        store.decide(
            proposal.id,
            approve=True,
            chat_id=123,
            message_id=42,
            user_id=123,
            now=time(),
        )
        is None
    )


def production(config, bot_reads):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bot.side_effect = bot_reads
    api.client.edit_bot.return_value = BotResponse(message="Successfully edited bot.")
    api.client.activate_bot.return_value = BotResponse(
        message="Successfully updated bot."
    )
    return api


def test_approval_uses_terminal_save_then_update_deal_without_changing_sizing(
    config, bot, proposal
):
    original = deepcopy(bot)
    saved = bot.model_copy(update={**proposal.after.model_dump(), "name": "agent"})
    api = production(config, [bot, saved, saved])
    api.update_deal(
        bot_id=proposal.bot_id,
        symbol=proposal.symbol,
        before=proposal.before.model_dump(),
        after=proposal.after.model_dump(),
        expires_at=proposal.expires_at,
    )
    writes = [
        call[0]
        for call in api.client.mock_calls
        if call[0] in {"edit_bot", "activate_bot"}
    ]
    assert writes == ["edit_bot", "activate_bot"]
    bot_id, body = api.client.edit_bot.call_args.args
    assert bot_id == str(bot.id)
    assert body["stop_loss"] == 2.5
    assert body["trailing_deviation"] == 1
    assert body["trailing_profit"] == 4
    assert body["fiat_order_size"] == original.fiat_order_size
    assert body["futures_leverage"] == original.futures_leverage
    assert body["dynamic_position_sizing"] == original.dynamic_position_sizing
    assert body["name"] == "agent"
    api.client.activate_bot.assert_called_once_with(str(bot.id))
    assert bot == original


def test_rejected_update_deal_is_reported_as_a_failure(config, bot, proposal):
    saved = bot.model_copy(update={**proposal.after.model_dump(), "name": "agent"})
    api = production(config, [bot, saved, saved])
    api.client.activate_bot.return_value = BotResponse(
        message="Conditional entry closed", error=1
    )
    with pytest.raises(ProductionApiError, match="rejected the Update deal"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )


def test_rejected_edit_does_not_activate_or_claim_success(config, bot, proposal):
    api = production(config, [bot])
    api.client.edit_bot.return_value = BotResponse(message="Edit rejected", error=1)
    with pytest.raises(ProductionApiError, match="rejected the bot edit"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.activate_bot.assert_not_called()


def test_changed_bot_parameters_require_a_new_proposal(config, bot, proposal):
    api = production(config, [bot.model_copy(update={"stop_loss": 2})])
    with pytest.raises(ValueError, match="parameters changed"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.edit_bot.assert_not_called()
    api.client.activate_bot.assert_not_called()


def test_bot_that_closes_between_save_and_activation_is_not_reactivated(
    config, bot, proposal
):
    closed = bot.model_copy(update={"status": "completed"})
    api = production(config, [bot, closed])
    with pytest.raises(ValueError, match="active futures"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize(
    "changes",
    [
        {"name": "top_gainer_short"},
        {"status": "completed"},
        {"market_type": MarketType.SPOT},
        {"orders": []},
    ],
)
def test_parameter_updates_require_an_open_managed_futures_bot(bot, changes):
    with pytest.raises(ValueError):
        validate_manual_bot(bot.model_copy(update=changes))


def test_agent_created_bot_is_eligible_for_approved_exit_updates(bot):
    validate_manual_bot(bot.model_copy(update={"name": "agent"}))


@pytest.mark.parametrize(
    "changes",
    [
        {"dynamic_position_sizing": True, "take_profit": 5},
    ],
)
def test_approved_updates_apply_whatever_the_terminal_bot_trailing_or_sizing(
    bot, changes
):
    validate_manual_bot(bot.model_copy(update=changes))


@pytest.mark.parametrize(
    "values",
    [
        {"stop_loss": float("nan"), "trailing_profit": 4, "trailing_deviation": 1},
        {"stop_loss": 2, "trailing_profit": 1, "trailing_deviation": 2},
        {"stop_loss": 0, "trailing_profit": 4, "trailing_deviation": 1},
    ],
)
def test_proposals_require_finite_parameters_and_a_valid_trailing_gap(proposal, values):
    payload = proposal.model_dump()
    payload["after"] = values
    with pytest.raises(ValueError):
        ExitProposal.model_validate(payload)


@pytest.mark.asyncio
async def test_proposal_gets_fifteen_minutes_from_successful_message_delivery(
    config, proposal, store, monkeypatch
):
    sent_at = time() + 45
    monkeypatch.setattr("agent.exit.approvals.time", lambda: sent_at)
    transport = Mock(
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=42))
    )
    delivered = await send_proposal(transport, config, store, Mock(), proposal)
    assert delivered.expires_at == sent_at + 900
    assert store.awaiting_response(proposal.bot_id, sent_at + 899)
    assert not store.awaiting_response(proposal.bot_id, sent_at + 900)
    assert store.recent_status()[0]["expires_at"] == sent_at + 900


@pytest.mark.asyncio
async def test_unanswered_proposal_is_cancelled_and_its_buttons_removed_at_deadline(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    transport = Mock(edit_message_reply_markup=AsyncMock())
    api = Mock()
    await cleanup_proposals(transport, store, api, proposal.expires_at - 1)
    transport.edit_message_reply_markup.assert_not_awaited()
    await cleanup_proposals(transport, store, api, proposal.expires_at)
    transport.edit_message_reply_markup.assert_awaited_once_with(
        chat_id=123, message_id=42, reply_markup=None
    )
    assert not store.awaiting_response(proposal.bot_id, proposal.expires_at)
    assert store.recent_status() == []
    await cleanup_proposals(transport, store, api, proposal.expires_at + 1)
    transport.edit_message_reply_markup.assert_awaited_once()
    # The expiry reaches the bot's logs exactly once.
    api.log.assert_called_once()
    assert api.log.call_args.args[0] == proposal.bot_id
    assert "expired without a response" in api.log.call_args.args[1]
    api = Mock()
    handler = ApprovalHandler(config, store, api)
    await handler.handle(callback(proposal), Mock())
    api.update_deal.assert_not_called()


@pytest.mark.asyncio
async def test_failed_button_cleanup_keeps_expired_update_cancelled_and_retries_cleanup(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    transport = Mock(
        edit_message_reply_markup=AsyncMock(side_effect=[TimedOut(), None])
    )
    api = Mock()
    await cleanup_proposals(transport, store, api, proposal.expires_at)
    assert store.recent_status()[0]["status"] == "expired"
    await cleanup_proposals(transport, store, api, proposal.expires_at + 1)
    api.log.assert_called_once()
    assert transport.edit_message_reply_markup.await_count == 2
    assert store.completed_messages(proposal.expires_at + 2) == []


def test_pending_response_window_is_not_replaced_by_a_different_proposal(
    config, proposal, store
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    new = proposal.model_copy(
        update={
            "id": uuid4().hex,
            "after": ExitParameters(
                stop_loss=2, trailing_profit=4, trailing_deviation=1
            ),
        }
    )
    assert store.awaiting_response(new.bot_id, proposal.expires_at - 1)
    assert not store.awaiting_response(new.bot_id, proposal.expires_at)


def test_expiry_cleanup_schema_upgrade_is_replayable_for_existing_local_database(
    tmp_path, config, proposal
):
    from contextlib import closing
    from sqlite3 import connect

    path = tmp_path / "state.sqlite3"
    with closing(connect(path)) as db, db:
        db.execute("""CREATE TABLE proposals (
            id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, payload TEXT NOT NULL,
            status TEXT NOT NULL, expires_at REAL NOT NULL, chat_id INTEGER NOT NULL,
            message_id INTEGER, decided_by INTEGER, decided_at REAL, error TEXT
        )""")
    store = WorkflowStore(path)
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    replayed = WorkflowStore(path)
    expired = replayed.completed_messages(proposal.expires_at)
    assert len(expired) == 1
    assert expired[0].message_id == 42


def test_replacement_preserves_button_cleanup_when_it_arrives_before_expiry_sweep(
    config, proposal, store
):
    overdue = proposal.model_copy(
        update={
            "id": uuid4().hex,
            "created_at": time() - 1000,
            "expires_at": time() - 1,
        }
    )
    store.create(overdue.model_dump(mode="json"), config.chat_id)
    store.attach_message(overdue.model_dump(mode="json"), 41)
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    assert [message.message_id for message in store.completed_messages(time())] == [41]
    assert store.awaiting_response(proposal.bot_id, time())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action, failure, expected",
    [
        ("approve", None, ["approved by user 123", "Update deal applied"]),
        (
            "approve",
            TimeoutError(),
            ["approved by user 123", "failed or is unconfirmed"],
        ),
        ("deny", None, ["denied by user 123"]),
    ],
)
async def test_every_telegram_decision_is_written_to_the_bot_logs(
    config, proposal, store, action, failure, expected
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    store.attach_message(proposal.model_dump(mode="json"), 42)
    api = Mock()
    api.update_deal.side_effect = failure
    handler = ApprovalHandler(config, store, api)
    await handler.handle(
        callback(proposal, action=action), Mock(bot=Mock(send_message=AsyncMock()))
    )
    logged = [call.args for call in api.log.call_args_list]
    assert [bot_id for bot_id, _ in logged] == [proposal.bot_id] * len(expected)
    for (_, message), text in zip(logged, expected, strict=True):
        assert text in message


@pytest.mark.asyncio
async def test_temporary_auto_approval_updates_and_reports_without_buttons(
    tmp_path, config, bot, store, monkeypatch
):
    now = time()
    monkeypatch.setattr(exit_worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(exit_worker, "time", lambda: now)
    path = exit_worker.evidence_path(bot.id)
    path.write_text(
        json.dumps(
            {
                "evidence": {"captured_at": now},
                "parameters": exit_parameters(bot).model_dump(),
            }
        )
    )
    api = Mock()
    api.get_bot.return_value = bot
    telegram = Mock(send_message=AsyncMock())
    temporary_config = replace(config, auto_approve_until=now + 30)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=bot.stop_loss,
            trailing_profit=bot.trailing_profit,
            trailing_deviation=1.5,
        ),
        methods=["structure"],
        timeframes=["15m", "5m"],
        reason="Preserve gains with a tighter trail.",
    )

    result = await exit_worker.submit_decision(
        temporary_config, api, store, telegram, bot.id, decision
    )

    assert result["status"] == "auto-approved"
    api.update_deal.assert_called_once()
    assert api.update_deal.call_args.kwargs["expires_at"] <= now + 30
    message = telegram.send_message.await_args.kwargs
    assert "AUTO-APPROVED" in message["text"]
    assert f"/bots/futures/edit/{bot.id}" in message["text"]
    assert message["reply_markup"] is None


@pytest.mark.asyncio
async def test_cancelled_auto_exit_waits_for_write_and_settles_claim(
    tmp_path, config, bot, store, monkeypatch
):
    now = time()
    monkeypatch.setattr(exit_worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(exit_worker, "time", lambda: now)
    exit_worker.evidence_path(bot.id).write_text(
        json.dumps(
            {
                "evidence": {"captured_at": now},
                "parameters": exit_parameters(bot).model_dump(),
            }
        )
    )
    api = Mock()
    api.get_bot.return_value = bot
    api.update_deal.side_effect = lambda **_kwargs: sleep(0.05)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=bot.stop_loss,
            trailing_profit=bot.trailing_profit,
            trailing_deviation=1.5,
        ),
        methods=["structure"],
        timeframes=["15m"],
        reason="Tighten the trailing deviation.",
    )
    task = asyncio.create_task(
        exit_worker.submit_decision(
            replace(config, auto_approve_until=now + 30),
            api,
            store,
            Mock(send_message=AsyncMock()),
            bot.id,
            decision,
        )
    )
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.recent_status()[0]["status"] == "applied"
