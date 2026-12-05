from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from pybinbot import BotResponse, MarketType, Status
from requests import Timeout
from telegram import Chat, Message, Update, User
from telegram.error import NetworkError
from telegram.ext import MessageHandler

from agent.exit import main
from agent.exit.notifications import poll_bot_status_watches
from agent.exit.commands import PanicCloseHandler
from agent.shared.production import ProductionApi, ProductionApiError
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
    proposal as proposal,
    store as store,
)


def command(text="/panic XBTUSDTM", *, user_id=123, chat_id=123, message_id=81):
    return SimpleNamespace(
        message=SimpleNamespace(
            text=text,
            chat=SimpleNamespace(id=chat_id),
            message_id=message_id,
            date=datetime.now(UTC),
            forward_origin=None,
            reply_text=AsyncMock(),
        ),
        effective_user=SimpleNamespace(id=user_id),
    )


@pytest.mark.asyncio
async def test_bot_status_watcher_notifies_pending_active_and_completed(
    bot, store, config
):
    store.watch_bot_status(bot.id, bot.pair, Status.pending.value, 100)
    api = Mock()
    telegram = Mock(send_message=AsyncMock())
    active = bot.model_copy(update={"status": Status.active})
    completed = bot.model_copy(update={"status": Status.completed})

    api.get_bot.side_effect = [active, completed]
    await poll_bot_status_watches(telegram, store, api, config)
    await poll_bot_status_watches(telegram, store, api, config)

    messages = [call.kwargs for call in telegram.send_message.await_args_list]
    assert messages == [
        {
            "chat_id": 123,
            "text": (
                '<a href="https://production.example/bots/futures/edit/'
                f'{bot.id}">{bot.pair}</a> status: pending → active'
            ),
            "parse_mode": "HTML",
        },
        {
            "chat_id": 123,
            "text": (
                '<a href="https://production.example/bots/futures/edit/'
                f'{bot.id}">{bot.pair}</a> status: active → completed'
            ),
            "parse_mode": "HTML",
        },
    ]
    assert all("Bot ID" not in message["text"] for message in messages)
    assert store.watched_bot_statuses() == [
        {"bot_id": str(bot.id), "symbol": bot.pair, "status": "completed"}
    ]


@pytest.mark.asyncio
async def test_bot_status_notification_retries_after_telegram_failure(
    bot, store, config
):
    store.watch_bot_status(bot.id, bot.pair, Status.pending.value, 100)
    api = Mock()
    api.get_bot.return_value = bot.model_copy(update={"status": Status.active})
    telegram = Mock(send_message=AsyncMock(side_effect=[NetworkError("offline"), None]))

    await poll_bot_status_watches(telegram, store, api, config)
    assert len(store.pending_bot_status_events()) == 1
    await poll_bot_status_watches(telegram, store, api, config)

    assert telegram.send_message.await_count == 2
    assert store.pending_bot_status_events() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["/panic xbtusdtm", "/panic@ExitBot XBTUSDTM"])
async def test_panic_command_closes_newest_agent_or_legacy_terminal_bot(
    config, bot, store, text
):
    old = bot.model_copy(update={"id": uuid4(), "created_at": 10})
    newest = bot.model_copy(update={"created_at": 20})
    newest_agent = bot.model_copy(
        update={"id": uuid4(), "created_at": 30, "name": "agent"}
    )
    completed = bot.model_copy(
        update={"id": uuid4(), "created_at": 40, "status": Status.completed}
    )
    strategy = bot.model_copy(
        update={"id": uuid4(), "created_at": 50, "name": "skyfall"}
    )
    other_symbol = bot.model_copy(
        update={"id": uuid4(), "pair": "FOLKSUSDTM", "created_at": 60}
    )
    api = Mock()
    api.active_futures_bots.return_value = [
        completed,
        strategy,
        newest_agent,
        newest,
        other_symbol,
        old,
    ]
    update = command(text)

    await PanicCloseHandler(config, store, api).handle(
        update, Mock(bot=Mock(username="ExitBot"))
    )

    api.panic_close.assert_called_once_with(newest_agent.id, newest_agent.pair)
    reply = update.message.reply_text.await_args
    assert f"/bots/futures/edit/{newest_agent.id}" in reply.args[0]
    assert "Bot ID" not in reply.args[0]
    assert "confirmed" in reply.args[0]
    assert reply.kwargs["parse_mode"] == "HTML"
    record = store.recent_panic_commands()[0]
    assert record["bot_id"] == str(newest_agent.id)
    assert record["status"] == "completed"
    assert api.log.call_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text,user_id,chat_id",
    [
        ("/panic XBTUSDTM", 999, 123),
        ("/panic XBTUSDTM", 123, 999),
        ("/panic@AnotherBot XBTUSDTM", 123, 123),
        ("/panic", 123, 123),
        ("/panic XBTUSDTM ETHUSDTM", 123, 123),
        ("/panic XBT/USDT", 123, 123),
    ],
)
async def test_panic_command_requires_the_configured_identity_chat_and_one_symbol(
    config, store, text, user_id, chat_id
):
    api = Mock()
    update = command(text, user_id=user_id, chat_id=chat_id)
    await PanicCloseHandler(config, store, api).handle(
        update, Mock(bot=Mock(username="ExitBot"))
    )
    api.active_futures_bots.assert_not_called()
    api.panic_close.assert_not_called()
    assert store.recent_panic_commands() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["forwarded", "edited", "stale"])
async def test_only_fresh_original_messages_can_authorize_panic_close(
    config, store, kind
):
    api = Mock()
    update = command()
    if kind == "forwarded":
        update.message.forward_origin = object()
    elif kind == "edited":
        update.edited_message = update.message
        update.message = None
    else:
        update.message.date -= timedelta(minutes=6)
    await PanicCloseHandler(config, store, api).handle(update, Mock())
    api.panic_close.assert_not_called()
    api.active_futures_bots.assert_not_called()


@pytest.mark.asyncio
async def test_redelivered_command_does_not_close_an_older_bot_after_restart(
    config, bot, store
):
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    update = command()
    await PanicCloseHandler(config, store, api).handle(update, Mock())
    api.active_futures_bots.return_value = [bot.model_copy(update={"id": uuid4()})]
    await PanicCloseHandler(config, WorkflowStore(store.path), api).handle(
        update, Mock()
    )
    api.panic_close.assert_called_once_with(bot.id, bot.pair)
    api.active_futures_bots.assert_called_once()


@pytest.mark.asyncio
async def test_no_active_bot_is_reported_without_a_close(config, store):
    api = Mock()
    api.active_futures_bots.return_value = []
    update = command()
    await PanicCloseHandler(config, store, api).handle(update, Mock())
    api.panic_close.assert_not_called()
    assert "No active agent or terminal" in update.message.reply_text.await_args.args[0]


@pytest.mark.asyncio
async def test_read_failure_does_not_send_a_close_or_expose_request_details(
    config, store
):
    api = Mock()
    api.active_futures_bots.side_effect = RuntimeError("private token")
    update = command()
    await PanicCloseHandler(config, store, api).handle(update, Mock())
    api.panic_close.assert_not_called()
    assert "No panic close was sent" in update.message.reply_text.await_args.args[0]
    assert "private token" not in str(update.message.reply_text.await_args)


@pytest.mark.asyncio
async def test_uncertain_close_is_persisted_and_blocks_retry_and_parameter_writes(
    config, bot, store
):
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    api.panic_close.side_effect = Timeout("private request details")
    update = command()
    await PanicCloseHandler(config, store, api).handle(update, Mock())
    reloaded = WorkflowStore(store.path)
    assert reloaded.recent_panic_commands()[0]["status"] == "uncertain"
    assert reloaded.awaiting_response(bot.id, 0)
    assert "could not be confirmed" in update.message.reply_text.await_args.args[0]
    assert "private request details" not in str(update.message.reply_text.await_args)
    await PanicCloseHandler(config, reloaded, api).handle(
        command(message_id=82), Mock()
    )
    api.panic_close.assert_called_once()
    # An automatic parameter write cannot bypass the uncertain-close guard.
    api.update_deal.assert_not_called()


@pytest.mark.asyncio
async def test_panic_close_supersedes_unclaimed_automatic_parameter_writes(
    config, bot, store, proposal
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    await PanicCloseHandler(config, store, api).handle(command(), Mock())
    api.panic_close.assert_called_once()
    api.update_deal.assert_not_called()
    assert store.recent_status()[0]["status"] == "superseded"


@pytest.mark.asyncio
async def test_in_flight_parameter_write_prevents_overlapping_close(
    config, bot, store, proposal
):
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    assert store.begin_auto_approval(
        proposal.id,
        chat_id=123,
        user_id=123,
        now=proposal.created_at,
    )
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    await PanicCloseHandler(config, store, api).handle(command(), Mock())
    api.panic_close.assert_not_called()


@pytest.mark.asyncio
async def test_interrupted_close_remains_blocked_after_restart(config, bot, store):
    assert store.claim_panic_command(123, 81, 123, bot.pair)
    assert store.begin_panic_close(123, 81, bot.id)
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    await PanicCloseHandler(config, WorkflowStore(store.path), api).handle(
        command(message_id=82), Mock()
    )
    api.panic_close.assert_not_called()


@pytest.mark.parametrize("status", [Status.completed, Status.closed, Status.inactive])
@pytest.mark.parametrize("name", ["terminal", "agent"])
def test_panic_close_posts_the_dashboard_deactivation_and_verifies_zero_position(
    config, bot, status, name
):
    api = ProductionApi(config)
    api.client = Mock()
    closed = bot.model_copy(deep=True, update={"status": status})
    closed.deal.current_position_qty = 0
    bot = bot.model_copy(update={"name": name})
    closed = closed.model_copy(update={"name": name})
    api.client.get_bot.side_effect = [bot, closed]
    api.client.deactivate_bot.return_value = BotResponse(message="Deactivated", error=0)
    assert api.panic_close(bot.id, bot.pair) == closed
    api.client.deactivate_bot.assert_called_once_with(
        str(bot.id), algorithmic_close=False
    )
    api.client.edit_bot.assert_not_called()
    api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize(
    "changes",
    [
        {"status": Status.completed},
        {"name": "skyfall"},
        {"market_type": MarketType.SPOT},
        {"pair": "FOLKSUSDTM"},
    ],
)
def test_panic_close_rechecks_the_pinned_bot_before_writing(config, bot, changes):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bot.return_value = bot.model_copy(update=changes)
    with pytest.raises(ValueError, match="no longer"):
        api.panic_close(bot.id, bot.pair)
    api.client.deactivate_bot.assert_not_called()


@pytest.mark.parametrize("outcome", ["rejected", "timeout", "still-active", "residual"])
def test_unconfirmed_deactivation_never_claims_success_or_retries(config, bot, outcome):
    api = ProductionApi(config)
    api.client = Mock()
    closed = bot.model_copy(deep=True, update={"status": Status.completed})
    if outcome == "residual":
        closed.deal.current_position_qty = 1
    if outcome == "still-active":
        closed.status = Status.active
    api.client.get_bot.side_effect = [bot, closed]
    api.client.deactivate_bot.return_value = BotResponse(
        message="Deactivation response", error=int(outcome == "rejected")
    )
    if outcome == "timeout":
        api.client.deactivate_bot.side_effect = Timeout("private request details")
    with pytest.raises(ProductionApiError):
        api.panic_close(bot.id, bot.pair)
    api.client.deactivate_bot.assert_called_once()


def test_listener_registers_plain_text_panic_commands_and_polls_messages(
    config, store, monkeypatch
):
    monkeypatch.setattr(main, "listener_lock", nullcontext)
    monkeypatch.setattr(main.Config, "check_telegram", Mock())
    monkeypatch.setattr(main, "ProductionApi", Mock())
    monkeypatch.setattr(main, "WorkflowStore", lambda *_args: store)
    monkeypatch.setattr(main.asyncio, "Runner", MagicMock())
    application = Mock()
    builder = Mock()
    for method in ("token", "post_init", "post_stop"):
        getattr(builder, method).return_value = builder
    builder.build.return_value = application
    monkeypatch.setattr(main, "ApplicationBuilder", Mock(return_value=builder))
    main.run_worker(config)
    assert all(
        not isinstance(call.args[0], getattr(main, "CallbackQueryHandler", ()))
        for call in application.add_handler.call_args_list
    )
    application.run_polling.assert_called_once_with(
        allowed_updates=["message"],
        close_loop=False,
        stop_signals=None,
    )
    handler = next(
        call.args[0]
        for call in application.add_handler.call_args_list
        if isinstance(call.args[0], MessageHandler)
    )
    message = Message(
        message_id=81,
        date=datetime.now(UTC),
        chat=Chat(123, "private"),
        from_user=User(123, "Approver", False),
        text="/panic FOLKSUSDTM",
    )
    assert handler.check_update(Update(1, message=message))
    assert not handler.check_update(Update(2, edited_message=message))


@pytest.mark.asyncio
async def test_entry_still_being_opened_blocks_panic_for_its_symbol(
    config, bot, store, tmp_path
):
    entry_store = WorkflowStore(tmp_path / "entry.sqlite3")
    expires_at = datetime.now(UTC).timestamp() + 60
    entry_store.create(
        {"id": "a" * 32, "bot_id": bot.pair, "expires_at": expires_at}, config.chat_id
    )
    assert entry_store.begin_auto_approval(
        "a" * 32, chat_id=config.chat_id, user_id=123, now=expires_at - 30
    )
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    update = command()

    await PanicCloseHandler(config, store, api, entry_store).handle(update, Mock())

    api.panic_close.assert_not_called()
    assert "being opened" in update.message.reply_text.await_args.args[0]
    # The command is consumed but nothing was written, so a retry is allowed.
    assert store.recent_panic_commands()[0]["status"] == "finished"


@pytest.mark.asyncio
async def test_settled_entry_does_not_block_panic(config, bot, store, tmp_path):
    entry_store = WorkflowStore(tmp_path / "entry.sqlite3")
    api = Mock()
    api.active_futures_bots.return_value = [bot]

    await PanicCloseHandler(config, store, api, entry_store).handle(command(), Mock())

    api.panic_close.assert_called_once_with(bot.id, bot.pair)


@pytest.mark.parametrize("text", ["/panic-close XBTUSDTM", "/panic_close XBTUSDTM"])
@pytest.mark.asyncio
async def test_retired_panic_close_commands_are_ignored(config, bot, store, text):
    api = Mock()
    api.active_futures_bots.return_value = [bot]
    update = command(text)

    await PanicCloseHandler(config, store, api).handle(update, Mock())

    api.panic_close.assert_not_called()
    update.message.reply_text.assert_not_called()
