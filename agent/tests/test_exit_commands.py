from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import BotResponse, MarketType, Status
from requests import Timeout
from telegram.error import NetworkError

from agent.exit.notifications import poll_bot_status_watches
from agent.api.production import ProductionApi, ProductionApiError
from agent.shared import decision_runner
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
    store as store,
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


@pytest.mark.parametrize(
    "reason",
    [
        "Set HYPERLIQUID_WALLET to the account address to trade on Hyperliquid",
        "Agent assessments support KuCoin and Hyperliquid",
    ],
)
@pytest.mark.asyncio
async def test_watched_bots_are_reported_when_the_exchange_cannot_be_assessed(
    bot, store, config, monkeypatch, reason
):
    store.watch_bot_status(bot.id, bot.pair, Status.pending.value, 100)
    api = Mock()
    api.get_bot.return_value = bot.model_copy(update={"status": Status.active})
    api.telegram_delivery_enabled.return_value = True
    telegram = AsyncMock()
    telegram.__aenter__.return_value = telegram
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "WorkflowStore", lambda _: store)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(decision_runner, "Bot", lambda _: telegram)
    monkeypatch.setattr(
        decision_runner, "exchange_api", Mock(side_effect=ValueError(reason))
    )

    with pytest.raises(ValueError, match=reason):
        await decision_runner.assess_once("exit")

    assert "pending → active" in telegram.send_message.await_args.kwargs["text"]
    assert store.pending_bot_status_events() == []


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
