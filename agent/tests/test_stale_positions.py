from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pybinbot import Position

from agent.exit import commands, worker
from agent.shared import decision_runner
from agent.api.exceptions import UnconfirmedWriteError
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot, config as config, store as store
from agent.tests.test_local_exit_commands import api as api, entry_store as entry_store

NOW = datetime(2026, 12, 7, tzinfo=UTC).timestamp()


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    monkeypatch.setattr(commands, "time", lambda: NOW)
    monkeypatch.setattr("agent.shared.store.time", lambda: NOW)


def saved_as_fixed_take_profit(bot, api):
    """The edit that configure_fixed_take_profit makes to the saved bot."""

    def save(_bot, _target):
        bot.trailing = False
        bot.take_profit = 0.1
        return bot

    api.configure_fixed_take_profit.side_effect = save


def aged(bot, api, *, hours=36, price=99.5):
    bot.deal.opening_timestamp = int((NOW - hours * 3600) * 1000)
    bot.deal.opening_price = 100
    api.current_price.return_value = price
    api.break_even_price.return_value = 100.1 if bot.position == Position.long else 99.9


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [Position.long, Position.short])
@pytest.mark.parametrize(
    "hours,profit,eligible",
    [
        (35.999, 0, False),
        (36, 0, True),
        (72, 0, True),
        (36, -1, True),
        (36, -1.001, False),
        (36, 0.999, True),
        (36, 1, False),
    ],
)
async def test_age_and_profit_band_use_opening_time_and_direction(
    bot, api, store, entry_store, config, position, hours, profit, eligible
):
    bot.position = position
    price = 100 + profit * (-1 if position == Position.short else 1)
    aged(bot, api, hours=hours, price=price)
    saved_as_fixed_take_profit(bot, api)
    result = await commands.process_stale_positions(api, store, entry_store, config)
    assert bool(result) == eligible
    assert api.configure_fixed_take_profit.call_count == int(eligible)
    api.panic_close.assert_not_called()
    if eligible:
        assert result[0]["status"] == "take-profit-set"
        api.configure_fixed_take_profit.assert_called_once_with(
            bot, api.break_even_price.return_value
        )
        # The saved take profit is the whole state: it is not set again.
        assert (
            await commands.process_stale_positions(
                api, WorkflowStore(store.path), entry_store, config
            )
            == []
        )
        api.configure_fixed_take_profit.assert_called_once()


@pytest.mark.asyncio
async def test_age_policy_leaves_an_existing_fixed_take_profit_alone(
    bot, api, store, entry_store, config
):
    aged(bot, api)
    bot.trailing = False
    bot.take_profit = 3
    assert await commands.process_stale_positions(api, store, entry_store, config) == []
    api.break_even_price.assert_not_called()
    api.configure_fixed_take_profit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("skip", ["name", "scope", "unknown-open-time", "changed-age"])
async def test_ineligible_or_replaced_positions_are_never_configured(
    bot, api, store, entry_store, config, skip
):
    aged(bot, api)
    scope = None
    if skip == "name":
        bot.name = "other-strategy"
    elif skip == "scope":
        scope = uuid4()
    elif skip == "unknown-open-time":
        bot.deal.opening_timestamp = 0
    else:
        replacement = bot.model_copy(deep=True)
        replacement.deal.opening_timestamp = int(NOW * 1000)
        api.get_bot.return_value = replacement
    assert (
        await commands.process_stale_positions(
            api, store, entry_store, config, bot_id=scope
        )
        == []
    )
    api.configure_fixed_take_profit.assert_not_called()


@pytest.mark.asyncio
async def test_age_policy_keeps_a_take_profit_saved_after_the_bot_list_was_read(
    bot, api, store, entry_store, config
):
    aged(bot, api)
    saved = bot.model_copy(update={"trailing": False, "take_profit": 3})
    api.get_bot.return_value = saved

    assert await commands.process_stale_positions(api, store, entry_store, config) == []
    api.break_even_price.assert_not_called()
    api.configure_fixed_take_profit.assert_not_called()


@pytest.mark.asyncio
async def test_uncertain_age_take_profit_is_locked_without_automatic_retry(
    bot, api, store, entry_store, config
):
    aged(bot, api)
    api.configure_fixed_take_profit.side_effect = UnconfirmedWriteError("Lost response")
    result = await commands.process_stale_positions(api, store, entry_store, config)
    assert result[0]["status"] == "uncertain"
    assert store.awaiting_response(bot.id, NOW)
    retry = await commands.process_stale_positions(
        api, WorkflowStore(store.path), entry_store, config
    )
    assert [row["status"] for row in retry] == ["write-in-progress"]
    api.configure_fixed_take_profit.assert_called_once()


@pytest.mark.asyncio
async def test_schedule_sets_and_notifies_break_even_without_model_or_panic(
    bot, api, store, entry_store, config, monkeypatch, tmp_path
):
    aged(bot, api)
    saved_as_fixed_take_profit(bot, api)
    api.telegram_delivery_enabled.return_value = True
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(decision_runner, "entry_api", lambda _: api)
    monkeypatch.setattr(
        decision_runner,
        "WorkflowStore",
        lambda path: (
            entry_store if path == decision_runner.ENTRY_DATABASE_PATH else store
        ),
    )
    monkeypatch.setattr(worker, "RUNTIME_DIR", tmp_path)
    decide = AsyncMock()
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    telegram = AsyncMock()
    telegram.__aenter__.return_value = telegram
    monkeypatch.setattr(decision_runner, "Bot", lambda _: telegram)

    result = await decision_runner.assess_once("exit")

    assert result[0]["status"] == "take-profit-set"
    assert result[-1]["status"] == "take-profit-managed"
    decide.assert_not_awaited()
    api.panic_close.assert_not_called()
    message = telegram.send_message.await_args.kwargs["text"]
    assert "AUTO-APPROVED" in message and "36h" in message
    assert config.bot_dashboard_url(bot.id) in message
