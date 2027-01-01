import asyncio
from argparse import Namespace
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    BotResponse,
    ExchangeId,
    Position,
    Status,
)

from agent.exit import main
from agent.exit import worker
from agent.exit.commands import panic, take_profit
from agent.api.exceptions import UnconfirmedWriteError
from agent.api.production import ProductionApi
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
    store as store,
    proposal as proposal,
)


@pytest.fixture
def entry_store(tmp_path):
    return WorkflowStore(tmp_path / "entry.sqlite3")


@pytest.fixture
def api(bot):
    client = Mock()
    client.get_bot.return_value = bot
    client.active_futures_bots.return_value = [bot]
    closed = bot.model_copy(deep=True, update={"status": Status.completed})
    closed.deal.current_position_qty = 0
    client.panic_close.return_value = closed
    return client


@pytest.mark.asyncio
async def test_local_panic_pins_newest_bot_and_replayed_request_cannot_close_again(
    config, bot, api, store, entry_store
):
    older = bot.model_copy(update={"id": uuid4(), "created_at": 1})
    api.active_futures_bots.return_value = [older, bot]
    result = await panic(
        api, store, entry_store, config, symbol=bot.pair.lower(), request_id=123
    )
    assert result["status"] == "closed" and result["bot_id"] == str(bot.id)
    assert store.recent_panic_commands()[0]["operation_kind"] == "panic_close"
    api.panic_close.assert_called_once_with(bot.id, bot.pair, check=None)
    assert (
        await panic(api, store, entry_store, config, symbol=bot.pair, request_id=123)
    )["status"] == "already-handled"
    api.panic_close.assert_called_once()


@pytest.mark.asyncio
async def test_local_panic_blocks_while_entry_is_applying(
    config, bot, api, store, entry_store
):
    entry_store.create(
        {"id": "entry", "bot_id": bot.pair, "expires_at": time() + 60}, 123
    )
    assert entry_store.claim_proposal("entry", chat_id=123, now=time())
    result = await panic(api, store, entry_store, config, bot_id=bot.id)
    assert result["status"] == "write-in-progress"
    api.panic_close.assert_not_called()


@pytest.mark.asyncio
async def test_failed_local_close_remains_locked_and_is_never_retried(
    config, bot, api, store, entry_store
):
    api.panic_close.side_effect = TimeoutError()
    result = await panic(api, store, entry_store, config, bot_id=bot.id)
    assert result["status"] == "uncertain"
    assert store.awaiting_response(bot.id, time())
    again = await panic(
        api, WorkflowStore(store.path), entry_store, config, bot_id=bot.id
    )
    assert again["status"] == "write-in-progress"
    api.panic_close.assert_called_once()


@pytest.mark.asyncio
async def test_a_fixed_take_profit_blocks_model_updates_including_prepared_decisions(
    config, bot, api, store
):
    bot.trailing = False
    bot.take_profit = 1
    result = await worker.submit_decision(config, api, store, Mock(), bot.id, Mock())
    assert result["status"] == "take-profit-managed"
    api.update_deal.assert_not_called()


@pytest.mark.asyncio
async def test_a_lost_take_profit_configuration_stays_locked(
    config, bot, api, store, entry_store
):
    api.configure_fixed_take_profit.side_effect = UnconfirmedWriteError("Lost response")
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=1
    )
    assert result["status"] == "uncertain"
    assert store.awaiting_response(bot.id, time())


@pytest.mark.asyncio
async def test_lost_take_profit_activation_stays_locked_after_grace_and_blocks_replacement(
    config, bot, store, entry_store, monkeypatch
):
    from agent.exit.worker import reconcile_uncertain_exits
    from agent.api.constants import UNCONFIRMED_WRITE_GRACE_SECONDS
    from requests import Timeout

    clock = [time()]
    monkeypatch.setattr("agent.shared.store.time", lambda: clock[0])
    monkeypatch.setattr("agent.exit.commands.time", lambda: clock[0])
    saved = bot.model_copy(update={"trailing": False, "take_profit": 1})
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.client.get_bot.side_effect = [bot, bot, saved]
    api.client.edit_bot.return_value = BotResponse(message="Saved")
    api.client.activate_bot.side_effect = Timeout()
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=1
    )
    assert result["status"] == "uncertain"
    assert store.recent_panic_commands()[0]["operation_kind"] == "take_profit_config"
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_called_once()

    # The bot looks active with the edited settings, but that does not prove
    # activation reached the exchange. Neither time nor a restart proves it.
    api.client.get_bot.side_effect = None
    api.client.get_bot.return_value = saved
    clock[0] += UNCONFIRMED_WRITE_GRACE_SECONDS * 2
    reopened = WorkflowStore(store.path)
    await reconcile_uncertain_exits(api, reopened, clock[0])
    assert reopened.awaiting_response(bot.id, clock[0])
    assert reopened.recent_panic_commands()[0]["status"] == "uncertain"
    api.client.get_bot.assert_called_with(str(bot.id))

    again = await take_profit(
        api, reopened, entry_store, config, bot_id=bot.id, percent=2
    )
    assert again["status"] == "write-in-progress"
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_called_once()
    refused_close = await panic(api, reopened, entry_store, config, bot_id=bot.id)
    assert refused_close["status"] == "write-in-progress"
    api.client.deactivate_bot.assert_not_called()

    # Explicit operator release is the only way to authorize replacement when
    # the two-stage configuration outcome cannot be independently confirmed.
    assert reopened.release_uncertain(str(bot.id)) == 1
    api.client.activate_bot.side_effect = None
    api.client.activate_bot.return_value = BotResponse(message="Updated")
    new_saved = saved.model_copy(update={"take_profit": 2})
    api.client.get_bot.side_effect = [saved, saved, new_saved, new_saved]
    final = await take_profit(
        api, reopened, entry_store, config, bot_id=bot.id, percent=2
    )
    assert final["status"] == "take-profit-set"


@pytest.mark.asyncio
async def test_cancelled_local_panic_settles_its_claim(
    config, bot, api, store, entry_store
):
    def slow_close(*_args, **_kwargs):
        sleep(0.05)
        return bot

    api.panic_close.side_effect = slow_close
    task = asyncio.create_task(panic(api, store, entry_store, config, bot_id=bot.id))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.recent_panic_commands()[0]["status"] == "completed"
    assert not store.awaiting_response(bot.id, time())


def test_configure_fixed_target_disables_trailing_and_preserves_stop_and_sizing(bot):
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    target = bot.deal.opening_price * 1.01
    saved = bot.model_copy(update={"trailing": False, "take_profit": 1})
    api.client.get_bot.side_effect = [bot, saved, saved]
    api.client.edit_bot.return_value = BotResponse(message="Saved")
    api.client.activate_bot.return_value = BotResponse(message="Updated")
    assert api.configure_fixed_take_profit(bot, target) == saved
    # Only the two fields that change are sent; the stop and sizing stay as saved.
    assert api.client.edit_bot.call_args.args == (bot.id,)
    assert api.client.edit_bot.call_args.kwargs == {
        "trailing": False,
        "take_profit": 1,
    }
    api.client.activate_bot.assert_called_once_with(str(bot.id))


@pytest.mark.parametrize(
    "position,opening,target,expected",
    [
        # A fee-adjusted target of 0.124% must not be saved as 0.12%: binbot
        # places the order from the percentage, below the fees it must cover.
        (Position.long, 100, 100.124, 0.13),
        (Position.short, 100, 99.876, 0.13),
        # An exact percentage stays exact rather than rounding up a float error.
        (Position.long, 100, 110, 10),
    ],
)
def test_fixed_take_profit_percentage_rounds_away_from_the_entry(
    bot, position, opening, target, expected
):
    bot.position = position
    bot.deal.opening_price = opening
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    saved = bot.model_copy(update={"trailing": False, "take_profit": expected})
    api.client.get_bot.side_effect = [bot, saved, saved]
    api.client.edit_bot.return_value = BotResponse(message="Saved")
    api.client.activate_bot.return_value = BotResponse(message="Updated")

    api.configure_fixed_take_profit(bot, target)

    assert api.client.edit_bot.call_args.kwargs["take_profit"] == expected


def test_a_take_profit_at_the_entry_is_rejected_before_any_write(bot):
    """Zero disables the take profit in binbot while trailing is turned off."""
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.client.get_bot.return_value = bot

    with pytest.raises(ValueError, match="beyond the entry"):
        api.configure_fixed_take_profit(bot, bot.deal.opening_price)

    api.client.edit_bot.assert_not_called()


@pytest.mark.asyncio
async def test_a_zero_percent_take_profit_is_rejected(
    config, bot, api, store, entry_store
):
    with pytest.raises(ValueError, match="above 0"):
        await take_profit(api, store, entry_store, config, bot_id=bot.id, percent=0)

    api.configure_fixed_take_profit.assert_not_called()


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_break_even_covers_incurred_cost_and_taker_close(bot, position):
    bot.position = position
    bot.deal.opening_price = 100
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.futures_market = Mock()
    api.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=2 if position == Position.long else -2,
        avg_entry_price=100,
        realised_pnl=-0.012,
    )
    api.futures_market.get_contract_spec.return_value = SimpleNamespace(
        multiplier=10, taker_fee_rate=0.0006, tick_size=0.01
    )
    assert api.break_even_price(bot, api.client.get_futures_position.return_value) == (
        100.07 if position == Position.long else 99.93
    )


@pytest.mark.parametrize("command", ["listen", "start"])
def test_removed_listener_commands_are_rejected(monkeypatch, command):
    monkeypatch.setattr("sys.argv", ["exit", command])
    with pytest.raises(SystemExit) as result:
        main.main()
    assert result.value.code == 2


async def armed(config, bot, api, store, entry_store, target=110):
    bot.position = Position.long
    bot.deal.opening_price = 100
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    assert result["status"] == "target-armed"
    return store.take_profit_targets()[0]["payload"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "position,opening,percent,expected",
    [
        (Position.long, 100, 10, 110.0),
        (Position.short, 100, 10, 90.0),
        # 0.14 * 1.05 is 0.14700000000000002 as a float.
        (Position.long, 0.14, 5, 0.147),
        (Position.short, 0.14, 5, 0.133),
    ],
)
async def test_a_percentage_take_profit_price_is_exact(
    config, bot, api, store, entry_store, position, opening, percent, expected
):
    bot.position = position
    bot.deal.opening_price = opening

    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=percent
    )

    assert result["target_price"] == expected
    assert result["status"] == "take-profit-set"


@pytest.mark.parametrize(
    "command,price,percent",
    [("panic", None, None), ("take-profit", 110, None), ("take-profit", None, 10)],
)
@pytest.mark.usefixtures("no_service_login")
@pytest.mark.asyncio
async def test_hyperliquid_bot_commands_need_no_local_wallet(
    config, bot, store, monkeypatch, command, price, percent
):
    bot.exchange_id = ExchangeId.HYPERLIQUID
    bot.fiat = "USDC"
    bot.pair = "XBTUSDCM"
    assert not config.hyperliquid_wallet
    saved = bot.model_copy(update={"trailing": False, "take_profit": 10})
    closed = bot.model_copy(deep=True, update={"status": Status.completed})
    closed.deal.current_position_qty = 0
    client = Mock()
    client.get_autotrade_settings.return_value = AutotradeSettingsSchema(
        exchange_id=ExchangeId.HYPERLIQUID, fiat="USDC", telegram_signals=False
    )
    client.get_bot.side_effect = (
        [bot, bot, closed] if command == "panic" else [bot, bot, saved, saved]
    )
    client.deactivate_bot.return_value = BotResponse(message="Closed")
    client.edit_bot.return_value = BotResponse(message="Saved")
    client.activate_bot.return_value = BotResponse(message="Activated")
    for name in (
        "get_autotrade_settings",
        "get_bot",
        "deactivate_bot",
        "edit_bot",
        "activate_bot",
        "submit_bot_event_logs",
    ):
        monkeypatch.setattr(
            f"agent.api.bounded_binbot_api.BoundedBinbotApi.{name}",
            getattr(client, name),
            raising=False,
        )
    monkeypatch.setattr(main, "WorkflowStore", lambda *_: store)

    await main.run_command(
        config,
        Namespace(
            command=command,
            bot_id=bot.id,
            symbol=None,
            request_id=None,
            price=price,
            percent=percent,
            break_even=False,
        ),
    )

    if command == "panic":
        client.deactivate_bot.assert_called_once()
    else:
        client.activate_bot.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,fails", [("closed", False), ("rejected", True), ("uncertain", True)]
)
async def test_panic_exit_code_shows_that_the_bot_was_not_closed(
    config, store, monkeypatch, status, fails
):
    result = {"status": status, "symbol": "XBTUSDTM", "dashboard_url": "https://x"}
    monkeypatch.setattr(main, "panic", AsyncMock(return_value=result))
    monkeypatch.setattr(main, "WorkflowStore", lambda *_: store)
    api = Mock()
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(main, "exchange_api", lambda *_args, **_kwargs: api)
    command = main.run_command(
        config,
        Namespace(command="panic", bot_id=None, symbol="XBTUSDTM", request_id=None),
    )

    if fails:
        with pytest.raises(SystemExit) as stopped:
            await command
        assert stopped.value.code == 1
    else:
        await command
