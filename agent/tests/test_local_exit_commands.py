import asyncio
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pybinbot import BotResponse, Position, Status

from agent.exit import main
from agent.exit import worker
from agent.shared import decision_runner
from agent.exit.commands import panic, process_take_profit_targets, take_profit
from agent.shared.production import ProductionApi, UnconfirmedWriteError
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import (
    bot as bot,
    config as config,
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
    api.panic_close.assert_called_once_with(bot.id, bot.pair)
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
    assert entry_store.begin_auto_approval(
        "entry", chat_id=123, user_id=123, now=time()
    )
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
@pytest.mark.parametrize(
    "position,observed,reached",
    [
        (Position.long, 101, False),
        (Position.long, 102, True),
        (Position.short, 99, False),
        (Position.short, 98, True),
    ],
)
async def test_take_profit_checks_target_in_correct_direction_and_only_closes_once(
    config, bot, api, store, entry_store, position, observed, reached
):
    bot.position = position
    bot.deal.opening_price = 100
    target = 102 if position == Position.long else 98
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    assert result["status"] == "target-armed"
    assert store.recent_panic_commands()[0]["operation_kind"] == "take_profit_config"
    api.configure_fixed_take_profit.assert_called_once_with(bot, target)
    assert WorkflowStore(store.path).take_profit_targets()[0]["status"] == "active"
    api.current_price.return_value = observed
    outcomes = await process_take_profit_targets(api, store, entry_store, config)
    assert outcomes[0]["status"] == (
        "take-profit-closed" if reached else "target-waiting"
    )
    assert api.panic_close.call_count == int(reached)
    if reached:
        assert store.recent_panic_commands()[0]["operation_kind"] == "take_profit_close"
        assert (
            await process_take_profit_targets(
                api, WorkflowStore(store.path), entry_store, config
            )
            == []
        )
        api.panic_close.assert_called_once()


@pytest.mark.asyncio
async def test_target_close_uncertainty_is_persistent_and_not_reissued(
    config, bot, api, store, entry_store
):
    target = bot.deal.opening_price * 1.01
    await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    api.current_price.return_value = target
    api.panic_close.side_effect = TimeoutError()
    result = await process_take_profit_targets(api, store, entry_store, config)
    assert result[0]["status"] == "target-error"
    assert store.take_profit_targets()[0]["status"] == "uncertain"
    again = await process_take_profit_targets(
        api, WorkflowStore(store.path), entry_store, config
    )
    assert again[0]["status"] == "target-needs-inspection"
    api.panic_close.assert_called_once()


@pytest.mark.asyncio
async def test_target_cannot_follow_a_reopened_position(
    config, bot, api, store, entry_store
):
    await take_profit(api, store, entry_store, config, bot_id=bot.id, percent=1)
    bot.deal.opening_timestamp += 1000
    result = await process_take_profit_targets(api, store, entry_store, config)
    assert result[0]["status"] == "target-error"
    api.current_price.assert_not_called()
    api.panic_close.assert_not_called()


@pytest.mark.asyncio
async def test_target_rechecks_price_after_claim_and_does_not_close_a_retracement(
    config, bot, api, store, entry_store
):
    target = bot.deal.opening_price * 1.01
    await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    api.current_price.side_effect = [target, target * 0.99]
    result = await process_take_profit_targets(api, store, entry_store, config)
    assert result[0]["status"] == "target-waiting"
    api.panic_close.assert_not_called()
    assert not store.awaiting_response(bot.id, time())
    assert store.take_profit_targets()[0]["status"] == "active"


@pytest.mark.asyncio
async def test_armed_target_blocks_model_updates_including_prepared_decisions(
    config, bot, api, store, entry_store, proposal
):
    await take_profit(api, store, entry_store, config, bot_id=bot.id, percent=1)
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    assert not store.begin_auto_approval(
        proposal.id, chat_id=config.chat_id, user_id=config.approver_id, now=time()
    )
    result = await worker.submit_decision(config, api, store, Mock(), bot.id, Mock())
    assert result["status"] == "take-profit-managed"
    api.update_deal.assert_not_called()


@pytest.mark.asyncio
async def test_target_execution_does_not_depend_on_telegram_settings(
    config, bot, api, store, entry_store, monkeypatch
):
    target = bot.deal.opening_price * 1.01
    await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    api.current_price.return_value = target
    api.telegram_delivery_enabled.side_effect = RuntimeError("Unavailable")
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(
        decision_runner,
        "WorkflowStore",
        lambda path: (
            entry_store if path == decision_runner.ENTRY_DATABASE_PATH else store
        ),
    )
    result = await decision_runner.assess_once("exit")
    assert result[0]["status"] == "take-profit-closed"
    api.panic_close.assert_called_once()


@pytest.mark.asyncio
async def test_target_configuration_failure_never_arms_a_target(
    config, bot, api, store, entry_store
):
    api.configure_fixed_take_profit.side_effect = UnconfirmedWriteError("Lost response")
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=1
    )
    assert result["status"] == "uncertain"
    assert store.take_profit_targets()[0]["status"] == "uncertain"
    assert store.awaiting_response(bot.id, time())


@pytest.mark.asyncio
async def test_lost_take_profit_activation_stays_locked_after_grace_and_blocks_replacement(
    config, bot, store, entry_store, monkeypatch
):
    from agent.exit.worker import reconcile_uncertain_exits
    from agent.shared.production import UNCONFIRMED_WRITE_GRACE_SECONDS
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
    original = store.take_profit_targets()[0]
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
    assert reopened.take_profit_targets()[0] == original
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_called_once()
    refused_close = await panic(api, reopened, entry_store, config, bot_id=bot.id)
    assert refused_close["status"] == "write-in-progress"
    api.client.deactivate_bot.assert_not_called()

    # Explicit operator release is the only way to authorize replacement when
    # the two-stage configuration outcome cannot be independently confirmed.
    assert reopened.release_uncertain(str(bot.id)) == 2
    api.client.activate_bot.side_effect = None
    api.client.activate_bot.return_value = BotResponse(message="Updated")
    new_saved = saved.model_copy(update={"take_profit": 2})
    api.client.get_bot.side_effect = [saved, saved, new_saved, new_saved]
    final = await take_profit(
        api, reopened, entry_store, config, bot_id=bot.id, percent=2
    )
    assert final["status"] == "target-armed"
    assert reopened.take_profit_targets()[0]["status"] == "active"


@pytest.mark.asyncio
async def test_uncertain_legacy_target_with_already_failed_command_cannot_be_overwritten(
    config, bot, api, store, entry_store
):
    payload = {"symbol": bot.pair, "target_price": bot.deal.opening_price * 1.01}
    store.save_take_profit_target(bot.id, payload)
    store.set_take_profit_status(bot.id, "uncertain", 999)
    assert not store.awaiting_response(bot.id, time())
    # Old reconciliation may already have removed the command's lock. The
    # unresolved target itself must still require inspection and release.
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=2
    )
    assert result["status"] == "write-in-progress"
    with pytest.raises(ValueError, match="explicitly released"):
        store.save_take_profit_target(bot.id, {**payload, "target_price": 200})
    assert store.take_profit_targets()[0]["payload"] == payload
    api.configure_fixed_take_profit.assert_not_called()


@pytest.mark.asyncio
async def test_cancelled_local_panic_settles_its_claim(
    config, bot, api, store, entry_store
):
    def slow_close(*_args):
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
    payload = api.client.edit_bot.call_args.args[1]
    assert payload["trailing"] is False and payload["take_profit"] == 1
    assert payload["stop_loss"] == bot.stop_loss
    assert payload["fiat_order_size"] == bot.fiat_order_size
    api.client.activate_bot.assert_called_once_with(str(bot.id))


@pytest.mark.parametrize("position", [Position.long, Position.short])
def test_break_even_covers_incurred_cost_and_taker_close(bot, position):
    bot.position = position
    bot.deal.opening_price = 100
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.kucoin_futures = Mock()
    api.client.get_futures_position.return_value = SimpleNamespace(
        current_qty=2 if position == Position.long else -2,
        avg_entry_price=100,
        realised_pnl=-0.012,
    )
    api.kucoin_futures.get_symbol_info.return_value = SimpleNamespace(
        multiplier=10, taker_fee_rate=0.0006, tick_size=0.01
    )
    assert api.break_even_price(bot) == (100.07 if position == Position.long else 99.93)


@pytest.mark.parametrize("command", ["listen", "start"])
def test_removed_listener_commands_are_rejected(monkeypatch, command):
    monkeypatch.setattr("sys.argv", ["exit", command])
    with pytest.raises(SystemExit) as result:
        main.main()
    assert result.value.code == 2
