import argparse
import asyncio
import threading
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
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
    # Only the two fields that change are sent; the stop and sizing stay as saved.
    assert api.client.edit_bot.call_args.args == (bot.id,)
    assert api.client.edit_bot.call_args.kwargs == {
        "trailing": False,
        "take_profit": 1,
    }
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


async def armed(config, bot, api, store, entry_store, target=110):
    bot.position = Position.long
    bot.deal.opening_price = 100
    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, target_price=target
    )
    assert result["status"] == "target-armed"
    return store.take_profit_targets()[0]["payload"]


@pytest.mark.asyncio
async def test_a_target_cancelled_during_the_check_is_not_closed(
    config, bot, api, store, entry_store
):
    """Cancelling while the runner waits on a read must stop the close."""
    await armed(config, bot, api, store, entry_store)

    def cancelled_while_reading(_symbol):
        store.set_take_profit_status(bot.id, "cancelled")
        return 111

    api.current_price.side_effect = cancelled_while_reading

    outcomes = await process_take_profit_targets(api, store, entry_store, config)

    assert outcomes[0]["status"] == "target-changed"
    api.panic_close.assert_not_called()
    # The cancellation stands; it was not overwritten with `closing`.
    assert store.take_profit_targets() == []
    # And the claimed close was released, so nothing is left blocking the bot.
    assert not store.awaiting_response(bot.id, time())
    assert store.recent_panic_commands()[0]["status"] == "finished"


@pytest.mark.asyncio
async def test_a_target_replaced_during_the_check_does_not_close_on_the_old_price(
    config, bot, api, store, entry_store
):
    payload = await armed(config, bot, api, store, entry_store, target=110)

    def replaced_while_reading(_symbol):
        # The operator moves the target up to 130 while the check is running.
        store.save_take_profit_target(bot.id, {**payload, "target_price": 130})
        store.set_take_profit_status(bot.id, "active")
        return 111

    api.current_price.side_effect = replaced_while_reading

    outcomes = await process_take_profit_targets(api, store, entry_store, config)

    assert outcomes[0]["status"] == "target-changed"
    api.panic_close.assert_not_called()
    current = store.take_profit_targets()[0]
    assert current["status"] == "active"
    assert current["payload"]["target_price"] == 130
    assert not store.awaiting_response(bot.id, time())


@pytest.mark.asyncio
async def test_an_unchanged_target_still_closes_when_reached(
    config, bot, api, store, entry_store
):
    await armed(config, bot, api, store, entry_store)
    api.current_price.return_value = 111

    outcomes = await process_take_profit_targets(api, store, entry_store, config)

    assert outcomes[0]["status"] == "take-profit-closed"
    api.panic_close.assert_called_once()


@pytest.mark.parametrize("status", ["cancelled", "configuring", "uncertain", "closing"])
def test_only_an_active_unchanged_target_can_begin_a_close(store, status):
    bot_id = uuid4()
    payload = {"symbol": "SOLUSDTM", "position": "long", "target_price": 110.0}
    store.save_take_profit_target(bot_id, payload)
    store.set_take_profit_status(bot_id, status)

    assert store.begin_take_profit_close(bot_id, payload, 1) is False
    assert store.take_profit_targets() == (
        []
        if status == "cancelled"
        else [
            {
                "bot_id": str(bot_id),
                "payload": payload,
                "status": status,
                "command_id": None,
            }
        ]
    )


def test_a_close_begins_exactly_once_and_only_for_the_same_payload(store):
    bot_id = uuid4()
    payload = {"symbol": "SOLUSDTM", "position": "long", "target_price": 110.0}
    store.save_take_profit_target(bot_id, payload)
    store.set_take_profit_status(bot_id, "active")

    assert not store.begin_take_profit_close(
        bot_id, {**payload, "target_price": 111}, 5
    )
    assert store.begin_take_profit_close(bot_id, payload, 5)
    assert not store.begin_take_profit_close(bot_id, payload, 6)
    row = store.take_profit_targets()[0]
    assert row["status"] == "closing" and row["command_id"] == 5


@pytest.fixture
def scheduling(monkeypatch, api, store, entry_store):
    """run_command with the schedule not running, recording how it is started."""
    started = Mock()
    monkeypatch.setattr(main, "ProductionApi", lambda _: api)
    monkeypatch.setattr(
        main,
        "WorkflowStore",
        lambda path=None: entry_store if path == main.ENTRY_DATABASE_PATH else store,
    )
    monkeypatch.setattr(main, "schedule_status", lambda _: {"scheduled": False})
    monkeypatch.setattr(main, "start_schedule", started)
    api.telegram_delivery_enabled.return_value = False
    return started


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["bot_id", "symbol"])
async def test_take_profit_starts_the_schedule_for_the_requested_scope_only(
    config, bot, monkeypatch, scheduling, by
):
    monkeypatch.setattr(
        main,
        "take_profit",
        AsyncMock(
            return_value={
                "status": "target-waiting",
                "symbol": bot.pair,
                "dashboard_url": "https://example.test/bot",
            }
        ),
    )
    args = argparse.Namespace(
        command="take-profit",
        cancel=False,
        bot_id=bot.id if by == "bot_id" else None,
        symbol=bot.pair if by == "symbol" else None,
        price=None,
        percent=5.0,
        break_even=False,
    )

    await main.run_command(config, args)

    scheduling.assert_called_once_with(
        "exit",
        symbol=args.symbol,
        bot_id=args.bot_id,
    )


@pytest.mark.asyncio
async def test_a_check_cancelled_during_the_price_recheck_releases_its_claim(
    config, bot, api, store, entry_store
):
    """A stopped schedule or the run limit must not leave the close `applying`."""
    await armed(config, bot, api, store, entry_store)
    reads = []
    rechecking = threading.Event()

    def price(_symbol):
        reads.append(1)
        if len(reads) == 1:
            return 111
        rechecking.set()
        sleep(0.5)  # the second read, which the cancellation interrupts
        return 111

    api.current_price.side_effect = price
    task = asyncio.create_task(
        process_take_profit_targets(api, store, entry_store, config)
    )
    while not rechecking.is_set():
        await asyncio.sleep(0.01)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    api.panic_close.assert_not_called()
    command = store.recent_panic_commands()[0]
    assert command["status"] == "failed"
    assert command["error"] == "price-recheck-cancelled"
    assert not store.awaiting_response(bot.id, time())
    # The target is still armed, and the next check can close normally.
    api.current_price.side_effect = None
    api.current_price.return_value = 111
    outcomes = await process_take_profit_targets(api, store, entry_store, config)
    assert outcomes[0]["status"] == "take-profit-closed"
    api.panic_close.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["symbol", "bot_id"])
async def test_armed_targets_are_checked_whatever_the_schedule_scope(
    config, bot, api, store, entry_store, monkeypatch, scope
):
    """A schedule filtered to other bots must not strand an armed target."""
    await armed(config, bot, api, store, entry_store)
    api.current_price.return_value = 111
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(
        decision_runner,
        "WorkflowStore",
        lambda path: (
            entry_store if path == decision_runner.ENTRY_DATABASE_PATH else store
        ),
    )
    other = {"symbol": "OTHERUSDTM"} if scope == "symbol" else {"bot_id": uuid4()}

    results = await decision_runner.assess_once("exit", **other)

    assert any(row["status"] == "take-profit-closed" for row in results)
    api.panic_close.assert_called_once()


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
async def test_a_percentage_target_is_exact_and_reached_by_a_quote_on_it(
    config, bot, api, store, entry_store, position, opening, percent, expected
):
    bot.position = position
    bot.deal.opening_price = opening

    result = await take_profit(
        api, store, entry_store, config, bot_id=bot.id, percent=percent
    )

    assert result["target_price"] == expected
    api.current_price.return_value = expected  # a quote exactly on the target
    outcomes = await process_take_profit_targets(api, store, entry_store, config)
    assert outcomes[0]["status"] == "take-profit-closed"
