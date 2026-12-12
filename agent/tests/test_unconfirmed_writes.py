"""A write production may have applied keeps its lock until the outcome is known."""

from time import time
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import BotResponse, Status
from requests import Timeout

from agent.entry.worker import auto_approve_entry, reconcile_uncertain_entries
from agent.exit.worker import reconcile_uncertain_exits
from agent.api.constants import UNCONFIRMED_WRITE_GRACE_SECONDS
from agent.api.exceptions import (
    ProductionApiError,
    UnconfirmedWriteError,
)
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
    production,
    proposal as proposal,
    store as store,
)
from agent.tests.test_entry_approvals import (
    entry_api as entry_api,
    entry_proposal as entry_proposal,
)

DECIDED_AT = 1_000_000.0


def claim(store, proposal_id, payload):
    store.create(payload, 123)
    assert store.begin_auto_approval(
        proposal_id, chat_id=123, user_id=123, now=DECIDED_AT
    )


def claim_exit(store, proposal):
    claim(store, proposal.id, proposal.model_dump(mode="json"))


def unconfirmed():
    return UnconfirmedWriteError("Update deal is unconfirmed: ProductionApiError")


def test_lost_edit_response_is_unconfirmed_but_an_explicit_rejection_is_not(
    config, bot, proposal
):
    write = {
        "bot_id": bot.id,
        "symbol": bot.pair,
        "before": proposal.before.model_dump(),
        "after": proposal.after.model_dump(),
        "expires_at": proposal.expires_at,
    }
    api = production(config, [bot])
    api.client.edit_bot.side_effect = Timeout()
    with pytest.raises(UnconfirmedWriteError, match="Bot edit is unconfirmed"):
        api.update_deal(**write)

    api = production(config, [bot])
    api.client.edit_bot.return_value = BotResponse(error=1, message="rejected")
    with pytest.raises(ProductionApiError) as rejected:
        api.update_deal(**write)
    assert not isinstance(rejected.value, UnconfirmedWriteError)
    api.client.activate_bot.assert_not_called()


def test_lost_creation_response_is_unconfirmed_but_an_explicit_rejection_is_not(
    entry_api, entry_proposal
):
    entry_api.client.create_bot.side_effect = Timeout()
    with pytest.raises(UnconfirmedWriteError, match="Bot creation is unconfirmed"):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )

    entry_api.client.create_bot.side_effect = None
    entry_api.client.create_bot.return_value = BotResponse(error=1, message="no")
    with pytest.raises(ProductionApiError) as rejected:
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )
    assert not isinstance(rejected.value, UnconfirmedWriteError)


def test_unconfirmed_update_blocks_further_updates_and_panic_close(store, proposal):
    claim_exit(store, proposal)

    assert store.finish_failed_write(proposal.id, unconfirmed())

    assert store.awaiting_response(proposal.bot_id, time())
    other = proposal.model_copy(update={"id": "other-proposal"})
    store.create(other.model_dump(mode="json"), 123)
    assert not store.begin_auto_approval(
        other.id, chat_id=123, user_id=123, now=DECIDED_AT
    )
    assert store.claim_panic_command(123, 1, 123, proposal.symbol)
    assert not store.begin_panic_close(123, 1, proposal.bot_id)


def test_definite_failure_releases_the_lock(store, proposal):
    claim_exit(store, proposal)

    assert not store.finish_failed_write(proposal.id, ValueError("rejected"))

    assert not store.awaiting_response(proposal.bot_id, time())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shown,elapsed,expected",
    [
        ("after", 0, "applied"),
        ("other", 0, "superseded"),
        ("closed", 0, "failed"),
        ("before", UNCONFIRMED_WRITE_GRACE_SECONDS, "failed"),
        ("before", UNCONFIRMED_WRITE_GRACE_SECONDS - 1, "uncertain"),
    ],
)
async def test_unconfirmed_update_is_released_only_once_production_shows_the_outcome(
    store, bot, proposal, shown, elapsed, expected
):
    claim_exit(store, proposal)
    store.finish_failed_write(proposal.id, unconfirmed())
    current = {
        "after": bot.model_copy(update=proposal.after.model_dump()),
        "before": bot,
        "other": bot.model_copy(update={"stop_loss": 9}),
        "closed": bot.model_copy(update={"status": Status.completed}),
    }[shown]
    api = Mock(get_bot=Mock(return_value=current), log=Mock())

    await reconcile_uncertain_exits(api, store, DECIDED_AT + elapsed)

    assert store.recent_status()[0]["status"] == expected
    assert store.awaiting_response(proposal.bot_id, time()) == (expected == "uncertain")


@pytest.mark.asyncio
async def test_unreadable_production_keeps_the_lock(store, proposal):
    claim_exit(store, proposal)
    store.finish_failed_write(proposal.id, unconfirmed())
    api = Mock(get_bot=Mock(side_effect=ProductionApiError("down")), log=Mock())

    await reconcile_uncertain_exits(
        api, store, DECIDED_AT + 10 * UNCONFIRMED_WRITE_GRACE_SECONDS
    )

    assert store.awaiting_response(proposal.bot_id, time())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,qty,elapsed,expected",
    [
        (Status.completed, 0, 0, "completed"),
        (Status.active, 1, UNCONFIRMED_WRITE_GRACE_SECONDS, "failed"),
        (Status.active, 1, 0, "uncertain"),
    ],
)
async def test_unconfirmed_panic_close_is_released_once_production_shows_it(
    store, bot, monkeypatch, status, qty, elapsed, expected
):
    monkeypatch.setattr("agent.shared.store.time", lambda: DECIDED_AT)
    assert store.claim_panic_command(123, 7, 123, bot.pair)
    assert store.begin_panic_close(123, 7, bot.id)
    store.finish_panic_command(123, 7, status="uncertain", error="Timeout")
    shown = bot.model_copy(update={"status": status})
    shown.deal.current_position_qty = qty
    api = Mock(get_bot=Mock(return_value=shown), log=Mock())

    await reconcile_uncertain_exits(api, store, DECIDED_AT + elapsed)

    assert store.recent_panic_commands()[0]["status"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pinned,status,elapsed,expected",
    [
        (True, Status.active, 0, "applied"),
        (True, Status.pending, 0, "applied"),
        (False, Status.active, 0, "applied"),
        (True, Status.inactive, 0, "uncertain"),
        (True, Status.inactive, UNCONFIRMED_WRITE_GRACE_SECONDS, "failed"),
        (False, None, UNCONFIRMED_WRITE_GRACE_SECONDS - 1, "uncertain"),
        (False, None, UNCONFIRMED_WRITE_GRACE_SECONDS, "failed"),
    ],
)
async def test_unconfirmed_entry_is_released_once_production_shows_the_outcome(
    store, bot, entry_proposal, pinned, status, elapsed, expected
):
    claim(
        store,
        entry_proposal.id,
        {**entry_proposal.model_dump(mode="json"), "bot_id": entry_proposal.symbol},
    )
    created = bot.model_copy(
        update={"name": "agent", "status": status, "created_at": DECIDED_AT * 1000}
    )
    if pinned:
        store.pin_created_entry(entry_proposal.id, created.id)
    store.finish_failed_write(entry_proposal.id, unconfirmed())
    api = Mock(log=Mock())
    api.client.get_bots.return_value = [] if status is None else [created]

    await reconcile_uncertain_entries(api, store, DECIDED_AT + elapsed)

    assert store.recent_status()[0]["status"] == expected
    assert store.awaiting_response(entry_proposal.symbol, time()) == (
        expected == "uncertain"
    )


@pytest.mark.asyncio
async def test_lost_activation_response_keeps_the_symbol_locked(
    config, entry_api, entry_proposal, store
):
    entry_api.client.activate_bot.side_effect = Timeout()
    entry_api.log = Mock()
    telegram = Mock(send_message=AsyncMock())

    status = await auto_approve_entry(
        config, entry_api, store, telegram, entry_proposal, {}
    )

    assert status == "auto-approval-failed"
    assert store.recent_status()[0]["status"] == "uncertain"
    assert store.awaiting_response(entry_proposal.symbol, time())
    assert "stays locked" in telegram.send_message.call_args.kwargs["text"]


def test_operator_release_frees_a_bot_after_inspection(store, proposal):
    claim_exit(store, proposal)
    store.finish_failed_write(proposal.id, unconfirmed())

    assert store.release_uncertain(str(proposal.bot_id)) == 1

    assert not store.awaiting_response(proposal.bot_id, time())
