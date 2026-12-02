from time import time
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from telegram.error import TimedOut

from agent.proposals import (
    APPROVAL_TIMEOUT_SECONDS,
    ProposalStore,
)
from agent.telegram import ApprovalHandler, cleanup_proposals
from tests.test_agent import (
    bot as bot,
    callback,
    config as config,
    proposal as proposal,
    store as store,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, TimeoutError("write outcome unknown")])
async def test_finished_proposals_are_reclaimed_without_repeating_an_update(
    config, proposal, store, failure
):
    store.record_assessment(proposal.bot_id, {}, {"action": "UPDATE"})
    store.create(proposal, config.chat_id)
    store.attach_message(proposal, 42)
    api = Mock()
    api.apply.side_effect = failure
    transport = Mock(send_message=AsyncMock(), edit_message_reply_markup=AsyncMock())
    handler = ApprovalHandler(config, store, api)

    await handler.handle(callback(proposal), Mock(bot=transport))
    await cleanup_proposals(transport, store, api, time())

    assert store.recent_status() == []
    assert store.previous_decision(proposal.bot_id) == {"action": "UPDATE"}
    reloaded = ProposalStore(store.path)
    await ApprovalHandler(config, reloaded, api).handle(
        callback(proposal), Mock(bot=transport)
    )
    api.apply.assert_called_once_with(proposal)


@pytest.mark.asyncio
async def test_a_denial_releases_the_bot_for_a_fresh_proposal(config, proposal, store):
    store.create(proposal, config.chat_id)
    store.attach_message(proposal, 42)
    api = Mock()
    transport = Mock(edit_message_reply_markup=AsyncMock())
    await ApprovalHandler(config, store, api).handle(
        callback(proposal, action="deny"), Mock(bot=transport)
    )

    assert store.recent_status() == []
    assert not store.awaiting_response(proposal.bot_id, time())
    fresh = proposal.model_copy(update={"id": uuid4().hex})
    store.create(fresh, config.chat_id)
    store.attach_message(fresh, 43)
    assert store.awaiting_response(fresh.bot_id, time())
    late_click = callback(proposal)
    await ApprovalHandler(config, store, api).handle(late_click, Mock())
    late_click.callback_query.answer.assert_awaited_once_with(
        "This proposal has expired or was already handled.", show_alert=True
    )
    api.apply.assert_not_called()


@pytest.mark.asyncio
async def test_cleanup_keeps_pending_approvals_and_interrupted_writes(
    config, proposal, store
):
    now = time()
    interrupted = proposal.model_copy(
        update={
            "id": uuid4().hex,
            "bot_id": uuid4(),
            "created_at": now - 7200,
            "expires_at": now - 6300,
        }
    )
    store.create(interrupted, config.chat_id)
    store.attach_message(interrupted, 41)
    assert (
        store.decide(
            interrupted.id,
            approve=True,
            chat_id=config.chat_id,
            message_id=41,
            user_id=config.approver_id,
            now=now - 7199,
        )
        == interrupted
    )
    store.create(proposal, config.chat_id)
    store.attach_message(proposal, 42)

    await cleanup_proposals(Mock(), store, Mock(), now)

    assert {row["id"]: row["status"] for row in store.recent_status()} == {
        proposal.id: "pending",
        interrupted.id: "applying",
    }
    assert store.awaiting_response(interrupted.bot_id, now)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["applied", "failed", "superseded", "expired"])
async def test_button_cleanup_retries_have_bounded_proposal_retention(
    config, proposal, store, status
):
    store.create(proposal, config.chat_id)
    store.attach_message(proposal, 42)
    if status in {"applied", "failed"}:
        store.decide(
            proposal.id,
            approve=True,
            chat_id=config.chat_id,
            message_id=42,
            user_id=config.approver_id,
            now=time(),
        )
        store.finish(proposal.id, applied=status == "applied")
    elif status == "superseded":
        store.supersede_pending(proposal.bot_id)
    transport = Mock(edit_message_reply_markup=AsyncMock(side_effect=TimedOut()))

    await cleanup_proposals(transport, store, Mock(), proposal.expires_at)
    assert store.recent_status()[0]["status"] == status

    await cleanup_proposals(
        transport, store, Mock(), proposal.expires_at + APPROVAL_TIMEOUT_SECONDS
    )
    assert store.recent_status() == []
    transport.edit_message_reply_markup.assert_awaited()


@pytest.mark.asyncio
async def test_abandoned_sends_are_reclaimed_after_their_proposal_expires(
    config, proposal, store
):
    store.create(proposal, config.chat_id)
    await cleanup_proposals(Mock(), store, Mock(), proposal.expires_at)
    assert store.recent_status() == []
    assert not store.awaiting_response(proposal.bot_id, proposal.expires_at)


def test_reopening_the_store_prunes_completed_rows_and_preserves_assessments(
    config, proposal, store
):
    store.record_assessment(proposal.bot_id, {}, {"action": "HOLD"})
    store.create(proposal, config.chat_id)
    store.finish(proposal.id, applied=False, error="TimedOut")

    reloaded = ProposalStore(store.path)

    assert reloaded.recent_status() == []
    assert reloaded.previous_decision(proposal.bot_id) == {"action": "HOLD"}
