from sqlite3 import connect
from time import time

import pytest
from unittest.mock import AsyncMock, Mock

from agent.exit.notifications import cleanup_proposals
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot
from agent.tests.test_agent import config as config
from agent.tests.test_agent import no_service_login as no_service_login
from agent.tests.test_agent import proposal as proposal
from agent.tests.test_agent import store as store


@pytest.mark.asyncio
async def test_listener_retires_legacy_manual_approval_messages(proposal, store):
    payload = proposal.model_dump(mode="json")
    store.create(payload, 123)
    with connect(store.path) as db:
        db.execute(
            "UPDATE proposals SET status = 'pending', message_id = 42 WHERE id = ?",
            (proposal.id,),
        )

    messages = store.disable_pending_approvals()

    assert [(message.proposal_id, message.message_id) for message in messages] == [
        (proposal.id, 42)
    ]
    assert store.recent_status()[0]["status"] == "superseded"

    telegram = Mock(edit_message_reply_markup=AsyncMock())
    await cleanup_proposals(telegram, store, Mock(), time())
    telegram.edit_message_reply_markup.assert_awaited_once_with(
        chat_id=123, message_id=42, reply_markup=None
    )
    assert store.recent_status() == []


def test_auto_approval_claims_are_still_tracked_and_block_conflicting_operations(
    proposal, store
):
    store.create(proposal.model_dump(mode="json"), 123)
    assert store.begin_auto_approval(proposal.id, chat_id=123, user_id=123, now=time())
    assert store.awaiting_response(proposal.bot_id, time())
    store.finish(proposal.id, applied=True)
    assert not store.awaiting_response(proposal.bot_id, time())


def test_reopening_store_prunes_finished_auto_approval_and_preserves_assessments(
    proposal, store
):
    store.record_assessment(proposal.bot_id, {}, {"action": "UPDATE"})
    store.create(proposal.model_dump(mode="json"), 123)
    assert store.begin_auto_approval(proposal.id, chat_id=123, user_id=123, now=time())
    store.finish(proposal.id, applied=True)

    reloaded = WorkflowStore(store.path)

    assert reloaded.recent_status() == []
    assert reloaded.previous_decision(proposal.bot_id) == {"action": "UPDATE"}
