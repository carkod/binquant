from time import time


from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot
from agent.tests.test_agent import config as config
from agent.tests.test_agent import no_service_login as no_service_login
from agent.tests.test_agent import proposal as proposal
from agent.tests.test_agent import store as store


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
