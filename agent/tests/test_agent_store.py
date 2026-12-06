from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
from sqlite3 import connect
from time import time
from uuid import uuid4

import pytest
from pybinbot import FastestMoversSnapshot

from agent.shared.store import WorkflowStore


@pytest.mark.parametrize("key", ["symbol", "bot_id", "subject_id"])
def test_shared_store_preserves_existing_history(tmp_path, key):
    path = tmp_path / "state.sqlite3"
    subject = "SOLUSDTM" if key == "symbol" else str(uuid4())
    earlier = {"action": "HOLD", "reason": "Wait for confirmed structure"}
    with closing(connect(path)) as db, db:
        db.execute(f"""
            CREATE TABLE assessments (
                id INTEGER PRIMARY KEY,
                {key} TEXT NOT NULL,
                recorded_at REAL NOT NULL,
                evidence TEXT NOT NULL,
                decision TEXT NOT NULL
            )
        """)
        db.execute(
            f"INSERT INTO assessments ({key}, recorded_at, evidence, decision) VALUES (?, ?, ?, ?)",
            (subject, time(), "{}", json.dumps(earlier)),
        )
    store = WorkflowStore(path)
    assert store.previous_decision(subject) == earlier
    reloaded = WorkflowStore(path)
    assert reloaded.previous_decision(subject) == earlier
    reloaded.record_assessment(subject, {}, {"action": "UPDATE"})
    replayed = WorkflowStore(path)
    assert replayed.previous_decision(subject) == {"action": "UPDATE"}


def test_one_store_handles_symbol_bot_history_and_ranking_observations(tmp_path):
    store = WorkflowStore(tmp_path / "state.sqlite3")
    bot_id = uuid4()
    store.record_assessment("SOLUSDTM", {}, {"action": "ENTER"})
    store.record_assessment(bot_id, {}, {"action": "UPDATE"})
    now = datetime.now(UTC)
    snapshot = FastestMoversSnapshot(
        source="kucoin_futures",
        recorded_at=now,
        comparison_at=now - timedelta(hours=1),
        gainers=[],
        losers=[],
    )
    assert store.observe(snapshot) is None
    reloaded = WorkflowStore(store.path)
    assert reloaded.previous_decision("SOLUSDTM") == {"action": "ENTER"}
    assert reloaded.previous_decision(bot_id) == {"action": "UPDATE"}
    assert (
        reloaded.observe(
            snapshot.model_copy(update={"recorded_at": now + timedelta(minutes=15)})
        )
        == snapshot
    )


def test_shared_assessment_retention_removes_expired_history(tmp_path, monkeypatch):
    clock = [time() - 8 * 86400]
    monkeypatch.setattr("agent.shared.store.time", lambda: clock[0])
    store = WorkflowStore(tmp_path / "state.sqlite3")
    store.record_assessment("OLDUSDTM", {}, {"action": "HOLD"})
    clock[0] += 8 * 86400
    store.record_assessment("SOLUSDTM", {}, {"action": "ENTER"})
    assert store.previous_decision("OLDUSDTM") is None
    assert store.previous_decision("SOLUSDTM") == {"action": "ENTER"}


def test_opening_the_store_cleans_expired_history_but_preserves_uncertain_actions(
    tmp_path, monkeypatch
):
    clock = [time() - 8 * 86400]
    monkeypatch.setattr("agent.shared.store.time", lambda: clock[0])
    store = WorkflowStore(tmp_path / "state.sqlite3")
    store.record_assessment("OLDUSDTM", {}, {"action": "HOLD"})
    bot_id = uuid4()
    assert store.claim_panic_command(123, 1, 123, "SOLUSDTM")
    assert store.begin_panic_close(123, 1, bot_id)
    store.finish_panic_command(123, 1, status="uncertain")
    assert store.claim_panic_command(123, 2, 123, "SOLUSDTM")
    store.finish_panic_command(123, 2, status="completed")
    clock[0] += 8 * 86400
    reopened = WorkflowStore(store.path)
    assert reopened.previous_decision("OLDUSDTM") is None
    assert [row["status"] for row in reopened.recent_panic_commands()] == ["uncertain"]
    assert reopened.awaiting_response(bot_id, clock[0])


def test_unknown_schema_version_is_reported_without_discarding_data(tmp_path):
    path = tmp_path / "state.sqlite3"
    with closing(connect(path)) as db, db:
        db.execute("PRAGMA user_version = 99")
        db.execute("CREATE TABLE preserved (message TEXT)")
        db.execute("INSERT INTO preserved VALUES ('keep this')")
    with pytest.raises(RuntimeError, match="schema is newer"):
        WorkflowStore(path)
    with closing(connect(path)) as db:
        assert db.execute("SELECT message FROM preserved").fetchone()[0] == "keep this"


def test_automatic_write_cleanup_preserves_claimed_write_after_deadline(tmp_path):
    store = WorkflowStore(tmp_path / "state.sqlite3")
    now = time()
    bot_id = uuid4()
    for proposal_id in ("claimed", "unclaimed", "settled"):
        store.create(
            {"id": proposal_id, "bot_id": str(bot_id), "expires_at": now + 60},
            123,
        )
    assert store.begin_auto_approval("claimed", chat_id=123, user_id=123, now=now)
    store.finish("settled", applied=True)

    store.cleanup(now + 120)

    assert store.recent_status() == [
        {
            "id": "claimed",
            "bot_id": str(bot_id),
            "status": "applying",
            "expires_at": now + 60,
        }
    ]
    assert store.awaiting_response(bot_id, now + 120)
    assert store.claim_panic_command(123, 1, 123, "SOLUSDTM")
    assert not store.begin_panic_close(123, 1, bot_id)


def test_incompatible_table_shape_is_not_silently_reset(tmp_path):
    path = tmp_path / "state.sqlite3"
    WorkflowStore(path)
    with closing(connect(path)) as db, db:
        db.execute("ALTER TABLE snapshots RENAME COLUMN payload TO incompatible")
    with pytest.raises(RuntimeError, match="Incompatible workflow snapshots schema"):
        WorkflowStore(path)


def test_legacy_command_migration_does_not_guess_local_operation_kind(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    with closing(connect(path)) as db, db:
        db.execute("PRAGMA user_version = 1")
        db.execute(
            "CREATE TABLE panic_commands (chat_id INTEGER, message_id INTEGER, user_id INTEGER, symbol TEXT, bot_id TEXT, status TEXT, recorded_at REAL, error TEXT, PRIMARY KEY(chat_id, message_id))"
        )
        for chat_id in (0, 123):
            db.execute(
                "INSERT INTO panic_commands VALUES (?, 1, 0, 'SOLUSDTM', 'bot', 'uncertain', ?, 'old write')",
                (chat_id, time()),
            )
    store = WorkflowStore(path)
    kinds = {
        row["chat_id"]: row["operation_kind"]
        for row in store.uncertain_panic_commands()
    }
    assert kinds == {0: "legacy_unknown", 123: "panic_close"}
    assert store.awaiting_response("bot", time())
    with closing(connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 2
