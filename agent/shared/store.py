"""Ephemeral SQLite state for entry observations, decisions and automatic writes.

Only database transitions live here. Workflow code validates decision payloads
and owns Telegram delivery and production execution.
"""

import json
from contextlib import closing
from pathlib import Path
from sqlite3 import connect
from time import time
from typing import Literal
from uuid import UUID

from pybinbot import FastestMoversSnapshot

from agent.shared.config import DATABASE_PATH
from agent.shared.production import UnconfirmedWriteError

ExitOperationKind = Literal["panic_close", "take_profit_close", "take_profit_config"]


class WorkflowStore:
    def __init__(self, path: Path = DATABASE_PATH) -> None:
        self.path = path
        with closing(connect(self.path)) as db, db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1, 2):
                raise RuntimeError(
                    "Workflow database schema is newer than this agent; update the agent before opening it"
                )
            db.execute("""
                CREATE TABLE IF NOT EXISTS proposals (
                    id TEXT PRIMARY KEY,
                    bot_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    chat_id INTEGER NOT NULL,
                    decided_by INTEGER,
                    decided_at REAL,
                    error TEXT
                )
            """)
            db.execute(
                "CREATE INDEX IF NOT EXISTS ix_proposals_status_expiry ON proposals(status, expires_at)"
            )
            db.execute("""
                CREATE TABLE IF NOT EXISTS assessments (
                    id INTEGER PRIMARY KEY,
                    subject_id TEXT NOT NULL,
                    recorded_at REAL NOT NULL,
                    evidence TEXT NOT NULL,
                    decision TEXT NOT NULL
                )
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(assessments)")}
            # Preserve both older schemas without rewriting local history.
            self.assessment_key = next(
                (key for key in ("subject_id", "bot_id", "symbol") if key in columns),
                None,
            )
            if self.assessment_key is None:
                raise RuntimeError(
                    "Incompatible workflow assessment schema; preserve the database and inspect it before resetting"
                )
            db.execute("""
                CREATE TABLE IF NOT EXISTS snapshots (
                    recorded_at REAL PRIMARY KEY,
                    payload TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS take_profit_targets (
                    bot_id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    command_id INTEGER,
                    updated_at REAL NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS panic_commands (
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    bot_id TEXT,
                    status TEXT NOT NULL,
                    recorded_at REAL NOT NULL,
                    error TEXT,
                    operation_kind TEXT NOT NULL DEFAULT 'legacy_unknown',
                    PRIMARY KEY (chat_id, message_id)
                )
            """)
            command_columns = {
                row[1] for row in db.execute("PRAGMA table_info(panic_commands)")
            }
            if "operation_kind" not in command_columns:
                db.execute(
                    "ALTER TABLE panic_commands ADD COLUMN operation_kind TEXT NOT NULL DEFAULT 'legacy_unknown'"
                )
            # Old non-local identities were exclusively Telegram panic closes.
            # Local identity 0 mixed closes and configuration: keep it unknown.
            db.execute(
                "UPDATE panic_commands SET operation_kind = 'panic_close' WHERE chat_id != 0 AND operation_kind = 'legacy_unknown'"
            )
            db.execute("""
                CREATE TABLE IF NOT EXISTS bot_status_watches (
                    bot_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    last_status TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS bot_status_events (
                    id INTEGER PRIMARY KEY,
                    bot_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    previous_status TEXT NOT NULL,
                    current_status TEXT NOT NULL,
                    observed_at REAL NOT NULL,
                    notified_at REAL
                )
            """)
            for table, required in {
                "proposals": {
                    "id",
                    "bot_id",
                    "payload",
                    "status",
                    "expires_at",
                    "chat_id",
                    "decided_by",
                    "decided_at",
                    "error",
                },
                "assessments": {"id", "recorded_at", "evidence", "decision"},
                "snapshots": {"recorded_at", "payload"},
                "panic_commands": {
                    "chat_id",
                    "message_id",
                    "user_id",
                    "symbol",
                    "bot_id",
                    "status",
                    "recorded_at",
                    "error",
                    "operation_kind",
                },
            }.items():
                columns = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
                if not required <= columns:
                    raise RuntimeError(
                        f"Incompatible workflow {table} schema; preserve the database and inspect it before resetting"
                    )
            db.execute("PRAGMA user_version = 2")
        self.cleanup(time())

    def cleanup(self, now: float) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "DELETE FROM assessments WHERE recorded_at < ?", (now - 7 * 86400,)
            )
            db.execute("DELETE FROM snapshots WHERE recorded_at < ?", (now - 86400,))
            db.execute(
                "UPDATE proposals SET status = 'expired' "
                "WHERE status = 'sending' AND expires_at <= ?",
                (now,),
            )
            db.execute(
                "DELETE FROM panic_commands WHERE recorded_at < ? "
                "AND status NOT IN ('applying', 'uncertain') AND chat_id != 0",
                (now - 7 * 86400,),
            )
        self.prune_completed(now)

    def record_assessment(
        self, subject_id: str | UUID, evidence: dict, decision: dict
    ) -> None:
        now = time()
        with closing(connect(self.path)) as db, db:
            db.execute(
                f"INSERT INTO assessments ({self.assessment_key}, recorded_at, evidence, decision) VALUES (?, ?, ?, ?)",
                (
                    str(subject_id),
                    now,
                    json.dumps(evidence, allow_nan=False),
                    json.dumps(decision, allow_nan=False),
                ),
            )
            db.execute(
                "DELETE FROM assessments WHERE recorded_at < ?", (now - 7 * 86400,)
            )

    def previous_decision(self, subject_id: str | UUID) -> dict | None:
        with closing(connect(self.path)) as db:
            row = db.execute(
                f"SELECT decision FROM assessments WHERE {self.assessment_key} = ? ORDER BY id DESC LIMIT 1",
                (str(subject_id),),
            ).fetchone()
        return json.loads(row[0]) if row else None

    def awaiting_response(self, bot_id: UUID | str, _now: float) -> bool:
        with closing(connect(self.path)) as db:
            row = db.execute(
                "SELECT 1 FROM proposals WHERE bot_id = ? AND "
                "status IN ('applying', 'uncertain') "
                "UNION ALL SELECT 1 FROM panic_commands WHERE bot_id = ? "
                "AND status IN ('applying', 'uncertain') LIMIT 1",
                (str(bot_id), str(bot_id)),
            ).fetchone()
        return row is not None

    def pin_created_entry(self, proposal_id: str, bot_id: UUID) -> None:
        """Persist the created identity before activation; never repeat creation."""
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE proposals SET payload = json_set(payload, '$.created_bot_id', ?) "
                "WHERE id = ? AND status = 'applying'",
                (str(bot_id), proposal_id),
            )

    def claim_panic_command(
        self,
        chat_id: int,
        message_id: int,
        user_id: int,
        symbol: str,
        *,
        operation_kind: ExitOperationKind = "panic_close",
    ) -> bool:
        """Consume an exit operation once; identity 0 is reserved for local commands.

        Existing Telegram identities remain readable for historical operations.
        """
        with closing(connect(self.path)) as db, db:
            result = db.execute(
                "INSERT OR IGNORE INTO panic_commands "
                "(chat_id, message_id, user_id, symbol, status, recorded_at, operation_kind) "
                "VALUES (?, ?, ?, ?, 'claimed', ?, ?)",
                (chat_id, message_id, user_id, symbol, time(), operation_kind),
            )
        return result.rowcount == 1

    def begin_panic_close(self, chat_id: int, message_id: int, bot_id: UUID) -> bool:
        """Pin the target before writing and prevent overlap with an uncertain write."""
        with closing(connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            blocked = db.execute(
                "SELECT 1 FROM panic_commands WHERE bot_id = ? "
                "AND status IN ('applying', 'uncertain') "
                "UNION ALL SELECT 1 FROM proposals WHERE bot_id = ? "
                "AND status IN ('applying', 'uncertain') LIMIT 1",
                (str(bot_id), str(bot_id)),
            ).fetchone()
            if blocked:
                return False
            result = db.execute(
                "UPDATE panic_commands SET bot_id = ?, status = 'applying' "
                "WHERE chat_id = ? AND message_id = ? AND status = 'claimed'",
                (str(bot_id), chat_id, message_id),
            )
            if result.rowcount != 1:
                return False
            db.execute(
                "UPDATE proposals SET status = 'superseded' WHERE bot_id = ? "
                "AND status = 'sending'",
                (str(bot_id),),
            )
        return True

    def finish_panic_command(
        self, chat_id: int, message_id: int, *, status: str, error: str | None = None
    ) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE panic_commands SET status = ?, error = ? "
                "WHERE chat_id = ? AND message_id = ?",
                (status, error, chat_id, message_id),
            )

    def recent_panic_commands(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT chat_id, message_id, symbol, bot_id, status, error, operation_kind "
                "FROM panic_commands ORDER BY rowid DESC LIMIT 10"
            ).fetchall()
        keys = (
            "chat_id",
            "message_id",
            "symbol",
            "bot_id",
            "status",
            "error",
            "operation_kind",
        )
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def watch_bot_status(
        self, bot_id: UUID, symbol: str, status: str, now: float
    ) -> bool:
        """Pin the initial status without generating a transition notification."""
        with closing(connect(self.path)) as db, db:
            result = db.execute(
                "INSERT OR IGNORE INTO bot_status_watches "
                "(bot_id, symbol, last_status, updated_at) VALUES (?, ?, ?, ?)",
                (str(bot_id), symbol, status, now),
            )
        return result.rowcount == 1

    def save_take_profit_target(
        self, bot_id: UUID, payload: dict, *, replace_existing: bool = True
    ) -> None:
        with closing(connect(self.path)) as db, db:
            saved = db.execute(
                "INSERT INTO take_profit_targets VALUES (?, ?, 'configuring', NULL, ?) "
                "ON CONFLICT(bot_id) DO UPDATE SET payload = excluded.payload, "
                "status = 'configuring', command_id = NULL, updated_at = excluded.updated_at "
                "WHERE take_profit_targets.status IN ('active', 'completed', 'cancelled', 'released') AND ?",
                (
                    str(bot_id),
                    json.dumps(payload, allow_nan=False),
                    time(),
                    replace_existing,
                ),
            )
            if saved.rowcount != 1:
                raise ValueError(
                    "Unresolved target must be inspected and explicitly released before replacement"
                )

    def take_profit_targets(self, *, include_inactive: bool = False) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT bot_id, payload, status, command_id FROM take_profit_targets "
                + (
                    ""
                    if include_inactive
                    else "WHERE status NOT IN ('completed', 'cancelled') "
                )
                + "ORDER BY bot_id"
            ).fetchall()
        return [
            {
                "bot_id": row[0],
                "payload": json.loads(row[1]),
                "status": row[2],
                "command_id": row[3],
            }
            for row in rows
        ]

    def has_take_profit_target(self, bot_id: UUID) -> bool:
        with closing(connect(self.path)) as db:
            return (
                db.execute(
                    "SELECT 1 FROM take_profit_targets WHERE bot_id = ? "
                    "AND status NOT IN ('completed', 'cancelled')",
                    (str(bot_id),),
                ).fetchone()
                is not None
            )

    def begin_take_profit_close(
        self, bot_id: UUID, payload: dict, command_id: int
    ) -> bool:
        """Move a target to `closing` only if it is still active and unchanged.

        One statement checks the status and the exact payload (target price and
        position), so a target cancelled or replaced since it was loaded cannot
        be turned into a close. Returns whether this caller now owns the close.
        """
        with closing(connect(self.path)) as db, db:
            claimed = db.execute(
                "UPDATE take_profit_targets SET status = 'closing', command_id = ?, "
                "updated_at = ? WHERE bot_id = ? AND status = 'active' AND payload = ?",
                (
                    command_id,
                    time(),
                    str(bot_id),
                    json.dumps(payload, allow_nan=False),
                ),
            )
        return claimed.rowcount == 1

    def set_take_profit_status(
        self, bot_id: UUID, status: str, command_id: int | None = None
    ) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE take_profit_targets SET status = ?, command_id = COALESCE(?, command_id), "
                "updated_at = ? WHERE bot_id = ?",
                (status, command_id, time(), str(bot_id)),
            )

    def unwatch_bot_status(self, bot_id: UUID) -> bool:
        with closing(connect(self.path)) as db, db:
            result = db.execute(
                "DELETE FROM bot_status_watches WHERE bot_id = ?", (str(bot_id),)
            )
            db.execute(
                "DELETE FROM bot_status_events WHERE bot_id = ? AND notified_at IS NULL",
                (str(bot_id),),
            )
        return result.rowcount == 1

    def watched_bot_statuses(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT bot_id, symbol, last_status FROM bot_status_watches "
                "ORDER BY bot_id"
            ).fetchall()
        return [
            dict(zip(("bot_id", "symbol", "status"), row, strict=True)) for row in rows
        ]

    def observe_bot_status(
        self, bot_id: UUID, symbol: str, status: str, now: float
    ) -> bool:
        """Persist a status transition as a Telegram notification outbox event."""
        with closing(connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT symbol, last_status FROM bot_status_watches WHERE bot_id = ?",
                (str(bot_id),),
            ).fetchone()
            if row is None:
                return False
            previous_symbol, previous_status = row
            if previous_status == status:
                db.execute(
                    "UPDATE bot_status_watches SET updated_at = ? WHERE bot_id = ?",
                    (now, str(bot_id)),
                )
                return False
            db.execute(
                "INSERT INTO bot_status_events "
                "(bot_id, symbol, previous_status, current_status, observed_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (str(bot_id), symbol or previous_symbol, previous_status, status, now),
            )
            db.execute(
                "UPDATE bot_status_watches SET symbol = ?, last_status = ?, updated_at = ? "
                "WHERE bot_id = ?",
                (symbol or previous_symbol, status, now, str(bot_id)),
            )
        return True

    def pending_bot_status_events(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT id, bot_id, symbol, previous_status, current_status "
                "FROM bot_status_events WHERE notified_at IS NULL ORDER BY id"
            ).fetchall()
        return [
            dict(
                zip(
                    ("id", "bot_id", "symbol", "previous_status", "current_status"),
                    row,
                    strict=True,
                )
            )
            for row in rows
        ]

    def mark_bot_status_event_notified(self, event_id: int, now: float) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE bot_status_events SET notified_at = ? "
                "WHERE id = ? AND notified_at IS NULL",
                (now, event_id),
            )

    def prune_completed(self, _now: float) -> int:
        """Discard settled automatic writes while retaining in-flight operations."""
        with closing(connect(self.path)) as db, db:
            result = db.execute(
                "DELETE FROM proposals WHERE status IN "
                "('applied', 'failed', 'expired', 'superseded')"
            )
        return result.rowcount

    def recent_status(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT id, bot_id, status, expires_at FROM proposals ORDER BY rowid DESC LIMIT 10"
            ).fetchall()
        return [
            dict(zip(("id", "bot_id", "status", "expires_at"), row, strict=True))
            for row in rows
        ]

    def create(self, proposal: dict, chat_id: int) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "INSERT INTO proposals (id, bot_id, payload, status, expires_at, chat_id) "
                "VALUES (?, ?, ?, 'sending', ?, ?)",
                (
                    proposal["id"],
                    str(proposal["bot_id"]),
                    json.dumps(proposal, allow_nan=False),
                    proposal["expires_at"],
                    chat_id,
                ),
            )

    def begin_auto_approval(
        self, proposal_id: str, *, chat_id: int, user_id: int, now: float
    ) -> bool:
        """Atomically claim a just-created proposal for explicit auto-approval."""
        with closing(connect(self.path)) as db, db:
            result = db.execute(
                "UPDATE proposals SET status = 'applying', decided_by = ?, decided_at = ? "
                "WHERE id = ? AND status = 'sending' AND expires_at > ? AND chat_id = ? "
                "AND NOT EXISTS (SELECT 1 FROM proposals other "
                "WHERE other.bot_id = proposals.bot_id AND other.id != proposals.id "
                "AND other.status IN ('applying', 'uncertain')) "
                "AND NOT EXISTS (SELECT 1 FROM panic_commands "
                "WHERE panic_commands.bot_id = proposals.bot_id "
                "AND panic_commands.status IN ('applying', 'uncertain')) "
                "AND NOT EXISTS (SELECT 1 FROM take_profit_targets "
                "WHERE take_profit_targets.bot_id = proposals.bot_id "
                "AND take_profit_targets.status NOT IN ('completed', 'cancelled'))",
                (user_id, now, proposal_id, now, chat_id),
            )
        return result.rowcount == 1

    def finish(
        self, proposal_id: str, *, applied: bool, error: str | None = None
    ) -> None:
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE proposals SET status = ?, error = ? "
                "WHERE id = ? AND status IN ('sending', 'applying')",
                ("applied" if applied else "failed", error, proposal_id),
            )

    def finish_failed_write(self, proposal_id: str, error: Exception) -> bool:
        """Settle a write that raised; return True when it is left uncertain.

        A write production may have applied keeps its lock as 'uncertain' until
        reconciliation sees the outcome. Anything else definitely did not apply.
        """
        if not isinstance(error, UnconfirmedWriteError):
            self.finish(proposal_id, applied=False, error=type(error).__name__)
            return False
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE proposals SET status = 'uncertain', error = ? "
                "WHERE id = ? AND status = 'applying'",
                (str(error), proposal_id),
            )
        return True

    def uncertain_proposals(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT id, bot_id, payload, decided_at, error FROM proposals "
                "WHERE status = 'uncertain' ORDER BY rowid"
            ).fetchall()
        return [
            {
                "id": row[0],
                "bot_id": row[1],
                "payload": json.loads(row[2]),
                "decided_at": row[3],
                "error": row[4],
            }
            for row in rows
        ]

    def resolve_uncertain(
        self,
        proposal_id: str,
        *,
        status: Literal["applied", "failed", "superseded"],
        reason: str,
    ) -> None:
        """Record the outcome production showed and release the lock."""
        with closing(connect(self.path)) as db, db:
            db.execute(
                "UPDATE proposals SET status = ?, error = ? "
                "WHERE id = ? AND status = 'uncertain'",
                (status, reason, proposal_id),
            )

    def uncertain_panic_commands(self) -> list[dict]:
        with closing(connect(self.path)) as db:
            rows = db.execute(
                "SELECT chat_id, message_id, bot_id, symbol, recorded_at, operation_kind "
                "FROM panic_commands WHERE status = 'uncertain' ORDER BY rowid"
            ).fetchall()
        return [
            dict(
                zip(
                    (
                        "chat_id",
                        "message_id",
                        "bot_id",
                        "symbol",
                        "recorded_at",
                        "operation_kind",
                    ),
                    row,
                    strict=True,
                )
            )
            for row in rows
        ]

    def release_uncertain(self, subject: str) -> int:
        """Operator release after inspecting a bot (exit) or symbol (entry)."""
        with closing(connect(self.path)) as db, db:
            proposals = db.execute(
                "UPDATE proposals SET status = 'failed', error = 'released by operator' "
                "WHERE bot_id = ? AND status IN ('applying', 'uncertain')",
                (subject,),
            )
            panics = db.execute(
                "UPDATE panic_commands SET status = 'failed', "
                "error = 'released by operator' "
                "WHERE bot_id = ? AND status IN ('applying', 'uncertain')",
                (subject,),
            )
            targets = db.execute(
                "UPDATE take_profit_targets SET status = 'released', updated_at = ? "
                "WHERE bot_id = ? AND status IN ('configuring', 'closing', 'uncertain')",
                (time(), subject),
            )
        return proposals.rowcount + panics.rowcount + targets.rowcount

    def observe(self, snapshot: FastestMoversSnapshot) -> FastestMoversSnapshot | None:
        """Keep the previous distinct observation, including across repeated prepares."""
        if snapshot.recorded_at is None:
            raise ValueError("Ranking timestamp unavailable")
        stamp = snapshot.recorded_at.timestamp()
        with closing(connect(self.path)) as db, db:
            latest = db.execute("SELECT MAX(recorded_at) FROM snapshots").fetchone()[0]
            if latest is not None and stamp < latest:
                raise ValueError("Fastest-mover ranking moved backwards")
            existing = db.execute(
                "SELECT payload FROM snapshots WHERE recorded_at = ?", (stamp,)
            ).fetchone()
            if (
                existing
                and FastestMoversSnapshot.model_validate_json(existing[0]) != snapshot
            ):
                raise ValueError("Conflicting rankings at the same observation time")
            db.execute(
                "INSERT OR IGNORE INTO snapshots VALUES (?, ?)",
                (stamp, snapshot.model_dump_json()),
            )
            previous = db.execute(
                "SELECT payload FROM snapshots WHERE recorded_at < ? ORDER BY recorded_at DESC LIMIT 1",
                (stamp,),
            ).fetchone()
            db.execute("DELETE FROM snapshots WHERE recorded_at < ?", (stamp - 86400,))
        return (
            FastestMoversSnapshot.model_validate_json(previous[0]) if previous else None
        )
