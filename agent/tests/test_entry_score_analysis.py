import json
import sys
from contextlib import closing
from sqlite3 import connect
from typing import Any

import pytest
from pybinbot import BotModel, MarketType, Position, Status
from pybinbot.models.deal import DealBase

from agent.entry import main
from agent.entry.score_analysis import breadth_flag
from agent.shared.config import Config
from agent.shared.store import WorkflowStore


@pytest.mark.parametrize(
    "position,gainers,losers,tape,expected",
    [
        (Position.long, 25, 75, False, True),
        (Position.short, 75, 25, False, True),
        (Position.long, 26, 74, False, False),
        (Position.short, 75, 25, True, False),
        (Position.long, 0, 0, False, None),
        (Position.long, 25, 75, None, None),
    ],
)
def test_breadth_flag(position, gainers, losers, tape, expected):
    assert (
        breadth_flag(
            {
                "entry_breadth": {"gainers": gainers, "losers": losers},
                "entry_confirmation": {"votes": {"recent_tape": tape}},
            },
            position,
        )
        is expected
    )


def test_read_only_score_analysis_command(tmp_path, monkeypatch, capsys):
    database = tmp_path / "entry history #1.sqlite3"
    store = WorkflowStore(database)
    start_seconds = 1797724800
    symbol = "TESTUSDTM"

    def bot(price, stamp=start_seconds):
        return BotModel(
            pair=symbol,
            market_type=MarketType.FUTURES,
            status=Status.completed,
            deal=DealBase(
                opening_price=10,
                closing_price=price,
                closing_qty=2,
                closing_timestamp=stamp * 1000,
            ),
        )

    loss, gain, missing_evidence, unmatched = [bot(price) for price in (6, 12, 10, 11)]
    at_end = bot(10, start_seconds + 3600)
    evidence: dict[str, Any] = {
        "candidate": {"position": "long", "symbol": symbol},
        "contract": {"symbol": symbol, "multiplier": 0.5},
        "entry_breadth": {"gainers": 1, "losers": 3, "position": "short"},
        "entry_confirmation": {
            "trend_aligned": True,
            "votes": {
                "book_pressure": True,
                "recent_tape": False,
                "symbol_cvd": True,
                "open_interest": True,
            },
        },
        "price_crossings": {"counts": {"15": 0}},
        "trend_quality": {},
        "price_action_quality": {"retreat_from_one_hour_extreme_pct": 0},
        "entry_structure": None,
        "candles": {},
        "liquidity": {
            "book": {"depth": {"50": {}}, "spread_bps": 10},
            "tape": {"newest_at": 100, "oldest_at": 10, "count": 30},
        },
        "entry_quote_proximity": {"within_tolerance": False},
    }
    for name, trade in (("loss", loss), ("gain", gain), ("missing", missing_evidence)):
        store.create({"id": name, "bot_id": symbol, "expires_at": 0}, 1)
        with closing(connect(database)) as db, db:
            db.execute("UPDATE proposals SET status = 'applying' WHERE id = ?", (name,))
        store.pin_created_entry(name, trade.id)
        if name != "missing":
            entry_evidence = (
                evidence
                if name == "loss"
                else {
                    **evidence,
                    "price_crossings": {"counts": {}},
                    "entry_confirmation": {
                        **evidence["entry_confirmation"],
                        "trend_aligned": False,
                    },
                    "liquidity": {
                        **evidence["liquidity"],
                        "book": {"depth": {"50": {}}},
                    },
                }
            )
            store.record_assessment(
                symbol,
                entry_evidence,
                {
                    "action": "AUTO_APPROVED",
                    "proposal_id": name,
                    "created_bot_id": str(trade.id),
                },
            )

    # The same symbol and proposal ID with another bot's identity must not match.
    store.record_assessment(
        symbol,
        evidence,
        {
            "action": "AUTO_APPROVED",
            "proposal_id": "missing",
            "created_bot_id": str(unmatched.id),
        },
    )
    before = database.read_bytes()
    reads = []

    def request(_self, **kwargs):
        if kwargs["url"].endswith("/user/login"):
            assert kwargs["method"] == "POST"
            return {"error": 0, "data": {"access_token": "token", "expires_in": None}}
        reads.append(kwargs)
        assert kwargs.get("method", "GET") == "GET"
        assert kwargs["params"]["status"] == "completed"
        return {
            "message": "ok",
            "data": [
                trade.model_dump(mode="json")
                for trade in (unmatched, loss, gain, at_end, missing_evidence)
            ],
        }

    monkeypatch.setattr(
        "agent.api.bounded_binbot_api.BoundedBinbotApi.request", request
    )
    monkeypatch.setattr(
        main,
        "Config",
        lambda: Config(
            api_base_url="https://example.org",
            service_email="service@example.org",
            service_password="password",
            chat_id=10,
            telegram_token="token",
        ),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "entry",
            "analyze-scores",
            "--start",
            "2026-12-20T00:00:00Z",
            "--end",
            "2026-12-20T01:00:00+00:00",
            "--database",
            str(database),
        ],
    )
    main.main()

    report = json.loads(capsys.readouterr().out)
    assert len(reads) == 1
    assert database.read_bytes() == before
    assert [row["bot_id"] for row in report["unmatched_trades"]] == [str(unmatched.id)]
    rows = {row["bot_id"]: row for row in report["matched_trades"]}
    assert rows[str(loss.id)]["estimated_pnl_usdt"] == -4
    assert rows[str(loss.id)]["current"]["final_score"] == 40
    assert rows[str(loss.id)]["current"]["leverage"] == 1
    assert rows[str(loss.id)]["proposed"]["leverage"] == 2
    assert rows[str(loss.id)]["leverage_changed"] is True
    assert rows[str(loss.id)]["breadth_flag"] is True
    assert rows[str(gain.id)]["current"]["eligible"] is False
    assert rows[str(gain.id)]["proposed"]["eligible"] is True
    assert rows[str(gain.id)]["eligibility_changed"] is True
    assert rows[str(missing_evidence.id)]["current"] is None
    assert rows[str(missing_evidence.id)]["breadth_flag"] is None
    assert rows[str(missing_evidence.id)]["assessment_found"] is False
    assert report["largest_loss_bot_id"] == str(loss.id)
    assert report["including_largest_loss"]["all_matched"]["estimated_pnl_usdt"] == -2
    assert report["excluding_largest_loss"]["all_matched"]["estimated_pnl_usdt"] == 2
