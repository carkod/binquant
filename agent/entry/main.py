"""Local entry recommendations: uv run python -m agent.entry.main <command>."""

import asyncio
import json
from sqlite3 import Error as SQLiteError
from pathlib import Path
from argparse import ArgumentParser, Namespace
from telegram import Bot
from telegram.error import TelegramError

from agent.entry.decisions import EntryDecision
from agent.entry.score_analysis import analyze_scores, utc_datetime
from agent.entry.worker import evidence_path, prepare_entries, submit_entry
from agent.shared.config import ENTRY_DATABASE_PATH, configure_logging, Config
from agent.shared.decision_runner import decide_from_evidence
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.store import WorkflowStore
from agent.shared.schedule import schedule_status, start_schedule, stop_schedule


async def run(args: Namespace) -> None:
    config = Config()
    api = ProductionApi(config)
    store = WorkflowStore(ENTRY_DATABASE_PATH)
    result: list[dict] | dict
    if args.command == "prepare":
        result = await prepare_entries(api, store, symbol=args.symbol)
    else:
        if args.decision_file is None:
            path = evidence_path(args.symbol)
            if not path.is_file():
                raise RuntimeError(
                    "No prepared evidence for this symbol; run 'prepare' first"
                )
            decision = await decide_from_evidence("entry", path)
            assert isinstance(decision, EntryDecision)
        else:
            decision = EntryDecision.model_validate_json(args.decision_file.read_text())
        if api.telegram_delivery_enabled():
            async with Bot(config.telegram_token) as bot:
                result = await submit_entry(
                    config, api, store, bot, args.symbol, decision
                )
        else:
            result = await submit_entry(config, api, store, None, args.symbol, decision)
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    watch = commands.add_parser(
        "watch", help="Assess now and every 15 minutes in the background"
    )
    watch.add_argument("--symbol", type=str.upper)
    watch.add_argument(
        "--notify",
        action="store_true",
        help="Legacy compatibility; delivery follows Binbot autotrade settings",
    )
    commands.add_parser("stop", help="Stop recurring entry assessments")
    commands.add_parser("status", help="Inspect recurring entry assessments")
    analyze = commands.add_parser(
        "analyze-scores", help="Compare entry scores on completed trades (read-only)"
    )
    analyze.add_argument(
        "--start", required=True, type=utc_datetime, help="Inclusive UTC closing time"
    )
    analyze.add_argument(
        "--end", required=True, type=utc_datetime, help="Exclusive UTC closing time"
    )
    analyze.add_argument(
        "--database",
        type=Path,
        default=ENTRY_DATABASE_PATH,
        help="Saved entry SQLite history",
    )
    release = commands.add_parser(
        "release",
        help="Release a symbol's unconfirmed entry after inspecting it in production",
    )
    release.add_argument("--symbol", required=True, type=str.upper)
    prepare = commands.add_parser(
        "prepare", help="Prepare Rising and Falling entries with breadth context"
    )
    prepare.add_argument("--symbol", type=str.upper)
    decide = commands.add_parser(
        "decide", help="Record a recommendation; delivery follows account settings"
    )
    decide.add_argument("--symbol", required=True, type=str.upper)
    decide.add_argument(
        "--decision-file", type=Path, help="Use a supplied decision JSON"
    )
    decide.add_argument(
        "--notify",
        action="store_true",
        help="Legacy compatibility; delivery follows Binbot autotrade settings",
    )
    args = parser.parse_args()
    if args.command == "analyze-scores":
        if args.start >= args.end:
            analyze.error("--start must be earlier than --end")
        config = Config()
        with production_errors("client initialization"):
            api = ProductionApi(config)
        try:
            report = analyze_scores(api, args.database, args.start, args.end)
        except SQLiteError as error:
            raise SystemExit(f"Cannot read entry history: {error}") from None
        print(json.dumps(report, indent=2, allow_nan=False))
        return
    if args.command == "watch":
        print(
            json.dumps(
                start_schedule("entry", symbol=args.symbol),
                indent=2,
            )
        )
        return
    if args.command == "stop":
        print(json.dumps(stop_schedule("entry"), indent=2))
        return
    if args.command == "status":
        print(json.dumps(schedule_status("entry"), indent=2))
        return
    if args.command == "release":
        released = WorkflowStore(ENTRY_DATABASE_PATH).release_uncertain(args.symbol)
        print(json.dumps({"symbol": args.symbol, "released": released}))
        return
    configure_logging()
    asyncio.run(run(args))


if __name__ == "__main__":
    try:
        main()
    except TelegramError as error:
        raise SystemExit(f"Telegram request failed ({type(error).__name__})") from None
    except (RuntimeError, ValueError) as error:
        raise SystemExit(str(error)) from None
