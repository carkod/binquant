"""Local entry recommendations: uv run python -m agent.entry.main <command>."""

import asyncio
import json
from pathlib import Path
from argparse import ArgumentParser, Namespace
from subprocess import SubprocessError
from typing import Any
from telegram import Bot
from pybinbot import ExchangeId
from telegram.error import TelegramError

from agent.entry.decisions import EntryDecision
from agent.entry.worker import evidence_path, prepare_entries, submit_entry
from agent.shared.config import (
    ENTRY_DATABASE_PATH,
    PAPER_ENTRY_DATABASE_PATH,
    configure_logging,
    Config,
)
from agent.shared.decision_runner import decide_from_evidence, decision_provenance
from agent.api.factory import exchange_api
from agent.api.paper import paper_book
from agent.shared.store import WorkflowStore
from agent.shared.schedule import schedule_status, start_schedule, stop_schedule


def watch_entries(symbol: str | None) -> dict:
    """Schedule entry assessments, with the sampler they need on Hyperliquid."""
    if exchange_api(Config()).exchange_id != ExchangeId.HYPERLIQUID:
        return start_schedule("entry", symbol=symbol)
    already_sampling = schedule_status("samples")["scheduled"]
    samples = start_schedule("samples")
    try:
        entry = start_schedule("entry", symbol=symbol)
    except Exception:
        # The entry job may belong to another checkout. A sampler left behind
        # here would split the two jobs between checkouts.
        if not already_sampling:
            stop_schedule("samples")
        raise
    return entry | {"samples": samples}


def stop_entries() -> dict:
    """Stop entry assessments and their sampler, each on its own.

    Assessments stop first. A sampler that cannot be stopped, for example
    because another checkout owns it, is reported and never keeps them running.
    """
    entry_error: Exception | None = None
    result: dict = {}
    try:
        result = stop_schedule("entry")
    except (RuntimeError, SubprocessError) as error:
        entry_error = error
    try:
        stop_schedule("samples")
    except (RuntimeError, SubprocessError) as error:
        result["samples_error"] = str(error)
    if entry_error is not None:
        if "samples_error" in result:
            raise RuntimeError(
                f"{entry_error}; sampler: {result['samples_error']}"
            ) from entry_error
        raise entry_error
    return result


async def run(args: Namespace) -> None:
    config = Config()
    api = exchange_api(config)
    store = WorkflowStore(ENTRY_DATABASE_PATH)
    result: list[dict] | dict
    paper = paper_book(config, api)
    if paper and not paper.api.entry_enabled():
        paper = None
    paper_extra: dict[str, Any] = {"paper": paper} if paper else {}
    if args.command == "prepare":
        result = await prepare_entries(api, store, symbol=args.symbol, **paper_extra)
    else:
        provenance = None
        if args.decision_file is None:
            path = evidence_path(args.symbol)
            if not path.is_file():
                raise RuntimeError(
                    "No prepared evidence for this symbol; run 'prepare' first"
                )
            decision = await decide_from_evidence("entry", path)
            assert isinstance(decision, EntryDecision)
            provenance = decision_provenance()
        else:
            decision = EntryDecision.model_validate_json(args.decision_file.read_text())
        if api.telegram_delivery_enabled():
            async with Bot(config.telegram_token) as bot:
                result = await submit_entry(
                    config,
                    api,
                    store,
                    bot,
                    args.symbol,
                    decision,
                    provenance=provenance,
                    **paper_extra,
                )
        else:
            result = await submit_entry(
                config,
                api,
                store,
                None,
                args.symbol,
                decision,
                provenance=provenance,
                **paper_extra,
            )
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
    release = commands.add_parser(
        "release",
        help="Release a symbol's unconfirmed entry after inspecting it in production",
    )
    release.add_argument("--symbol", required=True, type=str.upper)
    release.add_argument(
        "--paper", action="store_true", help="Release the paper entry instead"
    )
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
    if args.command == "watch":
        print(json.dumps(watch_entries(args.symbol), indent=2))
        return
    if args.command == "stop":
        print(json.dumps(stop_entries(), indent=2))
        return
    if args.command == "status":
        status = schedule_status("entry")
        status["samples_scheduled"] = schedule_status("samples")["scheduled"]
        print(json.dumps(status, indent=2))
        return
    if args.command == "release":
        database = PAPER_ENTRY_DATABASE_PATH if args.paper else ENTRY_DATABASE_PATH
        released = WorkflowStore(database).release_uncertain(args.symbol)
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
