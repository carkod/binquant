"""Local entry recommendations: uv run python -m agent.entry.main <command>."""

import argparse
import asyncio
import json
from pathlib import Path

from telegram import Bot
from telegram.error import TelegramError

from agent.entry.decisions import EntryDecision
from agent.entry.worker import prepare_entries, submit_entry
from agent.shared.config import ENTRY_DATABASE_PATH, configure_logging, load_config
from agent.shared.production import ProductionApi
from agent.shared.store import WorkflowStore


async def run(args: argparse.Namespace) -> None:
    config = load_config()
    api = ProductionApi(config)
    store = WorkflowStore(ENTRY_DATABASE_PATH)
    result: list[dict] | dict
    if args.command == "prepare":
        result = await prepare_entries(api, store, symbol=args.symbol)
    else:
        decision = EntryDecision.model_validate_json(args.decision_file.read_text())
        if args.notify:
            async with Bot(config.telegram_token) as bot:
                result = await submit_entry(
                    config, api, store, bot, args.symbol, decision
                )
        else:
            result = await submit_entry(config, api, store, None, args.symbol, decision)
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser(
        "prepare", help="Prepare Rising and Falling entries with breadth context"
    )
    prepare.add_argument("--symbol", type=str.upper)
    decide = commands.add_parser(
        "decide", help="Record a recommendation; optionally notify Telegram"
    )
    decide.add_argument("--symbol", required=True, type=str.upper)
    decide.add_argument("--decision-file", required=True, type=Path)
    decide.add_argument("--notify", action="store_true")
    args = parser.parse_args()
    configure_logging()
    asyncio.run(run(args))


if __name__ == "__main__":
    try:
        main()
    except TelegramError as error:
        raise SystemExit(f"Telegram request failed ({type(error).__name__})") from None
    except (RuntimeError, ValueError) as error:
        raise SystemExit(str(error)) from None
