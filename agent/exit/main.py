"""Local exit assessments, fixed take-profit settings and explicit panic commands."""

import argparse
import asyncio
import json
from html import escape
from pathlib import Path
from time import time
from uuid import UUID

from telegram import Bot
from telegram.error import TelegramError

from agent.exit.commands import panic, take_profit
from agent.exit.proposals import ExitDecision
from agent.exit.worker import evidence_path, prepare_assessments, submit_decision
from agent.shared.config import (
    Config,
    DATABASE_PATH,
    ENTRY_DATABASE_PATH,
    PAPER_DATABASE_PATH,
    configure_logging,
)
from agent.api.factory import exchange_api
from agent.api.paper import paper_book
from agent.api.production import ProductionApi
from agent.api.utils import bot_status_value
from agent.shared.store import WorkflowStore
from agent.shared.decision_runner import decide_from_evidence
from agent.shared.schedule import schedule_status, start_schedule, stop_schedule
from agent.shared.telegram_notifications import send_html_message


async def run_prepare(config: Config, args: argparse.Namespace) -> None:
    api = await asyncio.to_thread(exchange_api, config)
    results = await prepare_assessments(
        api, WorkflowStore(), symbol=args.symbol, bot_id=args.bot_id
    )
    if paper := await asyncio.to_thread(paper_book, config, api):
        rows = await prepare_assessments(
            paper.api, paper.exit_store, symbol=args.symbol, bot_id=args.bot_id
        )
        results += [{**row, "paper": True} for row in rows]
    print(json.dumps(results, indent=2))


async def run_decide(config: Config, args: argparse.Namespace) -> None:
    if args.decision_file is None:
        path = evidence_path(args.bot_id)
        if not path.is_file():
            raise RuntimeError("No prepared evidence for this bot; run 'prepare' first")
        decision = await decide_from_evidence("exit", path)
        assert isinstance(decision, ExitDecision)
    else:
        decision = ExitDecision.model_validate_json(args.decision_file.read_text())
    api = await asyncio.to_thread(exchange_api, config)
    if args.paper:
        paper = await asyncio.to_thread(paper_book, config, api)
        if paper is None:
            raise RuntimeError("Paper trading is unavailable")
        notifier = await paper.notifier()
        result = await submit_decision(
            paper.config,
            paper.api,
            paper.exit_store,
            notifier,
            args.bot_id,
            decision,
            entry_database_path=paper.entry_store.path,
        )
    elif api.telegram_delivery_enabled():
        async with Bot(config.telegram_token) as bot:
            result = await submit_decision(
                config, api, WorkflowStore(), bot, args.bot_id, decision
            )
    else:
        result = await submit_decision(
            config, api, WorkflowStore(), None, args.bot_id, decision
        )
    print(json.dumps(result, indent=2))


async def track_bot_status(config: Config, bot_id: UUID) -> None:
    api = ProductionApi(config)
    bot = await asyncio.to_thread(api.get_bot, bot_id)
    store = WorkflowStore()
    current_status = bot_status_value(bot.status)
    added = store.watch_bot_status(bot.id, bot.pair, current_status, time())
    link = config.bot_dashboard_url(bot.id)
    async with Bot(config.telegram_token) as telegram:
        await telegram.send_message(
            chat_id=config.chat_id,
            text=(
                f"Status tracking {'started' if added else 'already active'}: "
                f'<a href="{escape(link, quote=True)}">{escape(bot.pair)}</a> '
                f"is {escape(current_status)}."
            ),
            parse_mode="HTML",
        )
    print(
        json.dumps(
            {
                "bot_id": str(bot.id),
                "symbol": bot.pair,
                "current_status": current_status,
                "tracking_started": added,
            },
            indent=2,
        )
    )


async def run_command(config: Config, args: argparse.Namespace) -> None:
    # Only break-even reads the exchange position. Panic and explicit targets
    # go through Binbot alone and must work without a local wallet.
    api = await asyncio.to_thread(
        exchange_api,
        config,
        reads_account=args.command == "take-profit" and args.break_even,
    )
    store = WorkflowStore()
    entry_store = WorkflowStore(ENTRY_DATABASE_PATH)
    if args.command == "panic":
        result = await panic(
            api,
            store,
            entry_store,
            config,
            bot_id=args.bot_id,
            symbol=args.symbol,
            request_id=args.request_id,
        )
    else:
        result = await take_profit(
            api,
            store,
            entry_store,
            config,
            bot_id=args.bot_id,
            symbol=args.symbol,
            target_price=args.price,
            percent=args.percent,
            break_even=args.break_even,
        )
    print(json.dumps(result, indent=2))
    try:
        if api.telegram_delivery_enabled():
            async with Bot(config.telegram_token) as telegram:
                details = (
                    f"\nTarget: {result['target_price']:g}"
                    if "target_price" in result
                    else ""
                )
                await send_html_message(
                    telegram,
                    config.chat_id,
                    f'<b>{escape(args.command.upper())} · <a href="{escape(result["dashboard_url"], quote=True)}">{escape(result["symbol"])}</a></b>\n{escape(result["status"])}{details}',
                    None,
                )
    except Exception as error:
        print(json.dumps({"notification_error": type(error).__name__}))
    if result["status"] in {"uncertain", "failed", "rejected", "write-in-progress"}:
        raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    watch = commands.add_parser("watch", help="Assess now and every 15 minutes")
    scope = watch.add_mutually_exclusive_group()
    scope.add_argument("--symbol", type=str.upper)
    scope.add_argument("--bot-id", type=UUID)
    watch.add_argument(
        "--notify", action="store_true", help="Delivery follows account settings"
    )
    commands.add_parser("unwatch", help="Stop exit assessments")
    commands.add_parser("stop", help="Stop exit assessments")
    commands.add_parser("watch-status", help="Inspect the exit schedule")
    commands.add_parser("status", help="Inspect schedule and operations")
    for name in ("track-status", "untrack-status", "release"):
        command = commands.add_parser(name)
        command.add_argument("--bot-id", type=UUID, required=True)
        if name == "release":
            command.add_argument(
                "--paper", action="store_true", help="The bot is a paper bot"
            )
    prepare = commands.add_parser("prepare", help="Prepare fresh assessment evidence")
    scope = prepare.add_mutually_exclusive_group()
    scope.add_argument("--symbol", type=str.upper)
    scope.add_argument("--bot-id", type=UUID)
    decide = commands.add_parser(
        "decide", help="Assess and apply prepared exit evidence"
    )
    decide.add_argument("--bot-id", type=UUID, required=True)
    decide.add_argument("--paper", action="store_true", help="The bot is a paper bot")
    decide.add_argument(
        "--decision-file", type=Path, help="Use a supplied decision JSON"
    )
    decide.add_argument(
        "--notify", action="store_true", help="Delivery follows account settings"
    )
    for name in ("panic", "take-profit"):
        command = commands.add_parser(name)
        scope = command.add_mutually_exclusive_group(required=True)
        scope.add_argument("--bot-id", type=UUID)
        scope.add_argument("--symbol", type=str.upper)
        if name == "panic":
            command.add_argument(
                "--request-id",
                type=int,
                help="Reuse the ID to prevent a repeated close",
            )
        else:
            target = command.add_mutually_exclusive_group(required=True)
            target.add_argument("--price", type=float)
            target.add_argument("--percent", type=float)
            target.add_argument("--break-even", action="store_true")
    args = parser.parse_args()
    if args.command == "watch":
        print(
            json.dumps(
                start_schedule("exit", symbol=args.symbol, bot_id=args.bot_id), indent=2
            )
        )
        return
    if args.command in {"unwatch", "stop"}:
        print(json.dumps(stop_schedule("exit"), indent=2))
        return
    if args.command == "watch-status":
        print(json.dumps(schedule_status("exit"), indent=2))
        return
    if args.command == "status":
        status = schedule_status("exit")
        store = WorkflowStore() if DATABASE_PATH.exists() else None
        status["proposals"] = store.recent_status() if store else []
        status["exit_commands"] = store.recent_panic_commands() if store else []
        status["bot_status_watches"] = store.watched_bot_statuses() if store else []
        print(json.dumps(status, indent=2))
        return
    if args.command == "release":
        database = PAPER_DATABASE_PATH if args.paper else DATABASE_PATH
        released = WorkflowStore(database).release_uncertain(str(args.bot_id))
        print(json.dumps({"bot_id": str(args.bot_id), "released": released}))
        return
    config = Config()
    configure_logging()
    if args.command == "track-status":
        if not schedule_status("exit")["scheduled"]:
            start_schedule("exit")
        asyncio.run(track_bot_status(config, args.bot_id))
    elif args.command == "untrack-status":
        removed = WorkflowStore().unwatch_bot_status(args.bot_id)
        print(json.dumps({"bot_id": str(args.bot_id), "tracking_removed": removed}))
    elif args.command == "prepare":
        asyncio.run(run_prepare(config, args))
    elif args.command == "decide":
        asyncio.run(run_decide(config, args))
    else:
        asyncio.run(run_command(config, args))


if __name__ == "__main__":
    try:
        main()
    except TelegramError as error:
        raise SystemExit(f"Telegram request failed ({type(error).__name__})") from None
    except (RuntimeError, ValueError) as error:
        raise SystemExit(str(error)) from None
