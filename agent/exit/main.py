"""Local exit assessments, fixed take-profit targets and explicit panic commands."""

import argparse
import asyncio
import json
from html import escape
from pathlib import Path
from time import time
from uuid import UUID

from telegram import Bot
from telegram.error import TelegramError

from agent.exit.commands import panic, take_profit, process_take_profit_targets
from agent.exit.proposals import ExitDecision
from agent.exit.worker import prepare_assessments, submit_decision
from agent.shared.config import (
    Config,
    DATABASE_PATH,
    ENTRY_DATABASE_PATH,
    configure_logging,
)
from agent.shared.production import ProductionApi, bot_status_value
from agent.shared.store import WorkflowStore
from agent.shared.schedule import schedule_status, start_schedule, stop_schedule
from agent.shared.telegram_notifications import send_html_message


async def run_prepare(config: Config, args: argparse.Namespace) -> None:
    api = ProductionApi(config)
    results = await prepare_assessments(
        api, WorkflowStore(), symbol=args.symbol, bot_id=args.bot_id
    )
    print(json.dumps(results, indent=2))


async def run_decide(config: Config, args: argparse.Namespace) -> None:
    decision = ExitDecision.model_validate_json(args.decision_file.read_text())
    api = ProductionApi(config)
    store = WorkflowStore()
    if api.telegram_delivery_enabled():
        async with Bot(config.telegram_token) as bot:
            result = await submit_decision(
                config, api, store, bot, args.bot_id, decision
            )
    else:
        result = await submit_decision(config, api, store, None, args.bot_id, decision)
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
    api = ProductionApi(config)
    store = WorkflowStore()
    entry_store = WorkflowStore(ENTRY_DATABASE_PATH)
    if args.command == "take-profit" and args.cancel:
        if args.bot_id is None:
            raise ValueError("Cancel a target by its exact --bot-id")
        if store.awaiting_response(args.bot_id, time()):
            raise ValueError(
                "Inspect and release the in-flight write before cancelling its target"
            )
        store.set_take_profit_status(args.bot_id, "cancelled")
        print(
            json.dumps(
                {
                    "bot_id": str(args.bot_id),
                    "status": "target-cancelled",
                    "note": "Monitoring stopped; bot settings were not restored",
                }
            )
        )
        return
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
        status = schedule_status("exit")
        if not status["scheduled"]:
            # Keep the requested scope: an unfiltered schedule would also run
            # model-driven exit updates for every other managed bot.
            start_schedule("exit", symbol=args.symbol, bot_id=args.bot_id)
        else:
            arguments = status.get("arguments", [])
            for flag, requested in (
                ("--bot-id", str(args.bot_id)),
                ("--symbol", args.symbol),
            ):
                if (
                    flag in arguments
                    and arguments[arguments.index(flag) + 1] != requested
                ):
                    raise ValueError(
                        "Exit schedule is restricted to another scope; start an unfiltered exit schedule first"
                    )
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
        if result["status"] == "target-armed":
            result["initial_check"] = await process_take_profit_targets(
                api, store, entry_store, config, bot_id=UUID(result["bot_id"])
            )
            if result["initial_check"] and result["initial_check"][0]["status"] in {
                "take-profit-closed",
                "target-error",
                "target-needs-inspection",
            }:
                result["status"] = result["initial_check"][0]["status"]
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
    if result["status"] in {
        "uncertain",
        "cancelled",
        "write-in-progress",
        "target-error",
        "target-needs-inspection",
    }:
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
    commands.add_parser("unwatch", help="Stop exit assessments and target checks")
    commands.add_parser("stop", help="Stop exit assessments and target checks")
    commands.add_parser("watch-status", help="Inspect the exit schedule")
    commands.add_parser(
        "status", help="Inspect schedule, operations and take-profit targets"
    )
    for name in ("track-status", "untrack-status", "release"):
        command = commands.add_parser(name)
        command.add_argument("--bot-id", type=UUID, required=True)
    prepare = commands.add_parser("prepare", help="Prepare fresh assessment evidence")
    scope = prepare.add_mutually_exclusive_group()
    scope.add_argument("--symbol", type=str.upper)
    scope.add_argument("--bot-id", type=UUID)
    decide = commands.add_parser("decide", help="Apply a validated assessment decision")
    decide.add_argument("--bot-id", type=UUID, required=True)
    decide.add_argument("--decision-file", type=Path, required=True)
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
            target.add_argument("--cancel", action="store_true")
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
        status["take_profit_targets"] = store.take_profit_targets() if store else []
        status["bot_status_watches"] = store.watched_bot_statuses() if store else []
        print(json.dumps(status, indent=2))
        return
    if args.command == "release":
        released = WorkflowStore().release_uncertain(str(args.bot_id))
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
