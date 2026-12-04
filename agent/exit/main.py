"""Exit-parameter evidence, agent decisions and Telegram approval of production updates.

Run locally from the binquant root: uv run python -m agent.exit.main <command>
"""

import argparse
import asyncio
import json
import signal
from html import escape
from collections.abc import Generator
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from time import time
from uuid import UUID

from telegram import Bot
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    MessageHandler,
    filters,
)

from agent.exit.approvals import (
    CALLBACK_PATTERN,
    ENTRY_CALLBACK_PATTERN,
    ApprovalHandler,
    EntryApprovalHandler,
    maintain_proposals,
    send_proposal,
)
from agent.exit.commands import PANIC_COMMAND_PATTERN, PanicCloseHandler
from agent.exit.proposals import (
    ExitDecision,
    ExitParameters,
    ExitProposal,
    exit_parameters,
)
from agent.exit.service import service_status, start_service, stop_service
from agent.exit.worker import prepare_assessments, submit_decision
from agent.shared.config import (
    AGENT_DIR,
    APPROVAL_TIMEOUT_SECONDS,
    ENTRY_DATABASE_PATH,
    bot_dashboard_url,
    configure_logging,
    load_config,
)
from agent.shared.models import WorkflowConfig
from agent.shared.production import ProductionApi, bot_status_value, validate_manual_bot
from agent.shared.store import WorkflowStore
from agent.shared.schedule import schedule_status, start_schedule, stop_schedule
from agent.shared.telegram_notifications import log_telegram_error


@contextmanager
def listener_lock() -> Generator[None]:
    with (AGENT_DIR / "listener.lock").open("w") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("The approval listener is already running") from None
        yield


async def check_telegram(config: WorkflowConfig) -> None:
    async with Bot(config.telegram_token) as bot:
        info = await bot.get_webhook_info()
        if info.url:
            raise RuntimeError(
                "This Telegram bot already has a webhook; use a separate bot"
            )


async def propose(config: WorkflowConfig, args: argparse.Namespace) -> None:
    api = ProductionApi(config)
    bot = await asyncio.to_thread(api.get_bot, args.bot_id)
    validate_manual_bot(bot)
    before = exit_parameters(bot)
    values = before.model_dump()
    values.update(
        {key: getattr(args, key) for key in values if getattr(args, key) is not None}
    )
    now = time()
    proposal = ExitProposal(
        bot_id=bot.id,
        symbol=bot.pair,
        before=before,
        after=ExitParameters.model_validate(values),
        created_at=now,
        expires_at=now + APPROVAL_TIMEOUT_SECONDS,
    )
    async with Bot(config.telegram_token) as telegram_bot:
        await send_proposal(telegram_bot, config, WorkflowStore(), api, proposal)
    print(f"Proposal sent: {proposal.id}")


class WorkflowRuntime:
    def __init__(
        self,
        config: WorkflowConfig,
        api: ProductionApi,
        store: WorkflowStore,
        entry_store: WorkflowStore | None = None,
    ) -> None:
        self.config = config
        self.api = api
        self.store = store
        self.entry_store = entry_store
        self.maintenance_task: asyncio.Task | None = None

    async def start(self, application: Application) -> None:
        self.maintenance_task = asyncio.create_task(
            maintain_proposals(
                application.bot,
                self.store,
                self.api,
                self.entry_store,
                chat_id=self.config.chat_id,
                terminal_url=self.config.terminal_url,
            )
        )

    async def stop(self, application: Application) -> None:
        if self.maintenance_task is not None:
            self.maintenance_task.cancel()
            try:
                await self.maintenance_task
            except asyncio.CancelledError:
                pass

    def request_stop(self, application: Application) -> None:
        if self.maintenance_task is not None:
            self.maintenance_task.cancel()
        application.stop_running()


def run_worker(config: WorkflowConfig) -> None:
    api = ProductionApi(config)
    with listener_lock(), asyncio.Runner() as runner:
        runner.run(check_telegram(config))
        store = WorkflowStore()
        handler = ApprovalHandler(config, store, api)
        entry_store = WorkflowStore(ENTRY_DATABASE_PATH)
        entry_handler = EntryApprovalHandler(config, entry_store, api)
        commands = PanicCloseHandler(config, store, api)
        runtime = WorkflowRuntime(config, api, store, entry_store)
        builder = (
            ApplicationBuilder()
            .token(config.telegram_token)
            .post_init(runtime.start)
            .post_stop(runtime.stop)
        )
        application = builder.build()
        application.add_handler(
            CallbackQueryHandler(handler.handle, pattern=CALLBACK_PATTERN)
        )
        application.add_handler(
            CallbackQueryHandler(entry_handler.handle, pattern=ENTRY_CALLBACK_PATTERN)
        )
        application.add_handler(
            MessageHandler(
                filters.UpdateType.MESSAGE
                & filters.TEXT
                & filters.Regex(PANIC_COMMAND_PATTERN),
                commands.handle,
            )
        )
        application.add_error_handler(log_telegram_error)
        for stop_signal in (signal.SIGINT, signal.SIGTERM, signal.SIGABRT):
            runner.get_loop().add_signal_handler(
                stop_signal, runtime.request_stop, application
            )
        application.run_polling(
            allowed_updates=["callback_query", "message"],
            close_loop=False,
            stop_signals=None,
        )


async def run_prepare(config: WorkflowConfig, args: argparse.Namespace) -> None:
    api = ProductionApi(config)
    results = await prepare_assessments(
        api, WorkflowStore(), symbol=args.symbol, bot_id=args.bot_id
    )
    print(json.dumps(results, indent=2))


async def run_decide(config: WorkflowConfig, args: argparse.Namespace) -> None:
    decision = ExitDecision.model_validate_json(args.decision_file.read_text())
    api = ProductionApi(config)
    store = WorkflowStore()
    if args.notify:
        async with Bot(config.telegram_token) as bot:
            result = await submit_decision(
                config, api, store, bot, args.bot_id, decision
            )
    else:
        result = await submit_decision(config, api, store, None, args.bot_id, decision)
    print(json.dumps(result, indent=2))


async def track_bot_status(config: WorkflowConfig, bot_id: UUID) -> None:
    api = ProductionApi(config)
    bot = await asyncio.to_thread(api.get_bot, bot_id)
    store = WorkflowStore()
    current_status = bot_status_value(bot.status)
    added = store.watch_bot_status(bot.id, bot.pair, current_status, time())
    link = bot_dashboard_url(config.terminal_url, bot.id)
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    watch = commands.add_parser(
        "watch", help="Assess now and every 15 minutes in the background"
    )
    scope = watch.add_mutually_exclusive_group()
    scope.add_argument("--symbol", type=str.upper)
    scope.add_argument("--bot-id", type=UUID)
    watch.add_argument("--notify", action="store_true")
    commands.add_parser(
        "unwatch", help="Stop recurring exit assessments; keep the approval listener"
    )
    commands.add_parser("watch-status", help="Inspect recurring exit assessments")
    track_status = commands.add_parser(
        "track-status", help="Notify Telegram when a bot's status changes"
    )
    track_status.add_argument("--bot-id", type=UUID, required=True)
    untrack_status = commands.add_parser(
        "untrack-status", help="Stop status notifications for one bot"
    )
    untrack_status.add_argument("--bot-id", type=UUID, required=True)
    for command, help_text in (
        ("start", "Start the persistent local macOS approval listener"),
        ("stop", "Stop the background listener"),
        ("status", "Show listener and recent proposal state"),
        ("listen", "Receive approvals in the foreground and apply them"),
    ):
        commands.add_parser(command, help=help_text)
    prepare = commands.add_parser(
        "prepare", help="Fetch fresh evidence for active bots for an agent to assess"
    )
    prepare.add_argument("--symbol", type=str)
    prepare.add_argument("--bot-id", type=UUID)
    decide = commands.add_parser(
        "decide", help="Record an agent decision; --notify sends a proposal"
    )
    decide.add_argument("--bot-id", type=UUID, required=True)
    decide.add_argument("--decision-file", type=Path, required=True)
    decide.add_argument(
        "--notify", action="store_true", help="Send proposals to Telegram for approval"
    )
    proposal_command = commands.add_parser(
        "propose", help="Send a proposal for one active terminal bot"
    )
    proposal_command.add_argument("--bot-id", type=UUID, required=True)
    for field in ExitParameters.model_fields:
        proposal_command.add_argument(f"--{field.replace('_', '-')}", type=float)
    args = parser.parse_args()
    if args.command == "watch":
        print(
            json.dumps(
                start_schedule(
                    "exit", symbol=args.symbol, bot_id=args.bot_id, notify=args.notify
                ),
                indent=2,
            )
        )
        return
    if args.command == "unwatch":
        print(json.dumps(stop_schedule("exit"), indent=2))
        return
    if args.command == "watch-status":
        print(json.dumps(schedule_status("exit"), indent=2))
        return
    if args.command == "stop":
        stop_service()
        print("Worker stopped.")
        return
    if args.command == "status":
        from agent.shared.config import DATABASE_PATH

        status = service_status()
        store = WorkflowStore() if DATABASE_PATH.exists() else None
        status["proposals"] = store.recent_status() if store else []
        status["panic_commands"] = store.recent_panic_commands() if store else []
        status["bot_status_watches"] = store.watched_bot_statuses() if store else []
        print(json.dumps(status, indent=2))
        return
    config = load_config()
    configure_logging()
    if args.command == "propose":
        asyncio.run(propose(config, args))
        return
    if args.command == "track-status":
        asyncio.run(track_bot_status(config, args.bot_id))
        return
    if args.command == "untrack-status":
        store = WorkflowStore()
        removed = store.unwatch_bot_status(args.bot_id)
        print(json.dumps({"bot_id": str(args.bot_id), "tracking_removed": removed}))
        return
    if args.command == "start":
        if service_status()["running"]:
            print(json.dumps(service_status(), indent=2))
            return
        if config != load_config(include_environment=False):
            raise RuntimeError(
                "Background jobs read env files. Put shell overrides in agent/.env or use 'listen'."
            )
        asyncio.run(check_telegram(config))
        print(json.dumps(start_service(), indent=2))
    elif args.command == "prepare":
        asyncio.run(run_prepare(config, args))
    elif args.command == "decide":
        asyncio.run(run_decide(config, args))
    else:
        run_worker(config)


if __name__ == "__main__":
    try:
        main()
    except TelegramError as error:
        raise SystemExit(f"Telegram request failed ({type(error).__name__})") from None
    except (RuntimeError, ValueError) as error:
        raise SystemExit(str(error)) from None
