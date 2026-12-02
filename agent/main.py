"""Exit-parameter evidence, agent decisions and Telegram approval of production updates.

Run locally from the binquant root: uv run python -m agent.main <command>
"""

import argparse
import asyncio
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
import logging
import json
import signal
from pathlib import Path
from time import time
from collections.abc import Iterator
from uuid import UUID

from telegram import Bot
from telegram.error import TelegramError
from telegram.ext import Application, ApplicationBuilder, CallbackQueryHandler

from agent.config import AGENT_DIR, WorkflowConfig, load_config
from agent.production import ProductionApi, validate_manual_bot
from agent.proposals import (
    APPROVAL_TIMEOUT_SECONDS,
    ExitDecision,
    ExitParameters,
    ExitProposal,
    ProposalStore,
    exit_parameters,
)
from agent.telegram import (
    CALLBACK_PATTERN,
    ApprovalHandler,
    log_telegram_error,
    send_proposal,
    maintain_proposals,
)
from agent.service import service_status, start_service, stop_service
from agent.worker import prepare_assessments, submit_decision


@contextmanager
def listener_lock() -> Iterator[None]:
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
        await send_proposal(telegram_bot, config, ProposalStore(), api, proposal)
    print(f"Proposal sent: {proposal.id}")


class WorkflowRuntime:
    def __init__(
        self, config: WorkflowConfig, api: ProductionApi, store: ProposalStore
    ) -> None:
        self.config = config
        self.api = api
        self.store = store
        self.maintenance_task: asyncio.Task | None = None

    async def start(self, application: Application) -> None:
        self.maintenance_task = asyncio.create_task(
            maintain_proposals(application.bot, self.store, self.api)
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
        store = ProposalStore()
        handler = ApprovalHandler(config, store, api)
        runtime = WorkflowRuntime(config, api, store)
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
        application.add_error_handler(log_telegram_error)
        for stop_signal in (signal.SIGINT, signal.SIGTERM, signal.SIGABRT):
            runner.get_loop().add_signal_handler(
                stop_signal, runtime.request_stop, application
            )
        application.run_polling(
            allowed_updates=["callback_query"],
            close_loop=False,
            stop_signals=None,
        )


async def run_prepare(config: WorkflowConfig, args: argparse.Namespace) -> None:
    api = ProductionApi(config)
    await asyncio.to_thread(api.check_market_endpoint)
    results = await prepare_assessments(api, ProposalStore(), symbol=args.symbol)
    print(json.dumps(results, indent=2))


async def run_decide(config: WorkflowConfig, args: argparse.Namespace) -> None:
    decision = ExitDecision.model_validate_json(args.decision_file.read_text())
    api = ProductionApi(config)
    store = ProposalStore()
    if args.notify:
        async with Bot(config.telegram_token) as bot:
            result = await submit_decision(
                config, api, store, bot, args.bot_id, decision
            )
    else:
        result = await submit_decision(config, api, store, None, args.bot_id, decision)
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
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
    if args.command == "stop":
        stop_service()
        print("Worker stopped.")
        return
    if args.command == "status":
        from agent.config import DATABASE_PATH

        status = service_status()
        status["proposals"] = (
            ProposalStore().recent_status() if DATABASE_PATH.exists() else []
        )
        print(json.dumps(status, indent=2))
        return
    config = load_config()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # HTTP client info logs can contain the Telegram token as part of the URL.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    if args.command == "propose":
        asyncio.run(propose(config, args))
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
