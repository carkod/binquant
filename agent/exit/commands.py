"""Direct emergency close commands from the configured Telegram approver."""

import re
from asyncio import to_thread
from html import escape
from time import time

from pybinbot import MarketType, Status
from telegram import Update
from telegram.ext import ContextTypes

from agent.entry.worker import reconcile_uncertain_entries
from agent.exit.worker import reconcile_uncertain_exits
from agent.shared.config import Config
from agent.shared.production import MANAGED_MANUAL_BOT_NAMES, ProductionApi
from agent.shared.store import WorkflowStore

# Mirrors the terminal's "Panic close" button, driven by a Telegram command.
PANIC_COMMAND_PATTERN = re.compile(r"^/panic(?:@\w+)?(?:\s|$)", re.IGNORECASE)
COMMAND_MAX_AGE_SECONDS = 5 * 60


class PanicCloseHandler:
    def __init__(
        self,
        config: Config,
        store: WorkflowStore,
        api: ProductionApi,
        entry_store: WorkflowStore | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self.api = api
        # Entry writes live in their own database and are keyed by symbol.
        self.entry_store = entry_store

    async def handle(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        message = update.message
        user = update.effective_user
        if message is None or user is None or message.chat.id != self.config.chat_id:
            return
        if message.forward_origin is not None:
            return
        parts = (message.text or "").split()
        if not parts or PANIC_COMMAND_PATTERN.match(parts[0]) is None:
            return
        command, _, recipient = parts[0].partition("@")
        if recipient and recipient.casefold() != context.bot.username.casefold():
            return
        if user.id != self.config.approver_id:
            await message.reply_text("Only the configured approver can use /panic.")
            return
        if (
            len(parts) != 2
            or re.fullmatch(r"[A-Za-z0-9]+USDTM", parts[1], re.IGNORECASE) is None
        ):
            await message.reply_text("Usage: /panic FOLKSUSDTM")
            return
        age = time() - message.date.timestamp()
        if age > COMMAND_MAX_AGE_SECONDS or age < -30:
            await message.reply_text(
                "This command is stale. Send a fresh /panic command."
            )
            return
        symbol = parts[1].upper()
        chat_id, message_id = message.chat.id, message.message_id
        if not self.store.claim_panic_command(chat_id, message_id, user.id, symbol):
            await message.reply_text(
                "This command was already handled; it will not run again."
            )
            return
        try:
            # Release locks whose outcome production already shows, so only a
            # write that is still unknown can hold the close back.
            await reconcile_uncertain_exits(self.api, self.store, time())
            if self.entry_store is not None:
                await reconcile_uncertain_entries(self.api, self.entry_store, time())
            # An entry still being written may create this symbol's bot after a
            # close finds none, so ask for a retry once that write settles.
            if self.entry_store is not None and self.entry_store.awaiting_response(
                symbol, time()
            ):
                self.store.finish_panic_command(chat_id, message_id, status="finished")
                await message.reply_text(
                    f"An entry for {symbol} is being opened. "
                    "Send /panic again once it has finished."
                )
                return
            bots = await to_thread(self.api.active_futures_bots)
            candidates = [
                bot
                for bot in bots
                if bot.pair == symbol
                and bot.name in MANAGED_MANUAL_BOT_NAMES
                and bot.status == Status.active
                and bot.market_type == MarketType.FUTURES
            ]
            if not candidates:
                self.store.finish_panic_command(chat_id, message_id, status="finished")
                await message.reply_text(
                    f"No active agent or terminal futures bot found for {symbol}."
                )
                return
            bot = max(
                candidates,
                key=lambda candidate: (candidate.created_at, str(candidate.id)),
            )
            if not self.store.begin_panic_close(chat_id, message_id, bot.id):
                self.store.finish_panic_command(chat_id, message_id, status="finished")
                link = self.config.bot_dashboard_url(bot.id)
                await message.reply_text(
                    f'<a href="{escape(link, quote=True)}">{escape(symbol)} bot</a> '
                    "has an in-flight or unconfirmed operation. Inspect it before "
                    "sending another close.",
                    parse_mode="HTML",
                )
                return
        except Exception as error:
            self.store.finish_panic_command(
                chat_id, message_id, status="failed", error=type(error).__name__
            )
            await message.reply_text("Could not select a bot. No panic close was sent.")
            return
        await to_thread(
            self.api.log,
            bot.id,
            f"Telegram {command} {symbol} from user {user.id}, message {message_id}: panic close requested",
        )
        try:
            await to_thread(self.api.panic_close, bot.id, symbol)
        except Exception as error:
            # The API may have accepted a write even when its response was lost.
            self.store.finish_panic_command(
                chat_id, message_id, status="uncertain", error=type(error).__name__
            )
            await to_thread(
                self.api.log,
                bot.id,
                "Panic close failed or is unconfirmed; inspect the bot before retrying",
            )
            link = self.config.bot_dashboard_url(bot.id)
            result = (
                f'Panic close for <a href="{escape(link, quote=True)}">'
                f"{escape(symbol)} bot</a> could not be confirmed. "
                "Inspect the bot before retrying."
            )
        else:
            self.store.finish_panic_command(chat_id, message_id, status="completed")
            await to_thread(
                self.api.log, bot.id, "Panic close confirmed; bot deactivated"
            )
            link = self.config.bot_dashboard_url(bot.id)
            result = (
                f'Panic close confirmed: <a href="{escape(link, quote=True)}">'
                f"{escape(symbol)} bot</a> is deactivated with no remaining position."
            )
        await message.reply_text(result, parse_mode="HTML")
