"""Telegram parameter proposals, with approval tied to a persisted message."""

import logging
import re
from asyncio import sleep, to_thread
from html import escape
from time import time
from uuid import UUID

from telegram import (
    Bot,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes

from agent.exit.proposals import (
    ExitProposal,
)
from agent.entry.proposals import EntryProposal
from agent.shared.config import APPROVAL_TIMEOUT_SECONDS, Config
from agent.shared.production import ProductionApi, bot_status_value
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import send_html_message

BOT_STATUS_POLL_SECONDS = 15

CALLBACK_PATTERN = r"^exit:([a-f0-9]{32}):(approve|deny)$"
ENTRY_CALLBACK_PATTERN = r"^entry:([a-f0-9]{32}):(approve|deny)$"
logger = logging.getLogger(__name__)


async def send_proposal(
    bot: Bot,
    config: Config,
    store: WorkflowStore,
    api: ProductionApi,
    proposal: ExitProposal,
) -> ExitProposal:
    if proposal.expires_at <= time():
        raise ValueError("The proposal has expired")
    if store.awaiting_response(proposal.bot_id, time()):
        raise ValueError("This bot already has an update awaiting a response")
    link = config.bot_dashboard_url(proposal.bot_id)
    lines = [
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a></b>',
        "",
    ]
    lines.extend(
        f"<b>{key}</b>: {str(getattr(proposal.before, key)).removesuffix('.0')} → "
        f"<b>{str(value).removesuffix('.0')}</b>"
        for key, value in proposal.changes.items()
    )
    buttons = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✅ Approve",
                    callback_data=f"exit:{proposal.id}:approve",
                    style="success",
                ),
                InlineKeyboardButton(
                    "❌ Deny", callback_data=f"exit:{proposal.id}:deny", style="danger"
                ),
            ]
        ]
    )
    store.create(proposal.model_dump(mode="json"), config.chat_id)
    try:
        message = await send_html_message(
            bot,
            chat_id=config.chat_id,
            text="\n".join(lines),
            reply_markup=buttons,
        )
    except TelegramError as error:
        store.finish(proposal.id, applied=False, error=type(error).__name__)
        await to_thread(
            api.log,
            proposal.bot_id,
            f"Telegram proposal {proposal.id} could not be delivered "
            f"({type(error).__name__}); nothing will be applied",
        )
        raise RuntimeError(
            f"Telegram delivery failed ({type(error).__name__})"
        ) from None
    delivered = proposal.model_copy(
        update={"expires_at": time() + APPROVAL_TIMEOUT_SECONDS}
    )
    store.attach_message(delivered.model_dump(mode="json"), message.message_id)
    await to_thread(
        api.log,
        proposal.bot_id,
        f"Telegram proposal {proposal.id} sent for approval: {proposal.changes}, "
        f"from {proposal.before.model_dump()}; expires in "
        f"{APPROVAL_TIMEOUT_SECONDS // 60} minutes",
    )
    return delivered


async def send_auto_approval_notice(
    bot: Bot,
    config: Config,
    proposal: ExitProposal,
    *,
    success: bool,
    error: str | None = None,
) -> None:
    """Report the result of an authorized temporary automatic update."""
    link = config.bot_dashboard_url(proposal.bot_id)
    status = (
        "✅ <b>AUTO-APPROVED · parameters updated</b>"
        if success
        else "⚠️ <b>AUTO-APPROVAL FAILED · inspect before retrying</b>"
    )
    lines = [
        f'<b><a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a></b>',
        status,
        *(
            [f"Reason: {escape(error)}"]
            if error
            else [
                f"<b>{key}</b>: {getattr(proposal.before, key):g} → <b>{value:g}</b>"
                for key, value in proposal.changes.items()
            ]
        ),
        f'<a href="{escape(link, quote=True)}">Open bot dashboard</a>',
    ]
    await send_html_message(bot, config.chat_id, "\n".join(lines), None)


async def cleanup_proposals(
    bot: Bot, store: WorkflowStore, api: ProductionApi, now: float
) -> None:
    # Expire atomically before touching Telegram so late clicks cannot race cleanup.
    for message in store.completed_messages(now):
        try:
            await bot.edit_message_reply_markup(
                chat_id=message.chat_id,
                message_id=message.message_id,
                reply_markup=None,
            )
        except BadRequest as error:
            if not (
                "message is not modified" in str(error).lower()
                or "message to edit not found" in str(error).lower()
            ):
                logger.warning(
                    "Proposal button cleanup rejected: %s", message.proposal_id
                )
                continue
        except TelegramError as error:
            logger.warning(
                "Proposal button cleanup failed: %s (%s)",
                message.proposal_id,
                type(error).__name__,
            )
            continue
        store.mark_buttons_removed(message.proposal_id)
        if message.status in {"expired", "superseded"}:
            reason = (
                "expired without a response"
                if message.status == "expired"
                else "was superseded"
            )
            await to_thread(
                api.log,
                UUID(message.bot_id),
                f"Telegram proposal {message.proposal_id} {reason}; nothing was applied",
            )
    store.prune_completed(now)


async def maintain_proposals(
    bot: Bot,
    store: WorkflowStore,
    api: ProductionApi,
    entry_store: WorkflowStore | None = None,
    *,
    config: Config,
) -> None:
    last_status_poll = 0.0
    while True:
        try:
            await cleanup_proposals(bot, store, api, time())
            if entry_store is not None:
                for message in entry_store.completed_messages(time()):
                    try:
                        await bot.edit_message_reply_markup(
                            chat_id=message.chat_id,
                            message_id=message.message_id,
                            reply_markup=None,
                        )
                    except BadRequest as error:
                        if not (
                            "message is not modified" in str(error).lower()
                            or "message to edit not found" in str(error).lower()
                        ):
                            continue
                    except TelegramError:
                        continue
                    entry_store.mark_buttons_removed(message.proposal_id)
                entry_store.prune_completed(time())
            now = time()
            if now - last_status_poll >= BOT_STATUS_POLL_SECONDS:
                await poll_bot_status_watches(bot, store, api, config)
                last_status_poll = now
        except Exception as error:
            logger.error("Proposal cleanup failed (%s)", type(error).__name__)
        await sleep(1)


async def poll_bot_status_watches(
    bot: Bot,
    store: WorkflowStore,
    api: ProductionApi,
    config: Config,
) -> None:
    """Poll pinned bot UUIDs and deliver durable status-change notifications."""
    for watch in store.watched_bot_statuses():
        try:
            current = await to_thread(api.get_bot, UUID(watch["bot_id"]))
            store.observe_bot_status(
                current.id, current.pair, bot_status_value(current.status), time()
            )
        except Exception as error:
            logger.warning(
                "Bot status check failed (%s, %s)",
                watch["bot_id"],
                type(error).__name__,
            )
    for event in store.pending_bot_status_events():
        link = config.bot_dashboard_url(event["bot_id"])
        try:
            await bot.send_message(
                chat_id=config.chat_id,
                text=(
                    f'<a href="{escape(link, quote=True)}">'
                    f"{escape(event['symbol'])}</a> status: "
                    f"{escape(event['previous_status'])} → "
                    f"{escape(event['current_status'])}"
                ),
                parse_mode="HTML",
            )
        except TelegramError as error:
            logger.warning(
                "Bot status notification failed (%s, %s)",
                event["bot_id"],
                type(error).__name__,
            )
            continue
        store.mark_bot_status_event_notified(event["id"], time())


class ApprovalHandler:
    callback_pattern = CALLBACK_PATTERN

    def __init__(
        self, config: Config, store: WorkflowStore, api: ProductionApi
    ) -> None:
        self.config = config
        self.store = store
        self.api = api

    async def claim(self, update: Update):
        query = update.callback_query
        if query is None:
            return
        if query.from_user.id != self.config.approver_id:
            await query.answer(
                "Only the configured approver can decide.", show_alert=True
            )
            return
        message = query.message
        if message is None or message.chat.id != self.config.chat_id:
            await query.answer(
                "This proposal does not belong to this chat.", show_alert=True
            )
            return
        match = re.fullmatch(self.callback_pattern, query.data or "")
        if match is None:
            await query.answer("Unknown proposal.")
            return
        proposal_id, action = match.groups()
        payload = self.store.decide(
            proposal_id,
            approve=action == "approve",
            chat_id=message.chat.id,
            message_id=message.message_id,
            user_id=query.from_user.id,
            now=time(),
        )
        if payload is None:
            await query.answer(
                "This proposal has expired or was already handled.", show_alert=True
            )
            return
        return query, payload, action

    async def handle(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        claimed = await self.claim(update)
        if claimed is None:
            return
        query, payload, action = claimed
        message = query.message
        proposal = ExitProposal.model_validate(payload)
        try:
            await query.answer("Updating bot…" if action == "approve" else "Denied.")
        except TelegramError as error:
            logger.warning(
                "Could not acknowledge proposal %s (%s)",
                proposal.id,
                type(error).__name__,
            )
        await to_thread(
            self.api.log,
            proposal.bot_id,
            f"Telegram proposal {proposal.id} "
            f"{'approved' if action == 'approve' else 'denied'} by user "
            f"{query.from_user.id}",
        )
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except TelegramError:
            logger.warning("Could not remove proposal buttons: %s", proposal.id)
        else:
            self.store.mark_buttons_removed(proposal.id)
        if action == "deny":
            return
        try:
            await to_thread(
                self.api.update_deal,
                bot_id=proposal.bot_id,
                symbol=proposal.symbol,
                before=proposal.before.model_dump(),
                after=proposal.after.model_dump(),
                expires_at=proposal.expires_at,
            )
        except Exception as error:
            # A timed-out write may have succeeded. Never retry approval writes.
            self.store.finish(proposal.id, applied=False, error=type(error).__name__)
            await to_thread(
                self.api.log,
                proposal.bot_id,
                f"Update deal for proposal {proposal.id} failed or is unconfirmed "
                f"({type(error).__name__}); inspect the bot before retrying",
            )
            logger.error(
                "Proposal %s needs inspection (%s)", proposal.id, type(error).__name__
            )
            result = "Update could not be confirmed. Check the bot before trying again."
        else:
            self.store.finish(proposal.id, applied=True)
            await to_thread(
                self.api.log,
                proposal.bot_id,
                f"Update deal applied for proposal {proposal.id}: {proposal.changes}",
            )
            result = "Parameters updated."
        await context.bot.send_message(
            chat_id=self.config.chat_id,
            text=result,
            reply_to_message_id=message.message_id,
        )


class EntryApprovalHandler(ApprovalHandler):
    callback_pattern = ENTRY_CALLBACK_PATTERN

    async def handle(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        claimed = await self.claim(update)
        if claimed is None:
            return
        query, payload, action = claimed
        proposal = EntryProposal.model_validate(payload)
        try:
            await query.answer("Opening bot…" if action == "approve" else "Denied.")
        except TelegramError as error:
            logger.warning(
                "Could not acknowledge entry %s (%s)", proposal.id, type(error).__name__
            )
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except TelegramError:
            logger.warning("Could not remove entry buttons: %s", proposal.id)
        else:
            self.store.mark_buttons_removed(proposal.id)
        if action == "deny":
            self.store.record_assessment(
                proposal.symbol,
                payload,
                {"action": "DENIED", "proposal_id": proposal.id},
            )
            return
        created_ids = []

        def remember_created(bot_id):
            self.store.pin_created_entry(proposal.id, bot_id)
            created_ids.append(str(bot_id))

        try:
            opened = await to_thread(
                self.api.open_entry,
                proposal.parameters,
                proposal.expires_at,
                remember_created,
            )
        except Exception as error:
            self.store.finish(proposal.id, applied=False, error=type(error).__name__)
            self.store.record_assessment(
                proposal.symbol,
                payload,
                {
                    "action": "ENTRY_FAILED",
                    "proposal_id": proposal.id,
                    "created_bot_id": created_ids[0] if created_ids else None,
                    "error": type(error).__name__,
                },
            )
            dashboard = (
                self.config.bot_dashboard_url(created_ids[0])
                if created_ids
                else f"{self.config.terminal_url}/bots"
            )
            destination = (
                "Inspect created bot" if created_ids else "Inspect bot dashboard"
            )
            result = (
                f"Entry for {escape(proposal.symbol)} failed or could not be "
                f'confirmed. <a href="{escape(dashboard, quote=True)}">'
                f"{destination}</a> before retrying."
            )
        else:
            self.store.finish(proposal.id, applied=True)
            self.store.record_assessment(
                proposal.symbol,
                payload,
                {
                    "action": "ENTRY_OPENED",
                    "proposal_id": proposal.id,
                    "created_bot_id": str(opened.id),
                },
            )
            link = self.config.bot_dashboard_url(opened.id)
            result = (
                f"Entry for {escape(proposal.symbol)}: "
                f"{escape(str(getattr(opened.status, 'value', opened.status)))}. "
                f'<a href="{escape(link, quote=True)}">Open bot dashboard</a>.'
            )
        await context.bot.send_message(
            chat_id=self.config.chat_id,
            text=result,
            reply_to_message_id=query.message.message_id,
            parse_mode="HTML",
        )
