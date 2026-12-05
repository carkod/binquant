"""Telegram notices, legacy button cleanup, and bot-status notifications."""

import logging
from asyncio import sleep, to_thread
from html import escape
from time import time
from uuid import UUID

from telegram import Bot
from telegram.error import BadRequest, TelegramError

from agent.exit.proposals import (
    ExitProposal,
)
from agent.shared.config import Config
from agent.shared.production import ProductionApi, bot_status_value
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import send_html_message

BOT_STATUS_POLL_SECONDS = 15

logger = logging.getLogger(__name__)


async def send_exit_notice(
    bot: Bot,
    config: Config,
    proposal: ExitProposal,
    *,
    status_line: str,
) -> None:
    link = config.bot_dashboard_url(proposal.bot_id)
    lines = [
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a></b>',
        "",
        f"<b>{escape(status_line)}</b>",
    ]
    lines.extend(
        f"<b>{key}</b>: {str(getattr(proposal.before, key)).removesuffix('.0')} → "
        f"<b>{str(value).removesuffix('.0')}</b>"
        for key, value in proposal.changes.items()
    )
    try:
        await send_html_message(
            bot,
            chat_id=config.chat_id,
            text="\n".join(lines),
            reply_markup=None,
        )
    except TelegramError as error:
        raise RuntimeError(
            f"Telegram delivery failed ({type(error).__name__})"
        ) from None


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
    # Retire completed or legacy messages before removing their old keyboards.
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
    legacy_approvals_disabled = False
    while True:
        try:
            if not legacy_approvals_disabled:
                for proposal_store in (store, entry_store):
                    if proposal_store is None:
                        continue
                    for message in proposal_store.disable_pending_approvals():
                        try:
                            await bot.edit_message_reply_markup(
                                chat_id=message.chat_id,
                                message_id=message.message_id,
                                reply_markup=None,
                            )
                        except TelegramError as error:
                            logger.warning(
                                "Could not disable legacy approval buttons (%s)",
                                type(error).__name__,
                            )
                        else:
                            proposal_store.mark_buttons_removed(message.proposal_id)
                legacy_approvals_disabled = True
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
