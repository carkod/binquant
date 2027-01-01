"""Telegram result notices and bot-status notifications."""

import logging
from asyncio import to_thread
from html import escape
from time import time
from uuid import UUID

from pybinbot import Position
from telegram import Bot
from telegram.error import TelegramError

from agent.exit.proposals import (
    ExitProposal,
)
from agent.shared.config import Config
from agent.api.production import ProductionApi
from agent.api.utils import bot_status_value
from agent.shared.store import WorkflowStore
from agent.shared.telegram_notifications import Notifier, send_html_message

logger = logging.getLogger(__name__)


async def send_update_notice(
    bot: Notifier,
    config: Config,
    proposal: ExitProposal,
    *,
    position: Position,
    success: bool,
    error: str | None = None,
) -> None:
    """Report the result of an automatic update."""
    link = config.bot_dashboard_url(proposal.bot_id)
    status = (
        "<b>✅ PARAMETERS UPDATED</b>"
        if success
        else "<b>⚠️ UPDATE FAILED · inspect before retrying</b>"
    )
    lines = [
        status,
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(proposal.symbol)}</a> · {position.value.upper()}</b>',
        "",
        "• <b>Action</b>: trailing parameters saved and activated"
        if success
        else "• <b>Action</b>: trailing parameter update failed or unconfirmed",
        *[
            f"• <b>{key}</b>: {getattr(proposal.before, key):g}% → <b>{value:g}%</b>"
            for key, value in proposal.changes.items()
        ],
        *([f"• <b>Error</b>: {escape(error)}"] if error else []),
        f'<a href="{escape(link, quote=True)}">Open bot dashboard</a>',
    ]
    if proposal.reason:
        lines.extend(
            [
                "",
                "<blockquote expandable><b>Assessment</b>",
                escape(proposal.reason[:650]),
                "</blockquote>",
            ]
        )
    await send_html_message(bot, config.chat_id, "\n".join(lines), None)


async def poll_bot_status_watches(
    bot: Bot | None,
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
    if bot is None:
        return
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


async def send_assessed_take_profit_notice(
    bot: Notifier, config: Config, result: dict, reason: str
) -> None:
    """Report the existing configuration pipeline's saved/activated/uncertain outcome."""
    link = config.bot_dashboard_url(result["bot_id"])
    status = result["status"]
    lines = [
        f'<b><a href="{escape(link, quote=True)}">{escape(result["symbol"])}</a></b>',
        "✅ <b>Fixed take profit saved and activated</b>"
        if status == "take-profit-set"
        else f"⚠️ <b>Fixed take profit: {escape(status)}</b>",
        "Action: disable trailing; preserve emergency stop and sizing",
        f"Requested recovery target: {result['target_price']:g}",
        f"Assessment: {escape(reason[:650])}",
    ]
    if status == "take-profit-set":
        lines.extend(
            [
                f"Saved take_profit: {result['saved_take_profit_pct']:g}%",
                f"Saved target before native outward tick rounding: {result['saved_price_before_tick_rounding']:g}",
                "Binbot owns the exchange limit order; no agent price watcher or market fallback.",
            ]
        )
    elif status == "uncertain":
        lines.append(
            "Edit or activation unconfirmed; inspect saved settings and activation before releasing the lock."
        )
    elif status == "failed":
        lines.append("No confirmed configuration; inspect error before retrying.")
    if result.get("error"):
        lines.append(f"Error: {escape(result['error'])}")
    lines.append(f'<a href="{escape(link, quote=True)}">Open bot dashboard</a>')
    await send_html_message(bot, config.chat_id, "\n".join(lines), None)


async def send_assessed_close_notice(
    bot: Notifier, config: Config, result: dict, position: Position, reason: str
) -> None:
    """Report a close that the model decided, or why it is not confirmed."""
    link = config.bot_dashboard_url(result["bot_id"])
    closed = result["status"] == "closed"
    lines = [
        "<b>✅ BOT CLOSED · model decision</b>"
        if closed
        else "<b>⚠️ CLOSE NOT SENT · the bot will be reviewed again</b>"
        if result["status"] == "rejected"
        else "<b>⚠️ CLOSE NOT CONFIRMED · inspect before retrying</b>",
        f'<b>🔔 <a href="{escape(link, quote=True)}">{escape(result["symbol"])}</a> · {position.value.upper()}</b>',
        "",
        "• <b>Action</b>: position closed at market"
        if closed
        else f"• <b>Action</b>: market close {escape(result['status'])}",
        *(
            [f"• <b>Error</b>: {escape(result['error'])}"]
            if result.get("error")
            else []
        ),
        f'<a href="{escape(link, quote=True)}">Open bot dashboard</a>',
        "",
        "<blockquote expandable><b>Assessment</b>",
        escape(reason[:650]),
        "</blockquote>",
    ]
    await send_html_message(bot, config.chat_id, "\n".join(lines), None)
