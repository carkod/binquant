"""Shared Telegram delivery and sanitized error reporting for both workflows."""

import logging

from telegram import Bot, InlineKeyboardMarkup, LinkPreviewOptions, Message
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

logger = logging.getLogger(__name__)


async def send_html_message(
    bot: Bot,
    chat_id: int,
    text: str,
    reply_markup: InlineKeyboardMarkup | None,
) -> Message:
    """Use consistent HTML and link previews; callers own uncertain-send handling."""
    return await bot.send_message(
        chat_id=chat_id,
        text=text,
        parse_mode=ParseMode.HTML,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
        reply_markup=reply_markup,
    )


async def log_telegram_error(
    _update: object, context: ContextTypes.DEFAULT_TYPE
) -> None:
    # Client exception messages may include the bot token in a request URL.
    logger.error("Telegram handler failed (%s)", type(context.error).__name__)
