"""Shared Telegram delivery and sanitized error reporting for both workflows."""

from telegram import Bot, InlineKeyboardMarkup, LinkPreviewOptions, Message
from telegram.constants import ParseMode

from agent.shared.config import Config


async def send_html_message(
    bot: Bot,
    chat_id: int,
    text: str,
    reply_markup: InlineKeyboardMarkup | None,
) -> Message:
    """Use consistent HTML and link previews; callers own uncertain-send handling."""
    if Config.is_staging():
        text = f"<b>[STAGING]</b>\n{text}"
    return await bot.send_message(
        chat_id=chat_id,
        text=text,
        parse_mode=ParseMode.HTML,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
        reply_markup=reply_markup,
    )
