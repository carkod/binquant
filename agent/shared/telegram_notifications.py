"""Shared Telegram delivery and sanitized error reporting for both workflows."""

import logging
from typing import Any, Self

from telegram import Bot, InlineKeyboardMarkup, LinkPreviewOptions, Message
from telegram.constants import ParseMode

from agent.shared.config import Config

logger = logging.getLogger(__name__)


class PaperNotifier:
    """Sends paper notices through the legacy bot, labelled [PAPER].

    Paper writes never wait for Telegram, so a disabled or unconfigured
    delivery drops the message.
    """

    def __init__(self, token: str, *, deliver: bool) -> None:
        self.token = token
        self.deliver = deliver

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def send_message(self, *, text: str, **kwargs: Any) -> Any:
        if not self.deliver:
            return None
        if not self.token:
            logger.warning("Set TELEGRAM_BOT_KEY to receive paper notices")
            return None
        async with Bot(self.token) as bot:
            return await bot.send_message(text=f"<b>[PAPER]</b>\n{text}", **kwargs)


Notifier = Bot | PaperNotifier


async def send_html_message(
    bot: Notifier,
    chat_id: int,
    text: str,
    reply_markup: InlineKeyboardMarkup | None,
) -> Message | None:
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
