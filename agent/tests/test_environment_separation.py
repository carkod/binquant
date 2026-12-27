"""Staging and production agents must not reach or disturb each other."""

from unittest.mock import AsyncMock

import pytest

from agent.shared import config as config_module
from agent.shared import schedule
from agent.shared.config import Config
from agent.shared.telegram_notifications import send_html_message

PRODUCTION_API = "https://api.terminal.binbot.in"
STAGING_API = "http://localhost:8008"


@pytest.fixture
def settings(tmp_path, monkeypatch):
    """Point Config at an isolated checkout that reads only these values."""

    def apply(env: str, api: str, checkout: str = "binquant") -> None:
        monkeypatch.setattr(config_module, "REPOSITORY_DIR", tmp_path / checkout)
        monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
        monkeypatch.setattr(
            config_module,
            "environ",
            {
                "ENV": env,
                "BINBOT_API_BASE": api,
                "BINBOT_API_TOKEN": "api-token",
                "SERVICE_EMAIL": "service@example.com",
                "SERVICE_PASSWORD": "password",
                "TELEGRAM_AGENT_BOT_KEY": "agent-token",
                "TELEGRAM_USER_ID": "123",
            },
        )

    return apply


@pytest.mark.parametrize(
    "env,api,checkout",
    [
        ("production", PRODUCTION_API, "binquant"),
        ("development", PRODUCTION_API, "binquant"),
        ("staging", STAGING_API, "binquant-staging"),
    ],
)
def test_each_environment_loads_with_its_own_api(settings, env, api, checkout):
    settings(env, api, checkout)

    assert Config().api_base_url == api
    assert Config.load_credentials() == (api, "api-token")


@pytest.mark.parametrize(
    "env,api,checkout",
    [
        ("staging", PRODUCTION_API, "binquant-staging"),
        ("staging", "https://terminal.binbot.in/api", "binquant"),
        ("production", PRODUCTION_API, "binquant-staging"),
        ("", STAGING_API, "binquant-staging"),
    ],
)
@pytest.mark.parametrize("load", [Config, Config.load_credentials])
def test_staging_cannot_reach_production(settings, env, api, checkout, load):
    settings(env, api, checkout)

    with pytest.raises(ValueError, match="staging"):
        load()


@pytest.mark.parametrize(
    "env,service,label",
    [
        (
            "production",
            "binquant-entry-assessments.service",
            "in.binquant.entry-assessments",
        ),
        (
            "staging",
            "binquant-staging-entry-assessments.service",
            "in.binquant.staging.entry-assessments",
        ),
    ],
)
def test_schedule_names_are_separate_per_environment(settings, env, service, label):
    settings(env, STAGING_API)

    assert schedule._systemd_names("entry")[0] == service
    assert schedule._launchd_label("entry") == label


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "env,text",
    [("production", "Entry"), ("staging", "<b>[STAGING]</b>\nEntry")],
)
async def test_telegram_marks_staging_messages(settings, env, text):
    settings(env, STAGING_API)
    bot = AsyncMock()

    await send_html_message(bot, 123, "Entry", None)

    assert bot.send_message.await_args.kwargs["text"] == text
