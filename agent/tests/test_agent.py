import asyncio
from copy import deepcopy
from dataclasses import replace
import json
from time import sleep, time
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest
from pybinbot import BinbotApi, BotModel, BotResponse, DealType, MarketType, OrderStatus

from agent.exit.proposals import (
    ExitDecision,
    ExitParameters,
    ExitProposal,
    exit_parameters,
)
from agent.exit import worker as exit_worker
from agent.shared.config import Config
from agent.shared.production import (
    ProductionApi,
    ProductionApiError,
    validate_manual_bot,
)
from agent.shared.store import WorkflowStore


@pytest.fixture(autouse=True)
def no_service_login():
    """BinbotApi logs in when constructed; tests must never reach production."""
    with patch.object(BinbotApi, "_login_service_account"):
        yield


@pytest.fixture
def config(monkeypatch):
    from agent.shared import config as config_module

    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    monkeypatch.setattr(
        config_module,
        "environ",
        {
            "BINBOT_API_BASE": "https://api.production.example",
            "BINBOT_TERMINAL_URL": "https://production.example",
            "SERVICE_EMAIL": "service@production.example",
            "SERVICE_PASSWORD": "private-service-password",
            "TELEGRAM_AGENT_BOT_KEY": "private-telegram-token",
            "TELEGRAM_USER_ID": "123",
        },
    )
    return Config()


def test_auto_approval_expiry_is_loaded_as_timezone_aware_iso8601(monkeypatch):
    import agent.shared.config as config_module

    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    monkeypatch.setattr(
        config_module,
        "environ",
        {
            "BINBOT_API_BASE": "https://api.production.example",
            "SERVICE_EMAIL": "service@example.com",
            "SERVICE_PASSWORD": "password",
            "TELEGRAM_AGENT_BOT_KEY": "token",
            "TELEGRAM_USER_ID": "123",
            "AI_WORKFLOW_AUTO_APPROVE_UNTIL": "2026-12-05T06:42:36Z",
        },
    )

    loaded = config_module.Config()

    assert loaded.auto_approve_until is not None
    assert loaded.auto_approval_active(loaded.auto_approve_until - 1)
    assert not loaded.auto_approval_active(loaded.auto_approve_until)


@pytest.fixture
def bot():
    return BotModel(
        id=uuid4(),
        pair="XBTUSDTM",
        market_type=MarketType.FUTURES,
        name="terminal",
        status="active",
        stop_loss=3,
        trailing_profit=4,
        trailing_deviation=2,
        fiat_order_size=20,
        futures_leverage=3,
        deal={"opening_price": 100, "trailing_stop_loss_price": 102},
        orders=[
            {
                "order_type": "market",
                "time_in_force": "GTC",
                "order_id": "entry-1",
                "order_side": "buy",
                "pair": "XBTUSDTM",
                "qty": 1,
                "price": 100,
                "deal_type": DealType.base_order,
                "status": OrderStatus.FILLED,
            }
        ],
    )


@pytest.fixture
def proposal(bot):
    return ExitProposal(
        bot_id=bot.id,
        symbol=bot.pair,
        before=exit_parameters(bot),
        after=ExitParameters(stop_loss=2.5, trailing_profit=4, trailing_deviation=1),
        expires_at=time() + 900,
    )


@pytest.fixture
def store(tmp_path):
    return WorkflowStore(tmp_path / "state.sqlite3")


def test_configuration_loads_production_service_login_with_shell_precedence(
    tmp_path, monkeypatch
):
    from agent.shared import config as config_module

    repository = tmp_path / "binquant"
    agent_dir = repository / "agent"
    agent_dir.mkdir(parents=True)
    (repository / ".env").write_text(
        "BINBOT_API_BASE=https://api.binfile.example\n"
        "BINBOT_TERMINAL_URL=https://dashboard.production.example\n"
        "TELEGRAM_AGENT_BOT_KEY=test-agent-token\n"
        "TELEGRAM_USER_ID=123\n"
        "SERVICE_EMAIL=service@production.example\n"
        "SERVICE_PASSWORD=base-password\n"
    )
    (repository / ".env.local").write_text(
        "BINBOT_API_BASE=https://api.production.example/\nSERVICE_PASSWORD=from-file\n"
    )
    monkeypatch.setattr(config_module, "REPOSITORY_DIR", repository)
    (agent_dir / ".env").write_text("SERVICE_PASSWORD=wrong-agent-password\n")
    monkeypatch.setattr(config_module, "environ", {"SERVICE_PASSWORD": "shell-pass"})
    loaded = Config()
    assert loaded.api_base_url == "https://api.production.example"
    assert loaded.service_password == "shell-pass"
    assert loaded.terminal_url == "https://dashboard.production.example"
    assert loaded.approver_id == 123
    assert loaded.has_environment_overrides
    assert loaded.telegram_token == "test-agent-token"
    assert "shell-pass" not in repr(loaded)
    assert "test-agent-token" not in repr(loaded)
    monkeypatch.setattr(config_module, "environ", {})
    loaded_from_files = Config()
    assert loaded_from_files.service_password == "from-file"
    assert not loaded_from_files.has_environment_overrides


@pytest.mark.asyncio
async def test_config_checks_telegram_webhook_before_long_polling(config, monkeypatch):
    from agent.shared import config as config_module

    telegram = AsyncMock()
    telegram.__aenter__.return_value = telegram
    telegram.get_webhook_info.return_value = Mock(url="https://webhook.example")
    monkeypatch.setattr(config_module, "Bot", Mock(return_value=telegram))

    with pytest.raises(RuntimeError, match="already has a webhook"):
        await config.check_telegram()

    telegram.get_webhook_info.assert_awaited_once_with()


@pytest.mark.parametrize(
    "overrides,changed",
    [
        ({"BINBOT_API_BASE": "https://api.production.example"}, False),
        ({"BINBOT_TERMINAL_URL": "https://production.example/"}, False),
        ({"TELEGRAM_USER_ID": "00123"}, False),
        ({"AI_WORKFLOW_AUTO_APPROVE_UNTIL": "2026-12-05T01:00:00+01:00"}, False),
        ({"BINBOT_API_BASE": "https://api.other.example"}, True),
        ({"SERVICE_PASSWORD": "different-password"}, True),
    ],
)
@pytest.mark.usefixtures("config")
def test_environment_override_guard_compares_effective_settings(
    monkeypatch, overrides, changed
):
    from agent.shared import config as config_module

    file_values = {
        **config_module.environ,
        "BINBOT_API_BASE": "https://api.production.example/",
        "AI_WORKFLOW_AUTO_APPROVE_UNTIL": "2026-12-05T00:00:00Z",
    }
    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: file_values)
    monkeypatch.setattr(config_module, "environ", overrides)

    assert Config().has_environment_overrides is changed


def test_shell_only_configuration_blocks_background_startup(config):
    assert config.has_environment_overrides


@pytest.mark.parametrize("agent_token", [None, ""])
def test_configuration_requires_a_dedicated_agent_telegram_token(
    tmp_path, monkeypatch, agent_token
):
    from agent.shared import config as config_module

    monkeypatch.setattr(config_module, "REPOSITORY_DIR", tmp_path)
    monkeypatch.setattr(config_module, "dotenv_values", lambda _path: {})
    values = {
        "BINBOT_API_BASE": "https://api.production.example",
        "SERVICE_EMAIL": "service@production.example",
        "SERVICE_PASSWORD": "service-password",
        "TELEGRAM_BOT_KEY": "signal-token",
        "TELEGRAM_USER_ID": "123",
    }
    if agent_token is not None:
        values["TELEGRAM_AGENT_BOT_KEY"] = agent_token
    monkeypatch.setattr(config_module, "environ", values)

    with pytest.raises(
        ValueError, match="Missing configuration: TELEGRAM_AGENT_BOT_KEY"
    ):
        Config()


def test_config_builds_bot_dashboard_link_from_its_terminal_url(config):
    assert (
        config.bot_dashboard_url("bot-123")
        == "https://production.example/bots/futures/edit/bot-123"
    )


def production(config, bot_reads):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bot.side_effect = bot_reads
    api.client.edit_bot.return_value = BotResponse(message="Successfully edited bot.")
    api.client.activate_bot.return_value = BotResponse(
        message="Successfully updated bot."
    )
    return api


def test_approval_uses_terminal_save_then_update_deal_without_changing_sizing(
    config, bot, proposal
):
    original = deepcopy(bot)
    saved = bot.model_copy(update={**proposal.after.model_dump(), "name": "agent"})
    api = production(config, [bot, saved, saved])
    api.update_deal(
        bot_id=proposal.bot_id,
        symbol=proposal.symbol,
        before=proposal.before.model_dump(),
        after=proposal.after.model_dump(),
        expires_at=proposal.expires_at,
    )
    writes = [
        call[0]
        for call in api.client.mock_calls
        if call[0] in {"edit_bot", "activate_bot"}
    ]
    assert writes == ["edit_bot", "activate_bot"]
    bot_id, body = api.client.edit_bot.call_args.args
    assert bot_id == str(bot.id)
    assert body["stop_loss"] == 2.5
    assert body["trailing_deviation"] == 1
    assert body["trailing_profit"] == 4
    assert body["fiat_order_size"] == original.fiat_order_size
    assert body["futures_leverage"] == original.futures_leverage
    assert body["dynamic_position_sizing"] == original.dynamic_position_sizing
    assert body["name"] == "agent"
    api.client.activate_bot.assert_called_once_with(str(bot.id))
    assert bot == original


def test_rejected_update_deal_is_reported_as_a_failure(config, bot, proposal):
    saved = bot.model_copy(update={**proposal.after.model_dump(), "name": "agent"})
    api = production(config, [bot, saved, saved])
    api.client.activate_bot.return_value = BotResponse(
        message="Conditional entry closed", error=1
    )
    with pytest.raises(ProductionApiError, match="rejected the Update deal"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )


@pytest.mark.parametrize("slow_operation", ["edit", "log", "read"])
def test_exit_activation_rechecks_deadline_after_save(
    config, bot, proposal, monkeypatch, slow_operation
):
    clock = [100.0]
    monkeypatch.setattr("agent.shared.production.time", lambda: clock[0])
    saved = bot.model_copy(update={**proposal.after.model_dump(), "name": "agent"})
    api = production(config, [])
    reads = iter([bot, saved])

    def read_bot(_bot_id):
        result = next(reads)
        if result is saved and slow_operation == "read":
            clock[0] = 102.0
        return result

    def edit_bot(*_args):
        if slow_operation == "edit":
            clock[0] = 102.0
        return BotResponse(message="Successfully edited bot.")

    def log(*_args):
        if slow_operation == "log":
            clock[0] = 102.0

    api.client.get_bot.side_effect = read_bot
    api.client.edit_bot.side_effect = edit_bot
    api.log = Mock(side_effect=log)
    with pytest.raises(ValueError, match="expired after saving"):
        api.update_deal(
            bot_id=bot.id,
            symbol=bot.pair,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=101.0,
        )
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_not_called()


def test_rejected_edit_does_not_activate_or_claim_success(config, bot, proposal):
    api = production(config, [bot])
    api.client.edit_bot.return_value = BotResponse(message="Edit rejected", error=1)
    with pytest.raises(ProductionApiError, match="rejected the bot edit"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.activate_bot.assert_not_called()


def test_changed_bot_parameters_require_a_new_proposal(config, bot, proposal):
    api = production(config, [bot.model_copy(update={"stop_loss": 2})])
    with pytest.raises(ValueError, match="parameters changed"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.edit_bot.assert_not_called()
    api.client.activate_bot.assert_not_called()


def test_bot_that_closes_between_save_and_activation_is_not_reactivated(
    config, bot, proposal
):
    closed = bot.model_copy(update={"status": "completed"})
    api = production(config, [bot, closed])
    with pytest.raises(ValueError, match="active futures"):
        api.update_deal(
            bot_id=proposal.bot_id,
            symbol=proposal.symbol,
            before=proposal.before.model_dump(),
            after=proposal.after.model_dump(),
            expires_at=proposal.expires_at,
        )
    api.client.edit_bot.assert_called_once()
    api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize(
    "changes",
    [
        {"name": "top_gainer_short"},
        {"status": "completed"},
        {"market_type": MarketType.SPOT},
        {"orders": []},
    ],
)
def test_parameter_updates_require_an_open_managed_futures_bot(bot, changes):
    with pytest.raises(ValueError):
        validate_manual_bot(bot.model_copy(update=changes))


def test_agent_created_bot_is_eligible_for_approved_exit_updates(bot):
    validate_manual_bot(bot.model_copy(update={"name": "agent"}))


@pytest.mark.parametrize(
    "changes",
    [
        {"dynamic_position_sizing": True, "take_profit": 5},
    ],
)
def test_approved_updates_apply_whatever_the_terminal_bot_trailing_or_sizing(
    bot, changes
):
    validate_manual_bot(bot.model_copy(update=changes))


@pytest.mark.parametrize(
    "values",
    [
        {"stop_loss": float("nan"), "trailing_profit": 4, "trailing_deviation": 1},
        {"stop_loss": 2, "trailing_profit": 1, "trailing_deviation": 2},
        {"stop_loss": 0, "trailing_profit": 4, "trailing_deviation": 1},
    ],
)
def test_proposals_require_finite_parameters_and_a_valid_trailing_gap(proposal, values):
    payload = proposal.model_dump()
    payload["after"] = values
    with pytest.raises(ValueError):
        ExitProposal.model_validate(payload)


@pytest.mark.asyncio
async def test_temporary_auto_approval_updates_and_reports_without_buttons(
    tmp_path, config, bot, store, monkeypatch
):
    now = time()
    monkeypatch.setattr(exit_worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(exit_worker, "time", lambda: now)
    path = exit_worker.evidence_path(bot.id)
    path.write_text(
        json.dumps(
            {
                "evidence": {"captured_at": now},
                "parameters": exit_parameters(bot).model_dump(),
            }
        )
    )
    api = Mock()
    api.get_bot.return_value = bot
    telegram = Mock(send_message=AsyncMock())
    temporary_config = replace(config, auto_approve_until=now + 30)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=bot.stop_loss,
            trailing_profit=bot.trailing_profit,
            trailing_deviation=1.5,
        ),
        methods=["structure"],
        timeframes=["15m", "5m"],
        reason="Preserve gains with a tighter trail.",
    )

    result = await exit_worker.submit_decision(
        temporary_config, api, store, telegram, bot.id, decision
    )

    assert result["status"] == "auto-approved"
    api.update_deal.assert_called_once()
    assert api.update_deal.call_args.kwargs["expires_at"] <= now + 30
    message = telegram.send_message.await_args.kwargs
    assert "AUTO-APPROVED" in message["text"]
    assert f"/bots/futures/edit/{bot.id}" in message["text"]
    assert message["reply_markup"] is None


@pytest.mark.asyncio
async def test_cancelled_auto_exit_waits_for_write_and_settles_claim(
    tmp_path, config, bot, store, monkeypatch
):
    now = time()
    monkeypatch.setattr(exit_worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(exit_worker, "time", lambda: now)
    exit_worker.evidence_path(bot.id).write_text(
        json.dumps(
            {
                "evidence": {"captured_at": now},
                "parameters": exit_parameters(bot).model_dump(),
            }
        )
    )
    api = Mock()
    api.get_bot.return_value = bot
    api.update_deal.side_effect = lambda **_kwargs: sleep(0.05)
    decision = ExitDecision(
        action="UPDATE",
        parameters=ExitParameters(
            stop_loss=bot.stop_loss,
            trailing_profit=bot.trailing_profit,
            trailing_deviation=1.5,
        ),
        methods=["structure"],
        timeframes=["15m"],
        reason="Tighten the trailing deviation.",
    )
    task = asyncio.create_task(
        exit_worker.submit_decision(
            replace(config, auto_approve_until=now + 30),
            api,
            store,
            Mock(send_message=AsyncMock()),
            bot.id,
            decision,
        )
    )
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.recent_status()[0]["status"] == "applied"
