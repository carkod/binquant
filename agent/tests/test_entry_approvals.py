from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import AutotradeSettingsSchema, BotResponse, Status
from requests import Timeout
from telegram.error import BadRequest, TimedOut

from agent.entry.proposals import EntryProposal, gate_description, send_entry_proposal
from agent.exit.approvals import EntryApprovalHandler
from agent.shared.production import ProductionApi, ProductionApiError
from agent.tests.test_agent import bot as bot, config as config, store as store


@pytest.fixture
def entry_api(bot):
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.client.get_autotrade_settings.return_value = AutotradeSettingsSchema(
        exchange_id="kucoin",
        fiat="USDT",
        base_order_size=10,
        trailing=False,
        trailing_profit=2.3,
        trailing_deviation=1.63,
    )
    api.client.get_single_symbol.return_value = SimpleNamespace(futures_leverage=2)
    api.client.get_bots.return_value = []
    api.client.get_futures_position.return_value = SimpleNamespace(current_qty=0)
    api.client.get_available_fiat.return_value = 100
    p = api.entry_parameters(
        bot.pair, "long", 100, 97, trailing_profit=3.6, trailing_deviation=1.2
    )
    opened = bot.model_copy(
        update=p.model_dump(exclude={"status", "created_at", "updated_at"})
    )
    api.client.create_bot.return_value = BotResponse(
        error=0,
        message="created",
        data=opened.model_copy(update={"status": Status.inactive}),
    )
    api.client.activate_bot.return_value = BotResponse(
        error=0, message="activated", data=opened
    )
    api.client.get_bot.return_value = opened
    return api


@pytest.fixture
def entry_proposal(entry_api, bot):
    return EntryProposal(
        symbol=bot.pair,
        parameters=entry_api.entry_parameters(
            bot.pair, "long", 100, 97, trailing_profit=3.6, trailing_deviation=1.2
        ),
        score=58,
        available_funds=100,
        entry_price=100,
        invalidation_price=97,
        expires_at=time() + 60,
    )


@pytest.mark.parametrize(
    "enabled,expected", [(False, False), (True, True), (None, True)]
)
def test_telegram_delivery_defaults_on_unless_account_explicitly_disables_it(
    enabled, expected
):
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.client.get_autotrade_settings.return_value = SimpleNamespace(
        telegram_signals=enabled
    )

    assert api.telegram_delivery_enabled() is expected
    api.client.get_autotrade_settings.assert_called_once_with()


def callback(proposal, action="approve", user=123, chat=123, message=42):
    return SimpleNamespace(
        callback_query=SimpleNamespace(
            data=f"entry:{proposal.id}:{action}",
            from_user=SimpleNamespace(id=user),
            message=SimpleNamespace(chat=SimpleNamespace(id=chat), message_id=message),
            answer=AsyncMock(),
            edit_message_reply_markup=AsyncMock(),
        )
    )


def pending(store, proposal):
    payload = {**proposal.model_dump(mode="json"), "bot_id": proposal.symbol}
    store.create(payload, 123)
    store.attach_message(payload, 42)


def test_entry_parameters_reuse_settings_and_invalidation(entry_api):
    p = entry_api.entry_parameters(
        "SOLUSDTM", "short", 100, 104, trailing_profit=3.6, trailing_deviation=1.2
    )
    assert p.fiat_order_size == 10
    assert p.futures_leverage == 2
    assert p.stop_loss == 4
    assert p.trailing is True
    assert p.trailing_profit == 3.6 and p.trailing_deviation == 1.2
    assert p.name == "agent" and p.market_type == "FUTURES"
    assert p.dynamic_position_sizing is False
    assert entry_api.available_funds() == 100
    entry_api.client.get_available_fiat.assert_called_once_with("kucoin", fiat="USDT")
    scored = entry_api.entry_parameters(
        "SOLUSDTM",
        "short",
        100,
        104,
        futures_leverage=5,
        trailing_profit=3.6,
        trailing_deviation=1.2,
    )
    assert scored.futures_leverage == 5
    entry_api.client.create_bot.assert_not_called()


@pytest.mark.asyncio
async def test_compact_entry_message_has_only_terms_and_two_buttons(
    config, store, entry_proposal
):
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    await send_entry_proposal(telegram, config, store, entry_proposal)
    message = telegram.send_message.await_args.kwargs
    assert message["text"] == (
        '<b>🔔 <a href="https://production.example/bots/futures/new/XBTUSDTM">XBTUSDTM</a> · LONG</b>\n\n'
        "<b>available funds</b>: 100 USDT\n<b>Score</b>: 58/100\n<b>Entry</b>: 100\n<b>Invalidation</b>: 97\n"
        "<b>Margin</b>: 10 USDT · <b>2x</b>\n<b>Trailing</b>: on\n<b>stop_loss</b>: 3%\n"
        "<b>trailing_profit</b>: 3.6%\n<b>trailing_deviation</b>: 1.2%\n"
        '<a href="https://production.example/bots/futures/new/XBTUSDTM">Open dashboard</a>'
    )
    buttons = message["reply_markup"].inline_keyboard[0]
    assert [b.text for b in buttons] == ["✅ Approve", "❌ Deny"]
    assert [b.style for b in buttons] == ["success", "danger"]
    assert buttons[0].callback_data == f"entry:{entry_proposal.id}:approve"
    assert message["link_preview_options"].is_disabled


@pytest.mark.asyncio
async def test_insufficient_funds_message_has_no_approval_buttons(
    config, store, entry_proposal
):
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    proposal = entry_proposal.model_copy(update={"available_funds": 9})

    await send_entry_proposal(telegram, config, store, proposal)

    message = telegram.send_message.await_args.kwargs
    assert "<b>available funds</b>: 9 USDT" in message["text"]
    assert "<b>Score</b>" in message["text"]
    assert message["text"].index("available funds") < message["text"].index("Score")
    assert "exceeds available funds; approval disabled" in message["text"]
    assert message["reply_markup"] is None
    assert not store.awaiting_response(proposal.symbol, time())


@pytest.mark.asyncio
async def test_entry_approval_creates_and_activates_exact_payload_once(
    config, store, entry_proposal, entry_api
):
    pending(store, entry_proposal)
    handler = EntryApprovalHandler(config, store, entry_api)
    context = Mock(bot=Mock(send_message=AsyncMock()))
    await handler.handle(callback(entry_proposal), context)
    # A duplicate delivered to a fresh handler still cannot repeat either write.
    await EntryApprovalHandler(config, store, entry_api).handle(
        callback(entry_proposal), context
    )
    entry_api.client.create_bot.assert_called_once_with(
        entry_proposal.parameters.model_dump(mode="json")
    )
    entry_api.client.activate_bot.assert_called_once_with(
        str(entry_api.client.get_bot.return_value.id)
    )
    context.bot.send_message.assert_awaited_once()
    reply = context.bot.send_message.await_args.kwargs
    assert (
        f"/bots/futures/edit/{entry_api.client.get_bot.return_value.id}"
        in reply["text"]
    )
    assert "Bot ID" not in reply["text"]
    assert ">Open bot dashboard</a>" in reply["text"]
    assert reply["parse_mode"] == "HTML"


@pytest.mark.asyncio
async def test_acknowledgement_failure_does_not_strand_entry_claim(
    config, store, entry_proposal, entry_api
):
    pending(store, entry_proposal)
    update = callback(entry_proposal)
    update.callback_query.answer.side_effect = BadRequest("query is too old")

    await EntryApprovalHandler(config, store, entry_api).handle(
        update, Mock(bot=Mock(send_message=AsyncMock()))
    )

    entry_api.client.create_bot.assert_called_once()
    assert store.recent_status()[0]["status"] == "applied"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action,user,chat,message",
    [
        ("deny", 123, 123, 42),
        ("approve", 999, 123, 42),
        ("approve", 123, 999, 42),
        ("approve", 123, 123, 99),
    ],
)
async def test_denied_or_unbound_entry_cannot_open(
    config, store, entry_proposal, entry_api, action, user, chat, message
):
    pending(store, entry_proposal)
    handler = EntryApprovalHandler(config, store, entry_api)
    context = Mock(bot=Mock(send_message=AsyncMock()))
    await handler.handle(callback(entry_proposal, action, user, chat, message), context)
    entry_api.client.create_bot.assert_not_called()
    entry_api.client.activate_bot.assert_not_called()
    if action == "deny":
        await handler.handle(callback(entry_proposal), context)
        entry_api.client.create_bot.assert_not_called()


@pytest.mark.asyncio
async def test_expired_entry_callback_cannot_open(
    config, store, entry_proposal, entry_api, monkeypatch
):
    pending(store, entry_proposal)
    monkeypatch.setattr(
        "agent.exit.approvals.time", lambda: entry_proposal.expires_at + 1
    )
    await EntryApprovalHandler(config, store, entry_api).handle(
        callback(entry_proposal), Mock()
    )
    entry_api.client.create_bot.assert_not_called()


@pytest.mark.asyncio
async def test_failed_send_cannot_be_approved(config, store, entry_proposal, entry_api):
    telegram = Mock(send_message=AsyncMock(side_effect=TimedOut()))
    with pytest.raises(RuntimeError, match="uncertain"):
        await send_entry_proposal(telegram, config, store, entry_proposal)
    await EntryApprovalHandler(config, store, entry_api).handle(
        callback(entry_proposal), Mock()
    )
    entry_api.client.create_bot.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [
        "position",
        "unknown_position",
        "active_bot",
        "pending_bot",
        "create_rejected",
        "activate_rejected",
        "create_timeout",
    ],
)
def test_entry_write_failures_stop_without_repeating_or_compensating(
    entry_api, entry_proposal, bot, failure
):
    if failure == "position":
        entry_api.client.get_futures_position.return_value.current_qty = 1
    elif failure == "unknown_position":
        entry_api.client.get_futures_position.return_value.current_qty = None
    elif failure in {"active_bot", "pending_bot"}:
        entry_api.client.get_bots.return_value = [
            bot.model_copy(
                update={
                    "status": Status.active
                    if failure == "active_bot"
                    else Status.pending
                }
            )
        ]
    elif failure == "create_rejected":
        entry_api.client.create_bot.return_value = BotResponse(
            error=1, message="rejected"
        )
    elif failure == "activate_rejected":
        entry_api.client.activate_bot.return_value = BotResponse(
            error=1, message="rejected"
        )
    else:
        entry_api.client.create_bot.side_effect = Timeout()
    pinned = Mock()
    with pytest.raises((ValueError, ProductionApiError)):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, pinned
        )
    if failure != "activate_rejected":
        entry_api.client.activate_bot.assert_not_called()
    assert entry_api.client.create_bot.call_count <= 1
    entry_api.client.deactivate_bot.assert_not_called()


def test_created_identity_is_persisted_before_activation(
    entry_api, entry_proposal, store, bot
):
    pending(store, entry_proposal)
    store.decide(
        entry_proposal.id,
        approve=True,
        chat_id=123,
        message_id=42,
        user_id=123,
        now=time(),
    )
    events = []

    def pin(bot_id):
        store.pin_created_entry(entry_proposal.id, bot_id)
        entry_api.client.activate_bot.assert_not_called()
        events.append(bot_id)

    entry_api.open_entry(entry_proposal.parameters, entry_proposal.expires_at, pin)
    assert events == [bot.id]


def test_entry_creation_rechecks_available_funds(entry_api, entry_proposal):
    entry_api.client.get_available_fiat.return_value = 9

    with pytest.raises(ValueError, match="below the required entry margin"):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )

    entry_api.client.create_bot.assert_not_called()


def test_entry_creation_requires_agent_name(entry_api, entry_proposal):
    parameters = entry_proposal.parameters.model_copy(update={"name": "terminal"})

    with pytest.raises(ValueError, match="agent USDT futures entries"):
        entry_api.open_entry(parameters, entry_proposal.expires_at, Mock())

    entry_api.client.create_bot.assert_not_called()


def test_expiry_after_creation_preserves_inactive_bot(
    entry_api, entry_proposal, monkeypatch
):
    now = [time()]
    monkeypatch.setattr("agent.shared.production.time", lambda: now[0])

    def pin(_bot_id):
        now[0] = entry_proposal.expires_at + 1

    with pytest.raises(ValueError, match="inactive bot retained"):
        entry_api.open_entry(entry_proposal.parameters, entry_proposal.expires_at, pin)
    entry_api.client.create_bot.assert_called_once()
    entry_api.client.activate_bot.assert_not_called()


def test_disabled_trailing_cannot_be_approved(entry_api, entry_proposal):
    parameters = entry_proposal.parameters.model_copy(update={"trailing": False})
    with pytest.raises(ValueError, match="enabled trailing"):
        entry_api.open_entry(parameters, entry_proposal.expires_at, Mock())
    entry_api.client.create_bot.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [("trailing", False), ("trailing_profit", 2.3), ("trailing_deviation", 1.63)],
)
def test_activation_must_preserve_skill_trailing_terms(
    entry_api, entry_proposal, field, value
):
    entry_api.client.get_bot.return_value = (
        entry_api.client.get_bot.return_value.model_copy(update={field: value})
    )
    with pytest.raises(ProductionApiError, match="could not be confirmed"):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )


@pytest.mark.asyncio
async def test_recommendation_description_lists_each_gate_as_a_bullet(
    config, store, entry_proposal
):
    evidence = {
        "candidate": {"position": "long", "side": "Rising", "rank": 1},
        "entry_confirmation": {
            "trend_aligned": True,
            "agreeing": 2,
            "required": 2,
            "votes": {"book_pressure": False, "recent_tape": True, "symbol_cvd": True},
            "observations": {
                "book_pressure": -0.2,
                "recent_tape": 0.5,
                "symbol_cvd": 100,
            },
        },
        "entry_structure": None,
        "trend_quality": {"directional_efficiency_1h": 0.7, "wick_share_1h": 0.3},
        "entry_breadth": {"gainers": 20, "losers": 30},
        "liquidity": {
            "book": {
                "spread_bps": 20,
                "depth": {"50": {"bid_usdt": 500, "ask_usdt": 200}},
            },
            "tape": {"count": 100, "oldest_at": 100, "newest_at": 106},
        },
        "soft_gates": ["No confirmed swing", "Opposing book pressure (-1)"],
    }
    proposal = entry_proposal.model_copy(
        update={"gate_analysis": gate_description(evidence)}
    )
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    await send_entry_proposal(telegram, config, store, proposal)
    text = telegram.send_message.await_args.kwargs["text"]
    bullets = [line for line in text.splitlines() if line.startswith("• ")]
    assert len(bullets) == len(proposal.gate_analysis)
    for gate in (
        "Book pressure",
        "Recent tape",
        "Symbol CVD",
        "Flow agreement",
        "Tape sample",
        "Liquidity",
        "Swing structure",
        "Trend quality",
        "Ranking",
        "Breadth",
        "Score deduction",
    ):
        assert any(gate in bullet for bullet in bullets)
    assert not any(
        "Core data" in bullet or "trend: aligned" in bullet for bullet in bullets
    )
    assert "Open dashboard</a>" in text
    assert "<b>Trailing</b>: on" in text
    assert len(text) < 4096
