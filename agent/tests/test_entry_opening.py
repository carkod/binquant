from contextlib import closing
from sqlite3 import connect
from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pybinbot import AutotradeSettingsSchema, BotResponse, EntryMode, Status
from requests import Timeout
from telegram.error import NetworkError

from agent.entry.worker import open_bot
from agent.entry.proposals import EntryProposal, gate_description, send_entry_notice
from agent.entry.sizing import recheck_entry_price, estimate_entry_risk
from agent.api.exceptions import (
    EntryRiskHold,
    ProductionApiError,
    UnconfirmedWriteError,
)
from agent.api.production import ProductionApi
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot, config as config, store as store


@pytest.fixture
def risk_api(entry_api):
    entry_api.entry_executable_quote = Mock(return_value=100.0)
    entry_api.futures_market = Mock()
    contract = SimpleNamespace(
        multiplier=0.01, lot_size=1, tick_size=0.01, min_notional=0
    )

    def get_contract_spec(symbol):
        contract.symbol = symbol
        return contract

    entry_api.futures_market.get_contract_spec.side_effect = get_contract_spec
    return entry_api


@pytest.mark.parametrize(("position", "stop"), [("long", 95), ("short", 105)])
def test_entry_risk_uses_the_configured_margin_even_above_the_old_budget(
    risk_api, bot, position, stop
):
    parameters = risk_api.entry_parameters(
        bot.pair,
        position,
        100,
        stop,
        futures_leverage=5,
        trailing_profit=3.6,
        trailing_deviation=1.2,
    )
    estimate = estimate_entry_risk(risk_api, parameters, 100, stop)

    assert parameters.fiat_order_size == 10
    assert parameters.stop_loss == 5
    assert estimate.loss_usdt == pytest.approx(2.50)
    assert estimate.contract_multiplier == 0.01
    with pytest.raises(EntryRiskHold, match="below the required entry margin"):
        estimate_entry_risk(risk_api, parameters, 9.99, stop)


def test_entry_that_fits_exactly_one_lot_is_accepted(risk_api, bot):
    risk_api.entry_executable_quote.return_value = 2000.0
    parameters = risk_api.entry_parameters(
        bot.pair,
        "long",
        2000,
        1900,
        futures_leverage=1,
        trailing_profit=3.6,
        trailing_deviation=1.2,
    ).model_copy(update={"fiat_order_size": 20})

    assert estimate_entry_risk(
        risk_api, parameters, 20, 1900
    ).loss_usdt == pytest.approx(1.00)
    too_small = parameters.model_copy(update={"fiat_order_size": 19.99})
    with pytest.raises(EntryRiskHold, match="minimum contract lot"):
        estimate_entry_risk(risk_api, too_small, 100, 1900)


def test_quote_leaving_pullback_range_prevents_creation(risk_api, entry_proposal):
    entry_proposal = entry_proposal.model_copy(
        update={
            "parameters": entry_proposal.parameters.model_copy(
                update={"entry_mode": EntryMode.immediate, "entry_price": None}
            )
        }
    )
    risk_api.entry_executable_quote.return_value = 102
    proposal = entry_proposal.model_copy(
        update={"risk_stop": 95, "trigger": 100, "max_chase": 1}
    )
    with pytest.raises(EntryRiskHold, match="left the 5m pullback"):
        risk_api.open_entry(
            entry_proposal.parameters,
            entry_proposal.expires_at,
            Mock(),
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    risk_api.client.create_bot.assert_not_called()


def test_quote_leaving_pullback_range_after_creation_prevents_activation(
    risk_api, entry_proposal
):
    entry_proposal = entry_proposal.model_copy(
        update={
            "parameters": entry_proposal.parameters.model_copy(
                update={"entry_mode": EntryMode.immediate, "entry_price": None}
            )
        }
    )
    risk_api.entry_executable_quote.side_effect = [100, 102]
    proposal = entry_proposal.model_copy(
        update={"risk_stop": 95, "trigger": 100, "max_chase": 1}
    )
    risk_api.client.create_bot.return_value.data = (
        risk_api.client.create_bot.return_value.data.model_copy(
            update={"entry_mode": EntryMode.immediate, "entry_price": None}
        )
    )
    pinned = Mock()
    with pytest.raises(UnconfirmedWriteError, match="Entry is unconfirmed"):
        risk_api.open_entry(
            proposal.parameters,
            proposal.expires_at,
            pinned,
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    pinned.assert_called_once()
    risk_api.client.create_bot.assert_called_once()
    risk_api.client.activate_bot.assert_not_called()


def test_proposed_entry_stays_inside_the_5m_range(risk_api, entry_proposal):
    parameters = entry_proposal.parameters.model_copy(update={"entry_price": 102})
    with pytest.raises(EntryRiskHold, match="Proposed entry is outside"):
        estimate_entry_risk(risk_api, parameters, 100, 95, trigger=99, max_chase=2)


@pytest.mark.parametrize(
    ("position", "quote", "limit"), [("long", 101, 100.5), ("short", 99, 99.5)]
)
def test_unconfirmed_entry_rejects_a_quote_past_the_stretch_limit(
    risk_api, entry_proposal, position, quote, limit
):
    risk_api.entry_executable_quote.return_value = quote
    parameters = entry_proposal.parameters.model_copy(
        update={
            "position": position,
            "entry_mode": EntryMode.immediate,
            "entry_price": None,
        }
    )
    with pytest.raises(EntryRiskHold, match="past the 5m stretch limit"):
        estimate_entry_risk(risk_api, parameters, 100, 95, stretch_limit=limit)


def test_unconfirmed_proposed_entry_stays_inside_the_stretch_limit(
    risk_api, entry_proposal
):
    parameters = entry_proposal.parameters.model_copy(update={"entry_price": 101})
    with pytest.raises(EntryRiskHold, match="Proposed entry is past"):
        estimate_entry_risk(risk_api, parameters, 100, 95, stretch_limit=100.5)


@pytest.mark.parametrize("moves_during_settings_read", [False, True])
def test_quote_past_the_stretch_limit_after_creation_prevents_activation(
    risk_api, entry_proposal, moves_during_settings_read
):
    entry_proposal = entry_proposal.model_copy(
        update={
            "parameters": entry_proposal.parameters.model_copy(
                update={"entry_mode": EntryMode.immediate, "entry_price": None}
            )
        }
    )
    if moves_during_settings_read:
        settings = risk_api.client.get_autotrade_settings.return_value
        risk_api.entry_executable_quote.return_value = 100.49

        def refresh_settings():
            if risk_api.client.create_bot.called:
                risk_api.entry_executable_quote.return_value = 100.51
            return settings

        risk_api.client.get_autotrade_settings.side_effect = refresh_settings
    else:
        risk_api.entry_executable_quote.side_effect = [100, 101]
    proposal = entry_proposal.model_copy(
        update={"risk_stop": 95, "stretch_limit": 100.5}
    )
    risk_api.client.create_bot.return_value.data = (
        risk_api.client.create_bot.return_value.data.model_copy(
            update={"entry_mode": EntryMode.immediate, "entry_price": None}
        )
    )
    pinned = Mock()
    with pytest.raises(UnconfirmedWriteError, match="Entry is unconfirmed"):
        risk_api.open_entry(
            proposal.parameters,
            proposal.expires_at,
            pinned,
            validate_risk=lambda: recheck_entry_price(risk_api, proposal),
        )
    risk_api.client.create_bot.assert_called_once()
    risk_api.client.activate_bot.assert_not_called()


def test_entry_budget_survives_proposal_cleanup(store, entry_proposal, bot):
    payload = {
        **entry_proposal.model_dump(mode="json"),
        "bot_id": bot.pair,
        "risk_budget": 1.25,
    }
    store.create(payload, 123)
    assert store.claim_proposal(entry_proposal.id, chat_id=123, now=time())
    store.pin_created_entry(entry_proposal.id, bot.id)
    store.finish(entry_proposal.id, applied=True)
    store.create({**payload, "id": "failed-before-creation"}, 123)
    store.finish("failed-before-creation", applied=False)
    store.cleanup(time() + 8 * 86400)
    reopened = WorkflowStore(store.path)
    assert reopened.entry_risk_budget(bot.id) == 1.25
    assert [row["id"] for row in reopened.recent_status()] == [entry_proposal.id]


def test_legacy_budget_is_migrated_when_its_original_proposal_was_pruned(store, bot):
    with closing(connect(store.path)) as db, db:
        db.execute(
            "CREATE TABLE entry_risk_budgets (bot_id TEXT PRIMARY KEY, budget_usdt REAL NOT NULL)"
        )
        db.execute("INSERT INTO entry_risk_budgets VALUES (?, ?)", (str(bot.id), 0.75))

    migrated = WorkflowStore(store.path)
    assert migrated.entry_risk_budget(bot.id) == 0.75
    assert migrated.recent_status() == []
    with closing(connect(store.path)) as db:
        assert (
            db.execute(
                "SELECT 1 FROM sqlite_master WHERE name = 'entry_risk_budgets'"
            ).fetchone()
            is None
        )


@pytest.fixture
def entry_api(bot):
    api = ProductionApi.__new__(ProductionApi)
    api.client = Mock()
    api.client.get_autotrade_settings.return_value = AutotradeSettingsSchema(
        exchange_id="kucoin",
        autotrade=True,
        fiat="USDT",
        base_order_size=10,
        trailing=False,
        trailing_profit=2.3,
        trailing_deviation=1.63,
    )
    api.client.get_single_symbol.return_value = SimpleNamespace(
        futures_leverage=2,
        price_precision=2,
        qty_precision=0,
        max_leverage=None,
        price_significant_figures=None,
    )
    api.client.get_bots.return_value = []
    api.client.get_active_pairs.return_value = []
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


def test_entry_parameters_reuse_settings_and_invalidation(entry_api):
    assert entry_api.entry_required_margin() == 10
    p = entry_api.entry_parameters(
        "SOLUSDTM", "short", 100, 104, trailing_profit=3.6, trailing_deviation=1.2
    )
    assert p.fiat_order_size == 10
    assert p.futures_leverage == 2
    assert p.entry_price == 100
    assert p.entry_mode == "conditional_limit"
    assert p.stop_loss == 4
    assert p.trailing is True
    assert p.trailing_profit == 3.6 and p.trailing_deviation == 1.2
    assert p.name == "agent" and p.market_type == "FUTURES"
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


def test_entry_leverage_never_exceeds_the_symbol_limit(entry_api):
    """Binbot caps a bot silently, so sizing must already use the limit."""
    entry_api.client.get_single_symbol.return_value.max_leverage = 3

    scored = entry_api.entry_parameters(
        "SOLUSDTM",
        "short",
        100,
        104,
        futures_leverage=5,
        trailing_profit=3.6,
        trailing_deviation=1.2,
    )

    assert scored.futures_leverage == 3
    assert entry_api.allowed_leverage("SOLUSDTM", 5) == 3
    assert entry_api.allowed_leverage("SOLUSDTM", 2) == 2


def symbol_with_precision(price_precision):
    return SimpleNamespace(
        futures_leverage=2,
        price_precision=price_precision,
        qty_precision=0,
        max_leverage=None,
        price_significant_figures=None,
    )


def test_long_levels_snap_to_the_stored_tick_without_shortening_the_stop(entry_api):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(3)
    p = entry_api.entry_parameters(
        "SOLUSDTM",
        "long",
        100.12345,
        96.98765,
        trailing_profit=3.6049,
        trailing_deviation=1.2051,
    )
    # Long: the limit rounds down to 100.123 and invalidation down to 96.987.
    # The saved percentage rounds outward: 3.136 / 100.123 = 3.1321% -> 3.14.
    assert p.stop_loss == 3.14
    # Binbot submits this exact tick-aligned limit.
    assert p.entry_price == 100.123
    # Trailing percentages round down to two decimals with pybinbot's round_numbers.
    assert p.trailing_profit == 3.6 and p.trailing_deviation == 1.2


def test_short_levels_round_the_opposite_way(entry_api):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(3)
    p = entry_api.entry_parameters(
        "SOLUSDTM",
        "short",
        100.12345,
        103.20011,
        trailing_profit=3,
        trailing_deviation=1,
    )
    # Short: the limit rounds up to 100.124 and invalidation up to 103.201.
    # 3.077 / 100.124 = 3.0732% -> 3.08, so the stop is never tighter.
    assert p.stop_loss == 3.08


def test_levels_already_on_the_tick_are_unchanged(entry_api):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(1)
    p = entry_api.entry_parameters(
        "SOLUSDTM", "long", 100.0, 97.0, trailing_profit=2.3, trailing_deviation=1.1
    )
    # Binary floats used to turn 2.3 into 2.29; pybinbot now rounds in decimal.
    assert p.stop_loss == 3.0
    assert p.trailing_profit == 2.3 and p.trailing_deviation == 1.1


@pytest.mark.parametrize(
    "position,entry,invalidation,expected",
    [
        # Exactly 2%, 3% and 5% away. As floats, (1.2346 - 1.209908) / 1.2346 * 100
        # is 1.9999999999999998; the decimal maths keeps it at exactly 2.0.
        ("long", 1.2346, 1.209908, 2.0),
        ("long", 1.2346, 1.197562, 3.0),
        ("short", 1.2346, 1.296330, 5.0),
        ("long", 0.14, 0.133, 5.0),
    ],
)
def test_stop_loss_percentage_is_exact_when_the_levels_are_exactly_aligned(
    entry_api, position, entry, invalidation, expected
):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(6)

    p = entry_api.entry_parameters(
        "SOLUSDTM",
        position,
        entry,
        invalidation,
        trailing_profit=3.0,
        trailing_deviation=1.0,
    )

    assert p.stop_loss == expected


def test_invalidation_below_one_tick_is_rejected(entry_api):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(0)
    with pytest.raises(ValueError, match="below one exchange tick"):
        entry_api.entry_parameters(
            "SOLUSDTM", "long", 0.1234, 0.1198, trailing_profit=3, trailing_deviation=1
        )


@pytest.mark.parametrize(
    "position,entry,invalidation",
    [("long", 100.0, 99.482), ("short", 100.0, 100.518)],
)
def test_stop_percentage_rounds_outward_so_the_stop_stays_beyond_the_anchor_wick(
    entry_api, position, entry, invalidation
):
    entry_api.client.get_single_symbol.return_value = symbol_with_precision(3)

    p = entry_api.entry_parameters(
        "SOLUSDTM",
        position,
        entry,
        invalidation,
        trailing_profit=3,
        trailing_deviation=1,
    )

    direction = 1 if position == "long" else -1
    effective_stop = p.entry_price * (1 - direction * p.stop_loss / 100)
    assert p.stop_loss == 0.52
    assert (invalidation - effective_stop) * direction >= 0


@pytest.mark.asyncio
async def test_compact_entry_message_has_terms_without_action_buttons(
    config, entry_proposal
):
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    await send_entry_notice(telegram, config, entry_proposal)
    message = telegram.send_message.await_args.kwargs
    assert message["text"] == (
        '<b>🔔 <a href="https://production.example/bots/futures/new/XBTUSDTM">XBTUSDTM</a> · LONG</b>\n'
        "<b>Score</b>: 58/100\n\n"
        "• <b>Available funds</b>: 100 USDT\n• <b>Entry mode</b>: conditional_limit\n"
        "• <b>Entry limit</b>: 100\n• <b>Estimated stop</b>: 97 (fill-relative)\n"
        "• <b>Margin</b>: 10 USDT · <b>2x</b>\n• <b>Trailing</b>: on\n• <b>stop_loss</b>: 3%\n"
        "• <b>trailing_profit</b>: 3.6%\n• <b>trailing_deviation</b>: 1.2%\n"
        '<a href="https://production.example/bots/futures/new/XBTUSDTM">Open dashboard</a>'
    )
    assert message["reply_markup"] is None
    assert message["link_preview_options"].is_disabled


@pytest.mark.asyncio
async def test_insufficient_funds_message_has_no_buttons(config, store, entry_proposal):
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))
    proposal = entry_proposal.model_copy(update={"available_funds": 9})

    await send_entry_notice(telegram, config, proposal)

    message = telegram.send_message.await_args.kwargs
    assert "• <b>Available funds</b>: 9 USDT" in message["text"]
    assert "<b>Score</b>" in message["text"]
    assert message["text"].index("Score") < message["text"].index("Available funds")
    assert "exceeds available funds; bot not opened" in message["text"]
    assert message["reply_markup"] is None
    assert not store.awaiting_response(proposal.symbol, time())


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
    payload = {
        **entry_proposal.model_dump(mode="json"),
        "bot_id": entry_proposal.symbol,
    }
    store.create(payload, 123)
    assert store.claim_proposal(
        entry_proposal.id,
        chat_id=123,
        now=time(),
    )
    events = []

    def pin(bot_id):
        store.pin_created_entry(entry_proposal.id, bot_id)
        entry_api.client.activate_bot.assert_not_called()
        events.append(bot_id)

    entry_api.open_entry(entry_proposal.parameters, entry_proposal.expires_at, pin)
    assert events == [bot.id]


def test_entry_creation_honors_disabled_autotrade_with_telegram_on(
    entry_api, entry_proposal
):
    entry_api.client.get_autotrade_settings.return_value.autotrade = False
    entry_api.client.get_autotrade_settings.return_value.telegram_signals = True

    with pytest.raises(EntryRiskHold, match="Autotrade is disabled"):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )

    entry_api.client.create_bot.assert_not_called()
    entry_api.client.activate_bot.assert_not_called()


def test_entry_creation_is_blocked_when_the_autotrade_setting_cannot_be_read(
    entry_api, entry_proposal
):
    entry_api.client.get_autotrade_settings.side_effect = Timeout()

    with pytest.raises(ProductionApiError, match="entry settings read"):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )

    entry_api.client.create_bot.assert_not_called()


def test_entry_activation_rechecks_autotrade_after_creation(entry_api, entry_proposal):
    def disable_after_create(_bot_id):
        entry_api.client.get_autotrade_settings.return_value.autotrade = False

    with pytest.raises(UnconfirmedWriteError):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, disable_after_create
        )

    entry_api.client.create_bot.assert_called_once()
    entry_api.client.activate_bot.assert_not_called()


@pytest.mark.parametrize("occupied,limit", [(0, 0), (1, 1), (2, 1)])
def test_entry_is_held_at_or_above_bot_capacity(
    entry_api, entry_proposal, occupied, limit
):
    entry_api.client.get_autotrade_settings.return_value.max_active_autotrade_bots = (
        limit
    )
    entry_api.client.get_active_pairs.return_value = [
        f"OTHER{index}USDTM" for index in range(occupied)
    ]

    message = f"Active bot limit reached ({occupied}/{limit})"
    with pytest.raises(EntryRiskHold) as preparation:
        entry_api.entry_required_margin()
    assert str(preparation.value) == message
    with pytest.raises(EntryRiskHold) as creation:
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, Mock()
        )
    assert str(creation.value) == message
    entry_api.client.create_bot.assert_not_called()
    entry_api.client.activate_bot.assert_not_called()


def test_entry_activation_rechecks_capacity_after_creation(entry_api, entry_proposal):
    def fill_last_slot(_bot_id):
        entry_api.client.get_active_pairs.return_value = ["OTHERUSDTM"]

    with pytest.raises(UnconfirmedWriteError):
        entry_api.open_entry(
            entry_proposal.parameters, entry_proposal.expires_at, fill_last_slot
        )

    entry_api.client.create_bot.assert_called_once()
    entry_api.client.activate_bot.assert_not_called()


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
    monkeypatch.setattr("agent.api.production.time", lambda: now[0])

    def pin(_bot_id):
        now[0] = entry_proposal.expires_at + 1

    with pytest.raises(UnconfirmedWriteError, match="inactive bot retained"):
        entry_api.open_entry(entry_proposal.parameters, entry_proposal.expires_at, pin)
    entry_api.client.create_bot.assert_called_once()
    entry_api.client.activate_bot.assert_not_called()


def test_disabled_trailing_cannot_be_opened(entry_api, entry_proposal):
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
    config, entry_proposal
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
    await send_entry_notice(telegram, config, proposal)
    text = telegram.send_message.await_args.kwargs["text"]
    gate_lines = text.split("Open dashboard</a>", 1)[1].splitlines()
    bullets = [line for line in gate_lines if line.startswith("• ")]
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


@pytest.mark.asyncio
async def test_failed_notice_after_unclaimed_entry_does_not_raise(
    config, store, entry_api, entry_proposal, monkeypatch
):
    monkeypatch.setattr(store, "claim_proposal", Mock(return_value=False))
    telegram = Mock(send_message=AsyncMock(side_effect=NetworkError("down")))

    status = await open_bot(config, entry_api, store, telegram, entry_proposal, {})

    assert status == "open-skipped"
    entry_api.client.create_bot.assert_not_called()


@pytest.mark.asyncio
async def test_score_breakdown_expands_in_entry_notice(config, entry_proposal):
    proposal = entry_proposal.model_copy(
        update={
            "score_breakdown": {
                "15m crossings": {"earned": 12, "possible": 12},
                "Market breadth": {"earned": 0, "possible": 14},
                "Other factors": {"earned": 46, "possible": 64},
            },
            "gate_analysis": ["Flow sample < 60s"],
        }
    )
    telegram = Mock(send_message=AsyncMock(return_value=SimpleNamespace(message_id=42)))

    await send_entry_notice(telegram, config, proposal)

    message = telegram.send_message.await_args.kwargs
    main, details = message["text"].split("<blockquote expandable>")
    assert "Open dashboard</a>" in main
    assert "<b>Score</b>: 58/90" in main
    assert "• 15m crossings · 12/12" in details
    assert "• Market breadth · 0/14" in details
    assert "• Flow sample &lt; 60s" in details
    assert details.endswith("</blockquote>")
    assert message["reply_markup"] is None
