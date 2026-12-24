import pytest
from copy import deepcopy
from importlib import import_module
from unittest.mock import create_autospec, patch

from pybinbot import AutotradeSettingsSchema


@pytest.fixture(scope="session")
def binbot_api_template():
    # Building the complete class and instance specs dominates test setup.
    # Keep this pristine; every patched module receives its own fresh graph.
    return create_autospec(import_module("pybinbot").BinbotApi)


@pytest.fixture(autouse=True)
def mock_binbot_api(binbot_api_template):
    # Patch BinbotApi in all relevant modules to prevent real HTTP requests
    modules = [
        import_module("consumers.klines_provider"),
        import_module("consumers.autotrade_consumer"),
        import_module("producers.klines_connector"),
        import_module("shared.streaming.websocket_factory"),
    ]
    mocks = [deepcopy(binbot_api_template) for _ in modules]
    patchers = [
        patch.object(module, "BinbotApi", new=mock)
        for module, mock in zip(modules, mocks, strict=True)
    ]
    for patcher in patchers:
        patcher.start()
    for mock in mocks:
        mock.return_value._login_service_account.return_value = None
        # Exchange dispatch raises for an unknown exchange, so give tests real
        # settings. Tests that need another exchange set their own.
        mock.return_value.get_autotrade_settings.return_value = AutotradeSettingsSchema(
            exchange_id="binance"
        )
    yield
    for p in patchers:
        p.stop()


@pytest.fixture(autouse=True)
def mock_telegram_bot():
    """Keep shared Telegram client construction isolated from credentials/network."""
    telegram_delivery = import_module("pybinbot.shared.telegram_delivery")
    with patch.object(telegram_delivery, "Bot"):
        yield
