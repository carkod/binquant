from unittest.mock import Mock
from uuid import uuid4

import pytest
from pybinbot import MarketType, Status

from agent.shared.production import ProductionApi, ProductionApiError
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
)


def test_active_futures_selection_uses_the_typed_client(config, bot):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bots.return_value = [
        bot,
        bot.model_copy(update={"id": uuid4(), "market_type": MarketType.SPOT}),
        bot.model_copy(update={"id": uuid4(), "pair": "BTCUSDT"}),
        bot.model_copy(update={"id": uuid4(), "status": Status.completed}),
    ]
    assert api.active_futures_bots() == [bot]
    api.client.get_bots.assert_called_once_with(status=Status.active)


def test_bot_listing_errors_keep_private_request_details_out_of_workflow_errors(config):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bots.side_effect = RuntimeError("private credentials")
    with pytest.raises(ProductionApiError, match="bot list read failed") as caught:
        api.active_futures_bots()
    assert "private credentials" not in str(caught.value)
