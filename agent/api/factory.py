"""Select the production API for Binbot's configured exchange and fiat."""

from pybinbot import ExchangeId

from agent.api.hyperliquid.api import HyperliquidProductionApi
from agent.api.exceptions import ProductionApiError
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.config import Config


def exchange_api(config: Config) -> ProductionApi:
    api = ProductionApi(config)
    with production_errors("autotrade settings read"):
        settings = api.client.get_autotrade_settings()
    if settings.exchange_id == ExchangeId.HYPERLIQUID:
        api = HyperliquidProductionApi(config)
    elif settings.exchange_id != ExchangeId.KUCOIN:
        raise ProductionApiError("Agent assessments support KuCoin and Hyperliquid")
    api.use_fiat(settings.fiat)
    return api


# Preserve the existing entry caller interface.
entry_api = exchange_api
