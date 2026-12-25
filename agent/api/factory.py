"""The entry agent's production API for binbot's exchange and fiat."""

from pybinbot import ExchangeId

from agent.api.hyperliquid.api import HyperliquidProductionApi
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.config import Config


def entry_api(config: Config) -> ProductionApi:
    api = ProductionApi(config)
    with production_errors("autotrade settings read"):
        settings = api.client.get_autotrade_settings()
    if settings.exchange_id == ExchangeId.HYPERLIQUID:
        api = HyperliquidProductionApi(config)
    api.use_fiat(settings.fiat)
    return api
