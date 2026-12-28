"""Select the production API for Binbot's configured exchange and fiat."""

from pybinbot import ExchangeId

from agent.api.hyperliquid.api import HyperliquidProductionApi
from agent.api.exceptions import ProductionApiError
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.config import Config


def exchange_api(config: Config, *, reads_account: bool = True) -> ProductionApi:
    """Set `reads_account` to False for a caller that only changes bots through
    Binbot. Hyperliquid then needs no local wallet address."""
    api = ProductionApi(config)
    with production_errors("autotrade settings read"):
        settings = api.client.get_autotrade_settings()
    if settings.exchange_id == ExchangeId.HYPERLIQUID:
        api = HyperliquidProductionApi(config, reads_account=reads_account)
    elif settings.exchange_id != ExchangeId.KUCOIN:
        raise ProductionApiError("Agent assessments support KuCoin and Hyperliquid")
    api.use_fiat(settings.fiat)
    return api
