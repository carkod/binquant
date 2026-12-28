"""The local agent's production reads when binbot trades on Hyperliquid.

Market data, rankings, positions and funds come straight from Hyperliquid's
public API, on this machine's own request budget. Bots are still created and
activated through binbot, which alone places orders.
"""

import json
import logging
from asyncio import to_thread
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from time import time
from typing import Any

from pybinbot import (
    ContractSpec,
    ExchangeId,
    FastestMoversSnapshot,
    GainersLosersSnapshot,
    HyperliquidFutures,
    MarketBreadthSeries,
    Position,
    QuoteAssets,
    tick_size_at_price,
)
from pybinbot.streaming.hyperliquid.hyperliquid_async_client import HYPERLIQUID_WS_URL
from pydantic import BaseModel
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

from agent.api.bounded_binbot_api import BoundedBinbotApi
from agent.api.constants import OPEN_INTEREST_HISTORY_POINTS
from agent.api.exceptions import ProductionApiError
from agent.api.production import ProductionApi
from agent.api.utils import production_errors
from agent.shared.config import HYPERLIQUID_SAMPLES_PATH, Config
from agent.shared.utils import position_direction
from agent.shared.models import FuturesMarketSnapshot, MarketObservation
from shared.hyperliquid_rankings import HyperliquidRankings

logger = logging.getLogger(__name__)

# Completed candle windows: minutes -> bars. 30m is read directly; there is
# no second candle source to fill it from.
CANDLE_WINDOWS = {3: 120, 5: 120, 15: 672, 30: 120, 60: 168}
# Hyperliquid info requests other than the light ones weigh 20.
INFO_WEIGHT = 20
CONTEXT_TTL_SECONDS = 10.0
TAPE_TIMEOUT_SECONDS = 5.0


def recent_tape(name: str) -> list[dict]:
    """The latest 30 trades: the first message of the public trades channel.

    One short connection per read. The REST endpoint returns only 10 trades,
    too few for the tape sample the entry score asks for.
    """
    with connect(
        HYPERLIQUID_WS_URL, open_timeout=TAPE_TIMEOUT_SECONDS, close_timeout=1
    ) as socket:
        socket.send(
            json.dumps(
                {
                    "method": "subscribe",
                    "subscription": {"type": "trades", "coin": name},
                }
            )
        )
        deadline = time() + TAPE_TIMEOUT_SECONDS
        while True:
            message = json.loads(socket.recv(timeout=max(0, deadline - time())))
            if message.get("channel") == "trades" and message["data"]:
                return message["data"]


class HyperliquidPosition(BaseModel):
    """A position for shared entry and exit checks. Sizes are in coins, so
    they are not whole contracts as on KuCoin."""

    symbol: str
    current_qty: float
    avg_entry_price: float | None = None
    mark_price: float | None = None


class HyperliquidBinbotApi(BoundedBinbotApi):
    """BinbotApi whose KuCoin-only reads are answered by Hyperliquid."""

    # Hyperliquid settles in USDC; the autotrade settings must say the same.
    fiat = "USDC"

    def __init__(
        self,
        market: HyperliquidFutures,
        rankings_path=HYPERLIQUID_SAMPLES_PATH,
        **credentials: Any,
    ) -> None:
        super().__init__(**credentials)
        self.market = market
        self._names: dict[str, str] = {}
        self.rankings = HyperliquidRankings(market, rankings_path, self._tradeable_ids)

    def _tradeable_ids(self) -> dict[str, str]:
        """Hyperliquid names of the symbols that can take new trades."""
        symbols = self.get_symbols(active=True)
        self._names.update({symbol.id: symbol.symbol for symbol in symbols})
        return {
            symbol.symbol: symbol.id
            for symbol in symbols
            if symbol.quote_asset == self.fiat
        }

    def exchange_symbol(self, symbol_id: str) -> str:
        """The market as Hyperliquid names it (XBTUSDCM is BTC)."""
        if symbol_id not in self._names:
            self._names[symbol_id] = self.get_single_symbol(symbol_id).symbol
        return self._names[symbol_id]

    async def get_fastest_movers(self, limit: int = 10) -> FastestMoversSnapshot:
        return await to_thread(self.rankings.fastest_movers, limit)

    async def get_gainers_losers_series(
        self, limit: int = 200
    ) -> list[GainersLosersSnapshot]:
        return await to_thread(self.rankings.gainers_losers_series, limit)

    async def get_market_breadth(self, size: int = 400) -> MarketBreadthSeries | None:
        return await to_thread(self.rankings.market_breadth, size)

    def get_futures_positions(self) -> list[HyperliquidPosition]:
        positions = self.market.list_positions(self.fiat)
        if positions:
            ids = {
                symbol.symbol: symbol.id
                for symbol in self.get_symbols()
                if symbol.symbol
            }
        return [
            HyperliquidPosition(
                symbol=ids.get(position.symbol, position.symbol),
                current_qty=position_direction(position.side) * position.quantity,
                avg_entry_price=position.entry_price,
                mark_price=position.mark_price,
            )
            for position in positions
        ]

    def get_futures_position(self, symbol: str) -> HyperliquidPosition:
        position = self.market.get_position(self.exchange_symbol(symbol))
        if position is None:
            return HyperliquidPosition(symbol=symbol, current_qty=0)
        return HyperliquidPosition(
            symbol=symbol,
            current_qty=position_direction(position.side) * position.quantity,
            avg_entry_price=position.entry_price,
            mark_price=position.mark_price,
        )

    def get_available_fiat(
        self, exchange: str, fiat: str = "USDC", is_margin=False
    ) -> float:
        return self.market.get_balance(fiat).available


class HyperliquidProductionApi(ProductionApi):
    exchange_id = ExchangeId.HYPERLIQUID
    fiat = "USDC"
    quote_asset = QuoteAssets.USDC
    contract_suffix = "USDCM"
    btc_contract = "BTC"
    supports_fee_adjusted_take_profit = False

    def __init__(self, config: Config, *, reads_account: bool = True) -> None:
        if reads_account and not config.hyperliquid_wallet:
            raise ValueError(
                "Set HYPERLIQUID_WALLET to the account address to trade on Hyperliquid"
            )
        # No private key: the agent only reads. Binbot signs orders.
        self.hyperliquid = HyperliquidFutures(account_address=config.hyperliquid_wallet)
        self.binbot = HyperliquidBinbotApi(
            self.hyperliquid,
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        # The reads shared with KuCoin go through these two names.
        self.futures_market = self.hyperliquid
        self.client = self.binbot
        self.weekly_report_url = f"{config.api_base_url}/charts/weekly-report"
        self._contexts: dict[str, tuple[float, dict]] = {}

    def use_fiat(self, fiat: str) -> None:
        super().use_fiat(fiat)
        # Every Hyperliquid BTC market is the one BTC perpetual.
        self.btc_contract = "BTC"
        self.binbot.fiat = fiat

    def _asset_context(self, name: str) -> dict:
        dex = name.split(":")[0] if ":" in name else ""
        cached = self._contexts.get(dex)
        if cached is None or time() - cached[0] > CONTEXT_TTL_SECONDS:
            cached = (time(), self.hyperliquid.get_asset_contexts(dex))
            self._contexts[dex] = cached
        return cached[1][name]

    def _contract(self, symbol: str, name: str) -> dict:
        context = self._asset_context(name)
        spec = self.hyperliquid.get_contract_spec(name)
        price = float(context.get("midPx") or context["markPx"])
        return {
            "symbol": symbol,
            "multiplier": spec.multiplier,
            "lotSize": spec.lot_size,
            "tickSize": tick_size_at_price(
                price,
                spec.tick_size,
                len(f"{spec.tick_size:.10f}".rstrip("0").split(".")[1]),
                spec.price_significant_figures,
            ),
            "lastTradePrice": price,
            "markPrice": float(context["markPx"]),
            "indexPrice": float(context["oraclePx"]),
            "fundingFeeRate": float(context["funding"]),
            "fundingRateGranularity": 3_600_000,
            "openInterest": float(context["openInterest"]),
        }

    def _book(self, name: str) -> dict:
        book = self.hyperliquid.get_order_book(name)
        return {
            "bids": [list(level) for level in book.bids],
            "asks": [list(level) for level in book.asks],
            "ts": book.timestamp * 1_000_000,
        }

    def _trades(self, name: str) -> list[dict]:
        """The latest 30 trades, or 10 when the trades channel is unavailable."""
        try:
            rows = recent_tape(name)
        except (OSError, WebSocketException) as error:
            logger.warning("Trades channel unavailable (%s)", type(error).__name__)
            rows = self.hyperliquid.call(
                self.hyperliquid.info.post,
                "/info",
                {"type": "recentTrades", "coin": name},
                weight=INFO_WEIGHT,
            )
        return [
            {
                "price": row["px"],
                "size": row["sz"],
                # The side is the taker's: B bought, A sold.
                "side": "buy" if row["side"] == "B" else "sell",
                "ts": int(row["time"]) * 1_000_000,
            }
            for row in rows
        ]

    def market_snapshot(self, symbol: str) -> FuturesMarketSnapshot:
        name = self.binbot.exchange_symbol(symbol)
        now_ms = int(time() * 1000)
        reads: dict[str, Callable[[], Any]] = {
            "contract": partial(self._contract, symbol, name),
            "book": partial(self._book, name),
            "trades": partial(self._trades, name),
            "open_interest": partial(
                self.binbot.rankings.open_interest_history,
                name,
                OPEN_INTEREST_HISTORY_POINTS,
            ),
            **{
                f"candles_{minutes}": partial(
                    self.hyperliquid.get_completed_klines,
                    name,
                    minutes,
                    count,
                    now_ms,
                )
                for minutes, count in CANDLE_WINDOWS.items()
            },
        }

        def observe(read: Callable[[], Any]) -> MarketObservation:
            try:
                data = read()
                return MarketObservation(observed_at=time(), data=data)
            except Exception as error:
                return MarketObservation(observed_at=time(), error=type(error).__name__)

        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = {key: pool.submit(observe, read) for key, read in reads.items()}
            sources = {key: result.result() for key, result in pending.items()}
        return FuturesMarketSnapshot(
            symbol=symbol, captured_at=time(), sources=sources, cvd_required=False
        )

    def market_candle_fallbacks(self, symbol: str, intervals: set[int]) -> dict:
        return {}

    def contract_spec(self, symbol: str) -> ContractSpec:
        spec = self.hyperliquid.get_contract_spec(self.binbot.exchange_symbol(symbol))
        return spec.model_copy(update={"symbol": symbol})

    def entry_executable_quote(self, symbol: str, position: str) -> float | None:
        with production_errors("entry quote read"):
            book = self.hyperliquid.get_order_book(self.binbot.exchange_symbol(symbol))
        if not -1 <= time() - book.timestamp / 1000 <= 15:
            return None
        levels = book.bids if position == Position.short else book.asks
        return levels[0][0] if levels else None

    def current_price(self, symbol: str) -> float:
        with production_errors("current price read"):
            return self.hyperliquid.get_ticker_price(
                self.binbot.exchange_symbol(symbol)
            )

    def break_even_price(self, bot, position) -> float:
        raise ProductionApiError(
            "Fee-adjusted break-even is unavailable on Hyperliquid"
        )
