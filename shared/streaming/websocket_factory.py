import asyncio
import logging
from typing import Protocol
from pybinbot import (
    ExchangeId,
    configure_logging,
    KucoinKlineIntervals,
    BinanceKlineIntervals,
    BinbotApi,
    AsyncHyperliquidWebsocketClient,
    AsyncKucoinWebsocketClient,
    MarketType,
    SymbolModel,
)
from producers.klines_connector import KlinesConnector
from market_regime.liquidation_state_store import LiquidationStateStore
from shared.streaming.binance_liquidation_stream import BinanceLiquidationStream
from shared.config import Config


configure_logging()


class StreamingClient(Protocol):
    async def run_forever(self) -> None: ...


class WebsocketClientFactory:
    """
    Factory class for creating websocket clients for different exchanges.

    Takes a shared `asyncio.Queue` so all clients (Binance, KuCoin spot,
    KuCoin futures) push klines onto the same in-process queue consumed by
    the strategies pipeline.
    """

    MAX_TOPICS_PER_CONNECTION = 300

    def __init__(
        self,
        queue: asyncio.Queue,
        liquidation_store: LiquidationStateStore | None = None,
    ) -> None:
        self.config = Config()
        self.binbot_api = BinbotApi(
            base_url=self.config.backend_domain,
            service_email=self.config.service_email,
            service_password=self.config.service_password,
        )
        self.autotrade_settings = self.binbot_api.get_autotrade_settings()
        self.fiat = self.autotrade_settings.fiat
        self.exchange = ExchangeId(self.autotrade_settings.exchange_id)
        self.queue = queue
        self.liquidation_store = liquidation_store or LiquidationStateStore()
        self.candlestick_interval: KucoinKlineIntervals | BinanceKlineIntervals
        # The Hyperliquid client takes KuCoin interval names.
        if self.exchange in (ExchangeId.KUCOIN, ExchangeId.HYPERLIQUID):
            self.candlestick_interval = KucoinKlineIntervals.FIFTEEN_MINUTES
        elif self.exchange == ExchangeId.BINANCE:
            self.candlestick_interval = BinanceKlineIntervals.fifteen_minutes
        else:
            raise NotImplementedError(
                f"Kline streams are not implemented for exchange {self.exchange.value}"
            )

    def filter_fiat_symbols(self, symbols: list[SymbolModel]) -> list[SymbolModel]:
        """
        Filter symbols to the autotrade settings' fiat markets.
        """
        return [s for s in symbols if s.quote_asset == self.fiat]

    async def start_stream(self) -> list[AsyncKucoinWebsocketClient]:
        """
        Start websocket stream for KuCoin SPOT.
        max_per_client is 400 for websockets, but to be safe we use 300 to avoid hitting limits.
        If there are more than 300 symbols, we will create multiple websocket clients.
        """
        all_symbols = self.binbot_api.get_symbols()
        symbols = self.filter_fiat_symbols(all_symbols)
        total = len(symbols)
        clients: list[AsyncKucoinWebsocketClient] = []
        # Create multiple clients, each subscribing to a chunk of symbols
        for i in range(0, total, self.MAX_TOPICS_PER_CONNECTION):
            chunk = symbols[i : i + self.MAX_TOPICS_PER_CONNECTION]
            client = AsyncKucoinWebsocketClient(
                key=self.config.kucoin_key,
                secret=self.config.kucoin_secret,
                passpharse=self.config.kucoin_passphrase,
                queue=self.queue,
                market_type=MarketType.SPOT,
            )
            # Give the websocket a moment to be ready before subscribing
            await asyncio.sleep(0.5)

            for s in chunk:
                symbol_name = s.base_asset + "-" + s.quote_asset
                await client.subscribe_klines(
                    symbol_name, interval=self.candlestick_interval.value
                )

            clients.append(client)

        return clients

    async def start_future_stream(self) -> list[AsyncKucoinWebsocketClient]:
        """
        Start websocket stream for KuCoin Futures.
        It has different endpoints and needs to be separated from SPOT streaming.
        """
        all_symbols = self.binbot_api.get_symbols()
        symbols = self.filter_fiat_symbols(all_symbols)
        futures_symbols = [s for s in symbols if s.id.endswith(f"{self.fiat}M")]
        total = len(futures_symbols)
        clients: list[AsyncKucoinWebsocketClient] = []
        chunk_count = (
            (total + self.MAX_TOPICS_PER_CONNECTION - 1)
            // self.MAX_TOPICS_PER_CONNECTION
            if total
            else 0
        )
        logging.info(
            "Preparing KuCoin futures websocket subscriptions: symbols=%s, "
            "clients=%s, max_topics_per_connection=%s",
            total,
            chunk_count,
            self.MAX_TOPICS_PER_CONNECTION,
        )

        # Create multiple clients, each subscribing to a chunk of symbols
        total_subscriptions = 0
        for idx, i in enumerate(range(0, total, self.MAX_TOPICS_PER_CONNECTION)):
            chunk = futures_symbols[i : i + self.MAX_TOPICS_PER_CONNECTION]
            client = AsyncKucoinWebsocketClient(
                key=self.config.kucoin_key,
                secret=self.config.kucoin_secret,
                passpharse=self.config.kucoin_passphrase,
                queue=self.queue,
                market_type=MarketType.FUTURES,
            )
            # Give the websocket a moment to be ready before subscribing
            await asyncio.sleep(0.5)

            logging.info(
                "Subscribing KuCoin futures websocket client %s/%s to %s symbols",
                idx + 1,
                chunk_count,
                len(chunk),
            )
            for s in chunk:
                await client.subscribe_klines(
                    s.id, interval=self.candlestick_interval.value
                )
                total_subscriptions += 1

            clients.append(client)

        logging.info(
            "KuCoin futures websocket subscriptions ready: clients=%s, "
            "subscriptions=%s",
            len(clients),
            total_subscriptions,
        )

        return clients

    async def start_hyperliquid_stream(self) -> list[AsyncHyperliquidWebsocketClient]:
        """
        Follow every enabled Hyperliquid contract. HIP-3 markets are ingested
        disabled, so only the ones switched on in the terminal are streamed.
        Klines carry Hyperliquid's own market name; KlinesProvider maps it
        back to the binbot symbol.
        """
        symbols = [
            symbol
            for symbol in self.filter_fiat_symbols(self.binbot_api.get_symbols())
            if symbol.active
        ]
        client = AsyncHyperliquidWebsocketClient(queue=self.queue)
        for symbol in symbols:
            await client.subscribe_klines(
                symbol.symbol, interval=self.candlestick_interval.value
            )
        logging.info("Hyperliquid websocket subscriptions ready: %s", len(symbols))
        return [client]

    async def create_connector(
        self,
    ) -> list[StreamingClient]:
        """
        Create a KlinesConnector instance
        based on exchange
        """
        if self.exchange == ExchangeId.KUCOIN:
            clients: list[StreamingClient] = list(await self.start_future_stream())
            clients.append(BinanceLiquidationStream(self.liquidation_store))
            return clients
        if self.exchange == ExchangeId.HYPERLIQUID:
            return list(await self.start_hyperliquid_stream())
        if self.exchange == ExchangeId.BINANCE:
            connector = KlinesConnector(queue=self.queue)
            await connector.start_stream()
            return list(connector.clients)
        raise NotImplementedError(
            f"Kline streams are not implemented for exchange {self.exchange.value}"
        )
