from __future__ import annotations

import logging
from asyncio import to_thread
from datetime import datetime
from pathlib import Path
from pandas import DataFrame
from pybinbot import (
    BinanceKlineIntervals,
    ExchangeId,
    KucoinKlineIntervals,
    BinbotApi,
    KucoinApi,
    BinanceApi,
    KlineProduceModel,
    MarketType,
    HyperliquidFuturesPublic,
    KucoinFutures,
    SymbolModel,
    MarketBreadthSeries,
    GainersLosersSnapshot,
    FastestMoversSnapshot,
)
from consumers.leverage_calibrator import LeverageCalibrator
from consumers.autotrade_consumer import AutotradeConsumer
from notifiers.telegram_signal_notifier import TelegramSignalNotifier
from market_regime.live_market_context_accumulator import (
    LiveMarketContextAccumulator,
)
from market_regime.derivatives_positioning import DerivativesPositioningProvider
from market_regime.liquidation_state_store import LiquidationStateStore
from market_regime.models import LiveMarketContext
from market_regime.market_state_store import MarketStateStore
from producers.context_evaluator import ContextEvaluator
from shared.config import Config
from shared.calculation_pool import CalculationPool
from shared.futures_market import (
    fifteen_minute_candles,
    hyperliquid_market,
    merge_candles,
    mover_source,
)
from shared.hyperliquid_rankings import HyperliquidRankings
from time import time


# Local to this service; lost on redeploy, then rebuilt in about an hour.
HYPERLIQUID_SAMPLES_PATH = (
    Path(__file__).resolve().parents[1] / ".runtime" / "hyperliquid_samples.sqlite"
)
# One day of 15m breadth. Dark Knight needs 40 points for a higher low and 25
# for its six-hour chop check.
HYPERLIQUID_BREADTH_SAMPLES = 96


class KlinesProvider:
    # Set on Hyperliquid only, where this service samples the mover feeds.
    rankings: HyperliquidRankings | None = None

    """
    Pools, processes, aggregates, and provides klines data.

    Maintains a rolling list of raw candles per symbol. Merges incoming
    WebSocket updates into historical data and passes it to ContextEvaluator.
    """

    LIMIT = 400
    WEEKLY_STRUCTURE_HISTORY_LIMIT = (7 * 24) + 2
    DAILY_HISTORY_LIMIT = 90
    HOUR_MILLISECONDS = 60 * 60 * 1000
    DAY_MILLISECONDS = 24 * HOUR_MILLISECONDS

    def __init__(
        self,
        calculation_pool: CalculationPool,
        liquidation_store: LiquidationStateStore | None = None,
    ) -> None:
        self.calculation_pool = calculation_pool
        self.config = Config()
        self.binbot_api = BinbotApi(
            base_url=self.config.backend_domain,
            service_email=self.config.service_email,
            service_password=self.config.service_password,
        )
        self.autotrade_settings = self.binbot_api.get_autotrade_settings()
        self.api: KucoinApi | BinanceApi | KucoinFutures | HyperliquidFuturesPublic
        self.exchange: ExchangeId
        self.feed_interval: BinanceKlineIntervals | KucoinKlineIntervals
        self.candlestick_interval: BinanceKlineIntervals | KucoinKlineIntervals
        self.interval_1h: BinanceKlineIntervals | KucoinKlineIntervals
        self.interval_1d: BinanceKlineIntervals | KucoinKlineIntervals
        # Candles/btc candles storage
        self.candles: list[list] = []
        self.candles_15m: list[list] = []
        self.candles_1h: list[list] = []
        self.candles_1d: list[list] = []
        self.btc_candles_15m: list[list] = []
        self.market_state_store = MarketStateStore(max_bars_per_symbol=self.LIMIT)
        self.market_breadth_data: MarketBreadthSeries | None = None
        self.gainers_losers_series: list[GainersLosersSnapshot] = []
        self.fastest_movers: FastestMoversSnapshot | None = None
        self.previous_fastest_movers: FastestMoversSnapshot | None = None
        self.liquidation_store = liquidation_store or LiquidationStateStore()
        self.kucoin_futures_api = KucoinFutures(
            key=self.config.kucoin_key,
            secret=self.config.kucoin_secret,
            passphrase=self.config.kucoin_passphrase,
        )
        self.binance_api = BinanceApi(
            key=self.config.binance_key,
            secret=self.config.binance_secret,
        )
        self.derivatives_positioning_provider = DerivativesPositioningProvider(
            kucoin_futures_api=self.kucoin_futures_api,
            binance_api=self.binance_api,
            liquidation_store=self.liquidation_store,
        )
        self.telegram_notifier = TelegramSignalNotifier(
            is_enabled=self.autotrade_settings.telegram_signals,
        )
        self.strategy_cooldowns: dict[tuple[str, str], int] = {}
        self.protection_candles: dict[tuple[str, int, int], list] = {}

        # Determine exchange
        if self.autotrade_settings.exchange_id == "kucoin":
            self.exchange = ExchangeId.KUCOIN
            self.api = KucoinApi(
                key=self.config.kucoin_key,
                secret=self.config.kucoin_secret,
                passphrase=self.config.kucoin_passphrase,
            )
            self.feed_interval = KucoinKlineIntervals.FIVE_MINUTES
            self.candlestick_interval = KucoinKlineIntervals.FIFTEEN_MINUTES
            self.interval_1h = KucoinKlineIntervals.ONE_HOUR
            self.interval_1d = KucoinKlineIntervals.ONE_DAY
            self.benchmark_symbol = f"BTC-{self.autotrade_settings.fiat}"
            self.futures_benchmark_symbol = f"XBT{self.autotrade_settings.fiat}M"
        elif self.autotrade_settings.exchange_id == "binance":
            self.exchange = ExchangeId.BINANCE
            self.api = self.binance_api
            self.feed_interval = BinanceKlineIntervals.five_minutes
            self.candlestick_interval = BinanceKlineIntervals.fifteen_minutes
            self.interval_1h = BinanceKlineIntervals.one_hour
            self.interval_1d = BinanceKlineIntervals.one_day
            self.benchmark_symbol = "BTCUSDC"
            self.futures_benchmark_symbol = "BTCUSDTM"
        elif self.autotrade_settings.exchange_id == "hyperliquid":
            self.exchange = ExchangeId.HYPERLIQUID
            self.api = hyperliquid_market()
            self.feed_interval = KucoinKlineIntervals.FIVE_MINUTES
            self.candlestick_interval = KucoinKlineIntervals.FIFTEEN_MINUTES
            self.interval_1h = KucoinKlineIntervals.ONE_HOUR
            self.interval_1d = KucoinKlineIntervals.ONE_DAY
            # Perps only: one BTC contract serves both market types.
            self.benchmark_symbol = f"XBT{self.autotrade_settings.fiat}M"
            self.futures_benchmark_symbol = self.benchmark_symbol
        else:
            raise NotImplementedError(
                "Klines are not implemented for exchange "
                f"{self.autotrade_settings.exchange_id}"
            )

        self.market_context_accumulator = LiveMarketContextAccumulator(
            state_store=self.market_state_store,
            btc_symbol=self.futures_benchmark_symbol,
        )
        self.latest_market_context: LiveMarketContext | None = None

        self.all_symbols: list[SymbolModel] = self.binbot_api.get_symbols()

        # Binbot's mover feeds are KuCoin only, so Hyperliquid's are sampled here.
        self.rankings = (
            HyperliquidRankings(
                hyperliquid_market(),
                HYPERLIQUID_SAMPLES_PATH,
                self._tradeable_symbol_ids,
            )
            if self.exchange == ExchangeId.HYPERLIQUID
            else None
        )

        # Autotrade consumer setup
        self.ac_api = AutotradeConsumer(
            autotrade_settings=self.autotrade_settings,
            active_grid_ladders=self.binbot_api.get_active_grid_ladders(),
            binbot_api=self.binbot_api,
        )

        self.leverage_calibrator = LeverageCalibrator(
            binbot_api=self.binbot_api, exchange=self.exchange
        )
        self._last_calibration_bucket: int | None = None
        self._last_market_tape_bucket: int | None = None
        self._last_fastest_movers_bucket: int | None = None
        self._completed_hourly_history_cache: dict[
            tuple[MarketType, str], tuple[int, list[list]]
        ] = {}
        self._completed_daily_history_cache: dict[
            tuple[MarketType, str], tuple[int, list[list]]
        ] = {}
        # Hyperliquid 5m and 15m history per market, extended on each trigger.
        self._hyperliquid_candles: dict[str, tuple[list[list], list[list]]] = {}

    def _get_benchmark_symbol(self, market_type: MarketType = MarketType.SPOT) -> str:
        if market_type == MarketType.FUTURES:
            return self.futures_benchmark_symbol
        return self.benchmark_symbol

    def _benchmark_api_symbol(self, market_type: MarketType) -> str:
        """The benchmark as its exchange names it, for candle requests."""
        if self.exchange == ExchangeId.HYPERLIQUID:
            return "BTC"
        return self._get_benchmark_symbol(market_type)

    def _hyperliquid_intraday_candles(
        self, api_symbol: str
    ) -> tuple[list[list], list[list]]:
        """5m and 15m candles for one small request per trigger.

        Hyperliquid allows a request weight of 1,200 a minute and a candle
        request costs at least 20. Reloading both intervals for every market
        would take most of the 15 minutes between triggers. The first call
        loads both; later ones read only the 5m candles since the last call
        and build the newest 15m candles from them.
        """
        feed_ms = self.feed_interval.get_ms()
        cached = self._hyperliquid_candles.get(api_symbol)
        if cached is not None and cached[0] and cached[1]:
            candles_5m, candles_15m = cached
            # Reload the last cached candle too: it may still have been open.
            missing = (int(time() * 1000) - int(candles_5m[-1][0])) // feed_ms + 2
            if missing < self.LIMIT:
                fresh = self.api.get_ui_klines(
                    symbol=api_symbol, interval=self.feed_interval.value, limit=missing
                )
                candles_5m = merge_candles(candles_5m, fresh, self.LIMIT)
                newest_15m = int(candles_15m[-1][0])
                candles_15m = merge_candles(
                    candles_15m,
                    fifteen_minute_candles(
                        [row for row in candles_5m if int(row[0]) >= newest_15m]
                    ),
                    self.LIMIT,
                )
                self._hyperliquid_candles[api_symbol] = (candles_5m, candles_15m)
                return candles_5m, candles_15m
        candles_5m = self.api.get_ui_klines(
            symbol=api_symbol, interval=self.feed_interval.value, limit=self.LIMIT
        )
        candles_15m = self.api.get_ui_klines(
            symbol=api_symbol,
            interval=self.candlestick_interval.value,
            limit=self.LIMIT,
        )
        self._hyperliquid_candles[api_symbol] = (candles_5m, candles_15m)
        return candles_5m, candles_15m

    @classmethod
    def _raw_kline_to_store_candle(cls, kline: list) -> dict | None:
        """
        Convert raw UI kline rows into the store's normalized candle format.

        The APIs in this repo consistently expose the first 6-7 columns as:
        open_time, open, high, low, close, volume, close_time.
        """
        if len(kline) < 6:
            return None

        close_time = kline[6] if len(kline) > 6 else kline[0]
        return {
            "timestamp": close_time,
            "open": kline[1],
            "high": kline[2],
            "low": kline[3],
            "close": kline[4],
            "volume": kline[5],
        }

    def _sync_market_state_from_ui_klines(
        self, symbol: str, ui_klines: list[list]
    ) -> list[dict]:
        rows = []
        for raw_kline in ui_klines:
            candle = self._raw_kline_to_store_candle(raw_kline)
            if candle is not None and int(candle["timestamp"]) <= int(time() * 1000):
                rows.append(candle)

        if not rows:
            return []

        self.market_state_store.update(
            symbol=symbol,
            candle=DataFrame(rows),
        )
        return rows

    def _store_btc_history(self, market_type: MarketType) -> None:
        btc_symbol = self._get_benchmark_symbol(market_type)
        self._sync_market_state_from_ui_klines(
            symbol=btc_symbol,
            ui_klines=self.btc_candles_15m,
        )

    def _refresh_latest_market_context(
        self,
        *,
        timestamp: int,
        market_type: MarketType,
    ) -> LiveMarketContext | None:
        self.market_context_accumulator.btc_symbol = self._get_benchmark_symbol(
            market_type
        )
        context = self.market_context_accumulator.refresh_context_for_timestamp(
            timestamp
        )
        if context is not None:
            self.latest_market_context = context
        elif self.latest_market_context is None:
            self.latest_market_context = (
                self.market_context_accumulator.get_latest_context()
            )
        return self.latest_market_context

    def _refresh_symbol_histories(
        self,
        api_symbol: str,
        market_type: MarketType,
        *,
        hyperliquid_symbol: str | None = None,
    ) -> None:
        """Load one symbol's candles and update the market state.

        `api_symbol` is the exchange's name for the market. On Hyperliquid it
        differs from the binbot symbol id, which `hyperliquid_symbol` gives:
        market state is always kept by id.
        """
        if hyperliquid_symbol is not None:
            self.candles, self.candles_15m = self._hyperliquid_intraday_candles(
                api_symbol
            )
        else:
            self.candles = self.api.get_ui_klines(
                symbol=api_symbol,
                interval=self.feed_interval.value,
                limit=self.LIMIT,
            )
            self.candles_15m = self.api.get_ui_klines(
                symbol=api_symbol,
                interval=self.candlestick_interval.value,
                limit=self.LIMIT,
            )
        self.candles_1h = self._completed_hourly_history(
            api_symbol=api_symbol,
            market_type=market_type,
        )
        self.candles_1d = self._completed_daily_history(
            api_symbol=api_symbol,
            market_type=market_type,
        )
        self._refresh_btc_candles_15m(market_type)
        closed_symbol_candles = self._sync_market_state_from_ui_klines(
            symbol=hyperliquid_symbol or api_symbol,
            ui_klines=self.candles_15m,
        )
        self._store_btc_history(market_type=market_type)
        # Positioning compares KuCoin open interest and funding. Hyperliquid has
        # no open interest history, so its symbols carry no positioning.
        if market_type == MarketType.FUTURES and hyperliquid_symbol is None:
            positioning = self.derivatives_positioning_provider.get_positioning(
                api_symbol,
                self.candles_15m,
            )
            self.market_context_accumulator.update_derivatives_positioning(
                api_symbol,
                positioning,
            )
        if closed_symbol_candles:
            latest_candle = closed_symbol_candles[-1]
            self._refresh_latest_market_context(
                timestamp=int(latest_candle["timestamp"]),
                market_type=market_type,
            )

    def _completed_hourly_history(
        self,
        *,
        api_symbol: str,
        market_type: MarketType,
    ) -> list[list]:
        now_ms = int(time() * 1000)
        hourly_bucket = now_ms // self.HOUR_MILLISECONDS
        cache_key = (market_type, api_symbol)
        cache = getattr(self, "_completed_hourly_history_cache", None)
        if cache is None:
            cache = {}
            self._completed_hourly_history_cache = cache

        cached = cache.get(cache_key)
        if cached is not None and cached[0] == hourly_bucket:
            return cached[1]

        hourly_history = self.api.get_ui_klines(
            symbol=api_symbol,
            interval=self.interval_1h.value,
            limit=self.WEEKLY_STRUCTURE_HISTORY_LIMIT,
        )
        completed_history = [
            row for row in hourly_history if len(row) > 6 and int(row[6]) < now_ms
        ]
        cache[cache_key] = (hourly_bucket, completed_history)
        return completed_history

    def _completed_daily_history(
        self,
        *,
        api_symbol: str,
        market_type: MarketType,
    ) -> list[list]:
        """Completed daily candles, fetched once per day per symbol."""
        now_ms = int(time() * 1000)
        daily_bucket = now_ms // self.DAY_MILLISECONDS
        cache_key = (market_type, api_symbol)
        cached = self._completed_daily_history_cache.get(cache_key)
        if cached is not None and cached[0] == daily_bucket:
            return cached[1]

        daily_history = self.api.get_ui_klines(
            symbol=api_symbol,
            interval=self.interval_1d.value,
            limit=self.DAILY_HISTORY_LIMIT,
        )
        completed_history = [
            row for row in daily_history if len(row) > 6 and int(row[6]) < now_ms
        ]
        self._completed_daily_history_cache[cache_key] = (
            daily_bucket,
            completed_history,
        )
        return completed_history

    def _refresh_btc_candles_15m(self, market_type: MarketType) -> None:
        """
        Refresh if interval exceeded since last BTC candle.
        """
        if len(self.btc_candles_15m) == 0:
            refresh_btc_candles = True
        else:
            last_btc_open_time = self.btc_candles_15m[-1][0]  # open_time in ms
            now_ts = int(time() * 1000)
            refresh_btc_candles = now_ts - last_btc_open_time > int(
                self.candlestick_interval.get_ms()
            )

        if refresh_btc_candles:
            self.btc_candles_15m = self.api.get_ui_klines(
                symbol=self._benchmark_api_symbol(market_type),
                interval=self.candlestick_interval.value,
                limit=self.LIMIT,
            )

    async def _refresh_market_tape_for_bucket(self, current_time: datetime) -> None:
        """
        Reload the market-wide tape feeds once per 15m bucket.

        Gainers/losers snapshots are ingested every 30 minutes upstream, so a
        15m cadence re-reads the same snapshot rather than missing
        one, which is the cheaper failure of the two.
        """
        bucket = int(
            current_time.timestamp() * 1000 // self.candlestick_interval.get_ms()
        )
        if bucket == self._last_market_tape_bucket:
            return

        await self._refresh_market_tape()
        self._last_market_tape_bucket = bucket

    def _tradeable_symbol_ids(self) -> dict[str, str]:
        """Exchange names of the fiat symbols that can take new trades."""
        return {
            symbol.symbol: symbol.id
            for symbol in self.binbot_api.get_symbols(active=True)
            if symbol.quote_asset == self.autotrade_settings.fiat
        }

    async def _refresh_market_tape(self) -> None:
        """Refresh independent market feeds without invalidating cached data."""
        try:
            self.market_breadth_data = (
                await to_thread(
                    self.rankings.market_breadth, HYPERLIQUID_BREADTH_SAMPLES
                )
                if self.rankings is not None
                else await self.binbot_api.get_market_breadth()
            )
        except Exception:
            logging.exception(
                "Market breadth refresh failed; retaining the previous snapshot."
            )

        try:
            self.gainers_losers_series = (
                await to_thread(self.rankings.gainers_losers_series, 200)
                if self.rankings is not None
                else await self.binbot_api.get_gainers_losers_series()
            )
        except Exception:
            logging.exception(
                "Gainers/losers series refresh failed; retaining the previous series."
            )

    async def _refresh_fastest_movers_for_bucket(self, current_time: datetime) -> None:
        """Share one five-minute ranking refresh across all symbol evaluations."""
        bucket = int(current_time.timestamp() // (5 * 60))
        if bucket == self._last_fastest_movers_bucket:
            return
        self._last_fastest_movers_bucket = bucket
        try:
            snapshot = (
                await to_thread(self.rankings.fastest_movers, 10)
                if self.rankings is not None
                else await self.binbot_api.get_fastest_movers(limit=10)
            )
            # The service's own sample is taken during this refresh, after
            # `current_time`, so only the clock now can tell if it is ahead.
            read_at = time() if self.rankings is not None else current_time.timestamp()
            if (
                snapshot is None
                or snapshot.recorded_at is None
                or snapshot.comparison_at is None
                or snapshot.source != mover_source(self.exchange)
                or snapshot.recorded_at.timestamp() > read_at
                or not 50 * 60
                <= (snapshot.recorded_at - snapshot.comparison_at).total_seconds()
                <= 70 * 60
            ):
                return
            previous = self.fastest_movers
            if previous is not None and previous.recorded_at is not None:
                if snapshot.recorded_at <= previous.recorded_at:
                    return
                self.previous_fastest_movers = previous
            self.fastest_movers = snapshot
        except Exception:
            logging.exception(
                "Fastest movers refresh failed; retaining the previous snapshot."
            )

    async def load_data_on_start(self):
        """Load initial BTC benchmark candles and market data."""
        # Load market-level data
        await self._refresh_market_tape()
        await self._refresh_fastest_movers_for_bucket(datetime.now())
        self._last_market_tape_bucket = int(
            datetime.now().timestamp() * 1000 // self.candlestick_interval.get_ms()
        )

        # Load BTC benchmark candles
        self.btc_candles_15m = self.api.get_ui_klines(
            symbol=self._benchmark_api_symbol(MarketType.SPOT),
            interval=self.candlestick_interval.value,
            limit=self.LIMIT,
        )
        self._store_btc_history(MarketType.SPOT)

    async def aggregate_data(self, payload: dict):
        """
        Merge new asset candle and pass data to ContextEvaluator.
        - Reload market breadth and gainers/losers once per 15-minute bucket
        """
        current_time = datetime.now()
        await self._refresh_market_tape_for_bucket(current_time)
        await self._refresh_fastest_movers_for_bucket(current_time)

        # Recalibrate per-symbol futures_leverage on each 15m boundary, but
        # only once per bucket so multiple kline payloads in the same minute
        # don't trigger duplicate PUT cycles.
        bucket = int(current_time.timestamp() // (15 * 60))
        if (
            bucket != self._last_calibration_bucket
            and self.latest_market_context is not None
        ):
            self._last_calibration_bucket = bucket
            try:
                self.leverage_calibrator.calibrate_all(
                    self.latest_market_context, self.all_symbols
                )
            except Exception:
                logging.exception(
                    "[LeverageCalibrator] cycle failed; continuing kline processing."
                )

        # Convert payload into standardized candle dict
        klines = KlineProduceModel.model_validate(payload)
        market_type = klines.market_type or MarketType.SPOT
        current_symbol_data: SymbolModel | None
        if self.exchange == ExchangeId.HYPERLIQUID:
            symbol = klines.symbol
            current_symbol_data = next(
                (s for s in self.all_symbols if s.symbol == klines.symbol), None
            )
            if current_symbol_data is not None:
                symbol = current_symbol_data.id
                # The websocket shares this event loop. Waiting here for the
                # request budget would stop its pings and drop the feed.
                await to_thread(
                    self._refresh_symbol_histories,
                    klines.symbol,
                    market_type,
                    hyperliquid_symbol=symbol,
                )
        else:
            if klines.market_type == MarketType.FUTURES:
                self.api = self.kucoin_futures_api
            kucoin_symbol = klines.symbol
            symbol = kucoin_symbol.replace("-", "")
            api_symbol = kucoin_symbol if self.exchange == ExchangeId.KUCOIN else symbol
            self._refresh_symbol_histories(
                api_symbol=api_symbol, market_type=market_type
            )
            current_symbol_data = next(
                (s for s in self.all_symbols if s.id == symbol), None
            )
        if current_symbol_data is None:
            # Can't work with a symbol that doesn't exist in our symbols table
            logging.error(f"Symbol {symbol} not found in symbols list. Skipping.")
            return

        # Pass candles to ContextEvaluator for processing
        crypto_analytics = ContextEvaluator(
            api=self.api,
            symbol=symbol,
            current_symbol_data=current_symbol_data,
            market_breadth_data=self.market_breadth_data,
            gainers_losers_series=self.gainers_losers_series,
            fastest_movers=self.fastest_movers,
            previous_fastest_movers=self.previous_fastest_movers,
            ac_api=self.ac_api,
            exchange=self.exchange,
            candlestick_interval=self.candlestick_interval,
            market_type=market_type,
            latest_market_context=self.latest_market_context,
            binbot_api=self.binbot_api,
            telegram_notifier=self.telegram_notifier,
            calculation_pool=self.calculation_pool,
            protection_candles=self.protection_candles,
            strategy_cooldowns=self.strategy_cooldowns,
        )
        await crypto_analytics.process_data(
            candles=self.candles,
            candles_15m=self.candles_15m,
            candles_1h=self.candles_1h,
            candles_1d=self.candles_1d,
            btc_candles_15m=self.btc_candles_15m,
        )
