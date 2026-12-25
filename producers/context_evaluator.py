from __future__ import annotations

import logging
from asyncio import TaskGroup, timeout, to_thread
from collections.abc import Awaitable
from datetime import UTC, datetime
from time import monotonic, time
from typing import Any, Literal, cast

from numpy import log as logarithm
from numpy import nan
from pandas import DataFrame, Series, to_numeric
from kucoin_universal_sdk.generate.futures.market import (
    GetPartOrderBookReqBuilder,
    GetPartOrderBookResp,
)
from pandera.typing import DataFrame as TypedDataFrame
from pybinbot import (
    BinanceApi,
    BinanceKlineIntervals,
    BinbotApi,
    Candles,
    ExchangeId,
    HABollinguerSpread,
    KlineSchema,
    KucoinApi,
    HyperliquidFuturesPublic,
    KucoinFutures,
    KucoinKlineIntervals,
    GainersLosersSnapshot,
    FastestMoversSnapshot,
    MarketBreadthSeries,
    MarketType,
    SignalsConsumer,
    SymbolModel,
    round_numbers,
)

from consumers.autotrade_consumer import AutotradeConsumer
from notifiers.telegram_signal_notifier import TelegramSignalNotifier
from market_regime.grid_only_policy import GridOnlyPolicy
from market_regime.models import LiveMarketContext
from market_regime.open_interest_order_sizing import (
    OI_SIZED_STRATEGIES,
    apply_open_interest_sizing,
)
from shared.config import Config
from shared.futures_market import FuturesMarket
from shared.calculation_pool import CalculationPool
from shared.candle_calculations import calculate_candles
from shared.order_book_liquidity import LiquidityAssessment, assess_futures_order_book
from strategies.dark_knight import DarkKnight
from strategies.top_gainer_short import TopGainerShort
from strategies.top_loser_early_momentum import TopLoserEarlyMomentum
from strategies.moonshot import Moonshot
from strategies.skyfall import Skyfall


class ContextEvaluator:
    SIGNAL_PERSISTENCE_TIMEOUT_SECONDS = 2.0
    ORDER_BOOK_TIMEOUT_SECONDS = 3.0
    ORDER_BOOK_CACHE_SECONDS = 2.0
    REGIME_WINDOW_BARS = 96
    REGIME_MINIMUM_BARS = 96
    DIRECTIONAL_EFFICIENCY_THRESHOLD = 0.35
    OSCILLATION_FULL_INTENSITY_TRAVEL = 0.08

    def __init__(
        self,
        api: KucoinApi | BinanceApi | FuturesMarket,
        symbol: str,
        current_symbol_data: SymbolModel,
        market_breadth_data: MarketBreadthSeries | None,
        gainers_losers_series: list[GainersLosersSnapshot],
        ac_api: AutotradeConsumer,
        exchange: ExchangeId,
        candlestick_interval: BinanceKlineIntervals | KucoinKlineIntervals,
        binbot_api: BinbotApi,
        telegram_notifier: TelegramSignalNotifier,
        calculation_pool: CalculationPool,
        fastest_movers: FastestMoversSnapshot | None = None,
        previous_fastest_movers: FastestMoversSnapshot | None = None,
        protection_candles: dict[tuple[str, int, int], list] | None = None,
        strategy_cooldowns: dict[tuple[str, str], int] | None = None,
        market_type: MarketType = MarketType.SPOT,
        latest_market_context: LiveMarketContext | None = None,
    ) -> None:
        """
        Only variables no data requests (third party or db)
        or pipeline instances

        Network requested data that doesn't require reloading/real-time/updating
        should be on klines_provider instance
        """
        self.api = api
        self.calculation_pool = calculation_pool
        self.config = Config()
        self.market_type = market_type
        self.binbot_api = binbot_api
        self.symbol = symbol
        self.df_5m: TypedDataFrame[KlineSchema]
        self.df_15m: TypedDataFrame[KlineSchema]
        self.df_1h: TypedDataFrame[KlineSchema]
        self.df_1d: TypedDataFrame[KlineSchema]
        self.df_btc_15m: TypedDataFrame[KlineSchema]
        self.exchange = exchange
        self.candlestick_interval = candlestick_interval
        self.market_breadth_data = market_breadth_data
        self.gainers_losers_series = gainers_losers_series
        self.fastest_movers = fastest_movers
        self.previous_fastest_movers = previous_fastest_movers
        self.current_symbol_data = current_symbol_data
        self.price_precision = self.current_symbol_data.price_precision
        self.telegram_notifier = telegram_notifier
        self.strategy_cooldowns = strategy_cooldowns
        self.at_consumer = ac_api
        self.latest_market_context = latest_market_context
        self.macroregime_directional: Literal["UP", "DOWN", "NONE"] | None = None
        self.macroregime_oscillation_intensity: float | None = None
        self.microregime_directional: Literal["UP", "DOWN", "NONE"] | None = None
        self.microregime_oscillation_intensity: float | None = None
        self.grid_only_policy = GridOnlyPolicy.disabled("not_evaluated")
        self.at_consumer.grid_only_policy = self.grid_only_policy
        self._liquidity_book: GetPartOrderBookResp | None = None
        self._liquidity_checked_at = float("-inf")
        self.protection_candles = (
            protection_candles if protection_candles is not None else {}
        )

    async def assess_futures_liquidity(
        self, position_notional: float
    ) -> LiquidityAssessment:
        """Fetch only for viable entries; share a brief snapshot across strategies."""
        api = self.api
        if self.market_type != MarketType.FUTURES or not (
            (
                self.exchange == ExchangeId.KUCOIN
                and self.current_symbol_data.quote_asset
                == self.at_consumer.autotrade_settings.fiat
                and isinstance(api, KucoinFutures)
            )
            or (
                self.exchange == ExchangeId.HYPERLIQUID
                and isinstance(api, HyperliquidFuturesPublic)
            )
        ):
            return LiquidityAssessment(False, "unsupported_liquidity_market")
        if monotonic() - self._liquidity_checked_at >= self.ORDER_BOOK_CACHE_SECONDS:
            self._liquidity_book = None
            try:
                async with timeout(self.ORDER_BOOK_TIMEOUT_SECONDS):
                    if isinstance(api, HyperliquidFuturesPublic):
                        # At most 20 levels a side, so depth is a lower bound.
                        snapshot = await to_thread(
                            api.get_order_book, self.current_symbol_data.symbol
                        )
                        self._liquidity_book = GetPartOrderBookResp(
                            symbol=self.symbol,
                            ts=snapshot.timestamp * 1_000_000,
                            bids=[list(level) for level in snapshot.bids],
                            asks=[list(level) for level in snapshot.asks],
                        )
                    else:
                        request = (
                            GetPartOrderBookReqBuilder()
                            .set_symbol(self.symbol)
                            .set_size("100")
                            .build()
                        )
                        self._liquidity_book = await to_thread(
                            api.futures_market_api.get_part_order_book, request
                        )
            except Exception:
                logging.warning(
                    "Order book unavailable for %s; entry liquidity gate closed",
                    self.symbol,
                    exc_info=True,
                )
            finally:
                self._liquidity_checked_at = monotonic()
        if self._liquidity_book is None:
            return LiquidityAssessment(False, "order_book_unavailable")
        return assess_futures_order_book(
            self._liquidity_book,
            symbol=self.symbol,
            multiplier=self.current_symbol_data.multiplier,
            position_notional=position_notional,
            now_seconds=time(),
        )

    def refresh_grid_only_policy(self) -> GridOnlyPolicy:
        if not self.at_consumer.autotrade_settings.enable_grid_ladders:
            self.grid_only_policy = GridOnlyPolicy.disabled("grid_ladders_disabled")
        else:
            self.grid_only_policy = GridOnlyPolicy.resolve(
                self.latest_market_context,
                self.market_breadth_data,
            )
        self.at_consumer.grid_only_policy = self.grid_only_policy
        return self.grid_only_policy

    @classmethod
    def assess_directional_and_oscillation(
        cls,
        candles: DataFrame,
    ) -> tuple[Literal["UP", "DOWN", "NONE"] | None, float | None]:
        """Measure trend direction and non-trending movement over 24 hours.

        Direction is based only on path efficiency: the absolute start-to-end
        move divided by all close-to-close movement. Oscillation intensity is
        the inefficient portion of that path, scaled by total movement so a
        quiet flat market is not mistaken for an active oscillating market.
        """
        if "close" not in candles:
            return None, None

        closes = (
            candles["close"]
            .astype(float)
            .replace([float("inf"), float("-inf")], nan)
            .dropna()
            .tail(cls.REGIME_WINDOW_BARS)
        )
        if len(closes) < cls.REGIME_MINIMUM_BARS or (closes <= 0).any():
            return None, None

        log_closes = Series(logarithm(closes.to_numpy()), index=closes.index)
        log_moves = log_closes.diff().dropna()
        gross_travel = float(log_moves.abs().sum())
        if gross_travel == 0:
            return "NONE", 0.0

        net_move = float(log_closes.iloc[-1] - log_closes.iloc[0])
        path_efficiency = min(abs(net_move) / gross_travel, 1.0)
        directional: Literal["UP", "DOWN", "NONE"] = "NONE"
        if path_efficiency >= cls.DIRECTIONAL_EFFICIENCY_THRESHOLD:
            directional = "UP" if net_move > 0 else "DOWN"

        movement_intensity = min(
            gross_travel / cls.OSCILLATION_FULL_INTENSITY_TRAVEL,
            1.0,
        )
        oscillation_intensity = round(
            movement_intensity * (1.0 - path_efficiency),
            3,
        )
        return directional, oscillation_intensity

    def refresh_regime_measures(self) -> None:
        """Apply the regime calculation to completed BTC and asset candles."""
        evaluation_time_ms = time() * 1000
        completed_btc_candles = self._completed_regime_candles(
            self.df_btc_15m,
            evaluation_time_ms,
        )
        completed_symbol_candles = self._completed_regime_candles(
            self.df_15m,
            evaluation_time_ms,
        )
        (
            self.macroregime_directional,
            self.macroregime_oscillation_intensity,
        ) = self.assess_directional_and_oscillation(completed_btc_candles)
        (
            self.microregime_directional,
            self.microregime_oscillation_intensity,
        ) = self.assess_directional_and_oscillation(completed_symbol_candles)

    @staticmethod
    def _completed_regime_candles(
        candles: DataFrame,
        evaluation_time_ms: float,
    ) -> DataFrame:
        if "close_time" not in candles:
            return candles.iloc[0:0]
        close_times = to_numeric(candles["close_time"], errors="coerce")
        return candles.loc[close_times < evaluation_time_ms]

    def regime_measures(self) -> dict[str, str | float | None]:
        """Return the shared macro/micro regime payload used by strategies."""
        return {
            "macroregime_directional": self.macroregime_directional,
            "macroregime_oscillation_intensity": (
                self.macroregime_oscillation_intensity
            ),
            "microregime_directional": self.microregime_directional,
            "microregime_oscillation_intensity": (
                self.microregime_oscillation_intensity
            ),
        }

    def regime_telegram_lines(self) -> str:
        """Render the four shared regime measures for strategy notifications."""

        def display(value: str | float | None) -> str:
            if value is None:
                return "UNAVAILABLE"
            if isinstance(value, float):
                return str(round_numbers(value, 3))
            return value

        return "\n".join(
            (
                f"- Macro directional (BTC): {display(self.macroregime_directional)}",
                "- Macro oscillation intensity (BTC): "
                f"{display(self.macroregime_oscillation_intensity)}",
                f"- Micro directional ({self.symbol}): "
                f"{display(self.microregime_directional)}",
                f"- Micro oscillation intensity ({self.symbol}): "
                f"{display(self.microregime_oscillation_intensity)}",
            )
        )

    def bb_spreads(self, df: TypedDataFrame[KlineSchema]) -> HABollinguerSpread:
        """
        Calculate Bollinger band spreads for trailing strategies.

        This is mainly used to set autotrade bots initial take profit and stop loss levels
        """
        bb_high = float(df.bb_upper.iloc[-1])
        bb_mid = float(df.bb_mid.iloc[-1])
        bb_low = float(df.bb_lower.iloc[-1])
        return HABollinguerSpread(
            bb_high=round_numbers(bb_high, 6),
            bb_mid=round_numbers(bb_mid, 6),
            bb_low=round_numbers(bb_low, 6),
        )

    def load_15m_algorithms(self):
        """
        Initialize the active 15m algorithms.
        """
        self.top_gainer_short = TopGainerShort(cls=self)
        self.dark_knight = DarkKnight(cls=self)
        self.top_loser_early_momentum = TopLoserEarlyMomentum(cls=self)
        self.moonshot = Moonshot(cls=self)
        self.skyfall = Skyfall(cls=self)

    async def _safe_signal(self, name: str, coro: Awaitable[None]) -> None:
        """
        Run a single strategy's signal coroutine with crash isolation: any
        exception is logged and swallowed so one bad strategy can't take down
        the entire pipeline for the current kline.
        """
        try:
            await coro
        except Exception:
            logging.exception(
                "Strategy %s raised while processing %s; continuing.",
                name,
                self.symbol,
            )

    def finalize_signal_bot_params(self, value: SignalsConsumer) -> None:
        """Finalize context-derived bot parameters before persistence or execution."""
        bot_params = value.bot_params
        if (
            bot_params is None
            or bot_params.market_type != MarketType.FUTURES
            or bot_params.name not in OI_SIZED_STRATEGIES
        ):
            return

        context = self.latest_market_context
        symbol_features = (
            context.get_symbol_features(self.symbol) if context is not None else None
        )
        value.open_interest_sizing = apply_open_interest_sizing(
            bot_params=bot_params,
            positioning=(
                symbol_features.derivatives if symbol_features is not None else None
            ),
            signal_timestamp=int(datetime.now(UTC).timestamp() * 1000),
        )

    async def dispatch_signal_record(
        self,
        value: SignalsConsumer,
        indicators: dict[str, Any] | None = None,
    ) -> None:
        """
        Persist every strategy emission and attach its database ID to any bot
        or grid payload before autotrade dispatches it.
        """
        grid_params = value.grid_params
        signal_kind = value.signal_kind
        try:
            signal_kind = value.signal_kind or "bot"
            bot_params = value.bot_params
            grid_params = value.grid_params

            context = self.latest_market_context
            symbol_features = (
                context.get_symbol_features(self.symbol)
                if context is not None
                else None
            )
            if bot_params is not None:
                position = bot_params.position
                direction = (
                    position.value
                    if hasattr(position, "value")
                    else (
                        position
                        if position is not None
                        else value.direction or "UNKNOWN"
                    )
                )
            else:
                direction = value.direction or "grid"
            regime_value = self.regime_measures()["macroregime_directional"]
            regime = regime_value if isinstance(regime_value, str) else None

            merged_indicators: dict[str, Any] = dict(indicators or {})
            if bot_params is not None and bot_params.market_type == MarketType.FUTURES:
                merged_indicators.setdefault(
                    "estimated_initial_margin",
                    bot_params.fiat_order_size,
                )
            if value.open_interest_sizing is not None:
                merged_indicators.setdefault(
                    "open_interest_sizing",
                    value.open_interest_sizing.model_dump(mode="json"),
                )
            if symbol_features is not None and symbol_features.derivatives is not None:
                merged_indicators.setdefault(
                    "derivatives_positioning",
                    symbol_features.derivatives.model_dump(mode="json"),
                )
            if value.bb_spreads is not None:
                merged_indicators.setdefault(
                    "bb_spreads", value.bb_spreads.model_dump(mode="json")
                )
            if value.current_price:
                merged_indicators.setdefault("current_price", value.current_price)
            if value.score:
                merged_indicators.setdefault("score", value.score)
            for key, regime_value in self.regime_measures().items():
                merged_indicators.setdefault(key, regime_value)

            async with timeout(self.SIGNAL_PERSISTENCE_TIMEOUT_SECONDS):
                signal = await self.binbot_api.create_signal(
                    algorithm_name=(
                        bot_params.name if bot_params is not None else "grid_ladder"
                    ),
                    symbol=self.symbol,
                    generated_at=datetime.now(UTC),
                    direction=direction,
                    autotrade=value.autotrade,
                    current_regime=regime,
                    context=context.model_dump(mode="json") if context else {},
                    signal_kind=signal_kind,
                    bot_params=(
                        bot_params.model_dump(
                            mode="json",
                            exclude=(
                                {"futures_leverage"}
                                if "futures_leverage" not in bot_params.model_fields_set
                                else set()
                            ),
                        )
                        if bot_params
                        else {}
                    ),
                    grid_params=(
                        grid_params.model_dump(mode="json") if grid_params else {}
                    ),
                    indicators=merged_indicators,
                )
            if signal is None or signal.id is None:
                return
            if grid_params is not None:
                grid_params.signal_id = signal.id
            if bot_params is not None:
                bot_params.signal_id = signal.id
        except TimeoutError:
            logging.warning(
                "Signal persistence for %s exceeded %.1fs; "
                "trade path continues without signal_id.",
                self.symbol,
                self.SIGNAL_PERSISTENCE_TIMEOUT_SECONDS,
            )
        except Exception:
            logging.exception(
                "dispatch_signal_record failed for %s; trade path continues.",
                self.symbol,
            )

    async def process_data(
        self,
        candles,
        candles_15m,
        candles_1h=None,
        btc_candles_15m=None,
        candles_1d=None,
    ):
        """
        Create all the dataframes needed for the strategies
        - Raw candles 5m
        - Raw candles 15m
        - Raw candles 1h, falling back to 15m resampling for older callers
        - Raw BTC candles 15m
        - Raw candles 1d, empty when the caller does not supply them

        Algorithms should consume this data
        """
        self.refresh_grid_only_policy()
        # Only independent calculations enter the pool. Strategy instances,
        # shared state and signal dispatch remain on this event-loop thread;
        # top_gainer_short also submits its stateless calculations to this pool.
        async with TaskGroup() as calculations:
            frame_5m = calculations.create_task(
                self.calculation_pool.calculate(
                    calculate_candles, self.exchange, candles
                )
            )
            frame_15m = calculations.create_task(
                self.calculation_pool.calculate(
                    calculate_candles, self.exchange, candles_15m
                )
            )

        raw_candles_15m = Candles(exchange=self.exchange, candles=candles_15m)
        raw_candles_1h = (
            Candles(exchange=self.exchange, candles=candles_1h)
            if candles_1h is not None
            else None
        )

        self.df_5m = frame_5m.result()
        if not self.df_5m.empty and self.df_5m.close.size > 0:
            self.df_5m = Candles.post_process(self.df_5m)

        self.df_1d = (
            Candles(exchange=self.exchange, candles=candles_1d).pre_process()
            if candles_1d
            else cast(TypedDataFrame[KlineSchema], DataFrame())
        )

        self.df_15m = frame_15m.result()
        self.df_1h = cast(
            TypedDataFrame[KlineSchema],
            (
                raw_candles_1h.pre_process()
                if raw_candles_1h is not None
                else raw_candles_15m.resample(self.df_15m, interval="1h")
            ),
        )

        if not self.df_15m.empty and self.df_15m.close.size > 0:
            self.load_15m_algorithms()
            self.df_btc_15m = (
                Candles(exchange=self.exchange, candles=btc_candles_15m).pre_process()
                if btc_candles_15m
                else cast(TypedDataFrame[KlineSchema], DataFrame())
            )
            self.refresh_regime_measures()

            self.df_15m = raw_candles_15m.post_process(self.df_15m)
            self.df_1h = (
                raw_candles_1h.post_process(self.df_1h)
                if raw_candles_1h is not None
                else raw_candles_15m.post_process(self.df_1h)
            )

            # Dropped NaN values may end up with empty dataframe
            if (
                self.df_15m["ma_7"].size < 7
                or self.df_15m["ma_25"].size < 25
                or self.df_15m["ma_100"].size < 100
            ):
                return

            close_price = float(self.df_15m["close"].iloc[-1])
            spreads = self.bb_spreads(self.df_15m)

            await self._safe_signal(
                "Moonshot",
                self.moonshot.signal(
                    current_price=close_price,
                    bb_high=spreads.bb_high,
                    bb_mid=spreads.bb_mid,
                    bb_low=spreads.bb_low,
                ),
            )

            await self._safe_signal(
                "Skyfall",
                self.skyfall.signal(
                    current_price=close_price,
                    bb_high=spreads.bb_high,
                    bb_mid=spreads.bb_mid,
                    bb_low=spreads.bb_low,
                ),
            )

            await self._safe_signal(
                "TopGainerShort",
                self.top_gainer_short.signal(
                    current_price=close_price,
                    bb_high=spreads.bb_high,
                    bb_mid=spreads.bb_mid,
                    bb_low=spreads.bb_low,
                ),
            )

            await self._safe_signal(
                "DarkKnight",
                self.dark_knight.signal(
                    current_price=close_price,
                    bb_high=spreads.bb_high,
                    bb_mid=spreads.bb_mid,
                    bb_low=spreads.bb_low,
                ),
            )

            await self._safe_signal(
                "TopLoserEarlyMomentum",
                self.top_loser_early_momentum.signal(
                    current_price=close_price,
                    bb_high=spreads.bb_high,
                    bb_mid=spreads.bb_mid,
                    bb_low=spreads.bb_low,
                ),
            )

        return
