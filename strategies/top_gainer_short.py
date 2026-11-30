import logging
from asyncio import gather
from dataclasses import asdict
from math import floor, isfinite
from time import time
from typing import TYPE_CHECKING, Any

from pandas import DataFrame, to_numeric
from pybinbot import (
    BotBase,
    EntryMode,
    HABollinguerSpread,
    MarketType,
    KucoinFutures,
    Position,
    SignalsConsumer,
    round_numbers,
    timestamp_sort_key,
)
from pybinbot.strategy.swing_protection import PROTECTION_LOOKBACK_MS
from pybinbot.strategy.price_crossings import (
    CHOP_CROSSING_THRESHOLD,
    CHOP_CROSSING_SCORE_PENALTY,
    CHOP_LOOKBACK_HOURS,
    price_crossings_six_hours,
)

from shared.swing_protection import resolve_entry_protection
from shared.cvd import CvdDirection, calculate_cvd_direction, cvd_telegram_line
from shared.utils import build_links_msg, format_context_timestamp_line
from shared.lower_high_pattern import LowerHighPattern

if TYPE_CHECKING:
    from producers.context_evaluator import ContextEvaluator


class TopGainerShort:
    """Short a fresh 15m lower high in the current Falling top-10 ranking.

    Reject at three current-price crossings over six hours, including wicks.
    Top-10 gains above 20%, strong gains, and historical stretch boost the score; crossings
    penalize it. The final score sets leverage from 1x to 5x.

    Use a full-position stop based on a recent refined swing within 2.5% of entry,
    without dynamic position sizing.
    The strategy sets initial margin from autotrade settings.
    Enter through a conditional limit that expires when its protection swing reaches three hours old.
    Require peak separation above 1% and a declining post-peak confirmation slope.
    Liquidity and each non-falling or unavailable CVD assessment reduce the score.
    Autotrade runs in staging and production, with recovery disabled.
    """

    ALGO = "top_gainer_short"

    ENTRY_COOLDOWN_MINUTES = 60
    LOWER_HIGH_STOP_BUFFER_PCT = 2.0
    MAX_STOP_LOSS_PCT = 2.5
    TRAILING_PROFIT_PCT = 4.5
    MIN_TRAILING_DEVIATION_PCT = 0.5

    TOP_GAINER_RANK_LIMIT = 10
    MIN_TOP_GAINER_GAIN_PCT = 20.0
    MAX_WATCH_SNAPSHOT_GAP_SECONDS = 90 * 60
    STRONG_GAIN_THRESHOLD_PCT = 20.0
    MAX_GAINERS_SNAPSHOT_AGE_SECONDS = 75 * 60
    CVD_REQUEST_LIMIT = 15
    FALLING_RANK_LIMIT = 10
    MAX_FALLING_SNAPSHOT_AGE_SECONDS = 45 * 60
    LOWER_HIGH_MIN_DROP_PCT = 1.0
    LIQUIDITY_SCORE_PENALTY = 1.0
    CVD_SCORE_PENALTY = 1.0

    BASE_SCORE = 1.0
    TOP_GAINER_SCORE_BONUS = 2.0
    STRONG_GAIN_SCORE_BONUS = 0.5

    STRETCH_RECENT_DAYS = 7
    STRETCH_MIN_PRIOR_DAILY_CANDLES = 14
    STRETCH_EXTENSION_THRESHOLD_PCT = 100.0
    RECORD_GAIN_SCORE_BONUS = 0.5
    NEW_HIGH_SCORE_BONUS = 0.5
    EXTENSION_SCORE_BONUS = 0.5

    MIN_SCORE = BASE_SCORE - (CHOP_CROSSING_THRESHOLD - 1) * CHOP_CROSSING_SCORE_PENALTY
    MAX_SCORE = (
        BASE_SCORE
        + TOP_GAINER_SCORE_BONUS
        + STRONG_GAIN_SCORE_BONUS
        + RECORD_GAIN_SCORE_BONUS
        + NEW_HIGH_SCORE_BONUS
        + EXTENSION_SCORE_BONUS
    )
    MIN_LEVERAGE = 1
    MAX_LEVERAGE = 5

    @classmethod
    def futures_leverage_for_score(cls, score: float) -> int:
        """Scale the attainable score range to whole leverage levels, ties up."""
        bounded_score = min(cls.MAX_SCORE, max(cls.MIN_SCORE, score))
        scaled = cls.MIN_LEVERAGE + (
            (bounded_score - cls.MIN_SCORE)
            / (cls.MAX_SCORE - cls.MIN_SCORE)
            * (cls.MAX_LEVERAGE - cls.MIN_LEVERAGE)
        )
        return floor(scaled + 0.5)

    def __init__(self, cls: ContextEvaluator) -> None:
        self.ti = cls
        self.candlestick_interval = cls.candlestick_interval
        self.config = cls.config
        self.symbol = cls.symbol
        self.exchange = cls.exchange
        self.market_type = cls.market_type
        self.current_symbol_data = cls.current_symbol_data
        self.price_precision = cls.price_precision
        self.telegram_notifier = cls.telegram_notifier
        self.at_consumer = cls.at_consumer
        self.gainers_losers_series = cls.gainers_losers_series
        self.strategy_cooldowns = cls.strategy_cooldowns
        self._last_emitted_confirmation_open_time: int | None = None

    async def assess_cvd_direction(self, *, aggregate: bool = False) -> CvdDirection:
        """Fetch recorded CVD direction, returning unavailable evidence on failure."""
        interval_seconds = 15 * 60 if aggregate else 60
        try:
            if aggregate:
                snapshot = await self.ti.binbot_api.get_cvd_aggregate(
                    limit=self.CVD_REQUEST_LIMIT
                )
            else:
                symbol_snapshot = await self.ti.binbot_api.get_cvd_symbol(
                    self.symbol, limit=self.CVD_REQUEST_LIMIT
                )
                if symbol_snapshot.symbol != self.symbol:
                    return CvdDirection(
                        "unavailable", "symbol_mismatch", interval_seconds
                    )
                snapshot = symbol_snapshot
            return calculate_cvd_direction(
                snapshot, interval_seconds=interval_seconds, now_seconds=time()
            )
        except Exception as error:
            logging.warning(
                "%s %s %s CVD unavailable (%s)",
                self.ALGO,
                self.symbol,
                "aggregate" if aggregate else "symbol",
                type(error).__name__,
            )
            return CvdDirection("unavailable", "request_failed", interval_seconds)

    def _top_gainer_watch(self) -> dict[str, float | int] | None:
        if not self.gainers_losers_series:
            return None

        snapshots = sorted(
            self.gainers_losers_series,
            key=lambda snapshot: timestamp_sort_key(snapshot.recorded_at) or 0,
            reverse=True,
        )
        latest_snapshot = snapshots[0]
        if not self._timestamp_is_fresh(
            latest_snapshot.recorded_at,
            self.MAX_GAINERS_SNAPSHOT_AGE_SECONDS,
        ):
            return None

        current_entry = next(
            (
                (rank, entry.price_change_percent)
                for rank, entry in enumerate(latest_snapshot.top_gainers, start=1)
                if entry.symbol == self.symbol and rank <= self.TOP_GAINER_RANK_LIMIT
            ),
            None,
        )
        if (
            current_entry is None
            or not isfinite(current_entry[1])
            or current_entry[1] <= self.MIN_TOP_GAINER_GAIN_PCT
        ):
            return None

        latest_timestamp = timestamp_sort_key(latest_snapshot.recorded_at)
        if latest_timestamp is None:
            return None

        first_seen_timestamp = latest_timestamp
        previous_timestamp = latest_timestamp
        highest_gain_pct = current_entry[1]
        for snapshot in snapshots[1:]:
            snapshot_timestamp = timestamp_sort_key(snapshot.recorded_at)
            if (
                snapshot_timestamp is None
                or previous_timestamp - snapshot_timestamp
                > self.MAX_WATCH_SNAPSHOT_GAP_SECONDS
            ):
                break
            entry = next(
                (
                    item
                    for rank, item in enumerate(snapshot.top_gainers, start=1)
                    if item.symbol == self.symbol and rank <= self.TOP_GAINER_RANK_LIMIT
                ),
                None,
            )
            if entry is None:
                break
            first_seen_timestamp = snapshot_timestamp
            previous_timestamp = snapshot_timestamp
            highest_gain_pct = max(highest_gain_pct, entry.price_change_percent)

        return {
            "top_gainer_rank": current_entry[0],
            "top_gainer_price_change_24h_pct": current_entry[1],
            "top_gainer_watch_started_at": int(first_seen_timestamp),
            "top_gainer_watch_hours": (latest_timestamp - first_seen_timestamp) / 3600,
            "top_gainer_watch_max_gain_24h_pct": highest_gain_pct,
        }

    def _falling_ranking(self) -> dict[str, Any] | None:
        """Match the dashboard's fresh one-hour Falling list, not 24h losers."""
        snapshot = self.ti.fastest_movers
        if (
            snapshot is None
            or snapshot.source != "kucoin_futures"
            or snapshot.recorded_at is None
            or not self._timestamp_is_fresh(
                snapshot.recorded_at.timestamp(), self.MAX_FALLING_SNAPSHOT_AGE_SECONDS
            )
            or snapshot.comparison_at is None
            or not 50 * 60
            <= (snapshot.recorded_at - snapshot.comparison_at).total_seconds()
            <= 70 * 60
        ):
            return None
        for rank, entry in enumerate(snapshot.losers[: self.FALLING_RANK_LIMIT], 1):
            if (
                entry.symbol == self.symbol
                and isfinite(entry.price_change_1h_percent)
                and entry.price_change_1h_percent < 0
            ):
                return {
                    "falling_rank": rank,
                    "falling_price_change_1h_pct": entry.price_change_1h_percent,
                    "falling_price_change_3h_pct": entry.price_change_3h_percent,
                    "falling_recorded_at": snapshot.recorded_at.isoformat(),
                    "falling_comparison_at": snapshot.comparison_at.isoformat(),
                }
        return None

    @staticmethod
    def _timestamp_is_fresh(timestamp: object, max_age_seconds: int) -> bool:
        timestamp_seconds = timestamp_sort_key(timestamp)
        if timestamp_seconds is None:
            return False
        age_seconds = time() - timestamp_seconds
        return 0 <= age_seconds <= max_age_seconds

    @staticmethod
    def _fresh_lower_high(
        df: DataFrame | None, *, now_seconds: float
    ) -> dict[str, float | int] | None:
        if df is None or "close_time" not in df.columns:
            return None

        close_times = to_numeric(df["close_time"], errors="coerce")
        completed_candles = df.loc[close_times < now_seconds * 1000]
        pattern = LowerHighPattern.detect(
            completed_candles,
            min_drop_pct=TopGainerShort.LOWER_HIGH_MIN_DROP_PCT,
            trend_window="since_second_peak",
        )
        if pattern is None:
            return None

        latest_open_time = int(completed_candles["open_time"].iloc[-1])
        if pattern["confirmation_open_time"] != latest_open_time:
            return None
        return pattern

    @classmethod
    def _stretch_context(
        cls,
        df: DataFrame | None,
        max_gain_24h_pct: float | None,
        weekly_resistance: float,
        *,
        now_seconds: float,
    ) -> dict[str, float | bool] | None:
        """Compare the recent move with daily candles preceding that window."""
        required_columns = {"open", "high", "close", "close_time"}
        if df is None or not required_columns.issubset(df.columns):
            return None

        now_ms = now_seconds * 1000
        recent_cutoff_ms = now_ms - cls.STRETCH_RECENT_DAYS * 24 * 3600 * 1000
        close_times = to_numeric(df["close_time"], errors="coerce")
        prior = df.loc[close_times < recent_cutoff_ms]
        if len(prior) < cls.STRETCH_MIN_PRIOR_DAILY_CANDLES:
            return None

        opens = to_numeric(prior["open"], errors="coerce")
        highs = to_numeric(prior["high"], errors="coerce")
        closes = to_numeric(prior["close"], errors="coerce")
        prior_high = float(highs.max())
        prior_median_close = float(closes.median())
        prior_best_daily_gain_pct = float(((highs / opens - 1) * 100).max())
        if (
            not isfinite(prior_high)
            or not isfinite(prior_median_close)
            or not isfinite(prior_best_daily_gain_pct)
            or prior_median_close <= 0
        ):
            return None

        extension_pct = (weekly_resistance / prior_median_close - 1) * 100
        return {
            "stretch_prior_daily_candles": len(prior),
            "stretch_prior_best_daily_gain_pct": prior_best_daily_gain_pct,
            "stretch_prior_high": prior_high,
            "stretch_prior_median_close": prior_median_close,
            "stretch_extension_pct": extension_pct,
            "stretch_record_gain": (
                max_gain_24h_pct is not None
                and max_gain_24h_pct > prior_best_daily_gain_pct
            ),
            "stretch_new_high": weekly_resistance > prior_high,
            "stretch_extended": extension_pct >= cls.STRETCH_EXTENSION_THRESHOLD_PCT,
        }

    def _stretch_telegram_line(
        self,
        stretch: dict[str, float | bool] | None,
        stretch_score: float,
        max_gain_24h_pct: float | None,
    ) -> str:
        if stretch is None:
            return "- Stretch score: n/a (under 14 prior daily candles)"
        record_gain = (
            f"{'Yes' if stretch['stretch_record_gain'] else 'No'}"
            f" ({round_numbers(max_gain_24h_pct, 2)}% vs prior best daily {round_numbers(stretch['stretch_prior_best_daily_gain_pct'], 2)}%)"
            if max_gain_24h_pct is not None
            else "n/a (no fresh top-10 gain data)"
        )
        return (
            f"- Stretch score: +{stretch_score} of {self.RECORD_GAIN_SCORE_BONUS + self.NEW_HIGH_SCORE_BONUS + self.EXTENSION_SCORE_BONUS}"
            f" | record 24h gain: {record_gain}"
            f" | weekly high above all prior daily highs: {'Yes' if stretch['stretch_new_high'] else 'No'}"
            f" | weekly high vs prior median close: +{round_numbers(stretch['stretch_extension_pct'], 1)}%"
            f" ({'>=' if stretch['stretch_extended'] else '<'} {self.STRETCH_EXTENSION_THRESHOLD_PCT}%)"
        )

    def _already_emitted(self, confirmation_open_time: int) -> bool:
        if self.strategy_cooldowns is None:
            return self._last_emitted_confirmation_open_time == confirmation_open_time
        return (
            self.strategy_cooldowns.get((self.ALGO, self.symbol))
            == confirmation_open_time
        )

    def _mark_emitted(self, confirmation_open_time: int) -> None:
        self._last_emitted_confirmation_open_time = confirmation_open_time
        if self.strategy_cooldowns is not None:
            self.strategy_cooldowns[(self.ALGO, self.symbol)] = confirmation_open_time

    async def signal(
        self,
        current_price: float,
        bb_high: float,
        bb_mid: float,
        bb_low: float,
    ) -> None:
        if self.market_type != MarketType.FUTURES:
            return

        falling = self._falling_ranking()
        if falling is None:
            logging.info(
                "%s %s skipped: not_in_fresh_falling_ranking", self.ALGO, self.symbol
            )
            return

        top_gainer_watch = self._top_gainer_watch()

        # Workers receive private snapshots and one evaluation timestamp. They
        # never read the evaluator, clients, cooldowns or other strategy state.
        now_seconds = time()
        pool = self.ti.calculation_pool
        lower_high = await pool.calculate(
            self._fresh_lower_high, self.ti.df_15m, now_seconds=now_seconds
        )
        if lower_high is None:
            logging.info("%s skipped: no_fresh_confirmed_lower_high", self.ALGO)
            return

        crossings = await pool.calculate(
            price_crossings_six_hours,
            self.ti.df_15m,
            current_price,
            now_ms=now_seconds * 1000,
            interval_ms=self.candlestick_interval.get_ms(),
        )
        if crossings is None:
            logging.info("%s skipped: six_hour_candle_history_invalid", self.ALGO)
            return
        if crossings >= CHOP_CROSSING_THRESHOLD:
            logging.info(
                "%s skipped: choppy_current_price_crossings=%s", self.ALGO, crossings
            )
            return

        lower_high_price = float(lower_high["later_high"])
        if not isfinite(lower_high_price) or current_price >= lower_high_price:
            logging.info("%s skipped: lower_high_already_reclaimed", self.ALGO)
            return
        api = self.ti.api
        if not isinstance(api, KucoinFutures):
            return
        protection = await resolve_entry_protection(
            frames={15: self.ti.df_15m, 5: self.ti.df_5m},
            candle_cache=self.ti.protection_candles,
            api=api,
            symbol=self.symbol,
            position=Position.short,
            current_price=current_price,
            now_ms=int(now_seconds * 1000),
            price_precision=self.price_precision,
            not_before_ms=int(lower_high["later_open_time"]),
            buffer_pct=self.LOWER_HIGH_STOP_BUFFER_PCT,
            max_distance_pct=self.MAX_STOP_LOSS_PCT,
        )
        if protection is None:
            logging.info("%s skipped: no_recent_safe_swing_protection", self.ALGO)
            return
        stop_loss_price = protection.stop_price
        stop_loss_pct = protection.distance_pct
        trailing_deviation_pct = protection.distance_pct

        confirmation_open_time = int(lower_high["confirmation_open_time"])
        if self._already_emitted(confirmation_open_time):
            logging.info("%s skipped: lower_high_already_emitted", self.ALGO)
            return

        top_gainer_score = (
            self.TOP_GAINER_SCORE_BONUS if top_gainer_watch is not None else 0.0
        )
        max_gain_24h_pct = (
            top_gainer_watch["top_gainer_watch_max_gain_24h_pct"]
            if top_gainer_watch is not None
            else None
        )
        strong_gainer = (
            max_gain_24h_pct is not None
            and max_gain_24h_pct >= self.STRONG_GAIN_THRESHOLD_PCT
        )
        stretch = await pool.calculate(
            self._stretch_context,
            self.ti.df_1d,
            max_gain_24h_pct,
            lower_high_price,
            now_seconds=now_seconds,
        )
        stretch_score = (
            (self.RECORD_GAIN_SCORE_BONUS if stretch["stretch_record_gain"] else 0.0)
            + (self.NEW_HIGH_SCORE_BONUS if stretch["stretch_new_high"] else 0.0)
            + (self.EXTENSION_SCORE_BONUS if stretch["stretch_extended"] else 0.0)
            if stretch is not None
            else 0.0
        )

        score_before_chop_penalty = round_numbers(
            self.BASE_SCORE
            + top_gainer_score
            + (self.STRONG_GAIN_SCORE_BONUS if strong_gainer else 0.0)
            + stretch_score,
            4,
        )
        chop_score_penalty = crossings * CHOP_CROSSING_SCORE_PENALTY
        score_before_soft_penalties = round_numbers(
            score_before_chop_penalty - chop_score_penalty, 4
        )

        fiat_order_size = self.at_consumer.autotrade_settings.base_order_size
        # Assess at the unpenalized exposure. Soft penalties can only reduce
        # the submitted notional, so no second book request or sizing loop is needed.
        liquidity_assessed_notional = fiat_order_size * self.futures_leverage_for_score(
            score_before_soft_penalties
        )
        liquidity, cvd_symbol, cvd_aggregate = await gather(
            self.ti.assess_futures_liquidity(liquidity_assessed_notional),
            self.assess_cvd_direction(),
            self.assess_cvd_direction(aggregate=True),
        )
        liquidity_penalty = 0.0 if liquidity.allowed else self.LIQUIDITY_SCORE_PENALTY
        symbol_cvd_penalty = (
            0.0 if cvd_symbol.direction == "falling" else self.CVD_SCORE_PENALTY
        )
        aggregate_cvd_penalty = (
            0.0 if cvd_aggregate.direction == "falling" else self.CVD_SCORE_PENALTY
        )
        soft_score_penalty = (
            liquidity_penalty + symbol_cvd_penalty + aggregate_cvd_penalty
        )
        score = round_numbers(
            max(self.MIN_SCORE, score_before_soft_penalties - soft_score_penalty), 4
        )
        futures_leverage = self.futures_leverage_for_score(score)
        if soft_score_penalty:
            logging.info(
                "%s %s soft penalties: liquidity=%s symbol_cvd=%s aggregate_cvd=%s score=%s leverage=%sx",
                self.ALGO,
                self.symbol,
                liquidity.reason,
                cvd_symbol.direction,
                cvd_aggregate.direction,
                score,
                futures_leverage,
            )
        quote_asset = self.current_symbol_data.quote_asset
        context = self.ti.latest_market_context
        autotrade_enabled = False if self.config.env == "development" else True
        kucoin_link, terminal_link = build_links_msg(
            self.config.frontend_domain,
            self.exchange,
            self.market_type,
            self.symbol,
        )

        indicators: dict[str, Any] = {
            "entry_reason": "lower_high_breakdown",
            **falling,
            **(top_gainer_watch if top_gainer_watch is not None else {}),
            "current_top_gainer": top_gainer_watch is not None,
            "top_gainer_score_bonus": top_gainer_score,
            "strong_gainer": strong_gainer,
            "strong_gainer_threshold_pct": self.STRONG_GAIN_THRESHOLD_PCT,
            "lower_high_first_peak": lower_high["earlier_high"],
            "lower_high_second_peak": lower_high["later_high"],
            "lower_high_drop_pct": lower_high["drop_pct"],
            "lower_high_min_drop_pct": self.LOWER_HIGH_MIN_DROP_PCT,
            "lower_high_trend_window": "since_second_peak",
            "lower_high_trend_slope_per_hour": lower_high["trend_slope_per_hour"],
            "lower_high_confirmation_open_time": confirmation_open_time,
            "price_crossings_six_hours": crossings,
            "chop_crossing_threshold": CHOP_CROSSING_THRESHOLD,
            "chop_score_penalty_per_crossing": CHOP_CROSSING_SCORE_PENALTY,
            "chop_score_penalty": chop_score_penalty,
            "score_before_chop_penalty": score_before_chop_penalty,
            "score_before_soft_penalties": score_before_soft_penalties,
            "liquidity_score_penalty": liquidity_penalty,
            "cvd_symbol_score_penalty": symbol_cvd_penalty,
            "cvd_aggregate_score_penalty": aggregate_cvd_penalty,
            "soft_score_penalty": soft_score_penalty,
            "order_book_liquidity": asdict(liquidity),
            "liquidity_assessed_notional": liquidity_assessed_notional,
            "cvd_symbol": asdict(cvd_symbol),
            "cvd_aggregate": asdict(cvd_aggregate),
            "futures_leverage": futures_leverage,
            "futures_leverage_score_min": round_numbers(self.MIN_SCORE, 4),
            "futures_leverage_score_max": self.MAX_SCORE,
            "chop_lookback_bars": (
                CHOP_LOOKBACK_HOURS
                * 60
                * 60
                * 1000
                // self.candlestick_interval.get_ms()
            ),
            "lower_high_stop_buffer_pct": self.LOWER_HIGH_STOP_BUFFER_PCT,
            "stop_loss_source": "lower_high",
            "stop_loss_price_at_signal": stop_loss_price,
            "stop_loss_pct": stop_loss_pct,
            "entry_cooldown_minutes": self.ENTRY_COOLDOWN_MINUTES,
            "trailing_profit_pct": self.TRAILING_PROFIT_PCT,
            "trailing_deviation_pct": trailing_deviation_pct,
            "protection_interval_minutes": protection.interval_minutes,
            "protection_swing_open_time_ms": protection.swing_open_time_ms,
            "protection_confirmation_time_ms": protection.confirmation_time_ms,
            "protection_candle_range_pct": protection.candle_range_pct,
            "protection_expires_at": protection.swing_open_time_ms
            + PROTECTION_LOOKBACK_MS,
            "protective_exit": "full_stop_loss",
        }

        value = SignalsConsumer(
            direction=Position.short.value.upper(),
            autotrade=autotrade_enabled,
            current_price=float(current_price),
            score=score,
            bot_params=BotBase(
                pair=self.symbol,
                name=self.ALGO,
                position=Position.short,
                market_type=MarketType.FUTURES,
                entry_mode=EntryMode.conditional_limit,
                entry_price=current_price,
                created_at=int(now_seconds * 1000),
                entry_expires_at=protection.swing_open_time_ms + PROTECTION_LOOKBACK_MS,
                cooldown=self.ENTRY_COOLDOWN_MINUTES,
                dynamic_trailing=False,
                dynamic_position_sizing=False,
                fiat_order_size=fiat_order_size,
                futures_leverage=futures_leverage,
                stop_loss=stop_loss_pct,
                take_profit=self.TRAILING_PROFIT_PCT,
                trailing=True,
                trailing_deviation=trailing_deviation_pct,
                trailing_profit=self.TRAILING_PROFIT_PCT,
                recovery_params=None,
            ),
            bb_spreads=HABollinguerSpread(
                bb_high=bb_high,
                bb_mid=bb_mid,
                bb_low=bb_low,
            ),
        )
        top_gainer_lines = (
            f"- Top-gainer rank / 24h move: {top_gainer_watch['top_gainer_rank']} / {round_numbers(top_gainer_watch['top_gainer_price_change_24h_pct'], 2)}%\n"
            f"- Continuous top-10 watch: {round_numbers(top_gainer_watch['top_gainer_watch_hours'], 2)}h; maximum 24h gain: {round_numbers(top_gainer_watch['top_gainer_watch_max_gain_24h_pct'], 2)}%"
            if top_gainer_watch is not None
            else f"- Top-gainer context: no fresh top-10 membership above {self.MIN_TOP_GAINER_GAIN_PCT}%"
        )
        msg = f"""
            - [{self.config.env}] <strong>#{self.ALGO} algorithm</strong> #{self.symbol}
            - Action: SHORT ENTRY
            - Current price: {round_numbers(current_price, self.price_precision)}
            - Entry: conditional limit at {round_numbers(current_price, self.price_precision)}; expires when the protection swing reaches three hours old
            - Rule intent: SHORT when a fresh lower high confirms for a symbol in the Falling top-10; liquidity and CVD reduce score and leverage when unfavorable or unavailable
            - Falling rank / 1h move: {falling["falling_rank"]} / {round_numbers(falling["falling_price_change_1h_pct"], 2)}%
            {top_gainer_lines}
            - Top-gainer score bonus: +{top_gainer_score}
            - Strong-gainer threshold (>= {self.STRONG_GAIN_THRESHOLD_PCT}%): {"Yes" if strong_gainer else "No"}
            - Lower high first / second peak: {round_numbers(lower_high["earlier_high"], self.price_precision)} / {round_numbers(lower_high["later_high"], self.price_precision)}
            - Lower high: >{self.LOWER_HIGH_MIN_DROP_PCT}% peak separation; declining slope from second peak through confirmation
            - Soft score penalties: liquidity {liquidity_penalty}, symbol CVD {symbol_cvd_penalty}, market CVD {aggregate_cvd_penalty}; score floor {round_numbers(self.MIN_SCORE, 4)}
            - Liquidity assessment: {liquidity.reason}; assessed notional {liquidity_assessed_notional} {quote_asset}
            {cvd_telegram_line("Symbol CVD", cvd_symbol)}
            {cvd_telegram_line("Market CVD", cvd_aggregate)}
            {self._stretch_telegram_line(stretch, stretch_score, max_gain_24h_pct)}
            {format_context_timestamp_line(context)}
            {self.ti.regime_telegram_lines()}
            - Initial margin: {fiat_order_size} {quote_asset}
            - Current-price crossings over 6h: {crossings}; rejected at {CHOP_CROSSING_THRESHOLD}+; score penalty: {CHOP_CROSSING_SCORE_PENALTY} per crossing
            - Initial stop: {stop_loss_price} ({stop_loss_pct}%; {self.MAX_STOP_LOSS_PCT}% maximum)
            - Position sizing: fixed after entry; no automatic reductions or increases
            - Stop behavior: full-position stop on a confirmed {protection.interval_minutes}m swing within {self.MAX_STOP_LOSS_PCT}% of entry; no reversal position
            - Protection swing: {protection.swing_open_time_ms}; maximum age three hours
            - Trailing fallback: arms after {self.TRAILING_PROFIT_PCT}% profit with {trailing_deviation_pct}% deviation
            - Pair cooldown: {self.ENTRY_COOLDOWN_MINUTES} minutes
            - Confidence score: {score}
            - Futures leverage: {futures_leverage}x (score range {round_numbers(self.MIN_SCORE, 4)}–{self.MAX_SCORE})
            - Autotrade: {"enabled" if autotrade_enabled else "disabled; notification only"}
            - <a href='{kucoin_link}'>KuCoin</a>
            - <a href='{terminal_link}'>Dashboard trade</a>
        """
        try:
            await self.ti.dispatch_signal_record(value=value, indicators=indicators)
            await self.telegram_notifier.dispatch_signal(msg)
            await self.at_consumer.process_autotrade_restrictions(value)
        finally:
            # Prevent duplicate signals if persistence succeeds but dispatch fails.
            self._mark_emitted(confirmation_open_time)
