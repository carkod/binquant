from datetime import UTC
from math import isfinite
from time import time
from typing import TYPE_CHECKING, Any

from pandas import DataFrame, to_numeric
from pybinbot import (
    BotBase,
    ExchangeId,
    GainersLosersSnapshot,
    HABollinguerSpread,
    MarketType,
    Position,
    SignalsConsumer,
    timestamp_sort_key,
)

from shared.higher_low import confirmed_higher_low
from shared.lower_high_pattern import LowerHighPattern
from shared.futures_market import KUCOIN_FUTURES_SOURCE
from shared.utils import build_links_msg

if TYPE_CHECKING:
    from producers.context_evaluator import ContextEvaluator


class FastestMoverStrategy:
    """Observe new fastest movers that pass ranking and price-structure gates."""

    ALGO: str
    POSITION: Position
    SIDE: str
    RANK_LIMIT = 5
    MIN_CHANGE_3H_PCT = 3.0
    MAX_SIGNAL_AGE_SECONDS = 15 * 60
    MAX_SNAPSHOT_GAP_SECONDS = 45 * 60
    MAX_LEADER_RANKING_AGE_SECONDS = 75 * 60

    def __init__(self, cls: ContextEvaluator) -> None:
        self.ti = cls
        self.symbol = cls.symbol
        self.config = cls.config
        self.exchange = cls.exchange
        self.market_type = cls.market_type
        self.telegram_notifier = cls.telegram_notifier
        self.strategy_cooldowns = cls.strategy_cooldowns
        self._last_emitted_snapshot: int | None = None

    async def signal(
        self, current_price: float, bb_high: float, bb_mid: float, bb_low: float
    ) -> None:
        if self.exchange != ExchangeId.KUCOIN or self.market_type != MarketType.FUTURES:
            return
        current = self.ti.fastest_movers
        previous = self.ti.previous_fastest_movers
        now = time()
        if (
            current is None
            or previous is None
            or current.source != KUCOIN_FUTURES_SOURCE
            or previous.source != current.source
            or current.recorded_at is None
            or previous.recorded_at is None
            or current.comparison_at is None
            or previous.comparison_at is None
            or not 0
            <= now - current.recorded_at.timestamp()
            < self.MAX_SIGNAL_AGE_SECONDS
            or not 0
            < (current.recorded_at - previous.recorded_at).total_seconds()
            <= self.MAX_SNAPSHOT_GAP_SECONDS
            or not 50 * 60
            <= (current.recorded_at - current.comparison_at).total_seconds()
            <= 70 * 60
            or not 50 * 60
            <= (previous.recorded_at - previous.comparison_at).total_seconds()
            <= 70 * 60
            or not isfinite(current_price)
            or current_price <= 0
        ):
            return

        snapshot_ms = int(current.recorded_at.timestamp() * 1000)
        key = (self.ALGO, self.symbol)
        last_emitted = (
            self.strategy_cooldowns.get(key)
            if self.strategy_cooldowns is not None
            else self._last_emitted_snapshot
        )
        if last_emitted == snapshot_ms:
            return

        side, position = self.SIDE, self.POSITION
        direction = 1 if position == Position.long else -1
        movers, old_movers = (
            (current.gainers, previous.gainers)
            if position == Position.long
            else (current.losers, previous.losers)
        )
        if self.symbol in {mover.symbol for mover in old_movers[: self.RANK_LIMIT]}:
            return
        for rank, mover in enumerate(movers[: self.RANK_LIMIT], start=1):
            if mover.symbol != self.symbol:
                continue
            if (
                not isfinite(mover.price_change_1h_percent)
                or mover.price_change_1h_percent * direction <= 0
                or mover.price_change_3h_percent is None
                or not isfinite(mover.price_change_3h_percent)
                or mover.price_change_3h_percent * direction <= self.MIN_CHANGE_3H_PCT
            ):
                return

            ranking = self.latest_leader_ranking(now)
            if ranking is None:
                return
            leaders = (
                ranking.top_gainers if position == Position.long else ranking.top_losers
            )
            if any(entry.symbol == self.symbol for entry in leaders):
                return
            pattern = await self.ti.calculation_pool.calculate(
                detect_fastest_mover_pattern, self.ti.df_15m, position, now
            )
            if (
                pattern is None
                or not 0
                <= time() - current.recorded_at.timestamp()
                < self.MAX_SIGNAL_AGE_SECONDS
            ):
                return
            # Pattern detection yields to the worker pool; another evaluation may have claimed this snapshot.
            claimed = (
                self.strategy_cooldowns.get(key)
                if self.strategy_cooldowns is not None
                else self._last_emitted_snapshot
            )
            if claimed == snapshot_ms:
                return

            settings = self.ti.at_consumer.autotrade_settings
            value = SignalsConsumer(
                direction=position.value.upper(),
                autotrade=False,
                current_price=current_price,
                score=abs(mover.price_change_1h_percent),
                bot_params=BotBase(
                    pair=self.symbol,
                    name=self.ALGO,
                    position=position,
                    market_type=MarketType.FUTURES,
                    futures_leverage=self.ti.current_symbol_data.futures_leverage,
                    fiat_order_size=settings.base_order_size,
                    stop_loss=settings.stop_loss,
                    take_profit=settings.take_profit,
                    trailing=settings.trailing,
                    trailing_profit=settings.trailing_profit,
                    trailing_deviation=settings.trailing_deviation,
                ),
                bb_spreads=HABollinguerSpread(
                    bb_high=bb_high, bb_mid=bb_mid, bb_low=bb_low
                ),
            )
            indicators = {
                "entry_reason": f"entered_{side.lower()}_top_five",
                "fastest_mover_side": side,
                "fastest_mover_rank": rank,
                "price_change_1h_percent": mover.price_change_1h_percent,
                "price_change_3h_percent": mover.price_change_3h_percent,
                "snapshot_recorded_at": current.recorded_at.isoformat(),
                "comparison_at": current.comparison_at.isoformat(),
                "previous_snapshot_recorded_at": previous.recorded_at.isoformat(),
                "score_source": "absolute_1h_price_change_percent",
                "excluded_ranking": "top_gainers"
                if position == Position.long
                else "top_losers",
                "leader_ranking_recorded_at": ranking.recorded_at,
                "price_structure": "higher_low"
                if position == Position.long
                else "lower_high",
                "pattern": pattern,
            }
            exchange_link, terminal_link = build_links_msg(
                self.config.frontend_domain,
                self.exchange,
                self.market_type,
                self.symbol,
                self.ti.current_symbol_data.symbol,
            )
            message = f"""
                - [{self.config.env}] <strong>#{self.ALGO} algorithm</strong> #{self.symbol}
                - Action: {position.value.upper()} OBSERVATION
                - Event: entered {side}
                - Event ID: {current.recorded_at.isoformat()}
                - Rank: {rank}
                - 1h price change: {mover.price_change_1h_percent:+.2f}%
                - 3h price change: {mover.price_change_3h_percent:+.2f}%
                - Current price: {current_price}
                - Structure: {"higher low" if position == Position.long else "lower high"} confirmed
                - Leaderboard: outside {"top gainers" if position == Position.long else "top losers"}
                - Snapshot time: {current.recorded_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")}
                - Autotrade: disabled, notification only
                - <a href='{exchange_link}'>{self.exchange.display_name}</a>
                - <a href='{terminal_link}'>Dashboard trade</a>
            """
            # Claim before either await: failures cannot duplicate persisted observations.
            self._last_emitted_snapshot = snapshot_ms
            if self.strategy_cooldowns is not None:
                self.strategy_cooldowns[key] = snapshot_ms
            await self.ti.dispatch_signal_record(value=value, indicators=indicators)
            if time() - current.recorded_at.timestamp() < self.MAX_SIGNAL_AGE_SECONDS:
                await self.telegram_notifier.dispatch_signal(message)
            return

    def latest_leader_ranking(self, now_seconds: float) -> GainersLosersSnapshot | None:
        """Require a fresh 24h ranking before treating a symbol as an emerging mover."""
        latest = None
        latest_at = None
        for ranking in self.ti.gainers_losers_series:
            if ranking.source != KUCOIN_FUTURES_SOURCE:
                continue
            recorded_at = timestamp_sort_key(ranking.recorded_at)
            if recorded_at is None or not isfinite(recorded_at):
                continue
            if latest_at is None or recorded_at > latest_at:
                latest, latest_at = ranking, recorded_at
        if (
            latest_at is None
            or not 0 <= now_seconds - latest_at <= self.MAX_LEADER_RANKING_AGE_SECONDS
        ):
            return None
        return latest


def detect_fastest_mover_pattern(
    candles: DataFrame, position: Position, now_seconds: float
) -> dict[str, Any] | None:
    """Evaluate confirmed price structure on completed 15m candles in a private worker snapshot."""
    if not {"open_time", "close_time", "high", "low", "close"}.issubset(
        candles.columns
    ):
        return None
    close_times = to_numeric(candles["close_time"], errors="coerce")
    completed = candles.loc[close_times <= now_seconds * 1000]
    if position == Position.short:
        return LowerHighPattern.detect(completed)
    samples = [
        (float(timestamp) / 1000, float(low))
        for timestamp, low in zip(
            completed["close_time"], completed["low"], strict=True
        )
    ]
    return confirmed_higher_low(
        samples,
        now_seconds=now_seconds,
        lookback_samples=LowerHighPattern.LOOKBACK_BARS,
        fractal_wing=LowerHighPattern.FRACTAL_WING,
        max_age_seconds=15 * 60,
        max_gap_seconds=15 * 60,
    )
