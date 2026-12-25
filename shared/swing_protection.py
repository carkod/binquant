"""Resolve entry protection using recent completed 15m, 5m, then 1m structure."""

import logging
from asyncio import timeout, to_thread

from pandas import DataFrame
from pybinbot import KucoinFutures, Position
from pybinbot.strategy.swing_protection import (
    PROTECTION_LOOKBACK_MS,
    SwingProtection,
    refine_swing_protection,
)

from shared.futures_market import FuturesMarket


async def resolve_entry_protection(
    *,
    frames: dict[int, DataFrame],
    candle_cache: dict[tuple[str, int, int], list],
    api: FuturesMarket,
    symbol: str,
    position: Position,
    current_price: float,
    now_ms: int,
    price_precision: int,
    not_before_ms: int,
    buffer_pct: float,
    max_distance_pct: float = 2.5,
) -> SwingProtection | None:
    """Fetch smaller candles only when needed, once per interval boundary.

    Each request is bounded to three hours. Failed requests cache an empty
    result until the next boundary, preventing repeated entry evaluations
    from retrying an unavailable feed. Never turn an unsafe stop into a
    clipped, supposedly structural stop.
    """
    load_candles = (
        api.get_klines if isinstance(api, KucoinFutures) else api.get_ui_klines
    )
    history: dict[int, list] = {15: []}
    columns = ["open_time", "open", "high", "low", "close", "volume", "close_time"]
    for frame_interval, frame in frames.items():
        if frame is not None and not frame.empty:
            history[frame_interval] = (
                frame[columns].values.tolist()
                if set(columns).issubset(frame.columns)
                else []
            )
    while True:
        selection = refine_swing_protection(
            history,
            position=position,
            reference_price=current_price,
            now_ms=now_ms,
            price_precision=price_precision,
            buffer_pct=buffer_pct,
            max_distance_pct=max_distance_pct,
            min_distance_pct=0.5,
            not_before_ms=not_before_ms,
        )
        interval = selection.required_interval_minutes
        if interval is None:
            return selection.protection
        interval_ms = interval * 60000
        key = (symbol, interval, now_ms // interval_ms)
        if key not in candle_cache:
            for stale in list(candle_cache):
                if stale[2] != now_ms // (stale[1] * 60000):
                    del candle_cache[stale]
            candle_cache[key] = []
            try:
                async with timeout(3):
                    candle_cache[key] = await to_thread(
                        load_candles,
                        symbol=symbol,
                        interval=f"{interval}min",
                        limit=PROTECTION_LOOKBACK_MS // interval_ms + 1,
                        start_time=now_ms - PROTECTION_LOOKBACK_MS,
                        end_time=now_ms,
                    )
            except Exception:
                logging.warning(
                    "Recent %sm protection candles unavailable for %s",
                    interval,
                    symbol,
                    exc_info=True,
                )
        history[interval] = candle_cache[key]
