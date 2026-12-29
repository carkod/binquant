"""Compact, timestamped evidence calculated exclusively from production reads."""

from asyncio import Task, TaskGroup, timeout, to_thread
from collections.abc import Awaitable
from itertools import pairwise
from math import isfinite, log
from statistics import median
from time import time
from typing import Any, Literal, cast

from pandas import DataFrame
from pandera.typing import DataFrame as TypedDataFrame
from pybinbot import (
    BotModel,
    Indicators,
    KlineSchema,
    Position,
    coerce_number,
)
from pybinbot.models.cvd import CvdSymbolResponse
from pydantic import BaseModel

from agent.api.constants import (
    ENTRY_30M_MIN_CANDLE_COVERAGE,
    ENTRY_ORDER_BOOK_MAX_AGE_SECONDS,
    ENTRY_TAPE_MAX_AGE_SECONDS,
)
from agent.shared.models import FuturesMarketSnapshot, MarketObservation
from agent.shared.analysis import recommend, structure
from agent.shared.context_features import (
    derivatives_context,
    leadership_context,
)
from agent.shared.market_wide import (
    BREADTH,
    FASTEST_MOVERS,
    GAINERS_LOSERS,
    POSITIONS,
    MarketWideCache,
)
from agent.api.production import ProductionApi
from agent.shared.utils import position_direction, stop_loss_base_price


def finite_number(value: Any) -> float:
    """Reject missing market data after pybinbot's optional numeric parsing."""
    number = coerce_number(value)
    if number is None:
        raise ValueError("Market data must contain finite numbers")
    return number


def regime_measures(closes: list[float]) -> dict[str, Any]:
    # Same 96-bar path-efficiency/oscillation calculation as binquant ContextEvaluator.
    if len(closes) < 96:
        return {"directional": None, "oscillation_intensity": None}
    values = [log(value) for value in closes[-96:]]
    gross = sum(abs(right - left) for left, right in pairwise(values))
    if gross == 0:
        return {"directional": "NONE", "oscillation_intensity": 0.0}
    net = values[-1] - values[0]
    efficiency = min(abs(net) / gross, 1.0)
    return {
        "directional": ("UP" if net > 0 else "DOWN") if efficiency >= 0.35 else "NONE",
        "oscillation_intensity": round(min(gross / 0.08, 1.0) * (1 - efficiency), 3),
    }


def completed_candles(raw: list, minutes: int, now: float) -> list:
    """Normalize raw production OHLCV rows, deduplicate and omit forming candles."""
    interval_ms = minutes * 60_000
    candles = sorted(
        {
            int(row[0]): [int(row[0]), *(finite_number(value) for value in row[1:6])]
            for row in raw
            if len(row) >= 6 and int(row[0]) + interval_ms <= now * 1000
        }.values()
    )
    return candles


def valid_observed_candles(
    observation: MarketObservation, minutes: int, now: float
) -> dict[int, list]:
    """Use valid native candles already closed when their source was read."""
    if (
        observation.error
        or not isfinite(observation.observed_at)
        or observation.observed_at > now + 10
        or not isinstance(observation.data, list)
    ):
        return {}
    interval_ms = minutes * 60_000
    cutoff = min(now, observation.observed_at)
    candles = {}
    for raw in observation.data:
        if not isinstance(raw, (list, tuple)):
            continue
        try:
            rows = completed_candles([raw], minutes, cutoff)
        except TypeError, ValueError, OverflowError:
            continue
        for row in rows:
            opened_at, open_price, high, low, close, volume = row
            if (
                opened_at % interval_ms == 0
                and 0 < low <= min(open_price, close)
                and max(open_price, close) <= high
                and volume >= 0
            ):
                candles[opened_at] = row
    return candles


def merge_candle_observations(
    primary: MarketObservation,
    fallback: MarketObservation,
    minutes: int,
    now: float,
) -> MarketObservation | None:
    """Fill gaps with observed candles, preferring primary bars at shared opens."""
    primary_rows = valid_observed_candles(primary, minutes, now)
    fallback_rows = valid_observed_candles(fallback, minutes, now)
    if not primary_rows or fallback_rows.keys() <= primary_rows.keys():
        return None
    merged = fallback_rows | primary_rows
    return MarketObservation(
        observed_at=max(primary.observed_at, fallback.observed_at),
        data=[merged[opened_at] for opened_at in sorted(merged)],
    )


def _minimum_candle_coverage(entry_30m: bool) -> float:
    return ENTRY_30M_MIN_CANDLE_COVERAGE if entry_30m else 0.90


def _has_current_entry_momentum(
    minutes: int, now: float, last_closed_at: float, momentum: str | None
) -> bool:
    interval_seconds = minutes * 60
    latest_boundary = int(now) // interval_seconds * interval_seconds
    return momentum is not None and last_closed_at == latest_boundary


def has_recent_candles(
    market: FuturesMarketSnapshot,
    minutes: int,
    now: float,
    *,
    entry_use: Literal["momentum", "stop"] | None = None,
) -> bool:
    """Check freshness and coverage, with a current sequence for entry momentum."""
    source = market.sources.get(f"candles_{minutes}")
    if source is None or source.error or source.observed_at > now + 10:
        return False
    try:
        rows = completed_candles(source.data, minutes, now)
    except TypeError, ValueError:
        return False
    if not rows or len(rows) < 100:
        return False
    interval_ms = minutes * 60_000
    latest_closed_at = rows[-1][0] / 1000 + minutes * 60
    if now - latest_closed_at > minutes * 60 + 60:
        return False
    recent = rows[-96:]
    coverage = len(recent) / ((recent[-1][0] - recent[0][0]) / interval_ms + 1)
    entry_30m = entry_use is not None and minutes == 30
    requires_momentum = entry_use == "momentum" and minutes in (15, 30)
    return coverage >= _minimum_candle_coverage(entry_30m) and (
        not requires_momentum
        or _has_current_entry_momentum(
            minutes, now, latest_closed_at, short_momentum(rows, minutes)
        )
    )


def candle_context(
    raw: list, minutes: int, now: float, position: str
) -> dict[str, Any]:
    interval_ms = minutes * 60_000
    candles = completed_candles(raw, minutes, now)
    if not candles or any(min(row[1:5]) <= 0 or row[2] < row[3] for row in candles):
        raise ValueError("No valid completed candles")
    frame = cast(
        TypedDataFrame[KlineSchema],
        DataFrame(
            candles, columns=["open_time", "open", "high", "low", "close", "volume"]
        ),
    )
    for period in (7, 25, 100):
        frame = Indicators.moving_averages(frame, period)
    frame = Indicators.macd(frame)
    frame = Indicators.rsi(frame)
    frame = Indicators.trend_ema(frame)
    for period in (7, 14, 28):
        frame = Indicators.atr(frame, window=period, col_prefix=f"{period}_")
    frame = Indicators.bollinguer_spreads(frame)
    columns = [
        "ma_7",
        "ma_25",
        "ma_100",
        "macd",
        "macd_signal",
        "rsi",
        "ema_fast",
        "ema_slow",
        "7_ATR",
        "14_ATR",
        "28_ATR",
        "bb_upper",
        "bb_mid",
        "bb_lower",
    ]
    latest = {
        key: finite_number(frame[key].iloc[-1])
        if isfinite(frame[key].iloc[-1])
        else None
        for key in columns
    }
    ranges = [(row[2] - row[3]) / row[1] * 100 for row in candles]
    bars_6h = max(1, 360 // minutes)
    recent_range = median(ranges[-bars_6h:])
    baseline_range = median(ranges)
    recent = candles[-96:]
    coverage = len(recent) / ((recent[-1][0] - recent[0][0]) / interval_ms + 1)
    return {
        "bars": len(candles),
        "last_closed_at": (candles[-1][0] + interval_ms) / 1000,
        "recent_coverage": coverage,
        "indicators": latest,
        "atr_pct": {
            str(period): atr / candles[-1][4] * 100
            if (atr := latest[f"{period}_ATR"]) is not None
            else None
            for period in (7, 14, 28)
        },
        "range_median_6h_pct": recent_range,
        "range_median_history_pct": baseline_range,
        "regime_ratio_6h_vs_history": recent_range / baseline_range
        if baseline_range
        else None,
        "regime": regime_measures([row[4] for row in candles]),
        "structure": structure(candles, position),
        "recent_candles": candles[-max(40, 60 // minutes + 1) :],
        "short_momentum": short_momentum(candles, minutes),
        "volume_ratio_last_vs_20": candles[-1][5] / frame["volume"].tail(20).mean()
        if frame["volume"].tail(20).mean() > 0
        else None,
    }


def short_momentum(candles: list, minutes: int) -> str | None:
    """Return the direction across the latest complete one-hour native window."""
    count = max(1, 60 // minutes)
    rows = candles[-count:]
    if len(rows) != count:
        return None
    interval_ms = minutes * 60_000
    if any(right[0] - left[0] != interval_ms for left, right in pairwise(rows)):
        return None
    first = rows[0][1]
    last = rows[-1][4]
    return "UP" if last > first else "DOWN" if last < first else "NONE"


def cvd_context(payload: dict | CvdSymbolResponse, now: float) -> dict[str, Any]:
    cvd = (
        payload
        if isinstance(payload, CvdSymbolResponse)
        else CvdSymbolResponse.model_validate(payload)
    )
    step = 60
    end = int(now) // step * step
    windows = {}
    for minutes in (15, 60, 180, 720):
        selected = [
            row
            for row in cvd.data
            if end - minutes * 60 <= row.timestamp.timestamp() < end
        ]
        observed = [
            row for row in selected if row.buy is not None and row.sell is not None
        ]
        buy = sum(row.buy for row in observed if row.buy is not None)
        sell = sum(row.sell for row in observed if row.sell is not None)
        windows[str(minutes)] = {
            "buy_usdt": buy if observed else None,
            "sell_usdt": sell if observed else None,
            "delta_usdt": buy - sell if observed else None,
            "imbalance": (buy - sell) / (buy + sell) if buy + sell else None,
            "coverage": sum(
                min(row.covered_symbols / row.expected_symbols, 1.0)
                if row.expected_symbols
                else 0.0
                for row in observed
            )
            / (minutes * 60 / step),
            "complete_buckets": sum(row.complete for row in selected),
            "universe_changed": any(row.universe_changed for row in selected),
        }
    return {
        "source": cvd.source,
        "updated_at": cvd.updated_at.isoformat() if cvd.updated_at else None,
        "stale": cvd.stale
        or cvd.updated_at is None
        or not -10 <= now - cvd.updated_at.timestamp() <= 90,
        "partial": cvd.partial,
        "windows": windows,
        "recent": [row.model_dump(mode="json") for row in cvd.data[-5:]],
    }


def liquidity_context(
    book: dict,
    trades: list,
    multiplier: float,
    position: str,
    notional: float | None = None,
) -> dict:
    bids = [(finite_number(price), finite_number(size)) for price, size in book["bids"]]
    asks = [(finite_number(price), finite_number(size)) for price, size in book["asks"]]
    if (
        not bids
        or not asks
        or min(price for price, _ in bids + asks) <= 0
        or any(size < 0 for _, size in bids + asks)
    ):
        raise ValueError("Order book is unavailable or invalid")
    bid, ask = max(price for price, _ in bids), min(price for price, _ in asks)
    if ask < bid:
        raise ValueError("Order book is crossed")
    mid = (bid + ask) / 2
    depth = {}
    for bps in (10, 25, 50):
        buy_depth = sum(
            price * size * multiplier
            for price, size in bids
            if price >= mid * (1 - bps / 10_000)
        )
        sell_depth = sum(
            price * size * multiplier
            for price, size in asks
            if price <= mid * (1 + bps / 10_000)
        )
        depth[str(bps)] = {
            "bid_usdt": buy_depth,
            "ask_usdt": sell_depth,
            "imbalance": (buy_depth - sell_depth) / (buy_depth + sell_depth)
            if buy_depth + sell_depth
            else None,
        }
    amounts = [
        (
            finite_number(trade["price"]) * finite_number(trade["size"]) * multiplier,
            trade["side"],
            finite_number(trade["ts"]) / 1e9,
        )
        for trade in trades
    ]
    if not amounts or any(
        amount <= 0 or side not in {"buy", "sell"} for amount, side, _ in amounts
    ):
        raise ValueError("Trade tape is unavailable or invalid")
    buy = sum(amount for amount, side, _ in amounts if side == "buy")
    sell = sum(amount for amount, side, _ in amounts if side == "sell")
    exit_depth = depth["25"]["ask_usdt" if position == "short" else "bid_usdt"]
    return {
        "book": {
            "bid": bid,
            "ask": ask,
            "mid": mid,
            "spread_bps": (ask - bid) / mid * 10_000,
            "depth": depth,
            "exchange_at": finite_number(book["ts"]) / 1e9,
            "position_vs_exit_depth_25bps": notional / exit_depth
            if exit_depth and notional is not None
            else None,
        },
        "tape": {
            "count": len(amounts),
            "buy_usdt": buy,
            "sell_usdt": sell,
            "imbalance": (buy - sell) / (buy + sell),
            "buy_share": buy / (buy + sell),
            "oldest_at": min(stamp for _, _, stamp in amounts),
            "newest_at": max(stamp for _, _, stamp in amounts),
            "largest_trade_usdt": max(amount for amount, _, _ in amounts),
        },
    }


READ_TIMEOUT_SECONDS = 30


async def attempt[T](read: Awaitable[T]) -> T | Exception:
    """Await one production read; return an ordinary failure instead of raising.

    Only Exception is caught, so cancellation and interpreter exits propagate.
    """
    try:
        async with timeout(READ_TIMEOUT_SECONDS):
            return await read
    except Exception as error:
        return error


async def build_market_context(
    api: ProductionApi,
    symbol: str,
    position: str,
    market: FuturesMarketSnapshot,
    *,
    bot: BotModel | None = None,
    shared: MarketWideCache | None = None,
) -> dict[str, Any]:
    now = time()
    # Without a shared cache each call reads everything once, as before.
    shared = shared or MarketWideCache()
    warnings: list[str] = []
    blockers: list[str] = []
    evidence: dict[str, Any] = {
        "symbol": symbol,
        "captured_at": market.captured_at,
        "source_times": {
            name: source.observed_at for name, source in market.sources.items()
        },
        "warnings": warnings,
        "blockers": blockers,
    }
    for name, source in market.sources.items():
        if source.error:
            warnings.append(f"{name} unavailable: {source.error}")
    if not -10 <= now - market.captured_at <= 180:
        blockers.append("Market snapshot is stale or future-dated")
    candles = {}
    for minutes in (3, 5, 15, 60, 1440) if bot is not None else (1, 3, 5, 15, 30, 60):
        try:
            source = market.sources[f"candles_{minutes}"]
            if source.error or source.observed_at > now + 10:
                raise ValueError("Candle source is stale or unavailable")
            candles[str(minutes)] = candle_context(source.data, minutes, now, position)
            if (
                not 0
                <= now - candles[str(minutes)]["last_closed_at"]
                <= minutes * 60 + 60
            ):
                del candles[str(minutes)]
                raise ValueError("Completed candle history is stale")
        except KeyError, TypeError, ValueError:
            warnings.append(f"{minutes}m candles unavailable")
    evidence["candles"] = candles
    for minutes in (3, 5, 15) if bot is not None else (15, 30):
        context = candles.get(str(minutes))
        entry_30m = bot is None and minutes == 30
        if (
            not context
            or context["bars"] < 100
            or context["recent_coverage"] < _minimum_candle_coverage(entry_30m)
            or (
                bot is None
                and not _has_current_entry_momentum(
                    minutes, now, context["last_closed_at"], context["short_momentum"]
                )
            )
            or now - context["last_closed_at"] > minutes * 60 + 60
        ):
            if bot is None:
                continue
            if minutes == 15:
                blockers.append(
                    "Recent, sufficiently complete 15m candles are required"
                )
            else:
                warnings.append(f"Insufficient {minutes}m candle coverage or freshness")
                candles.pop(str(minutes), None)
        elif minutes == 15 or bot is None:
            evidence["baseline_parameters"] = recommend(context["range_median_6h_pct"])
            if bot is None:
                evidence["entry_context_interval"] = minutes
                break
    if bot is None and "entry_context_interval" not in evidence:
        blockers.append("Recent, sufficiently complete 15m or 30m candles are required")
    # Each read runs as its own task, so preparation takes as long as the
    # slowest source. attempt() returns an ordinary failure as a value, which
    # only adds a warning for that source. Cancellation is not an Exception, so
    # it is never caught and still stops the whole preparation.
    async with TaskGroup() as group:
        sources: dict[str, Task[BaseModel | None | Exception]] = {
            "symbol_cvd": group.create_task(
                attempt(api.client.get_cvd_symbol(symbol, limit=720))
            ),
            "breadth": group.create_task(
                attempt(
                    shared.get(BREADTH, lambda: api.client.get_market_breadth(size=14))
                )
            ),
            "symbol_metadata": group.create_task(
                attempt(to_thread(api.client.get_single_symbol, symbol))
            ),
        }
        # One positions read serves every candidate and bot of this cycle.
        positions_task = group.create_task(
            attempt(
                shared.get(
                    POSITIONS, lambda: to_thread(api.client.get_futures_positions)
                )
            )
        )
        fastest_task = group.create_task(
            attempt(
                shared.get(
                    FASTEST_MOVERS, lambda: api.client.get_fastest_movers(limit=10)
                )
            )
        )
        history_task = group.create_task(
            attempt(
                shared.get(
                    GAINERS_LOSERS,
                    lambda: api.client.get_gainers_losers_series(limit=48),
                )
            )
        )

    def unavailable(label: str, error: Exception) -> None:
        warnings.append(f"{label} unavailable: {type(error).__name__}")

    for name, task in sources.items():
        payload = task.result()
        evidence[name] = None
        if isinstance(payload, Exception):
            unavailable(name, payload)
            continue
        try:
            evidence[name] = (
                cvd_context(payload, now)
                if isinstance(payload, CvdSymbolResponse)
                else payload.model_dump(mode="json")
                if payload is not None
                else None
            )
        except Exception as error:
            unavailable(name, error)
    positions = positions_task.result()
    evidence["exchange_position"] = None
    if isinstance(positions, Exception):
        unavailable("exchange_position", positions)
    else:
        row = next((row for row in positions if row.symbol == symbol), None)
        # A symbol that is not in the account's position list is flat.
        evidence["exchange_position"] = (
            row.model_dump(mode="json")
            if row is not None
            else {"symbol": symbol, "current_qty": 0}
        )
    fastest, history = fastest_task.result(), history_task.result()
    evidence["leadership"] = None
    if isinstance(fastest, Exception):
        unavailable("Market leadership", fastest)
    elif isinstance(history, Exception):
        unavailable("Market leadership", history)
    else:
        try:
            evidence["leadership"] = leadership_context(
                symbol,
                fastest.model_dump(mode="json"),
                [row.model_dump(mode="json") for row in history],
                now,
            )
            if evidence["leadership"]["stale"]:
                warnings.append("Market leadership snapshot is stale")
        except Exception as error:
            unavailable("Market leadership", error)
    try:
        evidence["derivatives"] = derivatives_context(
            market.sources["contract"].data, for_entry=bot is None
        )
    except KeyError, TypeError, ValueError:
        evidence["derivatives"] = None
        warnings.append("Derivatives context unavailable")
    flow = evidence.get("symbol_cvd")
    if market.cvd_required and (
        not flow or flow["stale"] or flow["windows"]["60"]["coverage"] < 0.8
    ):
        blockers.append(
            "Fresh symbol CVD with at least 80% one-hour coverage is required"
        )
    try:
        if not all(
            not market.sources[name].error
            and -10 <= now - market.sources[name].observed_at <= 180
            for name in ("contract", "book", "trades")
        ):
            raise ValueError("Core market source is stale or unavailable")
        contract = market.sources["contract"].data
        multiplier = finite_number(contract["multiplier"])
        if multiplier <= 0 or contract.get("symbol") != symbol:
            raise ValueError("Invalid contract metadata")
        evidence["contract"] = contract
        price = finite_number(contract["lastTradePrice"])
        if price <= 0:
            raise ValueError("Invalid market price")
        evidence["liquidity"] = liquidity_context(
            market.sources["book"].data,
            market.sources["trades"].data,
            multiplier,
            position,
        )
        book_time = evidence["liquidity"]["book"]["exchange_at"]
        tape_time = evidence["liquidity"]["tape"]["newest_at"]
        book_max_age = ENTRY_ORDER_BOOK_MAX_AGE_SECONDS if bot is None else 180
        tape_max_age = ENTRY_TAPE_MAX_AGE_SECONDS if bot is None else 180
        if not (
            -10 <= now - book_time <= book_max_age
            and -10 <= now - tape_time <= tape_max_age
        ):
            blockers.append("Order book or trade tape is stale or future-dated")
    except KeyError, TypeError, ValueError:
        blockers.append("Live contract, liquidity and trade-pressure data are required")
    if bot is not None:
        evidence["bot"] = bot.model_dump(mode="json", exclude={"logs", "orders"})
        try:
            multiplier = finite_number(evidence["contract"]["multiplier"])
            price = finite_number(evidence["contract"]["lastTradePrice"])
            direction = position_direction(bot.position)
            exchange_position = evidence["exchange_position"]
            if not isinstance(exchange_position, dict):
                raise ValueError("Live exchange position unavailable")
            signed_quantity = exchange_position.get("current_qty")
            if signed_quantity is None or signed_quantity == 0:
                blockers.append("No live exchange position is open for this bot")
                raise ValueError("No live exchange position")
            if not isfinite(signed_quantity):
                raise ValueError("Invalid exchange position size")
            if (signed_quantity < 0) != (bot.position == Position.short):
                raise ValueError("Exchange position direction disagrees with the bot")
            quantity = abs(signed_quantity)
            # The actual stop, or the one the budgeted stop_loss implies before
            # Binbot has written it.
            stop_price = bot.deal.stop_loss_price or (
                stop_loss_base_price(bot) * (1 - direction * bot.stop_loss / 100)
                if bot.stop_loss > 0
                else 0.0
            )
            notional = quantity * multiplier * price
            currency = bot.fiat.lower()
            evidence["position_metrics"] = {
                "contracts": quantity,
                "bot_contracts": bot.deal.current_position_qty,
                "settlement_currency": bot.fiat,
                f"notional_{currency}": notional,
                f"initial_margin_{currency}": bot.fiat_order_size,
                "directional_profit_pct": (price - bot.deal.opening_price)
                / bot.deal.opening_price
                * 100
                * direction
                if bot.deal.opening_price > 0
                else None,
                "stop_loss_base_price": stop_loss_base_price(bot),
                f"loss_at_stop_{currency}": quantity
                * multiplier
                * max(0.0, (bot.deal.opening_price - stop_price) * direction)
                if stop_price > 0
                else 0.0,
            }
            book = evidence["liquidity"]["book"]
            exit_depth = book["depth"]["25"][
                "ask_usdt" if bot.position == Position.short else "bid_usdt"
            ]
            book["position_vs_exit_depth_25bps"] = (
                notional / exit_depth if exit_depth else None
            )
        except KeyError, TypeError, ValueError:
            blockers.append(
                "Live contract, liquidity and trade-pressure data are required"
            )
    evidence["assembled_at"] = time()
    return evidence
