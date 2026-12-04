"""Local calculations over existing production evidence; no network or storage."""

from datetime import datetime
from itertools import pairwise
from json import dumps
from math import isfinite
from typing import Any

from pandas import DataFrame, Series
from pybinbot import FuturesMarketSnapshot, latest_beta


def aligned_closes(
    market: FuturesMarketSnapshot, benchmark: FuturesMarketSnapshot, now: float
) -> DataFrame:
    series = {}
    for name, snapshot in (("asset", market), ("btc", benchmark)):
        source = snapshot.sources.get("candles_60")
        if source is None or source.error or source.observed_at > now + 10:
            raise ValueError("Fresh hourly candles unavailable")
        closes = {
            int(row[0]): float(row[4])
            for row in source.data
            if len(row) >= 5 and int(row[0]) + 3_600_000 <= now * 1000
        }
        if any(not isfinite(value) or value <= 0 for value in closes.values()):
            raise ValueError("Invalid hourly closes")
        series[name] = Series(closes, dtype=float)
    prices = DataFrame(series).dropna().sort_index().tail(169)
    if len(prices) < 145:
        raise ValueError("At least six days of aligned hourly returns required")
    if any(right - left != 3_600_000 for left, right in pairwise(prices.index)):
        raise ValueError("Aligned hourly candles contain gaps")
    if not -10 <= now - (prices.index[-1] / 1000 + 3600) <= 3720:
        raise ValueError("Aligned hourly candles are stale")
    return prices


def btc_relationship(
    market: FuturesMarketSnapshot,
    benchmark: FuturesMarketSnapshot | None,
    now: float,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "status": "unavailable",
        "beta": None,
        "correlation": None,
        "consider_btc": False,
        "relative_strength": None,
        "btc_market_trend_1h": None,
    }
    if benchmark is None:
        return {**result, "reason": "BTC snapshot unavailable"}
    try:
        prices = aligned_closes(market, benchmark, now)
        returns = prices.pct_change(fill_method=None).dropna()
        window = len(returns)
        beta = latest_beta(prices.asset, prices.btc, window=window, min_periods=144)
        correlation = returns.asset.corr(returns.btc)
        if beta is None or not isfinite(beta) or not isfinite(correlation):
            raise ValueError("Flat prices or insufficient variance for BTC risk")
        strong = bool(abs(beta) >= 0.5 and abs(correlation) >= 0.6)
        btc_return_1h = float((prices.btc.iloc[-1] / prices.btc.iloc[-2] - 1) * 100)
        btc_market_trend = {
            "return_pct": btc_return_1h,
            "direction": "up"
            if btc_return_1h > 0
            else "down"
            if btc_return_1h < 0
            else "flat",
        }
        relative = {}
        for hours in (1, 3, 6, 24, 72):
            changes = (prices.iloc[-1] / prices.iloc[-hours - 1] - 1) * 100
            relative[str(hours)] = {
                "asset_return_pct": float(changes.asset),
                "btc_return_pct": float(changes.btc),
                "excess_return_pp": float(changes.asset - changes.btc),
                "beta_adjusted_return_pp": float(changes.asset - beta * changes.btc),
            }
        return {
            "status": "strong" if strong else "weak",
            "beta": beta,
            "correlation": float(correlation),
            "r_squared": float(correlation**2),
            "consider_btc": strong,
            "btc_market_trend_1h": btc_market_trend,
            "relationship": "inverse" if beta < 0 else "same_direction",
            "return_observations": window,
            "interval": "1h",
            "first_close_at": int(prices.index[0]) / 1000 + 3600,
            "last_close_at": int(prices.index[-1]) / 1000 + 3600,
            "relative_strength": relative if strong else None,
        }
    except (KeyError, TypeError, ValueError) as error:
        return {**result, "reason": str(error)}


def leadership_context(symbol: str, fastest: dict, history: list, now: float) -> dict:
    """Keep snapshot provenance; a missing top-ten rank is not a market rank."""
    recorded = fastest.get("recorded_at")
    stamp = datetime.fromisoformat(recorded).timestamp() if recorded else None
    ranks = [
        {"side": side, "rank": rank, **entry}
        for side in ("gainers", "losers")
        for rank, entry in enumerate(fastest.get(side, []), 1)
        if entry.get("symbol") == symbol
    ]
    appearances = []
    valid_snapshots = 0
    for snapshot in history:
        observed = datetime.fromisoformat(snapshot["recorded_at"]).timestamp()
        if not 0 <= now - observed <= 86_400:
            continue
        valid_snapshots += 1
        for side in ("top_gainers", "top_losers"):
            for rank, entry in enumerate(snapshot.get(side, []), 1):
                if entry.get("symbol") == symbol:
                    appearances.append(
                        {"observed_at": observed, "side": side, "rank": rank, **entry}
                    )
    return {
        "source": fastest.get("source"),
        "recorded_at": recorded,
        "comparison_at": fastest.get("comparison_at"),
        "stale": stamp is None or not -10 <= now - stamp <= 1800,
        "fastest_one_hour_rank": ranks or None,
        "history_snapshots": valid_snapshots,
        "appearances": appearances,
        "absence_meaning": "Outside the returned top lists; not zero performance",
    }


def derivatives_context(contract: dict, signals: list, symbol: str, now: float) -> dict:
    """Reuse persisted Binquant positioning without mistaking signal time for feed time."""
    if not isinstance(signals, list) or not all(
        isinstance(row, dict) for row in signals
    ):
        raise ValueError("Invalid production signals payload")
    rate = contract.get("fundingFeeRate")
    mark, index = contract.get("markPrice"), contract.get("indexPrice")
    result: dict[str, Any] = {
        "source": "production contract and stored Binquant signals",
        "open_interest": contract.get("openInterest"),
        "funding_rate": rate,
        "mark_index_basis_bps": (float(mark) / float(index) - 1) * 10_000
        if mark is not None and index is not None and float(index) > 0
        else None,
        "positioning": None,
        "positioning_observed_at": None,
        "missing": ["fresh stored derivatives positioning"],
        "consistency": "Sources have independent timestamps; not an atomic market snapshot",
    }
    candidates = []
    for signal in signals:
        if signal.get("symbol") != symbol:
            continue
        features = (signal.get("indicators") or {}).get("derivatives_positioning")
        if not isinstance(features, dict) or features.get("timestamp") is None:
            continue
        stamp = float(features["timestamp"]) / 1000
        if -10 <= now - stamp <= 900:
            # This classification depends on the signal's candle, not the feed observation.
            observation = {
                key: value
                for key, value in features.items()
                if key != "positioning_state"
            }
            candidates.append((stamp, signal.get("id"), observation))
    if candidates:
        stamp, signal_id, features = max(candidates, key=lambda row: row[0])
        if (
            len(
                {dumps(row[2], sort_keys=True) for row in candidates if row[0] == stamp}
            )
            > 1
        ):
            result["missing"] = [
                "Conflicting positioning payloads at the same observation timestamp"
            ]
            return result
        # The Binance feed is sampled; absence does not prove zero liquidations.
        for key in (
            "long_liquidation_notional",
            "short_liquidation_notional",
            "liquidation_intensity",
        ):
            if features.get(key) == 0:
                features[key] = None
        result.update(
            positioning=features,
            positioning_observed_at=stamp,
            signal_id=signal_id,
            missing=[],
        )
    else:
        result["missing"].extend(["OI changes", "funding percentile", "liquidations"])
    return result
