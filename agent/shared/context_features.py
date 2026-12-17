"""Local calculations over existing production evidence; no network or storage."""

from datetime import datetime
from json import dumps
from typing import Any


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


def derivatives_context(
    contract: dict, signals: list, symbol: str, now: float, *, for_entry: bool = False
) -> dict:
    """Reuse persisted Binquant positioning without mistaking signal time for feed time."""
    if not isinstance(signals, list) or not all(
        isinstance(row, dict) for row in signals
    ):
        raise ValueError("Invalid production signals payload")
    rate = contract.get("fundingFeeRate")
    mark, index = contract.get("markPrice"), contract.get("indexPrice")
    result: dict[str, Any] = {
        "source": "production contract and stored Binquant signals",
        "funding_rate": rate,
        "mark_index_basis_bps": (float(mark) / float(index) - 1) * 10_000
        if mark is not None and index is not None and float(index) > 0
        else None,
        "positioning": None,
        "positioning_observed_at": None,
        "missing": ["fresh stored derivatives positioning"],
        "consistency": "Sources have independent timestamps; not an atomic market snapshot",
    }
    excluded_fields = {"positioning_state"}
    if for_entry:
        # Entry gets OI growth from market activity and the live level from the contract.
        excluded_fields.update(
            {"open_interest", "oi_change_5m", "oi_change_15m", "oi_change_1h"}
        )
    else:
        result["open_interest"] = contract.get("openInterest")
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
                if key not in excluded_fields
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
        if not for_entry:
            result["missing"].append("OI changes")
        result["missing"].extend(["funding percentile", "liquidations"])
    return result
