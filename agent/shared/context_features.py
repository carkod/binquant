"""Local calculations over existing production evidence; no network or storage."""

from datetime import datetime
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


def derivatives_context(contract: dict, *, for_entry: bool = False) -> dict:
    """Funding, mark/index basis and, for exits, open interest from the live
    contract."""
    rate = contract.get("fundingFeeRate")
    mark, index = contract.get("markPrice"), contract.get("indexPrice")
    period_ms = contract.get("fundingRateGranularity")
    result: dict[str, Any] = {
        "source": "production contract",
        "funding_rate": rate,
        # Hyperliquid pays hourly, KuCoin usually every 8 hours.
        "funding_interval_hours": period_ms / 3_600_000 if period_ms else None,
        "mark_index_basis_bps": (float(mark) / float(index) - 1) * 10_000
        if mark is not None and index is not None and float(index) > 0
        else None,
    }
    # Entry gets OI growth from market activity and the live level from the contract.
    if not for_entry:
        result["open_interest"] = contract.get("openInterest")
    return result
