"""Compact the prepared evidence for the model without losing information.

The evidence file on disk stays complete. Duplicate lists and normalized
position fields are omitted; repeated record keys become column tables, and a
value that is equal in every row is written one time. Floats keep 9 significant
digits, more than any exchange price; timestamps keep 12. KuCoin's contract is
reduced to the terms that the prompts use.
"""

from copy import deepcopy
from json import dumps
from math import isfinite
import re
from typing import Any


CONTRACT_FIELDS = frozenset(
    {
        "symbol",
        "status",
        "multiplier",
        "lotSize",
        "tickSize",
        "stopTickSize",
        "makerFeeRate",
        "takerFeeRate",
        "lastTradePrice",
        "markPrice",
        "indexPrice",
        "fundingFeeRate",
        "fundingRateGranularity",
        "predictedFundingFeeRate",
        "nextFundingRateDateTime",
        "openInterest",
        "turnoverOf24h",
        "volumeOf24h",
        "priceChgPct",
        "lowPrice",
        "highPrice",
        "maxLeverage",
    }
)


def _contained(items: Any, container: Any) -> bool:
    return (
        isinstance(items, list)
        and bool(items)
        and isinstance(container, list)
        and all(item in container for item in items)
    )


def _drop_repeated(parent: Any, key: str, container: Any) -> None:
    if isinstance(parent, dict) and _contained(parent.get(key), container):
        del parent[key]


def _tidy(value: Any) -> Any:
    if isinstance(value, float):
        digits = 12 if abs(value) >= 1e9 else 9
        return float(f"{value:.{digits}g}") if isfinite(value) else value
    if isinstance(value, dict):
        return {key: _tidy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_tidy(item) for item in value]
    return value


def _record_tables(value: Any) -> Any:
    """Pack homogeneous records only when column names reduce serialized size."""
    if isinstance(value, dict):
        return {key: _record_tables(item) for key, item in value.items()}
    if not isinstance(value, list):
        return value
    items = [_record_tables(item) for item in value]
    if len(items) < 3 or not all(isinstance(item, dict) for item in items):
        return items
    columns = list(items[0])
    if not columns or any(set(item) != set(columns) for item in items):
        return items
    same = {
        key: items[0][key]
        for key in columns
        if all(item[key] == items[0][key] for item in items)
    }
    varying = [key for key in columns if key not in same]
    table: dict[str, Any] = {
        "columns": varying,
        "rows": [[item[key] for key in varying] for item in items],
    }
    if same:
        table["same"] = same
    if len(dumps(table, separators=(",", ":"))) < len(
        dumps(items, separators=(",", ":"))
    ):
        return table
    return items


def _deduplicate_position(evidence: dict) -> None:
    position = evidence.get("exchange_position")
    if not isinstance(position, dict):
        return
    envelope = position.get("common_response")
    if not isinstance(envelope, dict) or not isinstance(envelope.get("data"), dict):
        return
    raw = envelope["data"]
    for key, value in list(raw.items()):
        normalized = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
        if (
            normalized in position
            and type(position[normalized]) is type(value)
            and position[normalized] == value
        ):
            del raw[key]
    if not raw:
        del envelope["data"]


def model_view(prepared: dict) -> dict:
    """Return a copy without lists that another kept list already contains."""
    view = deepcopy(prepared)
    # Which bot set can take the decision is no part of the decision.
    view.pop("live_hold", None)
    view.pop("paper", None)
    evidence = view.get("evidence")
    if not isinstance(evidence, dict):
        return view
    # Entry scoring collects every deduction into `soft_gates`; the sources of
    # those deductions list the same sentences again.
    soft_gates = evidence.get("soft_gates")
    for name, key in (
        ("candidate", "soft_gates"),
        ("trend_quality", "soft_penalties"),
        ("flow_liquidity_quality", "soft_penalties"),
        ("price_crossings", "soft_penalties"),
    ):
        _drop_repeated(evidence.get(name), key, soft_gates)
    _deduplicate_position(evidence)
    if isinstance(contract := evidence.get("contract"), dict):
        evidence["contract"] = {
            key: value for key, value in contract.items() if key in CONTRACT_FIELDS
        }
    return view


def model_json(prepared: dict) -> str:
    """Serialize the model view compactly; non-finite numbers still fail."""
    return dumps(
        _record_tables(_tidy(model_view(prepared))),
        allow_nan=False,
        separators=(",", ":"),
    )
