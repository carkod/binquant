"""Compact the prepared evidence for the model without losing information.

The evidence file on disk stays complete. Only exact repetition is removed: a
list is dropped when every item also appears in the list that is kept. Floats
keep 12 significant digits, which is more than any exchange price or computed
indicator carries, so only binary rounding noise is lost.
"""

from copy import deepcopy
from json import dumps
from math import isfinite
from typing import Any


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
        return float(f"{value:.12g}") if isfinite(value) else value
    if isinstance(value, dict):
        return {key: _tidy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_tidy(item) for item in value]
    return value


def model_view(prepared: dict) -> dict:
    """Return a copy without lists that another kept list already contains."""
    view = deepcopy(prepared)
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
    ):
        _drop_repeated(evidence.get(name), key, soft_gates)
    # Missing derivatives inputs are already reported as warnings.
    _drop_repeated(evidence.get("derivatives"), "missing", evidence.get("warnings"))
    return view


def model_json(prepared: dict) -> str:
    """Serialize the model view compactly; non-finite numbers still fail."""
    return dumps(_tidy(model_view(prepared)), allow_nan=False, separators=(",", ":"))
