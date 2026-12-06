import json
from copy import deepcopy
from time import time

import pytest

from agent.shared.market_wide import MarketWideCache
from agent.shared.model_input import model_json, model_view


def prepared():
    gates = ["Opposing symbol_cvd direction (-5)", "Thin book (-3)"]
    return {
        "evidence": {
            "soft_gates": gates + ["Weak trend (-10)"],
            "candidate": {"symbol": "SOLUSDTM", "soft_gates": gates[:1]},
            "trend_quality": {"soft_penalties": ["Weak trend (-10)"], "score": 1},
            "flow_liquidity_quality": {"soft_penalties": gates, "points": 8},
            "warnings": ["fresh stored derivatives positioning"],
            "derivatives": {
                "missing": ["fresh stored derivatives positioning"],
                "funding": 0.0001,
            },
            "captured_at": 1764900000.123456,
            "source_times": {"book": 1764900000.5},
            "price": 0.30000000000000004,
            "candles": {"15": {"recent_candles": [[1764900000000, 1.5, 2, 1, 1.5, 9]]}},
        },
        "previous_decision": None,
    }


def test_lists_repeated_elsewhere_are_dropped_and_nothing_else():
    original = prepared()
    view = model_view(original)["evidence"]

    assert "soft_gates" not in view["candidate"]
    assert "soft_penalties" not in view["trend_quality"]
    assert "soft_penalties" not in view["flow_liquidity_quality"]
    assert "missing" not in view["derivatives"]
    assert view["soft_gates"] == original["evidence"]["soft_gates"]
    assert view["warnings"] == original["evidence"]["warnings"]
    assert view["trend_quality"]["score"] == 1 and view["derivatives"]["funding"]
    # The caller's evidence, which is also saved to disk, is untouched.
    assert original == prepared()


def test_a_list_with_any_unique_item_is_kept_whole():
    original = prepared()
    original["evidence"]["flow_liquidity_quality"]["soft_penalties"].append("Unique")
    original["evidence"]["derivatives"]["missing"].append("open interest")

    view = model_view(original)["evidence"]

    assert "Unique" in view["flow_liquidity_quality"]["soft_penalties"]
    assert "open interest" in view["derivatives"]["missing"]


def test_empty_lists_and_missing_containers_are_left_alone():
    original = {
        "evidence": {
            "soft_gates": [],
            "trend_quality": {"soft_penalties": []},
            "derivatives": {"missing": ["x"]},
        }
    }
    assert model_view(original) == original


def test_json_is_compact_and_only_float_noise_changes():
    text = model_json(prepared())
    evidence = json.loads(text)["evidence"]

    assert ", " not in text and ": " not in text.replace("(-5)", "")
    assert evidence["price"] == 0.3
    assert evidence["source_times"] == {"book": 1764900000.5}
    assert evidence["captured_at"] == pytest.approx(1764900000.12, abs=0.01)
    # Integer exchange timestamps and prices are never touched.
    assert evidence["candles"]["15"]["recent_candles"] == [
        [1764900000000, 1.5, 2, 1, 1.5, 9]
    ]


def test_non_finite_numbers_are_still_rejected():
    original = prepared()
    original["evidence"]["price"] = float("nan")
    with pytest.raises(ValueError):
        model_json(original)


def test_record_tables_preserve_all_records_and_candle_prices():
    records = [
        {
            "observed_at": 1764900000 + index,
            "direction": "up",
            "rank": index,
            "price": 0.123456789,
        }
        for index in range(12)
    ]
    original = prepared()
    original["evidence"]["leadership"] = {"appearances": records}
    before = deepcopy(original)
    packed = json.loads(model_json(original))["evidence"]
    table = packed["leadership"]["appearances"]
    restored = [dict(zip(table["columns"], row, strict=True)) for row in table["rows"]]
    assert restored == records
    assert packed["candles"] == original["evidence"]["candles"]
    assert original == before
    assert len(json.dumps(table)) < len(json.dumps(records))


def test_heterogeneous_records_are_preserved_without_missing_fields():
    records = [{"a": 1}, {"a": 2, "coverage": 0.5}, {"a": 3}]
    packed = json.loads(model_json({"evidence": {"recent": records}}))
    assert packed["evidence"]["recent"] == records


def test_duplicate_position_fields_removed_but_unknown_and_conflicting_fields_survive():
    original = {
        "evidence": {
            "exchange_position": {
                "current_qty": 30,
                "mark_price": 100.0,
                "realised_pnl": -0.5,
                "common_response": {
                    "code": "200000",
                    "data": {
                        "currentQty": 30,
                        "markPrice": 101.0,
                        "realisedPnl": -0.5,
                        "aggRate": 0.03,
                    },
                },
            }
        }
    }
    before = deepcopy(original)
    position = model_view(original)["evidence"]["exchange_position"]
    assert position["current_qty"] == 30
    assert position["realised_pnl"] == -0.5
    assert position["common_response"] == {
        "code": "200000",
        "data": {"markPrice": 101.0, "aggRate": 0.03},
    }
    assert original == before


@pytest.mark.asyncio
async def test_market_wide_cache_reuses_within_ttl_and_never_beyond():
    now = [100.0]
    cache = MarketWideCache(ttl=30, clock=lambda: now[0])
    calls = []

    async def read():
        calls.append(now[0])
        return {"n": len(calls)}

    assert await cache.get("breadth", read) == {"n": 1}
    now[0] = 129
    assert await cache.get("breadth", read) == {"n": 1}
    now[0] = 131
    assert await cache.get("breadth", read) == {"n": 2}
    assert calls == [100.0, 131]


@pytest.mark.asyncio
async def test_market_wide_cache_does_not_keep_failed_or_empty_reads():
    cache = MarketWideCache()
    results = iter([None, RuntimeError("down"), "value", "newer"])

    async def read():
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    assert await cache.get("breadth", read) is None
    with pytest.raises(RuntimeError):
        await cache.get("breadth", read)
    assert await cache.get("breadth", read) == "value"
    assert await cache.get("breadth", read) == "value"


@pytest.mark.asyncio
async def test_seeded_value_ages_from_when_it_was_read():
    now = [time()]
    cache = MarketWideCache(ttl=30, clock=lambda: now[0])
    cache.seed("breadth", "old", fetched_at=now[0] - 31)
    assert cache.fresh("breadth") is None
