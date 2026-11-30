from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest
from pybinbot import (
    AutotradeSettingsSchema,
    ExchangeId,
    KucoinFutures,
    Position,
    SymbolModel,
)

from consumers.klines_provider import KlinesProvider
from producers.context_evaluator import ContextEvaluator
from shared.swing_protection import resolve_entry_protection

NOW_MS = 1_800_000_000_000


def rows(interval, *, wide=False):
    highs = [100.0] * 7 + [100, 101, 106.35 if wide else 102, 101, 100]
    result = []
    previous_close = highs[0] - 0.1
    for i, high in enumerate(highs):
        result.append(
            [
                NOW_MS - (12 - i) * interval * 60000,
                previous_close,
                max(high, previous_close),
                min(high - 0.2, previous_close),
                high - 0.1,
                10,
                NOW_MS - (11 - i) * interval * 60000 - 1,
            ]
        )
        previous_close = high - 0.1
    return result


def frame(interval, *, wide=False):
    return pd.DataFrame(
        rows(interval, wide=wide),
        columns=["open_time", "open", "high", "low", "close", "volume", "close_time"],
    )


async def resolve(frames, api, cache=None, *, symbol="NESUSDTM", now_ms=NOW_MS):
    return await resolve_entry_protection(
        frames=frames,
        candle_cache=cache if cache is not None else {},
        api=api,
        symbol=symbol,
        position=Position.short,
        current_price=100,
        now_ms=now_ms,
        price_precision=4,
        not_before_ms=NOW_MS - 3600000,
        buffer_pct=0.1,
    )


@pytest.mark.asyncio
async def test_valid_fifteen_minute_protection_needs_no_smaller_candle_requests():
    api = Mock(spec=KucoinFutures)
    result = await resolve({15: frame(15)}, api)
    assert result is not None and result.interval_minutes == 15
    api.get_klines.assert_not_called()


@pytest.mark.asyncio
async def test_oversized_fifteen_minute_swing_uses_existing_five_minute_frame():
    api = Mock(spec=KucoinFutures)
    result = await resolve({15: frame(15, wide=True), 5: frame(5)}, api)
    assert result is not None and result.interval_minutes == 5
    api.get_klines.assert_not_called()


@pytest.mark.asyncio
async def test_oversized_five_minute_swing_descends_to_cached_one_minute_history():
    api = Mock(spec=KucoinFutures)
    api.get_klines.return_value = rows(1)
    cache: dict[tuple[str, int, int], list] = {}
    frames = {15: frame(15, wide=True), 5: frame(5, wide=True)}
    first = await resolve(frames, api, cache)
    second = await resolve(frames, api, cache)
    assert first is not None and first.interval_minutes == 1
    assert second == first
    api.get_klines.assert_called_once_with(
        symbol="NESUSDTM",
        interval="1min",
        limit=181,
        start_time=NOW_MS - 10800000,
        end_time=NOW_MS,
    )


@pytest.mark.asyncio
async def test_missing_or_failed_small_candles_provide_no_entry_placement():
    api = Mock(spec=KucoinFutures)
    api.get_klines.side_effect = RuntimeError("unavailable")
    cache: dict[tuple[str, int, int], list] = {}
    assert await resolve({15: frame(15, wide=True)}, api, cache) is None
    assert await resolve({15: frame(15, wide=True)}, api, cache) is None
    assert api.get_klines.call_count == 1  # Unusable 5m data ends refinement.


@pytest.mark.asyncio
@pytest.mark.parametrize("gaps", ["timestamps", "prices"])
async def test_unreliable_one_minute_data_uses_a_bounded_five_minute_stop(gaps):
    fifteen, five = frame(15), frame(5)
    fifteen.loc[9, "low"] = 95
    five.loc[9, "low"] = 95
    fine = rows(1)
    if gaps == "timestamps":
        fine.pop(-4)
    else:
        for index, row in enumerate(fine):
            offset = 2 if index % 2 else 0
            row[1:5] = [value + offset for value in row[1:5]]
    api = Mock(spec=KucoinFutures)
    api.get_klines.return_value = fine
    candidate = await resolve({15: fifteen, 5: five}, api)
    assert candidate is not None
    assert candidate.interval_minutes == 5
    assert 0 < candidate.distance_pct <= 2.5
    assert candidate.candle_range_pct > 3


@pytest.mark.asyncio
async def test_protection_cache_survives_new_evaluators_for_successive_klines(
    monkeypatch,
):
    monkeypatch.setattr(
        "consumers.klines_provider.BinbotApi.get_autotrade_settings",
        Mock(return_value=AutotradeSettingsSchema(exchange_id="kucoin")),
    )
    provider = KlinesProvider(calculation_pool=Mock())
    api = Mock(spec=KucoinFutures)
    api.get_klines.return_value = rows(1)
    provider.kucoin_futures_api = api
    provider.all_symbols = [
        SymbolModel(
            id="NESUSDTM",
            exchange_id=ExchangeId.KUCOIN,
            base_asset="NES",
            quote_asset="USDT",
            price_precision=4,
        )
    ]
    monkeypatch.setattr(provider, "_refresh_market_tape_for_bucket", AsyncMock())
    monkeypatch.setattr(
        provider, "_refresh_top_gainer_recovery_bots_for_bucket", Mock()
    )
    monkeypatch.setattr(provider, "_refresh_symbol_histories", Mock())
    evaluators = []
    frames = {15: frame(15, wide=True), 5: frame(5, wide=True)}

    async def process_data(evaluator, **_kwargs):
        evaluators.append(evaluator)
        candidate = await resolve(frames, api, evaluator.protection_candles)
        assert candidate is not None and candidate.interval_minutes == 1

    monkeypatch.setattr(ContextEvaluator, "process_data", process_data)
    payload = {
        "symbol": "NESUSDTM",
        "open_time": str(NOW_MS),
        "close_time": str(NOW_MS + 300_000 - 1),
        "open_price": "100",
        "close_price": "100",
        "high_price": "100",
        "low_price": "100",
        "volume": 10,
        "market_type": "FUTURES",
    }
    await provider.aggregate_data(payload)
    await provider.aggregate_data(payload)

    assert evaluators[0] is not evaluators[1]
    assert all(
        item.protection_candles is provider.protection_candles for item in evaluators
    )
    api.get_klines.assert_called_once()


@pytest.mark.asyncio
async def test_cached_candles_are_isolated_by_symbol_and_refreshed_at_the_boundary():
    api = Mock(spec=KucoinFutures)
    api.get_klines.return_value = rows(1)
    cache: dict[tuple[str, int, int], list] = {}
    frames = {15: frame(15, wide=True), 5: frame(5, wide=True)}
    assert await resolve(frames, api, cache) is not None
    assert await resolve(frames, api, cache, symbol="OTHERUSDTM") is not None
    assert await resolve(frames, api, cache) is not None
    assert api.get_klines.call_count == 2
    assert {key[0] for key in cache} == {"NESUSDTM", "OTHERUSDTM"}

    newer_rows = rows(1)
    for row in newer_rows:
        row[0] += 60_000
        row[6] += 60_000
    api.get_klines.return_value = newer_rows
    assert await resolve(frames, api, cache, now_ms=NOW_MS + 60_000) is not None
    assert api.get_klines.call_count == 3
    assert list(cache) == [("NESUSDTM", 1, (NOW_MS + 60_000) // 60_000)]
