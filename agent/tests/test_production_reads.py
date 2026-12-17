from datetime import date
from time import time
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pybinbot import MarketType, Status
from requests import HTTPError

from agent.api.constants import (
    MARKET_ACTIVITY_REQUEST_TIMEOUT,
    WEEKLY_REPORT_REQUEST_TIMEOUT,
)
from agent.api.exceptions import ProductionApiError
from agent.api.production import ProductionApi
from agent.tests.test_agent import (
    bot as bot,
    config as config,
    no_service_login as no_service_login,
)


def test_active_futures_selection_uses_the_typed_client(config, bot):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bots.return_value = [
        bot,
        bot.model_copy(update={"id": uuid4(), "market_type": MarketType.SPOT}),
        bot.model_copy(update={"id": uuid4(), "pair": "BTCUSDT"}),
        bot.model_copy(update={"id": uuid4(), "status": Status.completed}),
    ]
    assert api.active_futures_bots() == [bot]
    api.client.get_bots.assert_called_once_with(status=Status.active)


def test_bot_listing_errors_keep_private_request_details_out_of_workflow_errors(config):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.get_bots.side_effect = RuntimeError("private credentials")
    with pytest.raises(ProductionApiError, match="bot list read failed") as caught:
        api.active_futures_bots()
    assert "private credentials" not in str(caught.value)


@pytest.mark.parametrize(
    "position,age,expected",
    [("long", 0, 101), ("short", 0, 99), ("long", 30, None)],
)
def test_entry_executable_quote_uses_fresh_kucoin_book(config, position, age, expected):
    api = ProductionApi(config)
    read_book = Mock(
        return_value=Mock(
            symbol="SOLUSDTM",
            ts=int((time() - age) * 1e9),
            asks=[[101, 1]],
            bids=[[99, 1]],
        )
    )
    api.kucoin_futures.futures_market_api = Mock(get_part_order_book=read_book)

    assert api.entry_executable_quote("SOLUSDTM", position) == expected
    assert read_book.call_args.args[0].symbol == "SOLUSDTM"


def weekly_report_api(config, response=None, error=None):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.request.return_value = response
    api.client.request.side_effect = error
    return api


def test_weekly_report_reads_the_latest_public_report_without_login(config):
    report = {"report_date": "2026-12-06", "assets": [{"ticker": "CAKE"}]}
    api = weekly_report_api(config, {"data": report, "error": 0})

    assert api.weekly_report() == report
    api.client.request.assert_called_once_with(
        url="https://api.production.example/charts/weekly-report",
        params={},
        authenticate=False,
        timeout=WEEKLY_REPORT_REQUEST_TIMEOUT,
    )


def test_futures_market_activity_uses_the_authenticated_binbot_client(config):
    activity = {"as_of": "2026-12-17T00:30:00Z", "symbols": [{"symbol": "SOLUSDTM"}]}
    api = ProductionApi(config)
    api.client = Mock()
    api.client.request.return_value = {"data": activity, "error": 0}

    assert api.futures_market_activity() == activity
    api.client.request.assert_called_once_with(
        url="https://api.production.example/charts/futures-market-activity",
        timeout=MARKET_ACTIVITY_REQUEST_TIMEOUT,
    )


def test_futures_market_activity_rejects_a_non_object_response(config):
    api = ProductionApi(config)
    api.client = Mock()
    api.client.request.return_value = []

    with pytest.raises(ProductionApiError, match="invalid futures market activity"):
        api.futures_market_activity()


def test_weekly_report_reads_one_report_date(config):
    report = {"report_date": "2026-11-29", "assets": []}
    api = weekly_report_api(config, {"data": report, "error": 0})

    assert api.weekly_report(date(2026, 11, 29)) == report
    assert api.client.request.call_args.kwargs["params"] == {
        "report_date": "2026-11-29"
    }


def test_weekly_report_is_none_when_production_has_no_report(config):
    api = weekly_report_api(config, error=HTTPError(response=Mock(status_code=404)))

    assert api.weekly_report() is None


@pytest.mark.parametrize(
    "response",
    [
        {"data": None},
        {"data": {"report_date": "2026-12-06"}},
        {"data": {"report_date": "2026-12-06", "assets": []}},
    ],
    ids=["no-report", "no-assets", "other-date"],
)
def test_weekly_report_rejects_an_invalid_or_different_report(config, response):
    api = weekly_report_api(config, response)

    with pytest.raises(ProductionApiError):
        api.weekly_report(date(2026, 11, 29))


def test_weekly_report_errors_keep_private_request_details_out(config):
    api = weekly_report_api(
        config, error=HTTPError("private url", response=Mock(status_code=500))
    )

    with pytest.raises(ProductionApiError, match="weekly report read failed") as caught:
        api.weekly_report()
    assert "private url" not in str(caught.value)
