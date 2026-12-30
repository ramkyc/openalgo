"""api_utils.is_market_holiday against the /market/timings response shape."""

from datetime import date, datetime
from types import SimpleNamespace

import pytest
import requests

import live_trading.api_utils as api_utils

NSE_DAY = [{"exchange": e} for e in ("NSE", "NFO", "BSE", "BFO", "MCX")]
MCX_EVENING = [{"exchange": "MCX"}]


def _respond(monkeypatch, body, status=200):
    sent = []

    def post(url, json, timeout):
        sent.append((url, json))
        return SimpleNamespace(status_code=status, text=str(body), json=lambda: body)

    monkeypatch.setattr(api_utils.requests, "post", post)
    monkeypatch.setattr(api_utils, "_RETRY_DELAYS", ())
    return sent


def _calendar(monkeypatch, rows):
    return _respond(monkeypatch, {"status": "success", "data": rows})


@pytest.mark.parametrize(
    "rows, exchange, holiday",
    [
        ([], None, True),
        ([], "NSE", True),
        (NSE_DAY, None, False),
        (NSE_DAY, "nfo", False),
        (MCX_EVENING, None, True),
        (MCX_EVENING, "NFO", True),
        (MCX_EVENING, "MCX", False),
    ],
)
def test_holiday_from_timings(monkeypatch, rows, exchange, holiday):
    _calendar(monkeypatch, rows)
    assert api_utils.is_market_holiday("k", "2027-01-26", exchange) is holiday


@pytest.mark.parametrize("query", ["2027-01-26", date(2027, 1, 26), datetime(2027, 1, 26, 9, 15)])
def test_request_matches_schema(monkeypatch, query):
    sent = _calendar(monkeypatch, [])
    api_utils.is_market_holiday("k", query, exchange="NFO")
    assert sent == [
        (f"{api_utils.HOST}/api/v1/market/timings", {"apikey": "k", "date": "2027-01-26"})
    ]


@pytest.mark.parametrize("query, holiday", [("2027-01-26", False), ("2027-01-30", True), ("bad", False)])
@pytest.mark.parametrize(
    "body, status",
    [({"status": "error"}, 400), ({"status": "error"}, 429), ({}, 500), ({"status": "success"}, 200)],
)
def test_failed_lookup_closes_weekends_only(monkeypatch, caplog, body, status, query, holiday):
    _respond(monkeypatch, body, status)
    assert api_utils.is_market_holiday("k", query) is holiday
    assert "Holiday lookup" in caplog.text


def test_unreachable_server(monkeypatch):
    def post(*args, **kwargs):
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(api_utils.requests, "post", post)
    monkeypatch.setattr(api_utils, "_RETRY_DELAYS", ())
    assert api_utils.is_market_holiday("k", "2027-01-26") is False
