"""Pre-open holiday handling in start_all_bots.is_trading_hours."""

from datetime import datetime
from types import SimpleNamespace

import pytest

import live_trading.start_all_bots as launcher


def _run(monkeypatch, at, calendar_rows, ticks=False):
    """is_trading_hours() at `at`, with Fyers reporting a holiday."""

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(at)

    monkeypatch.setattr(launcher, "datetime", Clock)
    monkeypatch.setattr(
        launcher, "is_nse_fo_trading_day_via_fyers", lambda key: (False, "no session")
    )
    monkeypatch.setattr(
        launcher.requests,
        "post",
        lambda *a, **k: SimpleNamespace(
            status_code=200, json=lambda: {"status": "success", "data": calendar_rows}
        ),
    )
    pulses = []
    fake = SimpleNamespace(api_key="k", _session_confirmed_on=datetime.fromisoformat(at).date())
    cls = launcher.BotLauncher
    fake._calendar_says_closed = lambda now: cls._calendar_says_closed(fake, now)
    fake._pulse_override_cached = lambda: pulses.append(1) or ticks
    return cls.is_trading_hours(fake)[0], len(pulses)


@pytest.mark.parametrize(
    "rows, is_open",
    [([{"exchange": "NFO"}], True), ([], False), ([{"exchange": "MCX"}], False)],
)
def test_before_open_uses_calendar_not_ticks(monkeypatch, rows, is_open):
    assert _run(monkeypatch, "2026-12-30T07:33:00", rows) == (is_open, 0)


def test_from_open_ticks_decide(monkeypatch):
    assert _run(monkeypatch, "2026-12-30T09:15:00", [{"exchange": "NFO"}]) == (False, 1)
