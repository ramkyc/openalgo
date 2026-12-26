from datetime import date

from live_trading.shared.hurdle import hurdle_line, post_tax_annual_pct


def test_tax_on_profit_only():
    assert round(post_tax_annual_pct(40_000, 200_000, 1), 6) == 15.0
    assert round(post_tax_annual_pct(-40_000, 200_000, 1), 6) == -20.0


def test_dashboard_line():
    end = date(2025, 12, 31)
    assert "meets the bar" in hurdle_line(40_000, 200_000, "2025-01-01", end)
    assert "below the bar" in hurdle_line(20_000, 200_000, "2025-01-01 09:20:00", end)
    assert "Too early" in hurdle_line(20_000, 200_000, "2025-12-01", end)
    assert "Not scored" in hurdle_line(20_000, None, "2025-01-01", end)
