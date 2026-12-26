"""
The bar a bot must clear to count as good (set by the owner, 2026-12-26; lowered from 10% to 5% the same day).

Post-tax return of 5% OR MORE per year on the capital it needs. Trading costs come off first; 25% income tax
applies only to a profit. Simple annual figure; a loss gets no tax credit.

The studies' copy is research/lib/hurdle.py (bots never import from research). Change both.
"""
from __future__ import annotations

from datetime import date

TAX_RATE = 0.25
HURDLE_PCT = 5.0
MIN_DAYS = 90   # an annual figure from less history than this is noise


def post_tax_annual_pct(net_pnl: float, capital: float, years: float) -> float:
    if capital <= 0 or years <= 0:
        raise ValueError("capital and years must be positive")
    post = net_pnl * (1 - TAX_RATE) if net_pnl > 0 else float(net_pnl)
    return post / capital / years * 100


def hurdle_line(net_pnl: float, capital: float | None, first_day: str, last_day: date) -> str:
    """One dashboard sentence: where a bot stands against the bar."""
    bar = f"Bar: {HURDLE_PCT:.0f}% a year or more after {TAX_RATE:.0%} tax."
    if not capital:
        return f"{bar} Not scored: no capital declared for this bot in bot_registry.py."
    days = (last_day - date.fromisoformat(first_day[:10])).days + 1
    if days < MIN_DAYS:
        return f"{bar} Too early to score: {days} days of history (needs {MIN_DAYS})."
    pct = post_tax_annual_pct(net_pnl, capital, days / 365.25)
    verdict = "meets the bar" if pct >= HURDLE_PCT else "below the bar"
    return f"{bar} This bot: {pct:.1f}% a year on ₹{capital:,.0f}, {verdict} ({days} days)."
