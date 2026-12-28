"""What the BANKNIFTY monthly iron fly tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

import json
from datetime import date, datetime
from datetime import time as dt_time

from live_trading.banknifty_iron_fly_monthly_bot import paper_trader as PT
from live_trading.banknifty_iron_fly_monthly_bot import scanner
from live_trading.shared import bot_status as BS

MEMO = PT.LOG_DIR / "banknifty_iron_fly_monthly_entry_memo.json"
WINDOW_OPEN, WINDOW_CLOSE = dt_time(10, 0), dt_time(10, 10)
NAMES = {"sell_ce": "SELL", "sell_pe": "SELL", "buy_ce": "BUY", "buy_pe": "BUY"}


def _next_entry() -> date | None:
    try:
        return date.fromisoformat(json.loads(MEMO.read_text())["next_entry"])
    except (OSError, ValueError, KeyError):
        return None


def books(trader: PT.PaperTrader, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    state = trader.state
    if state and not state.get("closed") and state.get("legs"):
        return [_open_book(trader, state, now)]
    done_day, net = trader.closed_today or (None, None)
    if done_day == now.date():
        return [
            BS.book(BS.DONE, "the iron fly was closed today", realised_today_rs=net, trades_today=1)
        ]
    return [_flat_book(now)]


def _flat_book(now: datetime) -> dict:
    entry_day = _next_entry()
    if entry_day is None:
        return BS.book(
            BS.WAITING, "waiting for the next monthly entry day (date not worked out yet)"
        )
    checks = [
        BS.check("India VIX at entry", None, "read at 10:00", f"{scanner.VIX_MIN:g} or higher")
    ]
    if entry_day != now.date():
        return BS.book(
            BS.NOT_TODAY,
            f"enters once a month; next entry day {entry_day:%d %b} at 10:00",
            next_at=f"{entry_day:%d %b} 10:00",
            next_label="next entry",
        )
    if now.time() > WINDOW_CLOSE:
        return BS.book(
            BS.MISSED,
            "entry day, but no position after the 10:00 to 10:10 window (see the log)",
            checklist=checks,
        )
    return BS.book(
        BS.WAITING,
        f"entry day: sells the iron fly at 10:00 if India VIX is {scanner.VIX_MIN:g} or higher",
        checklist=checks,
        next_at="10:00",
        next_label="entry window 10:00 to 10:10",
    )


def _open_book(trader: PT.PaperTrader, state: dict, now: datetime) -> dict:
    qty = state["qty"]
    legs = [
        BS.leg(
            leg["symbol"],
            NAMES[tag],
            qty,
            leg.get("entry_prem"),
            trader.last_prices.get(leg["symbol"]),
        )
        for tag, leg in state["legs"].items()
        if tag in NAMES
    ]
    premium = state.get("premium_collected") or 0.0
    mtm = state.get("current_mtm")
    adjustments = state.get("n_adjustments", 0)
    target = premium * PT.PROFIT_TARGET
    exit_day = str(state.get("exit_day", ""))
    entered = str(state.get("entry_time", ""))[:10]
    deltas = []
    for tag, label in (("sell_ce", "call"), ("sell_pe", "put")):
        delta = state["legs"].get(tag, {}).get("trigger_delta")
        if delta is not None:
            deltas.append(f"short {label} delta {abs(delta):.2f}")
    watch = (
        f"adjusts a side when its short delta leaves {PT.ADJ_LOW_TRIG:.2f} to {PT.ADJ_HI_TRIG:.2f}"
        + (f"; now {', '.join(deltas)}" if deltas else "")
    )
    label = "Iron fly" + (
        f", {adjustments} adjustment(s), MTM includes their booked P&L" if adjustments else ""
    )
    position = BS.position(
        label,
        legs,
        sl=BS.level(f"No stop; {watch}"),
        tp=BS.level(f"Profit of Rs {target:,.0f} (50% of premium)", target, mtm),
        exit_at=f"{exit_day} 15:15",
        carried=bool(entered) and entered < now.date().isoformat(),
        mtm_rs=mtm,
    )
    profit = "" if mtm is None else f"; profit Rs {mtm:,.0f} of Rs {target:,.0f} target"
    return BS.book(
        BS.IN_TRADE,
        f"holding the iron fly until {exit_day} 15:15{profit}",
        positions=[position],
        lots=state.get("n_lots"),
    )
