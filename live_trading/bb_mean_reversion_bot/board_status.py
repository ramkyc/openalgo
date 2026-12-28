"""What the BB mean reversion bot tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

from datetime import datetime
from datetime import time as dt_time
from typing import TYPE_CHECKING, Any

from live_trading.shared import bot_status as BS

if TYPE_CHECKING:
    from live_trading.bb_mean_reversion_bot.bb_mean_reversion_bot import BbMeanReversionBot

ENTRY_START, ENTRY_END, SQUARE_OFF = dt_time(9, 30), dt_time(14, 45), dt_time(15, 14)


def books(bot: BbMeanReversionBot, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    clock = now.time()
    done: dict[str, Any] = {
        "realised_today_rs": round(bot.pnl_today, 2),
        "trades_today": bot.trades_today,
    }
    trade = bot.active_trade
    if trade:
        leg = BS.leg(
            trade["symbol"], "BUY", trade["qty"], trade.get("entry_opt"), bot.pe_ltp or None
        )
        stop = BS.level(
            f"option at {trade['sl_opt']:.2f}, or BANKNIFTY at or above {trade['sl_index']:,.0f}",
            trade["sl_opt"],
            bot.pe_ltp or None,
        )
        target = BS.level(f"option at {trade['tp_opt']:.2f}", trade["tp_opt"], bot.pe_ltp or None)
        position = BS.position("Bought put", [leg], sl=stop, tp=target, exit_at="15:14 today")
        return [
            BS.book(
                BS.IN_TRADE,
                f"bought {trade['symbol']} at {trade['entry_opt']:.2f}; "
                f"BANKNIFTY {bot.bnf_ltp:,.0f}, stop {trade['sl_index']:,.0f}",
                positions=[position],
                lots=trade.get("n_lots"),
                **done,
            )
        ]
    if bot.signal_fired:
        headline = (
            "today's trade is closed" if bot.trades_today else "today's one signal is used up"
        )
        return [BS.book(BS.DONE, headline, **done)]
    if not bot._session_started:
        return [
            BS.book(
                BS.WAITING,
                "waiting for the session to start",
                next_at="09:30",
                next_label="entry window",
                **done,
            )
        ]
    # The session setup returns early on the trend gate, so the DTE gate is only known once it passed.
    if not bot.trend_ok:
        return [
            BS.book(
                BS.NOT_TODAY,
                "BANKNIFTY is in a bull trend (above its daily average); no put buying today",
                checklist=[BS.check("Daily trend not bullish", False, "bull", "bear or sideways")],
                **done,
            )
        ]
    if not bot.expiry:
        return [BS.book(BS.ATTENTION, "cannot trade: no monthly expiry was found", **done)]
    if not bot.dte_ok:
        return [
            BS.book(
                BS.NOT_TODAY,
                f"expiry {bot.expiry} is 8 to 14 days away, a range the bot skips",
                **done,
            )
        ]
    if clock > ENTRY_END:
        return [BS.book(BS.DONE, "entry window closed with no signal", **done)]
    band = bot.bb_snapshot.get("upper")
    bar = bot.idx_bars.last_completed or {}
    high = bar.get("high")
    if band and high:
        headline = (
            f"waiting for a red 1-min bar above the upper band (high {high:,.0f} vs band {band:,.0f}) "
            f"that closes below the 5-min open"
        )
    else:
        headline = f"warming up the upper band ({len(bot.idx_bars.bars)} one-minute bars so far)"
    checks = [
        BS.check("Daily trend not bullish", True, "passed", "bear or sideways"),
        BS.check("Days to expiry outside 8 to 14", True, bot.expiry, "outside 8 to 14"),
        BS.check(
            "Red 1-min bar above upper band",
            None,
            f"high {high:,.0f}" if high else "no bar yet",
            f"above {band:,.0f}" if band else "band not ready",
        ),
        BS.check(
            "Closes below the 5-min open",
            None,
            f"5-min open {bot.idx_bars.htf_open:,.0f}",
            "judged on that bar",
        ),
        BS.check("Room to the average vs risk", None, "judged on that bar", "1.25 times or more"),
    ]
    start = "09:30" if clock < ENTRY_START else "14:45"
    return [
        BS.book(
            BS.WAITING,
            headline,
            checklist=checks,
            next_at=start,
            next_label="entry window opens" if clock < ENTRY_START else "last entry",
            **done,
        )
    ]
