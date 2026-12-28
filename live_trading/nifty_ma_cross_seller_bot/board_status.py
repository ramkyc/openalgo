"""What the NIFTY MA cross seller tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from live_trading.nifty_ma_cross_seller_bot import nifty_ma_cross_seller_bot as MA
from live_trading.shared import bot_status as BS


def books(bot: MA.NiftyMaCrossSellerBot, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    today, clock = now.date(), now.time()
    done: dict[str, Any] = {
        "realised_today_rs": round(bot.pnl_today, 2),
        "trades_today": bot.trades_today,
    }
    trade = bot.active_trade
    if trade:
        ltp = bot.board_ltp or None
        leg = BS.leg(trade["symbol"], "SELL", trade["qty"], trade.get("entry_prem"), ltp)
        stop = trade.get("sl_prem")
        expiry = str(trade.get("expiry_date", ""))
        position = BS.position(
            f"Sold {trade.get('opt_type')}, held overnight until the reverse cross",
            [leg],
            sl=None if stop is None else BS.level(f"option at {stop:.2f}", stop, ltp),
            tp=BS.level("No target; exits on the reverse average cross"),
            exit_at=f"{expiry} 14:30 at the latest",
            carried=str(trade.get("entry_day", today.isoformat())) < today.isoformat(),
        )
        return [
            BS.book(
                BS.IN_TRADE,
                f"sold {trade['symbol']} at {trade.get('entry_prem', 0):.2f}; "
                f"waiting for the reverse cross, the stop or expiry",
                positions=[position],
                **done,
            )
        ]
    if bot.trades_today and clock >= MA.ENTRY_CUTOFF:
        return [BS.book(BS.DONE, "today's trading is over", **done)]
    if MA._is_week2(today):
        return [BS.book(BS.NOT_TODAY, "no entries between the 8th and 14th of the month", **done)]
    if clock >= MA.ENTRY_CUTOFF:
        return [BS.book(BS.DONE, "past the 14:00 entry cutoff with no entry", **done)]
    if not bot._session_started:
        return [BS.book(BS.WAITING, "waiting for the session to start", **done)]
    if not bot.expiry_str:
        return [BS.book(BS.ATTENTION, "cannot trade: no suitable expiry was found", **done)]
    if len(bot.bars_3m) < MA.MIN_BARS_REQUIRED:
        return [
            BS.book(
                BS.WAITING,
                f"warming up: {len(bot.bars_3m)} of {MA.MIN_BARS_REQUIRED} three-minute bars",
                **done,
            )
        ]
    sma = bot._sma_snapshot()
    gap = "gap not known" if not sma else f"gap {sma['gap']:+.1f} points"
    lockout = max(0, MA.LOCKOUT_BARS - bot._bars_since_cross)
    checks = [
        BS.check(
            "Lockout after the last cross",
            lockout == 0,
            "clear" if not lockout else f"{lockout} bars left",
            "clear",
        ),
        BS.check("SMA 15 crosses SMA 225", None, gap, "a fresh cross on a 3-min close"),
        BS.check(
            "Calm-but-trending filter",
            None,
            f"VIX {bot.vix_ltp:.1f}" if bot.vix_ltp else "VIX not seen",
            f"skips if VIX below {MA.DANGER_VIX_MAX:g} and ADX {MA.DANGER_ADX_MIN:g} or more",
        ),
    ]
    headline = (
        f"locked out for {lockout} more 3-min bars after the last cross; {gap}"
        if lockout
        else f"waiting for the 15-bar average to cross the 225-bar average ({gap})"
    )
    return [
        BS.book(
            BS.WAITING, headline, checklist=checks, next_at="14:00", next_label="last entry", **done
        )
    ]
