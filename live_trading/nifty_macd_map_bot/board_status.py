"""What the NIFTY MACD map bot tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from live_trading.nifty_macd_map_bot import nifty_macd_map_bot as MM
from live_trading.shared import bot_status as BS

SIDES = (("PE", "up"), ("CE", "down"))


def _positions(bot: MM.NiftyMacdMapBot, now: datetime) -> list[dict]:
    out = []
    for opt_type, trade in bot.active_trades.items():
        if not trade:
            continue
        ltp = bot.board_ltp.get(trade["symbol"])
        leg = BS.leg(trade["symbol"], "SELL", trade["qty"], trade["entry_prem"], ltp)
        entered = trade.get("entry_time")
        out.append(
            BS.position(
                f"Sold {opt_type}",
                [leg],
                sl=BS.level(f"option at {trade['sl_prem']:.2f} (2x entry)", trade["sl_prem"], ltp),
                exit_at=f"{MM.EOD_EXIT:%H:%M}",
                carried=entered is not None and datetime.fromisoformat(entered).date() < now.date(),
            )
        )
    return out


def books(bot: MM.NiftyMacdMapBot, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    done: dict[str, Any] = {
        "realised_today_rs": round(bot.pnl_today, 2),
        "trades_today": bot.trades_today,
    }
    flat = [side for side, _ in SIDES if not bot.active_trades.get(side)]
    open_now = _positions(bot, now)
    hist = bot.indicator_snapshot
    checks = [
        BS.check(
            "MACD histogram crosses zero",
            bool(hist.get("prev_cross_up") or hist.get("prev_cross_dn")),
            f"{hist['hist_cur']:.3f} at {hist['bar_time']}"
            if "hist_cur" in hist
            else "no 15-min bar yet",
            "up sells a PE, down sells a CE",
        ),
        BS.check(
            "Cross is large enough",
            None,
            f"{hist['dist_ratio']} x sigma" if "dist_ratio" in hist else "",
            f"over {MM.DIST_THRESH} x sigma",
        ),
    ]
    if open_now:
        held = " and ".join(side for side, _ in SIDES if side not in flat)
        head = f"sold {held}, held to {MM.EOD_EXIT:%H:%M}"
        if flat and now.time() <= MM.ENTRY_END:
            head += f"; still watching for a {flat[0]} signal"
        return [
            BS.book(
                BS.IN_TRADE,
                head,
                positions=open_now,
                lots=MM.N_LOTS,
                checklist=checks if flat else None,
                **done,
            )
        ]
    if now.time() > MM.ENTRY_END:
        status = BS.DONE if bot.trades_today else BS.NOT_TODAY
        head = "done for today" if bot.trades_today else f"no signal by {MM.ENTRY_END:%H:%M}"
        return [BS.book(status, head, **done)]
    if not bot._session_started:
        if bot.bars and not bot.expiry:
            return [
                BS.book(
                    BS.NOT_TODAY, f"no NIFTY expiry {MM.MIN_DTE} to {MM.MAX_DTE} days away", **done
                )
            ]
        return [BS.book(BS.WAITING, "waiting for the market session to start", **done)]
    if bot._pending_entries:
        head = f"signal seen; selling {', '.join(bot._pending_entries)} at the next bar's open"
    elif now.time() < MM.ENTRY_START:
        head = f"waiting for the first signal check after {MM.ENTRY_START:%H:%M}"
    else:
        head = "waiting for the 15-min MACD histogram to cross zero and hold"
    return [
        BS.book(
            BS.WAITING,
            head,
            checklist=checks,
            next_at=f"{MM.ENTRY_END:%H:%M}",
            next_label="last entry",
            **done,
        )
    ]
