"""What the GEX + ICT v2 bot tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

from datetime import datetime
from datetime import time as dt_time
from typing import TYPE_CHECKING, Any

from live_trading.shared import bot_status as BS

if TYPE_CHECKING:
    from live_trading.nifty_gex_ict_v2_bot.nifty_gex_ict_v2_bot import NiftyGexIctV2Bot

SESSION_OPEN, SNAPSHOT, SQUARE_OFF = dt_time(9, 15), dt_time(9, 20), dt_time(15, 14)


def books(bot: NiftyGexIctV2Bot, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    clock = now.time()
    done: dict[str, Any] = {
        "realised_today_rs": round(bot.pnl_today, 2),
        "trades_today": bot.trades_today,
    }
    trade = bot.active_trade
    if trade:
        leg = BS.leg(
            trade["symbol"], "SELL", trade["qty"], trade.get("entry_prem"), bot.board_ltp or None
        )
        stop, target = trade.get("spot_stop"), trade.get("spot_target1")
        pos = BS.position(
            f"Sold {trade['opt_type']} on {trade.get('confirm_kind', '')} confirmation",
            [leg],
            sl=BS.level(
                f"NIFTY {'at or below' if trade['entry_dir'] == 'long' else 'at or above'} {stop:,.1f}",
                stop,
                bot.nifty_ltp,
            ),
            tp=None
            if target is None
            else BS.level(f"NIFTY reaches {target:,.1f}", target, bot.nifty_ltp),
            exit_at="15:14 today",
        )
        late = clock >= dt_time(15, 16)
        headline = (
            f"{trade['symbol']} still open after the 15:14 square-off; check the positions"
            if late
            else f"sold {trade['symbol']} at {trade.get('entry_prem', 0):.2f}, exits on the NIFTY stop, "
            f"target or 15:14"
        )
        return [BS.book(BS.ATTENTION if late else BS.IN_TRADE, headline, positions=[pos], **done)]
    if bot.trades_today:
        return [BS.book(BS.DONE, "today's one trade is closed", **done)]
    if bot.signal_done_today:
        return [BS.book(BS.NOT_TODAY, _why_no_trade(bot), checklist=_checklist(bot), **done)]
    if clock >= SQUARE_OFF:
        return [
            BS.book(
                BS.DONE, "session over, no setup completed today", checklist=_checklist(bot), **done
            )
        ]
    if clock < SESSION_OPEN:
        return [
            BS.book(
                BS.WAITING,
                "waiting for the 09:15 session open",
                next_at="09:15",
                next_label="session open",
                **done,
            )
        ]
    if bot.vah is None or bot.val is None or not bot.expiry:
        missing = (
            "the previous day's value area"
            if bot.vah is None or bot.val is None
            else "a usable expiry"
        )
        return [BS.book(BS.ATTENTION, f"cannot trade yet: {missing} is not loaded", **done)]
    return [
        BS.book(
            BS.WAITING,
            _waiting_for(bot, clock),
            checklist=_checklist(bot),
            next_at="15:14",
            next_label="last time for a setup",
            **done,
        )
    ]


def _waiting_for(bot: NiftyGexIctV2Bot, clock: dt_time) -> str:
    if bot.gex_0920 is None:
        return (
            "waiting for the 09:20 gamma snapshot"
            if clock < SNAPSHOT
            else "waiting for the gamma snapshot (not fetched yet)"
        )
    if bot.break_dir is None:
        return f"waiting for NIFTY to break above {bot.vah:,.1f} or below {bot.val:,.1f} (yesterday's value area)"
    if bot.reached_level is None:
        side = "above" if bot.break_dir == "up" else "below"
        levels = ", ".join(f"{x:,.0f}" for x in bot.level_order)
        return f"broke {bot.break_dir}; waiting for NIFTY to trade {side} a gamma level ({levels})"
    until = bot.window_end.strftime("%H:%M") if bot.window_end else "?"
    return f"level {bot.reached_level:,.0f} reached; waiting for a 5-min MSS or IFVG confirmation until {until}"


def _why_no_trade(bot: NiftyGexIctV2Bot) -> str:
    if bot.module == "fade":
        return "positive gamma when the level was reached; the fade setup is not traded"
    if bot.break_dir and not bot.candidate_levels:
        return f"NIFTY broke {bot.break_dir} but no gamma level lies beyond the value area"
    return "today's one setup is used up without a trade"


def _checklist(bot: NiftyGexIctV2Bot) -> list[dict]:
    if bot.vah is None or bot.val is None:
        return []
    gamma = (bot.current_regime or "").replace("_", " ")
    return [
        BS.check(
            "Value area break",
            True if bot.break_dir else None,
            f"NIFTY {bot.nifty_ltp:,.1f}" if not bot.break_dir else f"broke {bot.break_dir}",
            f"above {bot.vah:,.1f} or below {bot.val:,.1f}",
        ),
        BS.check(
            "Gamma level reached",
            True if bot.reached_level is not None else None,
            bot.reached_level if bot.reached_level is not None else "not yet",
            ", ".join(f"{x:,.0f}" for x in bot.level_order) or "set after the break",
        ),
        BS.check(
            "Negative gamma (breakout)",
            None if bot.module is None else bot.module == "breakout",
            gamma or "no snapshot",
            "judged when the level is reached",
        ),
        BS.check("MSS or IFVG confirmation", None, "not yet", "on completed 5-min bars"),
    ]
