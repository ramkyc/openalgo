"""What the BANKNIFTY trend pullback bot tells the dashboard's Live Board. Display only: reads the bot, changes nothing."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from live_trading.banknifty_trend_pullback_positional_bot import (
    banknifty_trend_pullback_positional_bot as TP,
)
from live_trading.shared import bot_status as BS


def books(bot: TP.TrendPullbackPositionalBot, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now()
    done: dict[str, Any] = {
        "realised_today_rs": round(bot.pnl_today, 2),
        "trades_today": bot.trades_today,
    }
    pos = bot.position
    if pos is not None:
        ltp = bot.board_ltp or None
        leg = BS.leg(pos.opt_symbol, "SELL", pos.quantity, pos.credit, ltp)
        position = BS.position(
            f"Sold {pos.opt_type}, {pos.direction} trend",
            [leg],
            sl=BS.level(f"option at {pos.sl_level:.2f}, or the trend flips", pos.sl_level, ltp),
            tp=BS.level(f"option at {pos.tgt_level:.2f}", pos.tgt_level, ltp),
            exit_at=f"{pos.expiry_date} {TP.EXPIRY_FORCE_TIME:%H:%M} at the latest",
            carried=pos.entry_time.date() < now.date(),
        )
        return [
            BS.book(
                BS.IN_TRADE,
                f"sold {pos.opt_symbol} at {pos.credit:.2f}",
                positions=[position],
                lots=pos.n_lots,
                **done,
            )
        ]
    direction = (bot.regime or {}).get("direction")
    trend = BS.check(
        "15-min trend established", bool(direction), direction or "none yet", "up or down"
    )
    if bot.awaiting_confirm:
        until = bot.confirm_deadline.strftime("%H:%M") if bot.confirm_deadline else ""
        checks = [
            trend,
            BS.check("Pullback to the Bollinger band", True, "happened", "close through the band"),
            BS.check("1-min reversal candle", None, "not yet", f"before {until}"),
        ]
        return [
            BS.book(
                BS.WAITING,
                f"pullback seen; waiting for a 1-min reversal candle before {until}",
                checklist=checks,
                next_at=until,
                next_label="pullback lapses",
                **done,
            )
        ]
    if bot.no_trade_this_regime:
        status = BS.DONE if bot.trades_today else BS.NOT_TODAY
        return [
            BS.book(
                status,
                f"this {direction or 'trend'} regime's one chance is used; waits for the trend to flip",
                **done,
            )
        ]
    if now.time() >= TP.ENTRY_CUTOFF:
        return [BS.book(BS.DONE, f"no entries after {TP.ENTRY_CUTOFF:%H:%M}", **done)]
    if not direction:
        return [
            BS.book(BS.WAITING, "waiting for a 15-min trend to form", checklist=[trend], **done)
        ]
    checks = [
        trend,
        BS.check(
            "Pullback to the Bollinger band",
            None,
            f"BANKNIFTY {bot._ltp:,.0f}" if bot._ltp else "",
            "a 15-min close through the band",
        ),
        BS.check(
            "1-min reversal candle",
            None,
            "after the pullback",
            f"within {TP.ENTRY_SEARCH_MINUTES} min",
        ),
    ]
    return [
        BS.book(
            BS.WAITING,
            f"{direction} trend; waiting for a pullback to the Bollinger band",
            checklist=checks,
            next_at=f"{TP.ENTRY_CUTOFF:%H:%M}",
            next_label="last entry",
            **done,
        )
    ]
