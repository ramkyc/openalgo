"""Live status a bot publishes for the dashboard's Live Board.

One JSON file per bot, `<bot>_status.json`, beside its state file. Read-only for everyone else.
Publishing is display only: it must never raise into, or slow down, trading code.
The same file is copied in fyers_cs/openalgo/live_trading/shared/bot_status.py; keep the two identical.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger("bot_status")

ATTENTION, IN_TRADE, WAITING, DONE, NOT_TODAY, MISSED = (
    "ATTENTION",
    "IN_TRADE",
    "WAITING",
    "DONE",
    "NOT_TODAY",
    "MISSED",
)
PAPER, SANDBOX, LIVE = "PAPER", "SANDBOX", "LIVE"


def leg(symbol: str, side: str, qty: float, entry: float | None, ltp: float | None) -> dict:
    return {"symbol": symbol, "side": side, "qty": qty, "entry": entry, "ltp": ltp}


def mtm(legs: list[dict]) -> float | None:
    """Gross open P&L in rupees. None when any leg has no entry price or no current price."""
    total = 0.0
    for x in legs:
        if x.get("entry") is None or not x.get("ltp") or x.get("qty") is None:
            return None
        total += (x["ltp"] - x["entry"]) * x["qty"] * (-1 if x["side"] == "SELL" else 1)
    return round(total, 2) if legs else None


def level(text: str, at: float | None = None, now: float | None = None) -> dict:
    """A stop or a target: the rule in words, plus the trigger level and its current value when known."""
    return {"text": text, "level": at, "now": now}


def position(  # noqa: PLR0913 - one keyword per status field
    label: str,
    legs: list[dict],
    *,
    sl: dict | None = None,
    tp: dict | None = None,
    exit_at: str = "",
    carried: bool = False,
    mtm_rs: float | None = None,
) -> dict:
    return {
        "label": label,
        "carried": carried,
        "legs": legs,
        "mtm_rs": mtm(legs) if mtm_rs is None else round(mtm_rs, 2),
        "sl": sl,
        "tp": tp,
        "exit_at": exit_at,
    }


def check(label: str, ok: bool | None, now: Any = "", need: Any = "") -> dict:
    """One entry condition. ok is None when it cannot be judged yet."""
    return {
        "label": label,
        "ok": None if ok is None else bool(ok),
        "now": str(now),
        "need": str(need),
    }


def book(  # noqa: PLR0913 - one keyword per status field
    status: str,
    headline: str,
    *,
    mode: str = PAPER,
    account_id: str = "",
    account_label: str = "",
    lots: float | None = None,
    checklist: list | None = None,
    next_at: str = "",
    next_label: str = "",
    positions: list | None = None,
    realised_today_rs: float | None = None,
    trades_today: int = 0,
) -> dict:
    return {
        "mode": mode,
        "account_id": account_id,
        "account_label": account_label,
        "lots": lots,
        "status": status,
        "headline": headline,
        "checklist": checklist or [],
        "next_event": {"at": next_at, "label": next_label},
        "positions": positions or [],
        "realised_today_rs": realised_today_rs,
        "trades_today": trades_today,
    }


class Publisher:
    """Writes `<bot>_status.json` atomically, at most once per `min_secs` unless forced."""

    def __init__(
        self,
        bot: str,
        folder: Path | str,
        *,
        min_secs: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = datetime.now,
    ):
        self.bot, self.path = bot, Path(folder) / f"{bot}_status.json"
        self.min_secs, self.clock, self.now = min_secs, clock, now
        self._last: float | None = None
        self._warned = False

    def publish(
        self,
        build: Callable[[], list[dict]],
        *,
        final: bool = False,
        variant: str = "",
        switch_setting: str = "",
    ) -> None:
        """`build` returns the books. `final` marks the last write of a process that is exiting on purpose."""
        try:
            tick = self.clock()
            if not final and self._last is not None and tick - self._last < self.min_secs:
                return
            stamp = self.now()
            body = {
                "bot": self.bot,
                "variant": variant,
                "date": stamp.date().isoformat(),
                "updated_at": stamp.isoformat(timespec="seconds"),
                "final": final,
                "switch_setting": switch_setting,
                "books": build(),
            }
            text = json.dumps(body, default=str)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(text)
            os.replace(tmp, self.path)
            self._last = tick
        except Exception as e:  # noqa: BLE001 — a display file must never disturb a bot
            if not self._warned:
                logger.warning("status not published for %s: %s", self.bot, e)
                self._warned = True
