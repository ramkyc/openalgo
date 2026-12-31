"""🚦 Live Board: one status view for every running bot.

Each bot publishes `<bot>_status.json` (shared/bot_status.py); this page only draws it. A bot that has
not published today gets a "basic" card built read-only from its journal or state file.
Read-only: nothing here places orders or changes a bot.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sqlite3
import sys
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
from datetime import time as dtime
from pathlib import Path

import streamlit as st

from live_trading import csf_snapshot
from live_trading.shared import bot_registry
from live_trading.shared import bot_status as bs

NOT_STARTED = "NOT_STARTED"
UNKNOWN_MODE = "UNKNOWN"
STALE_SECS = 60
BADGES = {  # in display order
    bs.ATTENTION: ("🔴", "Attention"),
    bs.IN_TRADE: ("🟢", "In trade"),
    bs.WAITING: ("🟡", "Waiting"),
    bs.MISSED: ("⚠️", "Missed"),
    bs.DONE: ("⚪", "Done"),
    bs.NOT_TODAY: ("⛔", "Not today"),
    NOT_STARTED: ("⚫", "Not running"),
}
ORDER = list(BADGES)


@dataclass(frozen=True)
class Bot:
    key: str  # registry name and status-file stem
    name: str
    openalgo: bool = False
    csf: tuple = ()  # labels in csf_snapshot used for the basic card
    intraday: bool = True
    state: str = ""  # OpenAlgo state file stem


ROSTER = [
    Bot("expiry_straddle_sell_paper", "Expiry Straddle", csf=("Expiry Straddle Sell",)),
    Bot(
        "nifty_straddle_wing_paper",
        "Straddle + Wing",
        csf=("Straddle + Wing (weekly)",),
        intraday=False,
    ),
    Bot(
        "nifty_open_strangle300_paper",
        "Open Strangle ±300",
        csf=("Open Strangle ±300 · rs20 stop", "Open Strangle ±300 · 75% stop"),
    ),
    Bot(
        "nifty_iron_fly_positional_tp",
        "Iron Fly Positional TP",
        csf=("Iron Fly Positional TP",),
        intraday=False,
    ),
    Bot(
        "nifty_btst_option_buying",
        "NIFTY BTST Buying",
        csf=("NIFTY BTST Option Buying",),
        intraday=False,
    ),
    Bot(
        "banknifty_btst_breakout",
        "BANKNIFTY BTST Breakout",
        csf=("BANKNIFTY BTST Breakout",),
        intraday=False,
    ),
    Bot("ema_cross_sell_paper", "EMA Cross Sell", csf=("EMA Cross Sell",)),
    Bot("time_value_sell_paper", "Time-Value Seller", csf=("Time-Value Seller",)),
    Bot("open_estimate_paper", "Open Estimate (measurement)"),
    Bot("open_estimate_sell_paper", "Open Estimate Sell", csf=("Open Estimate Sell",)),
    Bot("second_swing_sell_paper", "Second Swing Sell", csf=("Second Swing Sell",)),
    Bot("smc_sweep_sell_paper", "SMC Sweep Sell", csf=("SMC Sweep Sell",)),
    Bot("nifty_range_lock", "Range Lock", csf=("NIFTY Range Lock",)),
    Bot("nifty_macd_map_bot", "NIFTY MACD Map", openalgo=True, state="nifty_macd_map"),
    Bot(
        "banknifty_iron_fly_monthly_bot",
        "BNF Iron Fly Monthly",
        openalgo=True,
        intraday=False,
        state="banknifty_iron_fly_monthly",
    ),
    Bot(
        "banknifty_trend_pullback_positional_bot",
        "BNF Trend Pullback",
        openalgo=True,
        intraday=False,
        state="banknifty_trend_pullback_positional",
    ),
    Bot("bb_mean_reversion_bot", "BB Mean Reversion", openalgo=True, state="bb_mean_reversion"),
    Bot(
        "nifty_ma_cross_seller_bot",
        "NIFTY MA Cross Seller",
        openalgo=True,
        intraday=False,
        state="nifty_ma_cross_seller",
    ),
    Bot("nifty_gex_ict_v2_bot", "NIFTY GEX ICT V2", openalgo=True, state="nifty_gex_ict_v2_bot"),
]

SCREENERS = [
    ("VP swing screener", "vp_swing_screener_daily_state.json"),
    ("NIFTY50 momentum", "nifty50_screener_state.json"),
    ("Microcap momentum", "nifty_microcap_screener_state.json"),
]


@dataclass
class Row:
    """One line on the board: one bot, one book."""

    name: str
    key: str
    status: str
    headline: str
    mode: str = bs.PAPER
    account: str = "no broker account"
    account_id: str = ""
    lots: float | None = None
    mtm: float | None = None
    realised: float | None = None
    positions: list = field(default_factory=list)
    checklist: list = field(default_factory=list)
    next_event: str = ""
    note: str = ""
    basic: bool = False


# ── pure logic ───────────────────────────────────────────────────────────────


def market_open(now: datetime) -> bool:
    return now.weekday() < 5 and dtime(9, 15) <= now.time() <= dtime(15, 30)


def _read(path: Path) -> dict | None:
    """None = no file. A file that cannot be read raises, so the board can say so."""
    return json.loads(path.read_text()) if path.exists() else None


def _sum(values: Iterable[float | None]) -> float | None:
    got = [v for v in values if v is not None]
    return round(sum(got), 2) if got else None


def rows_from_status(
    bot: Bot, doc: dict, now: datetime, *, openalgo_mode: str, switch: str = ""
) -> list[Row]:
    """Board lines for a published status. `openalgo_mode` overrides what an OpenAlgo bot says about itself."""
    stamp = datetime.fromisoformat(doc["updated_at"])
    today = stamp.date() == now.date()
    stale = (
        today
        and not doc.get("final")
        and market_open(now)
        and (now - stamp).total_seconds() > STALE_SECS
    )
    out = []
    for b in doc.get("books") or []:
        positions = b.get("positions") or []
        mtms = [p.get("mtm_rs") for p in positions]
        mode = b.get("mode") or bs.PAPER
        row = Row(
            bot.name + (f" · {doc['variant']}" if doc.get("variant") else ""),
            bot.key,
            b["status"],
            b.get("headline", ""),
            mode=mode,
            account=b.get("account_label") or "no broker account",
            account_id=b.get("account_id", ""),
            lots=b.get("lots"),
            mtm=None if None in mtms else _sum(mtms),
            realised=b.get("realised_today_rs") if today else None,
            positions=positions,
            checklist=b.get("checklist") or [],
            next_event=" ".join(
                x
                for x in (
                    (b.get("next_event") or {}).get("at", ""),
                    (b.get("next_event") or {}).get("label", ""),
                )
                if x
            ),
        )
        if bot.openalgo:
            row.mode = openalgo_mode
            row.account = {
                bs.SANDBOX: "OpenAlgo analyzer",
                bs.LIVE: "OpenAlgo broker login (CS)",
            }.get(openalgo_mode, "OpenAlgo mode unreadable")
            row.account_id = "openalgo-cs" if openalgo_mode == bs.LIVE else ""
        if not today:
            if positions:
                row.note = f"as of {stamp:%d %b %H:%M}"
            else:
                row.status, row.headline = (
                    NOT_STARTED,
                    f"not started today (last seen {stamp:%d %b %H:%M})",
                )
                row.checklist, row.next_event = [], ""
        elif stale:
            row.status, row.headline = (
                bs.ATTENTION,
                f"no update since {stamp:%H:%M:%S} — {row.headline}",
            )
        elif positions and None in mtms and market_open(now):
            row.status, row.headline = (
                bs.ATTENTION,
                f"no price for an open position — {row.headline}",
            )
        if row.mode == UNKNOWN_MODE:
            row.status, row.headline = bs.ATTENTION, f"mode unknown — {row.headline}"
        if (
            switch
            and row.mode in (bs.PAPER, bs.LIVE)
            and switch != "both"
            and switch != row.mode.lower()
            and positions
        ):
            row.note = (
                row.note + " · " if row.note else ""
            ) + f"switch: {switch.upper()} from next start"
        out.append(row)
    return out


def _basic_csf(bot: Bot, open_rows: list, closed_rows: list, now: datetime) -> list[Row]:
    rows = []
    for mode in (bs.PAPER, bs.LIVE):
        opened = [r for r in open_rows if r["Bot"] in bot.csf and r["Mode"] == mode]
        closed = [r for r in closed_rows if r["Bot"] in bot.csf and r["Mode"] == mode]
        if not opened and not closed:
            continue
        row = Row(
            bot.name,
            bot.key,
            bs.IN_TRADE if opened else bs.DONE,
            "",
            mode=mode,
            basic=True,
            account="account not published" if mode == bs.LIVE else "no broker account",
            realised=_sum(r["Net ₹"] for r in closed),
        )
        if opened:
            row.headline = f"{len(opened)} open: " + ", ".join(r["Symbol"] for r in opened[:4])
            row.positions = [
                {
                    "label": r["Symbol"],
                    "legs": [bs.leg(r["Symbol"], r["Side"], r["Qty"], r["Entry ₹"], None)],
                    "mtm_rs": None,
                    "sl": None,
                    "tp": None,
                    "exit_at": "",
                }
                for r in opened
            ]
            if bot.intraday and not market_open(now) and now.time() > dtime(15, 30):
                row.status, row.headline = (
                    bs.ATTENTION,
                    "journal still shows it open after close — " + row.headline,
                )
        else:
            row.headline = f"{len(closed)} trade(s) closed today"
        rows.append(row)
    return rows


def _basic_openalgo(bot: Bot, state: dict, now: datetime, mode: str) -> Row:
    stamp_text = str(state.get("last_update") or state.get("updated_at") or "")
    stamp = datetime.fromisoformat(stamp_text) if stamp_text else None
    today = stamp is not None and stamp.date() == now.date()
    held = [
        x
        for x in (
            state.get("active_trade"),
            state.get("position"),
            state.get("active_pe"),
            state.get("active_ce"),
        )
        if x
    ]
    if state.get("legs") and not state.get("closed"):
        held.append(state["legs"])
    if held and (today or not bot.intraday):
        status, headline = (
            bs.IN_TRADE,
            f"position open (state as of {stamp:%d %b %H:%M})" if stamp else "position open",
        )
        if bot.intraday and now.time() > dtime(15, 30):
            status, headline = bs.ATTENTION, f"state still shows a position open at {stamp:%H:%M}"
    elif today:
        status = bs.WAITING if market_open(now) else bs.DONE
        headline = (
            "running — detail not published yet"
            if market_open(now)
            else "no position; finished for today"
        )
    else:
        status = NOT_STARTED
        headline = (
            f"not started today (last seen {stamp:%d %b %H:%M})"
            if stamp
            else "no record from this bot yet"
        )
    row = Row(
        bot.name,
        bot.key,
        status,
        headline,
        mode=mode,
        basic=True,
        account={bs.SANDBOX: "OpenAlgo analyzer", bs.LIVE: "OpenAlgo broker login (CS)"}.get(
            mode, "mode unreadable"
        ),
        account_id="openalgo-cs" if mode == bs.LIVE else "",
    )
    if mode == UNKNOWN_MODE:
        row.status, row.headline = bs.ATTENTION, f"mode unknown — {headline}"
    return row


def _basic_state(bot: Bot, state: dict | None, now: datetime) -> Row:
    """A cs_fyers bot with no journal row today: its state file says why."""
    row = Row(bot.name, bot.key, NOT_STARTED, "no record from this bot yet", basic=True)
    if not state:
        return row
    text = str(state.get("heartbeat_at") or state.get("heartbeat") or "")
    stamp = datetime.fromisoformat(text) if text else None
    today = stamp is not None and stamp.date() == now.date()
    week = state.get("week") or {}
    if week.get("status") == "OPEN" and week.get("ce_sym"):  # carried overnight: state, not journal
        legs = [
            bs.leg(week[sym], "SELL", week["qty"], entry, None)
            for sym, entry in zip(("ce_sym", "pe_sym"), week["entry_fill"], strict=True)
        ]
        wing = week.get("wing") or {}
        if wing.get("status") == "FILLED":
            legs.append(bs.leg(wing["sym"], "BUY", week["qty"], wing["fill"], None))
        row.status = bs.IN_TRADE
        row.headline = f"carried position, exit {week['expiry']} 15:15"
        row.positions = [
            {
                "label": "Week straddle",
                "legs": legs,
                "mtm_rs": None,
                "sl": None,
                "tp": None,
                "exit_at": f"{week['expiry']} 15:15",
            }
        ]
        row.note = f"as of {stamp:%d %b %H:%M}" if stamp else ""
        if week["expiry"] < now.date().isoformat():
            row.status, row.headline = bs.ATTENTION, f"still open after expiry {week['expiry']}"
        return row
    if not today:
        if stamp:
            row.headline = f"not started today (last seen {stamp:%d %b %H:%M})"
        return row
    reasons = [str(x.get("reason", "")) for x in (state.get("slots") or {}).values()]
    skipped = week.get("skipped") or state.get("skipped")
    if reasons and all("not an expiry day" in r for r in reasons):
        row.status, row.headline = bs.NOT_TODAY, "not an expiry day"
    elif skipped == "ENTRY_WINDOW_MISSED":
        row.status, row.headline = bs.MISSED, "entry window missed: no trade this week"
    elif state.get("orders"):  # Open Estimate: limit orders, not trades
        n = state["orders"]
        row.status = bs.WAITING if market_open(now) else bs.DONE
        row.headline = f"limit orders: {n.get('FILLED', 0)} filled, {n.get('NOFILL', 0)} not filled"
    elif skipped:
        row.status, row.headline = bs.NOT_TODAY, f"skipped: {skipped}"
    elif market_open(now):
        row.status, row.headline = bs.WAITING, "running, detail not published yet"
    else:
        row.status, row.headline = bs.DONE, "finished for today, no trade in its journal"
    return row


_ENTRY = re.compile(
    r"K \S+ (\S+)/(\S+) bid [(\[]([^)\]]*)[)\]].*?(?: wings (\S+)/(\S+) ask [(\[]([^)\]]*)[)\]])?$"
)


def _fill_straddle_entries(rows: list[Row], db: Path, now: datetime) -> None:
    """Expiry Straddle publishes no leg entry prices; its ENTRY events record them."""
    if not db.exists():
        return
    try:
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as con:
            messages = con.execute(
                "SELECT msg FROM events WHERE kind = 'ENTRY' AND ts LIKE ?", (f"{now:%Y-%m-%d}%",)
            ).fetchall()
        fills: dict[frozenset[str], dict[str, float]] = {}
        for (msg,) in messages:
            if m := _ENTRY.match(msg):
                ce, pe, bids, wce, wpe, asks = m.groups()
                prices = dict(zip((ce, pe), map(float, bids.split(",")), strict=True))
                if wce:
                    prices.update(zip((wce, wpe), map(float, asks.split(",")), strict=True))
                fills[frozenset(prices)] = prices
    except (sqlite3.Error, ValueError):
        return  # the columns stay blank
    for row in rows:
        if row.mode != bs.PAPER:  # the events are the paper book's quotes, not broker fills
            continue
        for position in row.positions:
            prices = fills.get(frozenset(leg["symbol"] for leg in position["legs"]), {})
            for leg in position["legs"]:
                if leg.get("entry") is None:
                    leg["entry"] = prices.get(leg["symbol"])


def _net_today(db: Path, now: datetime) -> dict[str, float]:
    """Each OpenAlgo bot's net P&L on trades closed today. The bots publish it before costs."""
    if not db.exists():
        return {}
    query = (
        "SELECT bot_name, SUM(COALESCE(net_pnl, gross_pnl)) FROM trades "
        "WHERE substr(exit_time, 1, 10) = ? GROUP BY bot_name"
    )
    try:
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as con:
            return dict(con.execute(query, (now.date().isoformat(),)))
    except sqlite3.Error:
        return {}


def build_rows(
    csf_logs: Path,
    oa_logs: Path,
    now: datetime,
    openalgo_mode: str,
    switches: dict[str, str] | None = None,
) -> tuple[list[Row], list[str]]:
    open_rows, closed_rows, warnings = csf_snapshot.collect(csf_logs, now.date().isoformat())
    out: list[Row] = []
    net_today = _net_today(oa_logs / "performance.db", now)
    for bot in ROSTER:
        folder = oa_logs if bot.openalgo else csf_logs
        try:
            docs = []
            # one bot may publish several variants: <bot>_status.json and <bot>_<variant>_status.json
            for path in sorted(folder.glob(f"{bot.key}*_status.json")):
                docs.append(_read(path))
            fresh = [d for d in docs if d]
            rows = [
                r
                for d in fresh
                for r in rows_from_status(
                    bot,
                    d,
                    now,
                    openalgo_mode=openalgo_mode,
                    switch=(switches or {}).get(bot.key, ""),
                )
            ]
            published_today = any(d.get("date") == now.date().isoformat() for d in fresh)
            if not published_today:
                if bot.openalgo:
                    state = _read(folder / f"{bot.state}_state.json")
                    basic = (
                        [_basic_openalgo(bot, state, now, openalgo_mode)]
                        if state is not None
                        else []
                    )
                else:
                    basic = _basic_csf(bot, open_rows, closed_rows, now) or (
                        []
                        if rows
                        else [_basic_state(bot, _read(folder / f"{bot.key}_state.json"), now)]
                    )
                # an earlier published status keeps the levels of a carried position; the journal fills the rest
                rows = [r for r in rows if r.positions] or basic or rows
            if not rows:
                rows = [
                    _basic_openalgo(bot, {}, now, openalgo_mode)
                    if bot.openalgo
                    else Row(bot.name, bot.key, NOT_STARTED, "no status yet today", basic=True)
                ]
            if bot.openalgo and net_today.get(bot.key) is not None:
                rows[0].realised = net_today[bot.key]
            if bot.key == "expiry_straddle_sell_paper":
                _fill_straddle_entries(rows, csf_logs / f"{bot.key}.db", now)
        except Exception as e:  # noqa: BLE001 — one bad file must not hide the other bots
            rows = [
                Row(bot.name, bot.key, bs.ATTENTION, f"status unreadable ({type(e).__name__}: {e})")
            ]
        out += rows
    out.sort(
        key=lambda r: (ORDER.index(r.status) if r.status in ORDER else 0, r.mode != bs.LIVE, r.name)
    )
    return out, warnings


def totals(rows: list[Row]) -> dict[str, dict]:
    """Money is never mixed: LIVE is one bucket, PAPER and SANDBOX the other. Unknown mode is in neither."""
    out = {}
    for bucket, modes in (("Live", (bs.LIVE,)), ("Paper", (bs.PAPER, bs.SANDBOX))):
        mine = [r for r in rows if r.mode in modes]
        out[bucket] = {
            "mtm": _sum(r.mtm for r in mine),
            "realised": _sum(r.realised for r in mine),
            "unpriced": sum(1 for r in mine if r.positions and r.mtm is None),
            **{
                s: sum(1 for r in mine if r.status == s)
                for s in (bs.IN_TRADE, bs.WAITING, bs.ATTENTION)
            },
        }
    return out


def by_account(rows: list[Row]) -> list[dict]:
    accounts: dict[str, list[Row]] = {}
    for r in rows:
        if r.mode == bs.LIVE:
            accounts.setdefault(r.account, []).append(r)
    return [
        {
            "Account": name,
            "Bots": ", ".join(sorted({r.name for r in mine})),
            "Open lots": _sum(r.lots for r in mine if r.positions),
            "Open MTM ₹": _sum(r.mtm for r in mine),
            "Realised today ₹": _sum(r.realised for r in mine),
        }
        for name, mine in accounts.items()
    ]


# ── shared with the Overview and the bot pages ──────────────────────────────

# dashboard menu label -> bot, for the Live Board lines shown on top of each bot's page
PAGES = {
    "🤖 Expiry Straddle Sell": "expiry_straddle_sell_paper",
    "🤖 Straddle + Wing": "nifty_straddle_wing_paper",
    "🤖 Open Strangle ±300": "nifty_open_strangle300_paper",
    "🤖 Iron Fly Positional TP": "nifty_iron_fly_positional_tp",
    "🤖 NIFTY BTST Option Buying": "nifty_btst_option_buying",
    "🤖 BANKNIFTY BTST Breakout": "banknifty_btst_breakout",
    "🤖 EMA Cross Sell": "ema_cross_sell_paper",
    "🤖 Time-Value Seller": "time_value_sell_paper",
    "🤖 Open Estimate": "open_estimate_paper",
    "🤖 Open Estimate Sell": "open_estimate_sell_paper",
    "🤖 Second Swing Sell": "second_swing_sell_paper",
    "🤖 SMC Sweep Sell": "smc_sweep_sell_paper",
    "🤖 NIFTY Range Lock": "nifty_range_lock",
    "🤖 NIFTY MACD Map": "nifty_macd_map_bot",
    "📅 BANKNIFTY Iron Fly Monthly": "banknifty_iron_fly_monthly_bot",
    "📅 BNF Trend Pullback Positional": "banknifty_trend_pullback_positional_bot",
    "🤖 BB Mean Reversion": "bb_mean_reversion_bot",
    "🤖 MA Cross Seller": "nifty_ma_cross_seller_bot",
    "🤖 GEX ICT V2": "nifty_gex_ict_v2_bot",
}


# state files whose name does not give the bot's registry id
_STATE_BOT = {"BNF_BB_OC": "banknifty_bb_opening_candle_bot"}


def retired_state(key: str, path: Path | None) -> bool:
    """True if a STATE_FILES entry belongs to a retired bot, whose old file may still show a position."""
    stem = path.stem.removesuffix("_state") if path else ""
    ids = (_STATE_BOT.get(key), key, stem, f"{stem}_bot")
    return any(i in bot_registry.BOT_META and not bot_registry.is_active(i) for i in ids if i)


def current_rows(csf_logs: Path, oa_logs: Path, now: datetime) -> tuple[list[Row], list[str]]:
    """The board's lines as of now. Every page takes its live figures from here."""
    try:
        switches = read_switches(csf_logs.parent / "shared" / "trade_mode.py")
    except Exception as e:  # noqa: BLE001
        switches = {}
        st.warning(f"Paper/Live switch could not be read: {e}")
    return build_rows(
        csf_logs,
        oa_logs,
        now,
        read_openalgo_mode(oa_logs.parents[1] / "db" / "openalgo.db"),
        switches,
    )


def published_quotes(rows: list[Row]) -> dict[str, float]:
    """Each held symbol's price as its bot last saw it today."""
    return {
        leg["symbol"]: leg["ltp"]
        for row in rows
        if not row.note.startswith("as of")
        for position in row.positions
        for leg in position["legs"]
        if leg.get("ltp")
    }


def open_legs(rows: list[Row]) -> list[dict]:
    """One table line per held leg, with the board's prices."""
    return [
        {
            "Bot": row.name,
            "Mode": row.mode,
            "Symbol": leg["symbol"],
            "Side": leg["side"],
            "Qty": leg["qty"],
            "Entry ₹": leg["entry"],
            "LTP ₹": leg["ltp"],
            "MTM ₹": bs.mtm([leg]),
        }
        for row in rows
        for position in row.positions
        for leg in position["legs"]
    ]


def level_text(lv: dict) -> str:
    """A stop or target in words, with its trigger level and where it stands now."""
    level, now = lv.get("level"), lv.get("now")
    if level is not None and level < 0:  # a rupee loss limit, already named in the text
        return lv["text"] + ("" if now is None else f"; now at {rupees(now)}")
    shown = None if level is None else f"{level:,.2f}"
    nums = "" if shown is None or shown in lv["text"] else f" at {shown}"
    nums += "" if now is None else f", now {now:,.2f}"
    return f"{lv['text']}{nums}"


def draw_bot(csf_logs: Path, oa_logs: Path, key: str) -> None:
    """A bot's own Live Board lines, opened out, for the top of its page."""
    now = datetime.now()
    rows, _ = current_rows(csf_logs, oa_logs, now)
    for row in (r for r in rows if r.key == key):
        st.markdown(title(row))
        _details(row)
    st.caption(f"Same figures as the 🚦 Live Board · {now:%H:%M:%S} · refreshes every 10 s")


# ── rendering ────────────────────────────────────────────────────────────────


def rupees(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{'−' if value < 0 else '+' if value > 0 else ''}₹{abs(value):,.0f}"


def mode_tag(row: Row) -> str:
    icon = {bs.LIVE: "🔴 LIVE", bs.PAPER: "📝 PAPER", bs.SANDBOX: "🧪 SANDBOX"}.get(
        row.mode, "❓ MODE UNKNOWN"
    )
    lots = f" · {row.lots:g} lot{'s' if row.lots != 1 else ''}" if row.lots else ""
    return f"{icon} · {row.account}{lots}"


def title(row: Row) -> str:
    icon = BADGES[row.status][0]
    money = (
        f" · MTM {rupees(row.mtm)}"
        if row.positions
        else (f" · day {rupees(row.realised)}" if row.realised is not None else "")
    )
    text = f"{icon} **{row.name}** · {mode_tag(row)} — {row.headline}{money}"
    if row.basic and row.status != NOT_STARTED:
        text += " · _basic_"
    return text.replace("$", "\\$")


def _toggle(ident: str) -> None:
    st.session_state["live_board_open"] ^= {ident}


def _panel(ident: str, line: str) -> bool:
    """A line with an arrow; True while open.

    Not st.expander: Streamlit identifies that by its label, and a label carrying live
    figures changes on every refresh, which closes it.
    """
    opened = st.session_state.setdefault("live_board_open", set())
    is_open = ident in opened
    arrow, text = st.columns([1, 16], vertical_alignment="center", gap="small")
    arrow.button(
        "",
        key=f"lb_open_{ident}",
        icon=":material/expand_more:" if is_open else ":material/chevron_right:",
        type="tertiary",
        on_click=_toggle,
        args=(ident,),
    )
    text.markdown(line)
    return is_open


def _draw(row: Row) -> None:
    if _panel(f"{row.key}|{row.mode}|{row.account_id}", title(row)):
        _details(row)


def _details(row: Row) -> None:
    with st.container(border=True):
        if row.note:
            st.caption(row.note)
        for p in row.positions:
            parts = [
                f"**{p.get('label', '')}**" + (" (carried)" if p.get("carried") else ""),
                f"MTM {rupees(p.get('mtm_rs'))} (gross, since entry)",
            ]
            for key, label in (("sl", "SL"), ("tp", "TP")):
                lv = p.get(key)
                if lv:
                    parts.append(f"{label}: {level_text(lv)}")
                elif not row.basic:
                    parts.append(f"{label}: none")
            if p.get("exit_at"):
                parts.append(f"exit by {p['exit_at']}")
            st.markdown(" · ".join(parts))
            if p.get("legs"):
                st.dataframe(
                    [
                        {
                            "Symbol": x["symbol"],
                            "Side": x["side"],
                            "Qty": x["qty"],
                            "Entry ₹": x["entry"],
                            "Now ₹": x["ltp"],
                        }
                        for x in p["legs"]
                    ],
                    hide_index=True,
                    width="stretch",
                )
        for c in row.checklist:
            mark = "⬜" if c.get("ok") is None else "✅" if c["ok"] else "❌"
            detail = " · ".join(
                x
                for x in (
                    f"now {c['now']}" if c.get("now") else "",
                    f"needs {c['need']}" if c.get("need") else "",
                )
                if x
            )
            st.markdown(f"{mark} {c['label']}" + (f" — {detail}" if detail else ""))
        if row.next_event:
            st.caption(f"Next: {row.next_event}")
        if row.realised is not None:
            st.caption(f"Realised today (net): {rupees(row.realised)}")
        if row.basic:
            st.caption(
                "Basic card: built from the bot's journal or state file. This bot has not published a "
                "live status today, so there is no live price, stop or target here."
            )


def read_openalgo_mode(db: Path) -> str:
    """Whether OpenAlgo sends bot orders to the sandbox or to the broker. Anything doubtful is UNKNOWN.

    Read from OpenAlgo's settings table rather than /api/v1/analyzer, which logs a row per call.
    """
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1)
        try:
            row = con.execute("SELECT analyze_mode FROM settings ORDER BY id LIMIT 1").fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return UNKNOWN_MODE
    if not row or row[0] not in (0, 1):
        return UNKNOWN_MODE
    return bs.SANDBOX if row[0] == 1 else bs.LIVE


def read_switches(trade_mode_py: Path) -> dict[str, str]:
    """What the Paper/Live switch is set to now, per switchable bot."""
    if not trade_mode_py.exists():
        return {}
    name = "cs_trade_mode"
    module = sys.modules.get(name)
    if module is None:
        spec = importlib.util.spec_from_file_location(name, trade_mode_py)
        if spec is None or spec.loader is None:
            return {}
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    out = {}
    for bot in module.REGISTRY:
        chosen = module.read(bot)
        if chosen:
            out[bot] = chosen.mode
    return out


def _signals(oa_logs: Path) -> None:
    st.markdown("#### Signals (screeners — no orders)")
    for name, filename in SCREENERS:
        try:
            state = _read(oa_logs / filename)
        except Exception as e:  # noqa: BLE001
            st.warning(f"{name}: state unreadable ({e})")
            continue
        if state is None:
            st.markdown(f"**{name}** · no scan yet")
            continue
        found = state.get("candidates") or []
        held = state.get("open_positions") or []
        scan = str(state.get("last_scan", ""))[:16].replace("T", " ")
        line = f"**{name}** · {len(found)} candidate(s) · {len(held)} tracked holding(s) · scanned {scan}"
        if not _panel(f"screener|{name}", line):
            continue
        with st.container(border=True):
            if found:
                st.caption("Candidates")
                st.dataframe(found, hide_index=True, width="stretch")
            if held:
                st.caption("Tracked holdings")
                st.dataframe(held, hide_index=True, width="stretch")


def render(csf_logs: Path, oa_logs: Path) -> None:
    st.subheader("🚦 Live Board")

    @st.fragment(run_every=10)
    def board() -> None:
        now = datetime.now()
        rows, warnings = current_rows(csf_logs, oa_logs, now)
        sums = totals(rows)
        # A table, not metric tiles: tiles cut rupee figures off in a narrow window.
        lines = [
            "| Book | Open MTM (gross) | Realised today (net) | In trade | Waiting | Attention |",
            "|---|--:|--:|--:|--:|--:|",
        ]
        lines += [
            f"| **{bucket}** | {rupees(t['mtm'])} | {rupees(t['realised'])} "
            f"| {t[bs.IN_TRADE]} | {t[bs.WAITING]} | {t[bs.ATTENTION]} |"
            for bucket, t in sums.items()
        ]
        st.markdown("\n".join(lines))
        for bucket, t in sums.items():
            if t["unpriced"]:
                st.caption(
                    f"{bucket}: open MTM leaves out {t['unpriced']} position line(s) with no live price."
                )
        accounts = by_account(rows)
        if accounts:
            st.markdown("#### By account (live)")
            st.dataframe(accounts, hide_index=True, width="stretch")
        st.markdown("#### Bots")
        for row in rows:
            _draw(row)
        for w in warnings:
            st.caption(f"⚠️ {w}")
        _signals(oa_logs)
        st.caption(f"Updated {now:%H:%M:%S} · refreshes every 10 s")

    board()
