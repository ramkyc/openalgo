"""Read-only view of cs_fyers bot trades for the Dashboard Overview.

cs_fyers bots keep their own journals and state files (not OpenAlgo's), so the overview reads them here.
collect() returns (open_rows, closed_rows, warnings). Every row says whether it is LIVE or PAPER.
Intraday bots: an "open" row from an earlier day is left-over data, reported as a warning, not a position.
Open Estimate is left out on purpose: it is a shadow limit-order study (24 variants a day), not positions.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import date
from pathlib import Path

LIVE, PAPER = "LIVE", "PAPER"


def _row(bot, symbol, side, qty, entry, since, *, exit_=None, net=None, mode=PAPER, expiry=None):
    return {"Bot": bot, "Symbol": symbol, "Side": side, "Qty": int(qty) if qty is not None else None, "Entry ₹": entry, "Exit ₹": exit_,
            "Net ₹": net, "Since": str(since or "").replace("T", " ")[:16], "Mode": mode,
            "_expiry": str(expiry or "")[:10]}


def _mode(r: dict) -> str:
    if "mode" in r:
        return LIVE if str(r["mode"]).upper() == LIVE else PAPER
    return LIVE if r.get("paper") in (0, "0", False) else PAPER


class _Reader:
    def __init__(self, log_dir: Path, today: str):
        self.dir, self.today = Path(log_dir), today

    def sql(self, name: str, query: str, params: tuple = ()) -> list[dict]:
        """Rows from <name>.db. A missing journal means the bot never ran; other errors propagate."""
        db = self.dir / f"{name}.db"
        if not db.exists():
            return []
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        con.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in con.execute(query, params).fetchall()]
        finally:
            con.close()

    def state(self, filename: str) -> dict:
        path = self.dir / filename
        return json.loads(path.read_text()) if path.exists() else {}


# ── one function per journal shape: (reader, bot label) -> (open, closed) ────

def _spike_fade(r: _Reader, label: str, name: str, lots: int):
    opened, closed = [], []
    for d in r.sql(name, "SELECT * FROM days WHERE entry_ts IS NOT NULL AND (date=? OR status<>'DONE')", (r.today,)):
        slot = d.get("inst") or d.get("slot")
        sym = f"{slot} {d['strike']:.0f} straddle"
        qty = int(d["lot"] * lots)
        if d["status"] != "DONE":
            opened.append((d["date"], _row(label, sym, "SELL", qty, d["entry_bid_sum"], d["entry_ts"], expiry=d.get("expiry"))))
        else:
            closed.append(_row(label, sym, "SELL", qty, d["entry_bid_sum"], d["entry_ts"],
                               exit_=d["exit_ask_sum"], net=d["pnl_quote_net_rs"]))
    return opened, closed


def _scalp(r: _Reader, label: str):
    opened, closed = [], []
    name = "straddle_scalp_live"
    for t in r.sql(name, "SELECT * FROM trades WHERE trade_date=? OR status<>'CLOSED'", (r.today,)):
        sym = f"NIFTY {t['strike']:.0f} straddle"
        if t["status"] != "CLOSED":
            opened.append((t["trade_date"], _row(label, sym, "SELL", t["qty"], None, t["entry_time"],
                                                 mode=_mode(t), expiry=t["expiry"])))
        else:
            closed.append(_row(label, sym, "SELL", t["qty"], None, t["entry_time"], net=t["pnl"], mode=_mode(t)))
    return opened, closed


def _tracks(r: _Reader, label: str, name: str, where: str, lots: int, side: str | None, entry_col: str, exit_col: str):
    """Structure Sell / FVG Reversal: several exit variants per signal; only the headline variant is shown."""
    opened, closed = [], []
    for t in r.sql(name, f"SELECT * FROM tracks WHERE ({where}) AND fill_ts IS NOT NULL "
                         "AND (date=? OR status='OPEN')", (r.today,)):
        row = dict(bot=label, symbol=t["opt_sym"], side=side or "BUY", qty=int(t["lot"] * lots),
                   entry=t[entry_col], since=t["fill_ts"])
        if t["status"] == "OPEN":
            opened.append((t["date"], _row(**row, expiry=t.get("expiry"))))
        elif t["exit_ts"]:
            closed.append(_row(**row, exit_=t[exit_col], net=t["net_rs"]))
    return opened, closed


def _sold_trades(r: _Reader, label: str, name: str):
    """EMA Cross Sell / VWAP RSI Div: one sold option per row; live copy in live_trades + <name>_live.json."""
    opened, closed = [], []
    for t in r.sql(name, "SELECT * FROM trades WHERE fill_ts IS NOT NULL AND (date=? OR exit_ts IS NULL)", (r.today,)):
        row = dict(bot=label, symbol=t["opt_sym"], side="SELL", qty=t["qty"], entry=t["entry_bid"], since=t["fill_ts"])
        if not t["exit_ts"]:
            opened.append((t["date"], _row(**row, expiry=t["expiry"])))
        else:
            closed.append(_row(**row, exit_=t["exit_ask"], net=t["net_rs"]))
    return opened, closed


def _live_copy(r: _Reader, label: str, name: str):
    opened, closed = [], []
    state = r.state(f"{name}_live.json")
    for leg in state.get("legs") or []:
        if leg.get("open_qty"):
            opened.append((state.get("date", ""), _row(label, leg["symbol"], "SELL" if leg["sign"] > 0 else "BUY",
                                                       leg["open_qty"], leg.get("entry_price"), leg.get("entry_ts"),
                                                       mode=LIVE, expiry=leg.get("expiry"))))
    if r.sql(name, "SELECT 1 FROM sqlite_master WHERE name='live_trades'"):
        for t in r.sql(name, "SELECT * FROM live_trades WHERE date=?", (r.today,)):
            closed.append(_row(label, t["symbol"], t["side"], t["qty"], t["entry_price"], t["entry_ts"],
                               exit_=t["exit_price"], net=t["net_pnl"], mode=LIVE))
    return opened, closed


def _time_value(r: _Reader, label: str):
    opened, closed = [], []
    for b in r.sql("time_value_sell_paper", "SELECT * FROM baskets WHERE status<>'SKIPPED' AND (date=? OR status='OPEN')",
                   (r.today,)):
        row = dict(bot=label, symbol=f"NIFTY {b['cohort']} basket ({b['n_sold']} options)", side="SELL",
                   qty=None, entry=None, since=b["entry_ts"])
        if b["status"] == "OPEN":
            opened.append((b["date"], _row(**row, expiry=b["expiry"])))
        else:
            closed.append(_row(**row, net=b["net_rs"]))
    return opened, closed


def _trade_table(r: _Reader, label: str, name: str, *, where_open: str, date_col: str, entry: str, entry_ts: str,
                 exit_: str, exit_ts: str, net: str, side_col: str = "side", fixed_side: str | None = None):
    """Journals with one row per leg in `trades` (or `cycles`)."""
    opened, closed = [], []
    table = "cycles" if name == "banknifty_atm_carry_sell_paper" else "trades"
    for t in r.sql(name, f"SELECT * FROM {table} WHERE {entry} IS NOT NULL AND (({where_open}) "
                         f"OR substr({exit_ts},1,10)=?)", (r.today,)):
        row = dict(bot=label, symbol=t["symbol"], side=fixed_side or t[side_col], qty=t["qty"], entry=t[entry],
                   since=t[entry_ts], mode=_mode(t))
        if t[exit_ts]:
            closed.append(_row(**row, exit_=t[exit_], net=t[net]))
        else:
            opened.append((t[date_col], _row(**row, expiry=t.get("expiry"))))
    return opened, closed


def _iron_fly(r: _Reader, label: str):
    opened, closed = [], []
    for t in r.sql("nifty_iron_fly_positional_tp",
                   "SELECT l.*, t.mode, t.trade_date, t.expiry AS t_expiry, t.entry_time AS t_entry FROM legs l "
                   "JOIN trades t ON t.id=l.trade_id WHERE t.status<>'CLOSED' OR substr(t.exit_time,1,10)=?",
                   (r.today,)):
        row = dict(bot=label, symbol=t["symbol"], side=t["side"], qty=t["qty"], entry=t["entry_price"],
                   since=t["entry_filled_at"] or t["t_entry"], mode=_mode(t))
        if t["closed"]:
            closed.append(_row(**row, exit_=t["exit_price"]))
        else:
            opened.append((t["trade_date"], _row(**row, expiry=t["t_expiry"])))
    return opened, closed


def _strangle(r: _Reader, label: str, variant: str, lots: int):
    opened, closed = [], []
    name = "nifty_open_strangle300_paper"
    day = r.state(f"{name}_state.json").get("day") or {}
    for side, leg in ((day.get("variants") or {}).get(variant) or {}).items():
        if leg.get("open") and day.get("status") == "OPEN":
            e = day["entry"][side]
            opened.append((day["date"], _row(label, day["symbols"][side], "SELL", day["lot"] * lots, e["fill"], e["ts"],
                                             expiry=day.get("expiry"))))
    for t in r.sql(name, "SELECT * FROM trades WHERE bot_name=? AND date=?", (variant, r.today)):
        closed.append(_row(label, t["symbol"], t["side"], t["qty"], t["entry_price"], t["entry_ts"],
                           exit_=t["exit_price"], net=t["net_pnl"]))
    return opened, closed


def _range_lock(r: _Reader, label: str):
    opened, closed = [], []
    name = "nifty_range_lock"
    state = r.state(f"{name}_state.json")
    for leg in (state.get("legs") or {}).values():
        if leg.get("open_qty"):
            opened.append((state.get("date", ""), _row(label, leg["symbol"], "SELL" if leg["sign"] > 0 else "BUY",
                                                       leg["open_qty"], leg.get("entry_price"), leg.get("entry_ts"),
                                                       mode=_mode(state), expiry=state.get("expiry"))))
    for t in r.sql(name, "SELECT * FROM trades WHERE date=?", (r.today,)):
        closed.append(_row(label, t["symbol"], t["side"], t["qty"], t["entry_price"], t["entry_ts"],
                           exit_=t["exit_price"], net=t["net_pnl"], mode=_mode(t)))
    return opened, closed


def _weekly_wing(r: _Reader, label: str):
    opened, closed = [], []
    name = "nifty_straddle_wing_paper"
    for t in r.sql(name, "SELECT t.*, w.expiry AS w_expiry FROM trades t JOIN weeks w USING (week_id) "
                         "WHERE t.exit_time IS NULL OR substr(t.exit_time,1,10)=?", (r.today,)):
        row = dict(bot=label, symbol=t["symbol"], side=t["side"], qty=t["qty"], entry=t["entry_price"],
                   since=t["entry_time"])
        if t["exit_time"]:
            closed.append(_row(**row, exit_=t["exit_price"], net=t["net_pnl"]))
        else:
            opened.append((t["date"], _row(**row, expiry=t["w_expiry"])))
    return opened, closed


def _calendar(r: _Reader, label: str):
    opened, closed = [], []
    for t in r.sql("nifty_triple_calendar_paper",
                   "SELECT * FROM trades WHERE status='OPEN' OR substr(exit_ts,1,10)=?", (r.today,)):
        row = dict(bot=label, symbol=t["symbol"], side=t["side"], qty=t["qty"], entry=t["entry_px"], since=t["entry_ts"])
        if t["status"] == "OPEN":
            opened.append((t["date"], _row(**row, expiry=t["expiry"])))
        else:
            closed.append(_row(**row, exit_=t["exit_px"], net=t["net_pnl"]))
    return opened, closed


def _ict_fvg(r: _Reader, label: str):
    opened, closed = [], []
    for t in r.sql("nifty_ict_fvg_sweep_paper", "SELECT * FROM trades WHERE date=? OR status<>'DONE'", (r.today,)):
        row = dict(bot=label, symbol=t["opt_sym"], side="BUY", qty=t["qty"], entry=t["entry_ask"], since=t["entry_ts"])
        if not t["exit_ts"]:
            opened.append((t["date"], _row(**row, expiry=t["expiry"])))
        else:
            closed.append(_row(**row, exit_=t["exit_bid"], net=t["pnl_quote_net_rs"]))
    return opened, closed


def _put_bwb(r: _Reader, label: str, name: str):
    opened, closed = [], []
    for c in r.sql(name, "SELECT * FROM cycles WHERE status='OPEN' OR substr(exit_ts,1,10)=?", (r.today,)):
        row = dict(bot=label, symbol=f"{c['expiry']} put BWB {c['K1']:.0f}/{c['K2']:.0f}/{c['K3']:.0f}", side="BWB",
                   qty=int(c["units"] * c["lot"]), entry=None, since=c["entry_ts"])
        if c["status"] == "OPEN":
            opened.append((c["entry_day"], _row(**row, expiry=c["expiry"])))
        else:
            closed.append(_row(**row, net=c["net_quote"]))
    return opened, closed


def _merge(*parts):
    return [x for p in parts for x in p[0]], [x for p in parts for x in p[1]]


_TRADES = dict(date_col="date", entry="entry_price", entry_ts="entry_ts", exit_="exit_price", exit_ts="exit_ts",
               net="net_pnl")

# (label, held overnight?, reader). Lot multipliers are the bots' fixed paper N_LOTS.
SOURCES = [
    ("Straddle Spike-Fade", False, lambda r, n: _spike_fade(r, n, "straddle_spike_fade_paper", 10)),
    ("Straddle Scalp (cs_fyers)", False, _scalp),
    ("Structure Sell", False, lambda r, n: _tracks(r, n, "structure_sell_paper", "rr=1.5", 10, "SELL",
                                                   "entry_bid", "exit_ask")),
    ("FVG Reversal", False, lambda r, n: _tracks(r, n, "fvg_reversal_paper", "sl_kind='c3' AND rr=3", 10, "BUY",
                                                 "entry_ask", "exit_bid")),
    ("EMA Cross Sell", False, lambda r, n: _merge(_sold_trades(r, n, "ema_cross_sell_paper"),
                                                  _live_copy(r, n, "ema_cross_sell_paper"))),
    ("VWAP RSI Div Sell", False, lambda r, n: _sold_trades(r, n, "vwap_rsi_div_sell_paper")),
    ("Time-Value Seller", False, _time_value),
    ("Open Estimate Sell", False, lambda r, n: _trade_table(
        r, n, "open_estimate_sell_paper", where_open="status='OPEN'", fixed_side="SELL", **_TRADES)),
    ("Second Swing Sell", False, lambda r, n: _trade_table(
        r, n, "second_swing_sell_paper", where_open="status='OPEN'", fixed_side="SELL", **_TRADES)),
    ("SMC Sweep Sell", False, lambda r, n: _trade_table(
        r, n, "smc_sweep_sell_paper", where_open="status='OPEN'", fixed_side="SELL", **_TRADES)),
    ("Iron Fly Positional TP", True, _iron_fly),
    ("NIFTY BTST Option Buying", True, lambda r, n: _trade_table(
        r, n, "nifty_btst_option_buying", where_open="status<>'CLOSED'", fixed_side="BUY", **_TRADES)),
    ("BANKNIFTY BTST Breakout", True, lambda r, n: _trade_table(
        r, n, "banknifty_btst_breakout", where_open="status<>'CLOSED'", fixed_side="BUY", **_TRADES)),
    ("Expiry Straddle Sell", False, lambda r, n: _merge(_spike_fade(r, n, "expiry_straddle_sell_paper", 10),
                                                        _live_copy(r, n, "expiry_straddle_sell_paper"))),
    ("Straddle + Wing (weekly)", True, _weekly_wing),
    ("Triple Calendar (NIFTY)", True, _calendar),
    ("Open Strangle ±300 · rs20 stop", False, lambda r, n: _strangle(r, n, "nifty_open_strangle300_rs20", 10)),
    ("Open Strangle ±300 · 75% stop", False, lambda r, n: _strangle(r, n, "nifty_open_strangle300_leg75", 10)),
    ("NIFTY Range Lock", False, _range_lock),
    ("BN ATM Carry Sell", True, lambda r, n: _trade_table(
        r, n, "banknifty_atm_carry_sell_paper", where_open="status='OPEN'", date_col="entry_date", entry="entry_px",
        entry_ts="entry_ts", exit_="exit_px", exit_ts="exit_ts", net="net_pnl", fixed_side="SELL")),
    ("Open Pair (cs_fyers)", False, lambda r, n: _trade_table(
        r, n, "sensex_bnf_open_pair_live", where_open="closed=0", date_col="trade_date", entry="entry_price",
        entry_ts="entry_time", exit_="exit_price", exit_ts="exit_time", net="net_pnl")),
    ("NIFTY Expiry Hourly Straddle", False, lambda r, n: _trade_table(
        r, n, "nifty_expiry_hourly_straddle_live", where_open="closed=0", date_col="date", entry="entry_price",
        entry_ts="entry_time", exit_="exit_price", exit_ts="exit_time", net="net_pnl")),
    ("Nifty ICT FVG Sweep", False, _ict_fvg),
    ("Put BWB (NIFTY)", True, lambda r, n: _put_bwb(r, n, "put_bwb_paper")),
    ("Put BWB (BANKNIFTY)", True, lambda r, n: _put_bwb(r, n, "put_bwb_paper_banknifty")),
]


def collect(log_dir: Path, today: str | None = None) -> tuple[list[dict], list[dict], list[str]]:
    today = today or date.today().isoformat()
    reader = _Reader(log_dir, today)
    open_rows, closed_rows, warnings = [], [], []
    for label, overnight, read in SOURCES:
        try:
            opened, closed = read(reader, label)
        except Exception as e:  # noqa: BLE001 — one bad journal must not hide the rest, or be hidden itself
            warnings.append(f"{label}: journal could not be read ({type(e).__name__}: {e})")
            continue
        stale = 0
        for day, row in opened:
            expired = row["_expiry"] and row["_expiry"] < today
            if row["Mode"] == PAPER and (expired or (not overnight and str(day)[:10] != today)):
                stale += 1
            else:  # a LIVE row is never dropped: real money is shown even if the journal looks old
                open_rows.append(row)
        if stale:
            warnings.append(f"{label}: {stale} old row(s) never marked closed in the journal — not shown as open")
        closed_rows += closed
    for row in open_rows + closed_rows:
        row.pop("_expiry", None)
    return open_rows, closed_rows, warnings
