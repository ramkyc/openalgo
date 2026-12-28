import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import csf_snapshot as C  # noqa: E402

TODAY = "2026-12-28"
EMA = "date,opt_sym,expiry,qty,fill_ts,entry_bid,exit_ts,exit_ask,net_rs"


def _db(path, table, cols, rows):
    con = sqlite3.connect(path)
    con.execute(f"CREATE TABLE IF NOT EXISTS {table} ({cols})")
    with con:
        con.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(cols.split(',')))})", rows)
    con.close()


def _ema(tmp_path, rows):
    _db(tmp_path / "ema_cross_sell_paper.db", "trades", EMA, rows)


def test_open_and_closed_paper(tmp_path):
    _ema(tmp_path, [
        (TODAY, "OPEN_PE", "2026-12-29", 650, f"{TODAY}T10:24:04", 56.0, None, None, None),
        (TODAY, "DONE_CE", "2026-12-29", 650, f"{TODAY}T09:30:00", 40.0, f"{TODAY}T09:50:00", 30.0, 6000.0),
        ("2026-12-24", "OLD", "2026-12-29", 650, "2026-12-24T09:30:00", 40.0, "2026-12-24T10:00:00", 30.0, 1.0),
    ])
    opened, closed, warnings = C.collect(tmp_path, TODAY)
    assert [(r["Symbol"], r["Mode"]) for r in opened] == [("OPEN_PE", "PAPER")]
    assert [(r["Symbol"], r["Net ₹"]) for r in closed] == [("DONE_CE", 6000.0)]
    assert warnings == []


def test_stale_open_row_is_a_warning_not_a_position(tmp_path):
    _ema(tmp_path, [("2026-12-01", "STALE", "2026-12-29", 650, "2026-12-01T10:00:00", 5.0, None, None, None)])
    opened, _, warnings = C.collect(tmp_path, TODAY)
    assert opened == []
    assert len(warnings) == 1 and "never marked closed" in warnings[0]


def test_live_copy_open_and_closed_are_live(tmp_path):
    (tmp_path / "ema_cross_sell_paper_live.json").write_text(json.dumps({"date": TODAY, "legs": [
        {"symbol": "LIVE_PE", "sign": 1, "open_qty": 65, "entry_price": 50.0, "entry_ts": f"{TODAY}T10:00:00",
         "expiry": "2026-12-29"}]}))
    _db(tmp_path / "ema_cross_sell_paper.db", "live_trades",
        "date,symbol,side,qty,entry_price,entry_ts,exit_price,net_pnl",
        [(TODAY, "LIVE_CE", "SELL", 65, 40.0, f"{TODAY}T09:30:00", 30.0, 600.0)])
    _ema(tmp_path, [(TODAY, "PAPER_PE", "2026-12-29", 650, f"{TODAY}T10:24:04", 56.0, None, None, None)])
    opened, closed, _ = C.collect(tmp_path, TODAY)
    assert {(r["Symbol"], r["Mode"]) for r in opened} == {("LIVE_PE", "LIVE"), ("PAPER_PE", "PAPER")}
    assert [(r["Symbol"], r["Mode"]) for r in closed] == [("LIVE_CE", "LIVE")]


def test_mode_column_and_paper_flag(tmp_path):
    cols = "date,symbol,expiry,side,qty,entry_price,entry_ts,exit_price,exit_ts,net_pnl,status,paper"
    _db(tmp_path / "nifty_btst_option_buying.db", "trades", cols, [
        (TODAY, "REAL", "2026-12-29", "CE", 65, 10.0, f"{TODAY}T10:00:00", None, None, None, "OPEN", 0),
        (TODAY, "PRACTICE", "2026-12-29", "CE", 65, 10.0, f"{TODAY}T10:00:00", None, None, None, "OPEN", 1)])
    opened, _, _ = C.collect(tmp_path, TODAY)
    assert {(r["Symbol"], r["Mode"], r["Side"]) for r in opened} == {("REAL", "LIVE", "BUY"), ("PRACTICE", "PAPER", "BUY")}


def test_live_row_is_never_hidden_as_stale(tmp_path):
    cols = "date,symbol,expiry,side,qty,entry_price,entry_time,exit_price,exit_time,net_pnl,closed,mode"
    _db(tmp_path / "nifty_expiry_hourly_straddle_live.db", "trades", cols,
        [("2026-12-01", "STUCK", "2026-12-01", "SELL", 65, 10.0, "2026-12-01T10:00:00", None, None, None, 0, "LIVE")])
    opened, _, _ = C.collect(tmp_path, TODAY)
    assert [(r["Symbol"], r["Mode"]) for r in opened] == [("STUCK", "LIVE")]


def test_only_headline_variant(tmp_path):
    cols = "date,rr,opt_sym,expiry,lot,fill_ts,entry_bid,exit_ts,exit_ask,net_rs,status"
    _db(tmp_path / "structure_sell_paper.db", "tracks", cols, [
        (TODAY, rr, "X", "2026-12-29", 65, f"{TODAY}T10:00:00", 10.0, None, None, None, "OPEN") for rr in (1.5, 2.0, 3.0)])
    opened, _, _ = C.collect(tmp_path, TODAY)
    assert len(opened) == 1 and opened[0]["Qty"] == 650


def test_unreadable_journal_is_reported(tmp_path):
    (tmp_path / "ema_cross_sell_paper.db").write_text("not a database")
    _, _, warnings = C.collect(tmp_path, TODAY)
    assert any("EMA Cross Sell: journal could not be read" in w for w in warnings)


def test_no_journals_is_empty(tmp_path):
    assert C.collect(tmp_path, TODAY) == ([], [], [])
