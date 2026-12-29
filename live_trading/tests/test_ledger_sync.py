"""Ledger vs broker drift: splits/bonuses are told apart from real mismatches."""

import sqlite3
from pathlib import Path

import pytest

from live_trading.shared import ledger_sync

SNAP = "2026-12-29T03:55:07Z"


def _ledger(tmp_path: Path, rows: list[tuple[str, int, float]]) -> Path:
    path = tmp_path / "ledger.db"
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute(
        "CREATE TABLE positions (id INTEGER PRIMARY KEY, symbol TEXT, status TEXT, qty INTEGER, entry_price REAL)"
    )
    con.executemany(
        "INSERT INTO positions (symbol, status, qty, entry_price) VALUES (?, 'open', ?, ?)", rows
    )
    con.commit()
    con.close()
    return path


def _broker(tmp_path: Path, rows: list[tuple[str, int, float]]) -> Path:
    path = tmp_path / "portfolio.db"
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE holdings (snap_ts TEXT, broker TEXT, norm_symbol TEXT, kind TEXT, qty REAL, avg_cost REAL)"
    )
    con.executemany(f"INSERT INTO holdings VALUES ('{SNAP}', 'dhan', ?, 'equity', ?, ?)", rows)
    con.commit()
    con.close()
    return path


def _open_rows(db: Path) -> list[tuple]:
    con = sqlite3.connect(db)
    rows = con.execute("SELECT symbol, qty, entry_price FROM positions ORDER BY id").fetchall()
    con.close()
    return rows


def test_same_cost_with_more_shares_is_a_split(tmp_path: Path) -> None:
    db = _ledger(tmp_path, [("BOSCHLTD", 1, 46420.0), ("TITAN", 12, 5079.5)])
    held = _broker(tmp_path, [("BOSCHLTD", 20, 2321.0), ("TITAN", 10, 5079.5)])
    r = ledger_sync.check_drift("dhan", db, held)
    assert r["diffs"] == [("BOSCHLTD", 1, 20), ("TITAN", 12, 10)]
    assert [(x["symbol"], x["new_qty"], x["new_price"]) for x in r["splits"]] == [
        ("BOSCHLTD", 20, 2321.0)
    ]


def test_apply_split_keeps_total_cost_and_records_it(tmp_path: Path) -> None:
    db = _ledger(tmp_path, [("BOSCHLTD", 1, 46420.0)])
    held = _broker(tmp_path, [("BOSCHLTD", 20, 2321.0)])
    ledger_sync.apply_split("dhan", "BOSCHLTD", db, held)
    assert _open_rows(db) == [("BOSCHLTD", 20, 2321.0)]
    assert ledger_sync.check_drift("dhan", db, held)["ok"]
    con = sqlite3.connect(db)
    assert con.execute(
        "SELECT symbol, old_qty, new_qty, snapshot FROM corporate_actions"
    ).fetchall() == [("BOSCHLTD", 1, 20, SNAP)]
    con.close()


def test_a_real_quantity_mismatch_is_never_restated(tmp_path: Path) -> None:
    db = _ledger(tmp_path, [("TITAN", 12, 5079.5)])
    held = _broker(tmp_path, [("TITAN", 24, 5079.5)])  # bought more: cost doubled too
    with pytest.raises(ValueError, match="no split"):
        ledger_sync.apply_split("dhan", "TITAN", db, held)
    assert _open_rows(db) == [("TITAN", 12, 5079.5)]


def test_two_open_rows_scale_together_or_not_at_all(tmp_path: Path) -> None:
    db = _ledger(tmp_path, [("ABC", 1, 100.0), ("ABC", 1, 100.0)])
    held = _broker(tmp_path, [("ABC", 3, 200.0 / 3)])  # 3-for-2: one share cannot become 1.5
    with pytest.raises(ValueError, match="whole number"):
        ledger_sync.apply_split("dhan", "ABC", db, held)
    assert _open_rows(db) == [("ABC", 1, 100.0), ("ABC", 1, 100.0)]
