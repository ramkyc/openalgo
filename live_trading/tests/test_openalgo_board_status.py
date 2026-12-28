"""Each OpenAlgo bot's Live Board builder against its real bot class, with no orders and no network."""

from __future__ import annotations

import importlib
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import pytest

from live_trading.shared import bot_status as BS

NOW = datetime(2026, 12, 29, 11, 0)


def _load(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, module: str, cls: str
) -> tuple[ModuleType, ModuleType, Any]:
    monkeypatch.setenv("OPENALGO_API_KEY", "test-key")
    # Under pytest "openalgo" resolves to this repo, not the SDK the bots import; no test may reach a broker anyway.
    monkeypatch.setitem(sys.modules, "openalgo", MagicMock())
    mod = importlib.import_module(f"live_trading.{module}")
    for name in ("STATE_FILE", "DECISION_LOG", "PID_FILE"):
        if hasattr(mod, name):
            monkeypatch.setattr(mod, name, tmp_path / name.lower())
    board = importlib.import_module(f"live_trading.{module.rsplit('.', 1)[0]}.board_status")
    return mod, board, getattr(mod, cls)()


def _one(board: ModuleType, bot: object) -> dict:
    books = board.books(bot, NOW)
    assert len(books) == 1
    assert books[0]["headline"]
    return books[0]


@pytest.mark.parametrize(
    ("module", "cls"),
    [
        ("nifty_gex_ict_v2_bot.nifty_gex_ict_v2_bot", "NiftyGexIctV2Bot"),
        ("bb_mean_reversion_bot.bb_mean_reversion_bot", "BbMeanReversionBot"),
        ("nifty_ma_cross_seller_bot.nifty_ma_cross_seller_bot", "NiftyMaCrossSellerBot"),
        (
            "banknifty_trend_pullback_positional_bot.banknifty_trend_pullback_positional_bot",
            "TrendPullbackPositionalBot",
        ),
        ("nifty_macd_map_bot.nifty_macd_map_bot", "NiftyMacdMapBot"),
    ],
)
def test_fresh_bot_has_a_status_and_publishes_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, module: str, cls: str
) -> None:
    _, board, bot = _load(monkeypatch, tmp_path, module, cls)
    # GEX at 11:00 with no value area loaded cannot trade, and must say so.
    expected = (BS.ATTENTION,) if cls == "NiftyGexIctV2Bot" else (BS.WAITING, BS.NOT_TODAY, BS.DONE)
    assert _one(board, bot)["status"] in expected
    BS.Publisher("probe", tmp_path).publish(lambda: board.books(bot, NOW))
    assert (tmp_path / "probe_status.json").exists()


def test_iron_fly_flat(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _, board, trader = _load(
        monkeypatch, tmp_path, "banknifty_iron_fly_monthly_bot.paper_trader", "PaperTrader"
    )
    assert _one(board, trader)["status"] != BS.IN_TRADE


def test_trend_pullback_open_short(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    mod, board, bot = _load(
        monkeypatch,
        tmp_path,
        "banknifty_trend_pullback_positional_bot.banknifty_trend_pullback_positional_bot",
        "TrendPullbackPositionalBot",
    )
    pos = mod.Position.__new__(mod.Position)
    fields = {
        "direction": "bullish",
        "opt_symbol": "BNF_PE",
        "opt_type": "PE",
        "entry_time": NOW - timedelta(days=1),
        "credit": 200.0,
        "sl_level": 500.0,
        "tgt_level": 100.0,
        "n_lots": 10,
        "quantity": 300,
        "expiry_date": date(2026, 12, 29),
    }
    for name, value in fields.items():
        setattr(pos, name, value)
    bot.position, bot.board_ltp = pos, 150.0
    book = _one(board, bot)
    assert book["status"] == BS.IN_TRADE
    assert book["positions"][0]["carried"] is True
    assert book["positions"][0]["mtm_rs"] == 15000


def test_macd_open_short(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _, board, bot = _load(
        monkeypatch, tmp_path, "nifty_macd_map_bot.nifty_macd_map_bot", "NiftyMacdMapBot"
    )
    bot.active_trades["PE"] = {
        "symbol": "NIFTY_PE",
        "qty": 650,
        "entry_prem": 100.0,
        "sl_prem": 200.0,
        "entry_time": NOW.isoformat(),
    }
    bot.board_ltp["NIFTY_PE"] = 90.0
    book = _one(board, bot)
    assert book["status"] == BS.IN_TRADE
    assert book["positions"][0]["mtm_rs"] == 6500
    assert "CE" in book["headline"]
