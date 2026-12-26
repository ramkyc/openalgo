"""Run: .venv/bin/python -m unittest live_trading.nifty_bb_ce_sell_bot.test_bot
Fake broker, temporary databases and logs; nothing real is read or written."""
import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path

TMP = Path(tempfile.mkdtemp())
os.environ["PAPER_TRADES_DB"] = str(TMP / "paper_trades.db")
os.environ["PERFORMANCE_DB"] = str(TMP / "performance.db")

from live_trading.nifty_bb_ce_sell_bot import nifty_bb_ce_sell_bot as bot  # noqa: E402
from live_trading.nifty_bb_ce_sell_bot import signal_logic as sig  # noqa: E402
from live_trading.shared import performance_db, trade_logger  # noqa: E402

trade_logger._DB_PATH = TMP / "paper_trades.db"
performance_db._DB_PATH = TMP / "performance.db"


class FakeClient:
    def __init__(self):
        self.orders, self.book = [], []

    def placeorder(self, **kw):
        self.orders.append(kw)
        return {"status": "success", "orderid": str(len(self.orders))}

    def cancelorder(self, **kw):
        self.orders.append({"action": "CANCEL", **kw})

    def orderbook(self):
        return {"status": "success", "data": {"orders": self.book}}


async def _quiet(*a, **k):
    return True


class Signals(unittest.TestCase):
    def day(self, h, m, d=28):
        return datetime(2026, 12, d, h, m)

    def test_pre_open_prices_are_ignored(self):
        b = sig.BarBuilder()
        self.assertIsNone(b.tick(26150, self.day(9, 7)))
        self.assertEqual(b.closes, {})
        b.load([(self.day(9, 0), 1.0), (self.day(9, 15), 2.0)], self.day(9, 30))
        self.assertEqual(list(b.closes), [self.day(9, 15)])

    def test_bar_completes_on_next_tick_and_unfinished_history_is_dropped(self):
        b = sig.BarBuilder()
        b.load([(self.day(9, 16), 5.0)], self.day(9, 18))
        self.assertEqual(b.closes, {})
        b.tick(10, self.day(9, 16))
        b.tick(11, self.day(9, 19))
        self.assertEqual(b.tick(12, self.day(9, 20)), self.day(9, 15))
        self.assertEqual(b.closes[self.day(9, 15)], 11)

    def test_band_break(self):
        b = sig.BarBuilder()
        b.closes = {self.day(9, 15) + timedelta(minutes=5 * i): 100.0 + i % 2 for i in range(29)}
        b.closes[self.day(14, 0)] = 130.0
        self.assertTrue(sig.is_signal(b.bands()))
        b.closes[self.day(14, 0)] = 101.0
        self.assertFalse(sig.is_signal(b.bands()))

    def test_window(self):
        self.assertTrue(sig.in_entry_window(self.day(9, 15)))
        self.assertTrue(sig.in_entry_window(self.day(10, 20)))
        self.assertFalse(sig.in_entry_window(self.day(10, 25)))

    def test_monday_takes_next_tuesday(self):
        self.assertEqual(sig.pick_expiry(["29DEC26", "05JAN27"], date(2026, 12, 28)), "05JAN27")
        self.assertEqual(sig.pick_expiry(["29DEC26", "05JAN27"], date(2026, 12, 27)), "29DEC26")


class Trading(unittest.TestCase):
    def setUp(self):
        for f in TMP.iterdir():
            f.unlink()
        bot.STATE_FILE, bot.DECISION_LOG = TMP / "state.json", TMP / "decisions.jsonl"
        bot.TRADES_CSV, bot.PERF_DB = TMP / "trades.csv", TMP / "performance.db"
        bot.send_async = _quiet
        bot.get_option_symbol = lambda *a: "NIFTY05JAN2726000CE"
        bot.get_option_ltp = lambda *a: 200.0
        bot.fetch_fill_price = lambda *a: None
        bot.lot_size_of = lambda s: 65
        bot.EOD_EXIT = datetime.max.time()          # so the tests pass at any hour
        self.b = bot.NiftyBBCESellBot()
        self.b.client = FakeClient()
        self.b.expiry, self.b.nifty_ltp, self.b.vix_ltp = "05JAN27", 26000.0, 12.5
        self.b.bands = {"close": 26000.0, "upper": 25990.0, "std": 10.0}

    def run_(self, coro):
        return asyncio.run(coro)

    def rows(self):
        con = sqlite3.connect(TMP / "performance.db")
        con.row_factory = sqlite3.Row
        out = [dict(r) for r in con.execute("select * from trades")]
        con.close()
        return out

    def enter(self):
        self.run_(self.b.enter(datetime.now() - timedelta(minutes=5)))

    def test_entry_sells_ten_lots_of_call_with_stop(self):
        self.enter()
        sell, stop = self.b.client.orders
        self.assertEqual((sell["action"], sell["quantity"], sell["symbol"][-2:]), ("SELL", "650", "CE"))
        self.assertEqual((stop["price_type"], stop["trigger_price"]), ("SL-M", "400.0"))
        self.assertEqual(self.b.trade["target"], 140.0)
        self.assertEqual(json.loads(bot.STATE_FILE.read_text())["active_trade"]["qty"], 650)

    def test_target_exit_is_journalled_with_context(self):
        self.enter()
        self.run_(self.b.on_option(139.0))
        self.assertIsNone(self.b.trade)
        r, = self.rows()
        self.assertEqual((r["bot_name"], r["exit_reason"], r["lots"], r["quantity"]),
                         (bot.BOT_NAME, "TARGET", 10, 650))
        self.assertAlmostEqual(r["gross_pnl"], (200 - 139) * 650)
        self.assertLess(r["net_pnl"], r["gross_pnl"])
        ctx = json.loads(r["notes"])
        for k in ("signal_premium", "entry_slippage", "exit_slippage", "bb_upper", "dte", "vix", "weekday"):
            self.assertIn(k, ctx)
        self.assertEqual(bot.closed_record()[0], 1)

    def test_filled_stop_order_is_recorded_once(self):
        self.enter()
        self.b.client.book = [{"orderid": "2", "order_status": "complete", "average_price": 401.0}]
        self.run_(self.b.check_stop())
        self.run_(self.b.check_stop())
        r, = self.rows()
        self.assertEqual((r["exit_reason"], r["exit_price"]), ("SL", 401.0))
        self.assertEqual(len(self.b.client.orders), 2)     # no second buy-back

    def test_eod_cancels_stop_then_buys_back(self):
        self.enter()
        self.run_(self.b.eod())
        self.assertEqual([o["action"] for o in self.b.client.orders], ["SELL", "BUY", "CANCEL", "BUY"])
        self.assertEqual(self.rows()[0]["exit_reason"], "EOD")

    def skips(self):
        return [json.loads(x)["reason"] for x in bot.DECISION_LOG.read_text().splitlines()]

    def test_premium_floor_is_recorded(self):
        bot.get_option_ltp = lambda *a: 149.0
        self.enter()
        self.assertEqual((self.b.client.orders, self.skips()), ([], ["premium_floor"]))

    def test_stop_rule_blocks_new_entries(self):
        trade_logger.log_trade_to_db(bot.BOT_NAME, "NIFTY", "X", "CE", datetime.now(), datetime.now(),
                                     200, 600, "SL", 650, 10, 65, -260000.0)
        self.enter()
        self.assertEqual((self.b.client.orders, self.skips()), ([], ["stop_rule"]))

    def test_unreadable_journal_blocks_entries(self):
        bot.PERF_DB.write_bytes(b"not a database")
        self.enter()
        self.assertEqual((self.b.client.orders, self.skips()), ([], ["journal_unreadable"]))


if __name__ == "__main__":
    unittest.main()
