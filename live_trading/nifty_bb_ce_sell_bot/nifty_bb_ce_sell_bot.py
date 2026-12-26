"""
NIFTY BB Call Sell — 10-lot paper forward test
==============================================
live_trading/nifty_bb_ce_sell_bot/nifty_bb_ce_sell_bot.py

Study: research/studies/nifty_bb_ob_replay/results_summary.md (2026-12-26).
NOT a validated strategy: this is a forward test of the call side, which the original
bb_deep_study code actually sold. The period after that study has a confidence interval
that includes zero, and the call side lost over Oct-Dec 2026.

Entry : NIFTY 5-min close > BB(30, 3 sigma) upper, bar closing 09:20-10:25, market-hours
        prices only. SELL weekly ATM CE (>= 2 days to expiry, Mondays allowed), premium >= 150.
        One position at a time.
Exit  : premium -30% (TARGET), premium 2x (SL, resting SL-M order), 15:14 (EOD).
Stop  : no new entries once cumulative net reaches -Rs 2,50,000 (Rs 25,000 a lot).
Review: after 30 closed trades.

Orders go through OpenAlgo; paper or live is decided only by OpenAlgo's Analyze toggle.
"""
import asyncio
import csv
import json
import logging
import os
import sqlite3
import sys
from datetime import datetime, time as dt_time, timedelta
from pathlib import Path

import websockets
from dotenv import load_dotenv
from openalgo import api

ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from live_trading.api_utils import get_expiry_dates, get_history, get_option_symbol, is_market_holiday
from live_trading.nifty_bb_ce_sell_bot import signal_logic as sig
from live_trading.shared.atm_resolver import get_option_ltp
from live_trading.shared.decision_logger import DecisionLogger
from live_trading.shared.order_fill import fetch_fill_price
from live_trading.shared.telegram_notifier import send_async
from live_trading.shared.tick_watchdog import TickWatchdog
from live_trading.shared.trade_logger import log_trade_to_db

LOGS_DIR = Path(__file__).parent.parent / "logs"
logger = logging.getLogger(__name__)

API_KEY = os.getenv("OPENALGO_API_KEY")
HOST = os.getenv("HOST_SERVER", "http://127.0.0.1:8080")
WS_URL = os.getenv("WEBSOCKET_URL", "ws://127.0.0.1:8765")

BOT_NAME = "nifty_bb_ce_sell_bot"
STRATEGY_NAME = "NIFTY_BB_CE_SELL"
N_LOTS = 10
DEFAULT_LOT_SIZE = 65
MIN_PREMIUM = 150.0
TARGET_DECAY = 0.30
SL_MULTIPLE = 2.0
EOD_EXIT = dt_time(15, 14)
STOP_LOSS_TOTAL = -250_000.0
REVIEW_TRADES = 30
MAX_SIGNAL_AGE = timedelta(seconds=60)   # a bar closed late (feed gap) is not traded
WARMUP_DAYS = 7

STATE_FILE = LOGS_DIR / "nifty_bb_ce_sell_state.json"
DECISION_LOG = LOGS_DIR / "nifty_bb_ce_sell_decisions.jsonl"
TRADES_CSV = LOGS_DIR / "nifty_bb_ce_sell_paper_trades.csv"
PERF_DB = LOGS_DIR / "performance.db"


def lot_size_of(symbol: str) -> int:
    try:
        from database.token_db import get_symbol_info
        si = get_symbol_info(symbol, "NFO")
        if si and si.lotsize:
            return int(si.lotsize)
    except Exception as e:
        logger.warning(f"Lot size lookup failed: {e}; using {DEFAULT_LOT_SIZE}")
    return DEFAULT_LOT_SIZE


def closed_record() -> tuple[int, float] | None:
    """(closed trades, cumulative net) from the performance database; None if it cannot be read.

    Opened normally, not mode=ro: a read-only open fails on a WAL database with no -shm file."""
    if not PERF_DB.exists():
        return 0, 0.0
    try:
        con = sqlite3.connect(PERF_DB, timeout=5)
        try:
            if not con.execute("select 1 from sqlite_master where name='trades'").fetchone():
                return 0, 0.0
            n, net = con.execute("select count(*), coalesce(sum(net_pnl), 0) from trades "
                                 "where bot_name=?", [BOT_NAME]).fetchone()
        finally:
            con.close()
        return int(n), float(net)
    except Exception as e:
        logger.warning(f"Could not read trade record: {e}")
        return None


class NiftyBBCESellBot:
    def __init__(self):
        self.client = api(api_key=API_KEY, host=HOST)
        self.ws = None
        self.bars = sig.BarBuilder()
        self.nifty_ltp = 0.0
        self.vix_ltp = 0.0
        self.bands: dict | None = None
        self.expiry: str | None = None
        self.trade: dict | None = None
        self.session_ready = False
        self._next_init = datetime.min
        self._lock = asyncio.Lock()          # one entry or exit at a time
        self._dlog = DecisionLogger(DECISION_LOG, bot_logger=logger)
        self._watchdog = TickWatchdog(
            bot_name="NIFTY BB Call Sell Bot",
            tracked_symbols=lambda: ["NIFTY", "INDIAVIX"] + ([self.trade["symbol"]] if self.trade else []),
            market_open=sig.MARKET_OPEN, market_close=EOD_EXIT, bot_logger=logger)
        self._restore()

    # ── state ────────────────────────────────────────────────────────────────
    def _restore(self) -> None:
        try:
            s = json.loads(STATE_FILE.read_text())
            if datetime.fromisoformat(s["last_update"]).date() == datetime.now().date() and s.get("active_trade"):
                self.trade = s["active_trade"]
                logger.info(f"Restored open trade {self.trade['symbol']}")
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"Could not restore state: {e}")

    def _write_state(self) -> None:
        n, net = closed_record() or (None, None)
        STATE_FILE.write_text(json.dumps({
            "strategy": STRATEGY_NAME, "last_update": datetime.now().isoformat(),
            "nifty_ltp": round(self.nifty_ltp, 2), "vix_ltp": round(self.vix_ltp, 2),
            "expiry": self.expiry, "n_lots": N_LOTS, "bars_loaded": len(self.bars.closes),
            "bb_snapshot": {k: round(v, 2) for k, v in (self.bands or {}).items()},
            "closed_trades": n, "cumulative_net": None if net is None else round(net, 2), "stop_at": STOP_LOSS_TOTAL,
            "active_trade": self.trade}, default=str))

    def _skip(self, reason: str, **extra) -> None:
        logger.info(f"Signal skipped: {reason} {extra or ''}")
        self._dlog.log_bar({"event": "skip", "reason": reason, "nifty_ltp": self.nifty_ltp,
                            "bb": self.bands, "expiry": self.expiry, **extra})

    # ── session ──────────────────────────────────────────────────────────────
    async def warmup(self) -> None:
        raw = await asyncio.to_thread(get_history, API_KEY, "NIFTY", "NSE_INDEX", "1m", WARMUP_DAYS)
        rows = [(datetime.fromtimestamp(float(r["timestamp"])), float(r["close"]))
                for r in (raw or []) if r.get("close")]
        self.bars.load(rows, datetime.now())
        self.bands = self.bars.bands()
        if self.bars.closes:
            self.nifty_ltp = self.bars.closes[max(self.bars.closes)]
        logger.info(f"Warm-up: {len(self.bars.closes)} five-minute bars")

    async def open_session(self) -> None:
        if is_market_holiday(API_KEY):
            logger.info("Holiday: no session")
            return
        dates = await asyncio.to_thread(get_expiry_dates, API_KEY, "NIFTY", "NFO", "options")
        self.expiry = sig.pick_expiry(dates or [], datetime.now().date())
        self.session_ready = bool(self.expiry)
        if self.session_ready:
            record = closed_record()
            if record is None:
                await send_async("⚠️ *NIFTY BB Call Sell* — trade record unreadable; no entries until it is.")
                return
            n, net = record
            logger.info(f"Session ready: expiry {self.expiry}; {n} closed trades, net Rs {net:,.0f}")
            await send_async(f"🤖 *NIFTY BB Call Sell (paper) — online*\nExpiry {self.expiry}, {N_LOTS} lots\n"
                             f"Closed trades {n}, net ₹{net:,.0f} (stops at ₹{STOP_LOSS_TOTAL:,.0f})")

    # ── entry ────────────────────────────────────────────────────────────────
    async def enter(self, bar: datetime) -> None:
        async with self._lock:
            if self.trade or datetime.now().time() >= EOD_EXIT:
                return
            if not self.expiry:
                return self._skip("no_expiry")
            record = closed_record()
            if record is None:                  # cannot check the stop rule, so do not trade
                return self._skip("journal_unreadable")
            net = record[1]
            if net <= STOP_LOSS_TOTAL:
                return self._skip("stop_rule", cumulative_net=net)
            symbol = await asyncio.to_thread(get_option_symbol, API_KEY, "NIFTY", "NFO", self.expiry, "CE", "ATM")
            if not symbol:
                return self._skip("no_symbol")
            quote = await asyncio.to_thread(get_option_ltp, symbol, "NFO", API_KEY)
            if quote <= 0:
                return self._skip("no_option_price", symbol=symbol)
            if quote < MIN_PREMIUM:
                return self._skip("premium_floor", symbol=symbol, premium=quote)

            lot = lot_size_of(symbol)
            qty = N_LOTS * lot
            try:
                res = self.client.placeorder(strategy=STRATEGY_NAME, symbol=symbol, action="SELL",
                                             exchange="NFO", price_type="MARKET", product="MIS", quantity=str(qty))
            except Exception as e:
                return self._skip("order_error", symbol=symbol, error=str(e))
            if not isinstance(res, dict) or res.get("status") != "success":
                return self._skip("order_rejected", symbol=symbol, response=str(res))

            fill = fetch_fill_price(res.get("orderid"), STRATEGY_NAME) or quote
            now = datetime.now()
            expiry_day = datetime.strptime(self.expiry, "%d%b%y").date()
            self.trade = {
                "symbol": symbol, "qty": qty, "lot_size": lot, "entry": fill,
                "target": round(fill * (1 - TARGET_DECAY), 2), "stop": round(fill * SL_MULTIPLE, 2),
                "order_id": str(res.get("orderid", "")), "entry_time": now.isoformat(), "sl_order_id": None,
                "context": {
                    "signal_bar": bar.isoformat(), "signal_premium": quote,
                    "entry_slippage": round(quote - fill, 2),          # positive = sold below the signal price
                    "spot": round(self.nifty_ltp, 2), "bb_close": round(self.bands["close"], 2),
                    "bb_upper": round(self.bands["upper"], 2), "bb_std": round(self.bands["std"], 2),
                    "above_band_pts": round(self.bands["close"] - self.bands["upper"], 2),
                    "strike": int(symbol[-7:-2]), "expiry": self.expiry,
                    "dte": (expiry_day - now.date()).days, "weekday": now.strftime("%a"),
                    "vix": round(self.vix_ltp, 2), "lots": N_LOTS}}
            await self._place_stop()
            self._write_state()
            await self._subscribe(symbol, "NFO")
            logger.info(f"SOLD {symbol} x{qty} @ {fill}  target {self.trade['target']}  stop {self.trade['stop']}")
            await send_async(f"📉 *NIFTY BB Call Sell (paper) — ENTRY*\n`{symbol}` x{qty} @ ₹{fill:.2f}\n"
                             f"Target ₹{self.trade['target']:.2f}  Stop ₹{self.trade['stop']:.2f}")

    async def _place_stop(self) -> None:
        t = self.trade
        try:
            r = self.client.placeorder(strategy=STRATEGY_NAME, symbol=t["symbol"], action="BUY", exchange="NFO",
                                       price_type="SL-M", trigger_price=str(t["stop"]), product="MIS",
                                       quantity=str(t["qty"]))
        except Exception as e:
            r = {"error": str(e)}
        if isinstance(r, dict) and r.get("status") == "success":
            t["sl_order_id"] = str(r.get("orderid", ""))
        else:
            logger.error(f"SL-M order failed ({r}); watching the stop in the bot instead")
            await send_async("⚠️ *NIFTY BB Call Sell* — stop order failed; the bot is watching the stop itself.")

    # ── exit ─────────────────────────────────────────────────────────────────
    def _stop_fill(self) -> float | None:
        """Fill price of the resting stop order if it has executed."""
        oid = self.trade and self.trade.get("sl_order_id")
        if not oid:
            return None
        try:
            ob = self.client.orderbook()
            data = ob.get("data") or {}
            for o in (data.get("orders", []) if isinstance(data, dict) else data):
                if str(o.get("orderid")) == oid and str(o.get("order_status", "")).lower() == "complete":
                    return float(o.get("average_price") or o.get("price") or self.trade["stop"])
        except Exception as e:
            logger.warning(f"Orderbook check failed: {e}")
        return None

    async def check_stop(self) -> None:
        async with self._lock:
            px = await asyncio.to_thread(self._stop_fill)
            if px is not None:
                self._record(px, "SL", self.trade["stop"])

    async def close(self, price: float, reason: str) -> None:
        async with self._lock:
            if not self.trade:
                return
            filled = await asyncio.to_thread(self._stop_fill)
            if filled is not None:                     # the stop got there first
                return self._record(filled, "SL", self.trade["stop"])
            t = self.trade
            if t.get("sl_order_id"):
                try:
                    self.client.cancelorder(order_id=t["sl_order_id"], strategy=STRATEGY_NAME)
                    t["sl_order_id"] = None
                except Exception as e:
                    logger.warning(f"Stop cancel failed: {e}")
            try:
                res = self.client.placeorder(strategy=STRATEGY_NAME, symbol=t["symbol"], action="BUY",
                                             exchange="NFO", price_type="MARKET", product="MIS",
                                             quantity=str(t["qty"]))
            except Exception as e:
                res = {"status": "error", "message": str(e)}
            ok = isinstance(res, dict) and res.get("status") == "success"
            if not ok and reason != "EOD":
                logger.error(f"Exit order failed, will retry: {res}")
                if not t.get("sl_order_id"):
                    await self._place_stop()
                return
            if not ok:     # EOD only: the sandbox may already have squared the position off
                await send_async(f"⚠️ *NIFTY BB Call Sell* — EOD exit order failed; check `{t['symbol']}` is flat.")
            fill = (fetch_fill_price(res.get("orderid"), STRATEGY_NAME) if ok else None) or price
            self._record(fill, reason, price)

    def _record(self, exit_px: float, reason: str, intended: float) -> None:
        t, self.trade = self.trade, None
        gross = round((t["entry"] - exit_px) * t["qty"], 2)
        ctx = {**t["context"], "exit_signal_price": intended,
               "exit_slippage": round(exit_px - intended, 2)}          # positive = bought back higher
        now = datetime.now()
        log_trade_to_db(
            bot_name=BOT_NAME, instrument="NIFTY", option_symbol=t["symbol"], option_type="CE",
            entry_time=t["entry_time"], exit_time=now, entry_premium=t["entry"], exit_premium=exit_px,
            exit_reason=reason, quantity=t["qty"], lots=N_LOTS, lot_size=t["lot_size"], gross_pnl=gross,
            order_id=t["order_id"], notes=json.dumps(ctx))
        new = not TRADES_CSV.exists()
        with TRADES_CSV.open("a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["entry_time", "exit_time", "symbol", "qty", "entry", "exit", "exit_reason",
                            "gross", "context"])
            w.writerow([t["entry_time"], now.isoformat(), t["symbol"], t["qty"], t["entry"], exit_px,
                        reason, gross, json.dumps(ctx)])
        self._write_state()
        logger.info(f"CLOSED {t['symbol']} @ {exit_px}  {reason}  gross Rs {gross:,.0f}")
        n, net = closed_record() or (0, 0.0)
        note = ""
        if net <= STOP_LOSS_TOTAL:
            note = f"\n🛑 Stop rule reached (₹{net:,.0f}). No new entries."
        elif n == REVIEW_TRADES:
            note = f"\n📋 {n} trades closed: review due."
        msg = (f"{'🟢' if gross > 0 else '🔴'} *NIFTY BB Call Sell (paper) — EXIT {reason}*\n"
               f"`{t['symbol']}` ₹{t['entry']:.2f} → ₹{exit_px:.2f}\nGross ₹{gross:,.0f} ({N_LOTS} lots){note}")
        try:
            asyncio.get_running_loop().create_task(send_async(msg))
        except RuntimeError:
            pass

    # ── ticks ────────────────────────────────────────────────────────────────
    async def on_index(self, price: float, ts: datetime) -> None:
        now = datetime.now()
        if abs(now - ts) > timedelta(minutes=2):
            ts = now
        self.nifty_ltp = price
        if not sig.in_session(now):
            return                                    # pre-open prints never reach the bands
        if not self.session_ready and now >= self._next_init:
            self._next_init = now + timedelta(seconds=120)
            await self.open_session()
        bar = self.bars.tick(price, ts)
        if bar is None:
            return
        self.bands = self.bars.bands()
        window = bar.date() == now.date() and sig.in_entry_window(bar)
        fired = sig.is_signal(self.bands)
        self._dlog.log_bar({"bar": bar.isoformat(), "in_window": window, "signal": fired, "bb": self.bands,
                            "nifty_ltp": price, "vix_ltp": self.vix_ltp, "expiry": self.expiry,
                            "active_trade": self.trade["symbol"] if self.trade else None})
        if window and fired and self.session_ready and not self.trade:
            if now - (bar + sig.BAR) > MAX_SIGNAL_AGE:
                return self._skip("late_bar", bar=bar.isoformat())
            await self.enter(bar)

    async def on_option(self, price: float) -> None:
        t = self.trade
        if not t or price <= 0:
            return
        if price <= t["target"]:
            await self.close(price, "TARGET")
        elif not t.get("sl_order_id") and price >= t["stop"]:
            await self.close(price, "SL")

    async def eod(self) -> None:
        if self.trade:
            px = await asyncio.to_thread(get_option_ltp, self.trade["symbol"], "NFO", API_KEY)
            await self.close(px if px > 0 else self.trade["entry"], "EOD")

    async def _timer(self) -> None:
        """Stop-order check, state heartbeat and the 15:14 exit, independent of ticks."""
        while True:
            try:
                if self.trade:
                    if datetime.now().time() >= EOD_EXIT:
                        await self.eod()
                    else:
                        await self.check_stop()
                self._write_state()
            except Exception as e:
                logger.warning(f"Timer error: {e}")
            await asyncio.sleep(2)

    async def _subscribe(self, symbol: str, exchange: str) -> None:
        if self.ws:
            try:
                await self.ws.send(json.dumps({"action": "subscribe", "symbol": symbol,
                                               "exchange": exchange, "mode": 2}))
            except Exception as e:
                logger.warning(f"Subscribe failed for {symbol}: {e}")

    async def run(self) -> None:
        await self.warmup()
        if sig.in_session(datetime.now()):
            await self.open_session()
        asyncio.create_task(self._timer())
        asyncio.create_task(self._watchdog.watch_loop())
        delay = 5
        while datetime.now().time() < EOD_EXIT:
            try:
                async with websockets.connect(WS_URL, ping_interval=30, ping_timeout=60) as ws:
                    self.ws = ws
                    await ws.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))
                    await self._subscribe("NIFTY", "NSE_INDEX")
                    await self._subscribe("INDIAVIX", "NSE_INDEX")
                    if self.trade:
                        await self._subscribe(self.trade["symbol"], "NFO")
                    delay = 5
                    async for raw in ws:
                        if datetime.now().time() >= EOD_EXIT:
                            break
                        msg = json.loads(raw)
                        if msg.get("type") != "market_data":
                            continue
                        symbol, data = msg.get("symbol", ""), msg.get("data", {})
                        price = float(data.get("ltp", 0) or data.get("lp", 0))
                        if price <= 0:
                            continue
                        self._watchdog.on_tick(symbol)
                        ts = datetime.fromtimestamp(float(data["t"])) if data.get("t") else datetime.now()
                        if symbol in ("NIFTY", "NSE_INDEX:NIFTY"):
                            await self.on_index(price, ts)
                        elif symbol in ("INDIAVIX", "NSE_INDEX:INDIAVIX"):
                            self.vix_ltp = price
                        elif self.trade and symbol == self.trade["symbol"]:
                            await self.on_option(price)
            except Exception as e:
                logger.warning(f"WebSocket error: {e}; reconnecting in {delay}s")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
        await self.eod()
        logger.info("15:14 reached: session over")


def main() -> None:
    LOGS_DIR.mkdir(exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s",
                        handlers=[logging.FileHandler(LOGS_DIR / "nifty_bb_ce_sell_bot.log"),
                                  logging.StreamHandler()])
    if not API_KEY:
        sys.exit("OPENALGO_API_KEY not found")
    try:
        asyncio.run(NiftyBBCESellBot().run())
    except KeyboardInterrupt:
        logger.info("Stopped")


if __name__ == "__main__":
    main()
