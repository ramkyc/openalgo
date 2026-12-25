# Copied from options_data/research/transaction_costs.py on 2026-12-25 so live bots
# do not depend on the data drive. This copy is the one the bots use.
"""
Indian F&O Transaction Cost Calculator
=======================================
MANDATORY: All backtesting scripts in this project must import and use this
module for cost calculation. Never hardcode cost estimates inline.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SINGLE SOURCE OF TRUTH FOR CHARGES:
  https://fyers.in/charges-list  (and all linked sub-pages)

  Before starting any new research study, verify the rates below
  against this URL. If anything has changed, update this file and
  bump RATES_VERIFIED_DATE. If RATES_VERIFIED_DATE is more than
  90 days old, re-verify before using in a new study.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

RATES_VERIFIED_DATE = "2026-11-04"   (F&O OPTIONS rates re-fitted to the Fyers contract note of 2026-11-03)

Options pricing note: All theoretical option values and Greeks in this
project use the BLACK-76 model (not Black-Scholes). See
backtesting/iron_fly/greeks_engine.py for the authoritative implementation.

Cost components (NSE/BSE F&O options; fitted 2026-11-04 to the Fyers contract note CN_XS56303_GRP1_4111193
of trade date 2026-11-03 — strategy legs recompute to Rs.2,369.9 vs Rs.2,370 allocated from the note):
  STT               : 0.15% on SELL side only (premium turnover; raised from 0.05% in Apr 2026)
  Exchange charges  : NSE = 0.03553%, BSE = 0.0325% of premium turnover (both sides)
  SEBI charges      : ₹10 per crore of turnover = 1e-6 (both sides)
  CM charges        : 0.009% of premium turnover (both sides) — new line on the note; the exact
                      allocation rule is unknown, pro-rata by turnover reproduces the note
  Stamp duty        : 0.003% on BUY side only
  Brokerage         : ₹20/order flat (Fyers flat-fee rate; broker RMS square-off orders were ₹0)
  GST               : 18% on (brokerage + exchange + SEBI + CM charges)
  Pre-2026-11-04 versions used STT 0.05%, exchange 0.053%/0.050%, SEBI 1e-7, no CM line: ~Rs.0.7-0.8k/day
  (30 lots, open_pair) too low, i.e. ~Rs.1.3-1.4k per 10-lot round trip of a 2-leg ATM option trade.
  (This folder is not under git; the old constants are listed in the comment above the rate tables.)

Dynamic slippage (time-of-day, mandatory for all backtests):
  09:15–09:45 IST (open volatility)  : 0.3%
  15:00–15:40 IST (close volatility) : 0.2%  (F&O close is 15:40 from 2026-08-03, CAS)
  All other hours                    : 0.1%
  Use get_slippage_rate(timestamp) to look up the correct rate.

Standard position sizes (project-wide):
  Options trades  : 10 lots per trade (buying or selling)
  Equity trades   : Rs.1,00,000 capital per trade

Usage:
    from live_trading.shared.transaction_costs import (
        compute_round_trip_cost, get_slippage_rate, SLIPPAGE_RATE, EXCHANGE_MAP
    )

    slippage = get_slippage_rate(entry_timestamp)
    cost = compute_round_trip_cost(
        entry_premium=100.0,   # Rs. per unit at entry
        exit_premium=40.0,     # Rs. per unit at exit
        lot_size=75,
        qty=10,                # STANDARD: 10 lots per options trade
        exchange='NSE',        # 'NSE' for NIFTY/BANKNIFTY, 'BSE' for SENSEX
        side='sell',           # 'sell' = sold to open; 'buy' = bought to open
        brokerage_per_order=20,
    )
    pnl_net = pnl_gross - cost
"""

import datetime

RATES_VERIFIED_DATE   = "2026-11-04"
FYERS_CHARGES_URL     = "https://fyers.in/charges-list"

# Standard position sizes (project-wide defaults)
STANDARD_OPTIONS_LOTS    = 10         # lots per options trade
STANDARD_EQUITY_CAPITAL  = 100_000    # Rs. per equity trade

# Default slippage (used as scalar fallback; prefer get_slippage_rate())
SLIPPAGE_RATE = 0.001   # 0.1% — standard-hours default

# ── SLIPPAGE BY TIME-OF-DAY ──────────────────────────────────────────────────

def get_slippage_rate(ts) -> float:
    """
    Return the appropriate slippage rate for a given timestamp.

    Slippage tiers (per Fyers/exchange observed spread data):
      09:15–09:45 IST (open volatility window)  → 0.3%
      15:00–15:40 IST (close volatility window) → 0.2%
      All other hours                           → 0.1%

    Parameters
    ----------
    ts : datetime.datetime | pandas.Timestamp | str (HH:MM or HH:MM:SS)
        The bar timestamp. Only the time component is used.

    Returns
    -------
    float — slippage as a decimal (e.g. 0.003 = 0.3%)
    """
    if hasattr(ts, 'hour'):
        h, m = ts.hour, ts.minute
    else:
        # Accept plain "HH:MM" strings as fallback
        parts = str(ts).split(':')
        h, m = int(parts[0]), int(parts[1])

    minutes_since_midnight = h * 60 + m
    open_start  = 9  * 60 + 15    # 09:15
    open_end    = 9  * 60 + 45    # 09:45
    close_start = 15 * 60 + 0     # 15:00
    close_end   = 15 * 60 + 40    # 15:40 — F&O close since CAS (2026-08-03); no bars after 15:30 exist before it

    if open_start <= minutes_since_midnight < open_end:
        return 0.003    # 0.3%
    elif close_start <= minutes_since_midnight <= close_end:
        return 0.002    # 0.2%
    else:
        return 0.001    # 0.1%


# ── RATE TABLES ───────────────────────────────────────────────────────────────

# Fitted to the Fyers contract note of 2026-11-03 (options). Pre-2026-11-04: STT 0.0005, NSE 0.00053,
# BSE 0.00050, SEBI 1e-7, no CM charges.
STT_RATE          = 0.0015          # 0.15% on sell side
EXCHANGE_RATE     = {'NSE': 0.0003553, 'BSE': 0.000325}
SEBI_RATE         = 0.000001        # ₹10 per crore = 1e-6 of turnover
CM_RATE           = 0.00009         # 0.009% of premium turnover, both sides (options only)
STAMP_RATE        = 0.00003         # 0.003% on buy side
GST_RATE          = 0.18            # 18% on brokerage + exchange + SEBI + CM charges
DEFAULT_BROKERAGE = 20.0            # ₹20 flat per order (discount broker)

# Exchange mapping for convenience
EXCHANGE_MAP = {
    'NIFTY':     'NSE',
    'BANKNIFTY': 'NSE',
    'SENSEX':    'BSE',
    'BANKEX':    'BSE',
}


# ── SINGLE-ORDER COST ─────────────────────────────────────────────────────────

def compute_order_cost(premium, lot_size, qty, side, exchange='NSE',
                       brokerage=DEFAULT_BROKERAGE):
    """
    Cost for a single options order (one buy or one sell).

    Parameters
    ----------
    premium      : float  — option price per unit in ₹
    lot_size     : int    — lot size of the contract
    qty          : int    — number of lots
    side         : str    — 'buy' or 'sell'
    exchange     : str    — 'NSE' or 'BSE'
    brokerage    : float  — flat brokerage per order in ₹

    Returns
    -------
    float — total cost in ₹ for this order
    """
    turnover = float(premium) * int(lot_size) * int(qty)
    exchange  = exchange.upper()

    stt      = STT_RATE * turnover          if side == 'sell' else 0.0
    exc      = EXCHANGE_RATE.get(exchange, EXCHANGE_RATE['NSE']) * turnover
    sebi     = SEBI_RATE * turnover
    stamp    = STAMP_RATE * turnover        if side == 'buy'  else 0.0
    cm       = CM_RATE * turnover
    gst      = GST_RATE * (brokerage + exc + sebi + cm)

    return stt + exc + sebi + cm + stamp + brokerage + gst


# ── ROUND-TRIP COST ───────────────────────────────────────────────────────────

def compute_round_trip_cost(entry_premium, exit_premium, lot_size, qty=1,
                             exchange='NSE', side='sell',
                             brokerage_per_order=DEFAULT_BROKERAGE):
    """
    Total transaction cost for a complete round-trip (open + close).

    For a SELLER  (side='sell'): opens with SELL order, closes with BUY order.
    For a BUYER   (side='buy'):  opens with BUY  order, closes with SELL order.

    Parameters
    ----------
    entry_premium : float — option premium when position is opened
    exit_premium  : float — option premium when position is closed
    lot_size      : int
    qty           : int   — number of lots
    exchange      : str   — 'NSE' or 'BSE'
    side          : str   — 'sell' (sold to open) or 'buy' (bought to open)
    brokerage_per_order : float

    Returns
    -------
    float — total round-trip cost in ₹
    """
    if side == 'sell':
        open_cost  = compute_order_cost(entry_premium, lot_size, qty,
                                        side='sell', exchange=exchange,
                                        brokerage=brokerage_per_order)
        close_cost = compute_order_cost(exit_premium,  lot_size, qty,
                                        side='buy',  exchange=exchange,
                                        brokerage=brokerage_per_order)
    else:
        open_cost  = compute_order_cost(entry_premium, lot_size, qty,
                                        side='buy',  exchange=exchange,
                                        brokerage=brokerage_per_order)
        close_cost = compute_order_cost(exit_premium,  lot_size, qty,
                                        side='sell', exchange=exchange,
                                        brokerage=brokerage_per_order)

    return open_cost + close_cost


# ── CONVENIENCE: PER-STRATEGY COST ───────────────────────────────────────────

def strategy_cost(strategy_name, entry_premium, exit_premium, lot_size,
                  qty=1, index='NIFTY'):
    """
    Compute round-trip cost given a strategy name from the BB MR study.

    strategy_name : 'Buy_ATM' | 'Buy_1OTM' | 'Sell_ATM' | 'Sell_1OTM'
                  | 'ShortStraddle' | 'ShortStrangle' | 'LongStraddle'
    entry_premium : single-leg entry premium (straddle = sum of both legs)
    exit_premium  : single-leg exit premium
    index         : 'NIFTY' | 'BANKNIFTY' | 'SENSEX'
    """
    exchange = EXCHANGE_MAP.get(index.upper(), 'NSE')
    side     = 'buy' if strategy_name.startswith('Buy') or strategy_name == 'LongStraddle' else 'sell'
    n_legs   = 2 if strategy_name in ('ShortStraddle', 'ShortStrangle', 'LongStraddle') else 1
    return n_legs * compute_round_trip_cost(
        entry_premium, exit_premium, lot_size, qty, exchange, side
    )


# ── REFERENCE TABLE ───────────────────────────────────────────────────────────

def print_cost_table():
    """Print a reference cost table for common index options."""
    print("\nTransaction Cost Reference (1 lot, 1 round trip)")
    print("=" * 65)
    print(f"{'Index':<12} {'Premium':>8} {'Lot':>5} {'Turnover':>10} "
          f"{'Buy RT':>9} {'Sell RT':>9}")
    print("-" * 65)
    scenarios = [
        ('NIFTY',     50,   75, 'NSE'),
        ('NIFTY',     100,  75, 'NSE'),
        ('NIFTY',     200,  75, 'NSE'),
        ('BANKNIFTY', 100,  35, 'NSE'),
        ('BANKNIFTY', 200,  35, 'NSE'),
        ('BANKNIFTY', 400,  35, 'NSE'),
        ('SENSEX',    150,  20, 'BSE'),
        ('SENSEX',    300,  20, 'BSE'),
        ('SENSEX',    600,  20, 'BSE'),
    ]
    for idx, prem, ls, exch in scenarios:
        turnover = prem * ls
        buy_rt   = compute_round_trip_cost(prem, prem * 0.4, ls, 1, exch, 'buy')
        sell_rt  = compute_round_trip_cost(prem, prem * 0.4, ls, 1, exch, 'sell')
        print(f"{idx:<12} {prem:>8.0f} {ls:>5} {turnover:>10,.0f} "
              f"{buy_rt:>9.2f} {sell_rt:>9.2f}")
    print()
    print("Note: 'Buy RT' = bought to open, sold to close.")
    print("      'Sell RT' = sold to open, bought to close.")
    print("      Exit premium assumed at 40% of entry for illustration.")
    print()


# ── FUTURES ROUND-TRIP COST ───────────────────────────────────────────────────

# Futures-specific rate table (NSE/BSE F&O futures, as of 2026)
FUT_STT_RATE        = 0.0001     # 0.01% of contract value, SELL side only
FUT_EXCHANGE_RATE   = {'NSE': 0.00002, 'BSE': 0.00002}   # 0.002% both sides
FUT_STAMP_RATE      = 0.00002    # 0.002% of turnover, BUY side only

# Exchange mapping for futures (same underlying → same exchange key)
FUTURES_EXCHANGE_MAP = {
    'NIFTY':     'NSE',
    'BANKNIFTY': 'NSE',
    'SENSEX':    'BSE',
    'BANKEX':    'BSE',
}


def compute_futures_round_trip_cost(
    entry_price: float,
    exit_price: float,
    lot_size: int,
    qty: int = 1,
    exchange: str = 'NSE',
    brokerage_per_order: float = DEFAULT_BROKERAGE,
) -> float:
    """
    Total transaction cost for a complete futures round-trip (open + close).

    Assumes a long trade (buy to open, sell to close). Cost is symmetric for
    short trades since STT applies to the sell side in both cases.

    Parameters
    ----------
    entry_price        : float  — futures price at entry (buy)
    exit_price         : float  — futures price at exit  (sell)
    lot_size           : int    — lot size of the contract
    qty                : int    — number of lots
    exchange           : str    — 'NSE' or 'BSE'
    brokerage_per_order: float  — flat brokerage per order in ₹

    Returns
    -------
    float — total round-trip cost in ₹

    Typical approximate costs (1 lot, 1 round trip, 2026 rates):
        NIFTY   (lot 75, price ~23000) : ~₹290–320
        BANKNIFTY (lot 35, price ~50000): ~₹300–350
        SENSEX  (lot 20, price ~76000) : ~₹270–310
    """
    units    = int(lot_size) * int(qty)
    exchange = exchange.upper()
    exc_rate = FUT_EXCHANGE_RATE.get(exchange, FUT_EXCHANGE_RATE['NSE'])

    # ── Entry order (BUY) ──────────────────────────────────────────────────────
    buy_tv   = float(entry_price) * units
    stt_buy  = 0.0                        # no STT on buy side for futures
    exc_buy  = exc_rate * buy_tv
    sebi_buy = SEBI_RATE * buy_tv
    stmp_buy = FUT_STAMP_RATE * buy_tv    # stamp on buy side only
    gst_buy  = GST_RATE * (brokerage_per_order + exc_buy + sebi_buy)
    buy_cost = stt_buy + exc_buy + sebi_buy + stmp_buy + brokerage_per_order + gst_buy

    # ── Exit order (SELL) ──────────────────────────────────────────────────────
    sell_tv   = float(exit_price) * units
    stt_sell  = FUT_STT_RATE * sell_tv    # 0.01% STT on sell
    exc_sell  = exc_rate * sell_tv
    sebi_sell = SEBI_RATE * sell_tv
    gst_sell  = GST_RATE * (brokerage_per_order + exc_sell + sebi_sell)
    sell_cost = stt_sell + exc_sell + sebi_sell + brokerage_per_order + gst_sell

    return buy_cost + sell_cost


def futures_cost_for_symbol(
    entry_price: float,
    exit_price: float,
    symbol: str,
    qty: int = 1,
) -> float:
    """
    Convenience wrapper: look up lot_size and exchange from symbol name.

    symbol : 'NIFTY' | 'BANKNIFTY' | 'SENSEX'
    """
    LOT_SIZES = {'NIFTY': 75, 'BANKNIFTY': 35, 'SENSEX': 20}
    lot_size = LOT_SIZES.get(symbol.upper(), 75)
    exchange = FUTURES_EXCHANGE_MAP.get(symbol.upper(), 'NSE')
    return compute_futures_round_trip_cost(
        entry_price, exit_price, lot_size, qty, exchange
    )


# ── EQUITY INTRADAY (MIS) ROUND-TRIP COST ────────────────────────────────────
#
# Rates for NSE equity intraday (MIS) trades as of RATES_VERIFIED_DATE.
# Source: https://fyers.in/charges-list
#
#   STT            : 0.025% on SELL side only (intraday equity MIS)
#   Exchange (NSE) : 0.00345% both sides (NSE equity segment)
#   SEBI charges   : ₹10/crore both sides (= 0.00001% of turnover)
#   Stamp duty     : 0.015% on BUY side only
#   Brokerage      : ₹20/order flat × 2 = ₹40 per round trip
#   GST            : 18% on (brokerage + exchange charges + SEBI charges)
#   Slippage       : caller should use get_slippage_rate(timestamp) separately

EQ_STT_RATE_INTRADAY   = 0.00025    # 0.025% sell-side only
EQ_EXCHANGE_RATE_NSE   = 0.0000345  # 0.00345% both sides
EQ_SEBI_RATE           = 0.0000001  # ₹10/crore = 0.00001% of turnover (same as F&O)
EQ_STAMP_RATE          = 0.00015    # 0.015% buy-side only


def compute_equity_round_trip_cost(
    entry_price: float,
    exit_price: float,
    qty: int,
    side: str = 'long',
    brokerage_per_order: float = DEFAULT_BROKERAGE,
) -> float:
    """
    Total transaction cost for an equity intraday (MIS) round-trip on NSE.

    For a LONG  trade: BUY to open, SELL to close.
    For a SHORT trade: SELL to open, BUY to close.
    STT applies to the SELL leg only in both cases.

    Parameters
    ----------
    entry_price        : float — stock price at entry
    exit_price         : float — stock price at exit
    qty                : int   — number of shares
    side               : str  — 'long' or 'short'
    brokerage_per_order: float — flat brokerage per order (default ₹20)

    Returns
    -------
    float — total round-trip cost in ₹

    Typical approximate costs (₹1L capital, standard hours):
        Stock at ₹1000, qty=100 : ~₹65–70 round trip
        Stock at ₹500,  qty=200 : ~₹65–70 round trip
        (brokerage dominates at ₹40; STT/exchange ~₹25–30)
    """
    buy_tv  = float(entry_price) * int(qty)   if side == 'long' else float(exit_price)  * int(qty)
    sell_tv = float(exit_price)  * int(qty)   if side == 'long' else float(entry_price) * int(qty)

    # ── BUY leg ──────────────────────────────────────────────────────────────
    stt_buy   = 0.0                                # no STT on equity MIS buy
    exc_buy   = EQ_EXCHANGE_RATE_NSE * buy_tv
    sebi_buy  = EQ_SEBI_RATE * buy_tv
    stamp_buy = EQ_STAMP_RATE * buy_tv             # 0.015% stamp on buy only
    gst_buy   = GST_RATE * (brokerage_per_order + exc_buy + sebi_buy)
    buy_cost  = stt_buy + exc_buy + sebi_buy + stamp_buy + brokerage_per_order + gst_buy

    # ── SELL leg ─────────────────────────────────────────────────────────────
    stt_sell  = EQ_STT_RATE_INTRADAY * sell_tv     # 0.025% STT on sell
    exc_sell  = EQ_EXCHANGE_RATE_NSE * sell_tv
    sebi_sell = EQ_SEBI_RATE * sell_tv
    gst_sell  = GST_RATE * (brokerage_per_order + exc_sell + sebi_sell)
    sell_cost = stt_sell + exc_sell + sebi_sell + brokerage_per_order + gst_sell

    return buy_cost + sell_cost


# ── EQUITY DELIVERY (CNC, multi-day hold) ROUND-TRIP COST ───────────────────
#
# Rates for NSE equity delivery (CNC) trades, verified 2026-08-09 against
# https://fyers.in/charges-list. Materially different from intraday (MIS)
# equity above — STT is charged on BOTH buy and sell legs at 0.1% each
# (vs. 0.025% sell-side-only for intraday), which is the dominant cost
# driver for any strategy that carries positions overnight/multi-day.
#
#   STT            : 0.1% on BOTH buy and sell value (delivery)
#   Exchange (NSE) : 0.0030699% both sides (delivery cash-segment rate)
#   SEBI charges   : ₹10/crore both sides (= 0.00001% of turnover)
#   Stamp duty     : 0.015% on BUY side only
#   Brokerage      : min(₹20, 0.3% of order value) per executed order
#   GST            : 18% on (brokerage + exchange charges + SEBI charges)
#   Slippage       : caller should use get_slippage_rate(timestamp) separately

EQ_STT_RATE_DELIVERY       = 0.001        # 0.1% — BOTH buy and sell legs
EQ_EXCHANGE_RATE_NSE_DELIV = 0.00030699 / 100.0  # 0.0030699%, both sides
EQ_DELIVERY_BROKERAGE_PCT  = 0.003        # 0.3% of order value


def _delivery_brokerage(order_value: float, flat_cap: float = DEFAULT_BROKERAGE) -> float:
    """min(flat_cap, 0.3% of order value) per executed order, per Fyers delivery pricing."""
    return min(flat_cap, EQ_DELIVERY_BROKERAGE_PCT * order_value)


def compute_equity_delivery_round_trip_cost(
    entry_price: float,
    exit_price: float,
    qty: int,
    side: str = 'long',
    brokerage_cap: float = DEFAULT_BROKERAGE,
) -> float:
    """
    Total transaction cost for an equity DELIVERY (CNC, multi-day) round-trip
    on NSE. Use this instead of compute_equity_round_trip_cost() for any
    strategy that does not force-close positions same-day.

    For a LONG trade: BUY to open, SELL to close. STT applies to BOTH legs
    (unlike intraday, where STT is sell-side only).

    Parameters
    ----------
    entry_price   : float — stock price at entry
    exit_price    : float — stock price at exit
    qty           : int   — number of shares
    side          : str   — 'long' or 'short'
    brokerage_cap : float — flat brokerage cap per order (default ₹20;
                    actual charge is min(cap, 0.3% of order value))

    Returns
    -------
    float — total round-trip cost in ₹
    """
    buy_tv  = float(entry_price) * int(qty)  if side == 'long' else float(exit_price)  * int(qty)
    sell_tv = float(exit_price)  * int(qty)  if side == 'long' else float(entry_price) * int(qty)

    # ── BUY leg ──────────────────────────────────────────────────────────────
    stt_buy    = EQ_STT_RATE_DELIVERY * buy_tv     # 0.1% STT on buy (delivery only)
    exc_buy    = EQ_EXCHANGE_RATE_NSE_DELIV * buy_tv
    sebi_buy   = EQ_SEBI_RATE * buy_tv
    stamp_buy  = EQ_STAMP_RATE * buy_tv            # 0.015% stamp on buy only
    brok_buy   = _delivery_brokerage(buy_tv, brokerage_cap)
    gst_buy    = GST_RATE * (brok_buy + exc_buy + sebi_buy)
    buy_cost   = stt_buy + exc_buy + sebi_buy + stamp_buy + brok_buy + gst_buy

    # ── SELL leg ─────────────────────────────────────────────────────────────
    stt_sell   = EQ_STT_RATE_DELIVERY * sell_tv    # 0.1% STT on sell too
    exc_sell   = EQ_EXCHANGE_RATE_NSE_DELIV * sell_tv
    sebi_sell  = EQ_SEBI_RATE * sell_tv
    brok_sell  = _delivery_brokerage(sell_tv, brokerage_cap)
    gst_sell   = GST_RATE * (brok_sell + exc_sell + sebi_sell)
    sell_cost  = stt_sell + exc_sell + sebi_sell + brok_sell + gst_sell

    return buy_cost + sell_cost


if __name__ == '__main__':
    print_cost_table()

    print("\nFutures Cost Reference (1 lot, 1 round trip)")
    print("=" * 65)
    print(f"{'Symbol':<12} {'Entry':>8} {'Exit':>8} {'Lot':>5} {'Cost (₹)':>10}")
    print("-" * 65)
    fut_scenarios = [
        ('NIFTY',     23000, 23200, 75),
        ('NIFTY',     23000, 22800, 75),
        ('BANKNIFTY', 50000, 50500, 35),
        ('SENSEX',    76000, 76500, 20),
    ]
    for sym, ep, xp, ls in fut_scenarios:
        exch = FUTURES_EXCHANGE_MAP.get(sym, 'NSE')
        cost = compute_futures_round_trip_cost(ep, xp, ls, 1, exch)
        print(f"{sym:<12} {ep:>8,} {xp:>8,} {ls:>5} {cost:>10.2f}")
    print()
