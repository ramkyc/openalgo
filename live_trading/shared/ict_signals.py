"""ICT confirmation signals used by nifty_gex_ict_v2_bot (pandas/numpy only).

Copied verbatim on 2026-12-25 from options_data/research: htf_po3_study/signal_engine.py,
gex_ict_confluence_study/ict_signals.py and gex_ict_v2_study/ict_signals.py, so the
live bot does not depend on the data drive.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def resample_ohlcv(df: pd.DataFrame, tf_minutes: int) -> pd.DataFrame:
    """Resample 1-min OHLCV to tf_minutes bars (label=left, closed=left)."""
    return (
        df.resample(f'{tf_minutes}min', label='left', closed='left')
        .agg(
            open=('open', 'first'),
            high=('high', 'max'),
            low=('low', 'min'),
            close=('close', 'last'),
            volume=('volume', 'sum'),
        )
        .dropna(subset=['open'])
    )


def compute_fvgs(df_tf: pd.DataFrame, min_size: float = 0.0) -> list[dict]:
    """
    Identify all Fair Value Gaps in a resampled bar DataFrame.

    Bullish FVG  (gap up)  : bar[i-2].high < bar[i].low
                              zone = bottom=bar[i-2].high, top=bar[i].low
    Bearish FVG  (gap down): bar[i-2].low  > bar[i].high
                              zone = bottom=bar[i].high,   top=bar[i-2].low

    Returns list of dicts:
        direction, top, bottom, formed_at (timestamp of bar[i]), size
    """
    highs     = df_tf['high'].values
    lows      = df_tf['low'].values
    idx       = df_tf.index
    fvgs: list[dict] = []

    for i in range(2, len(df_tf)):
        # ── Bullish FVG ──
        bull_bot = float(highs[i - 2])
        bull_top = float(lows[i])
        if bull_top > bull_bot:
            sz = bull_top - bull_bot
            if sz >= min_size:
                fvgs.append(dict(direction='bullish', bottom=bull_bot,
                                 top=bull_top, formed_at=idx[i], size=sz))

        # ── Bearish FVG ──
        bear_top = float(lows[i - 2])
        bear_bot = float(highs[i])
        if bear_top > bear_bot:
            sz = bear_top - bear_bot
            if sz >= min_size:
                fvgs.append(dict(direction='bearish', bottom=bear_bot,
                                 top=bear_top, formed_at=idx[i], size=sz))

    return fvgs


def find_swing_points(df_tf: pd.DataFrame, k: int = 2) -> pd.DataFrame:
    """Adds boolean 'swing_high'/'swing_low' columns to a copy of df_tf."""
    highs = df_tf["high"].values
    lows = df_tf["low"].values
    n = len(df_tf)
    swing_high = np.zeros(n, dtype=bool)
    swing_low = np.zeros(n, dtype=bool)
    for i in range(k, n - k):
        window_h = highs[i - k : i + k + 1]
        if highs[i] == window_h.max() and (window_h == highs[i]).sum() == 1:
            swing_high[i] = True
        window_l = lows[i - k : i + k + 1]
        if lows[i] == window_l.min() and (window_l == lows[i]).sum() == 1:
            swing_low[i] = True
    out = df_tf.copy()
    out["swing_high"] = swing_high
    out["swing_low"] = swing_low
    return out


def detect_mss(df_tf: pd.DataFrame, k: int = 2) -> list[dict]:
    """
    Returns list of dicts: direction ('bullish'|'bearish'), ts (bar where the
    breaking close occurs), level (the swing price that was broken).
    """
    sw = find_swing_points(df_tf, k=k)
    n = len(sw)
    idx = sw.index
    closes = sw["close"].values

    events = []
    for i in range(n):
        if sw["swing_high"].iloc[i] and i + k < n:
            events.append((idx[i + k], "high", float(sw["high"].iloc[i])))
        if sw["swing_low"].iloc[i] and i + k < n:
            events.append((idx[i + k], "low", float(sw["low"].iloc[i])))
    events.sort(key=lambda e: e[0])

    mss_list = []
    last_high = last_low = None
    last_mss_bar = -1
    ev_i = 0
    for i in range(n):
        while ev_i < len(events) and events[ev_i][0] <= idx[i]:
            _, typ, price = events[ev_i]
            if typ == "high":
                last_high = price
            else:
                last_low = price
            ev_i += 1

        if last_high is not None and closes[i] > last_high and i > last_mss_bar:
            mss_list.append({"direction": "bullish", "ts": idx[i], "level": last_high})
            last_mss_bar = i
            last_high = None
        elif last_low is not None and closes[i] < last_low and i > last_mss_bar:
            mss_list.append({"direction": "bearish", "ts": idx[i], "level": last_low})
            last_mss_bar = i
            last_low = None

    return mss_list


def detect_ifvg(df_tf: pd.DataFrame, min_size: float = 0.0) -> list[dict]:
    """
    Inversion FVG: a raw FVG (from compute_fvgs) that gets fully violated by
    a later bar's close trading through the gap's far boundary (close <
    bottom for a bullish FVG, close > top for a bearish FVG). On violation
    the FVG's role inverts — a violated bullish FVG becomes bearish
    (resistance), a violated bearish FVG becomes bullish (support).
    Confirmation event timestamp = the violating bar's close, matching the
    "confirm on the confirming candle's close" discipline already used for
    MSS/Breaker Block in v1. Only the FIRST violation per FVG counts (an FVG
    can only invert once).

    Returns list of dicts sorted by ts: direction (POST-inversion), top,
    bottom (original FVG zone), origin_formed_at (original FVG bar
    timestamp), ts (violating bar — the confirmation event).
    """
    fvgs = compute_fvgs(df_tf, min_size=min_size)
    idx = df_tf.index
    closes = df_tf["close"].values

    events = []
    for fvg in fvgs:
        origin_pos = idx.get_loc(fvg["formed_at"])
        for p in range(origin_pos + 1, len(df_tf)):
            if fvg["direction"] == "bullish" and closes[p] < fvg["bottom"]:
                events.append({
                    "direction": "bearish", "top": fvg["top"], "bottom": fvg["bottom"],
                    "origin_formed_at": fvg["formed_at"], "ts": idx[p],
                })
                break
            if fvg["direction"] == "bearish" and closes[p] > fvg["top"]:
                events.append({
                    "direction": "bullish", "top": fvg["top"], "bottom": fvg["bottom"],
                    "origin_formed_at": fvg["formed_at"], "ts": idx[p],
                })
                break

    events.sort(key=lambda e: e["ts"])
    return events
