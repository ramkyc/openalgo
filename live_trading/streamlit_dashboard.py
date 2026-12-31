"""
OpenAlgo Live Trading — Streamlit Web Dashboard
================================================
live_trading/streamlit_dashboard.py

Reads JSON state files written by each bot every 2 seconds and presents
a live, auto-refreshing web dashboard showing strategy signals, conditions,
and active positions with live MTM for all running bots.

Active bots tracked:
  ── Options Bots (intraday) ──
  1. Nifty BB Overbought Bot      — BB(30,3σ) 5-min → sell ATM PE (paper)
  2. Nifty Trend Seller Bot       — ADX+RSI+MACD 1-min → sell ATM CE/PE (analyze)
  3. SENSEX Trend Seller Bot      — SHORT-ONLY ADX+RSI+MACD → sell ATM CE (analyze)
  4. HTF PO3 Bot                  — 60-min PO3 fractal → sell ATM PE on CISD (paper)
  5. BANKNIFTY BB Options Bot     — RETIRED 2026-09-26 (no longer needed)
  6. HA Options Bot               — RETIRED 2026-07-10 (failed Stage 11 paper-trading gate)
  7. NIFTY MACD Map Bot           — MACD(5,13,3) 15-min histogram cross → sell ATM PE/CE (paper)
  8. NIFTY EOD Hold Bot           — ADX+MACD+hammer/SS reversal, 1-min, 09:15–09:44 window, EOD 15:29 (paper)
  9. NTS + OBI Gate Bot           — NTS champion + depth-50 OBI gate (15-session experiment)
  ── Stock Bots ──
 10. Pre-Open Gap Fade Bot        — gap ≥2% equities fade, exit 10:00 (paper)
 11. Gap Fade EOD Bot             — gap-down 2–5% → long, full-day hold, exit 15:25 (paper)
 12. EMA Swing Scanner            — daily EMA pullback + RSI on 16 NIFTY50 stocks (paper)
 13. Equity OBI Bot               — RETIRED 2026-06-19 (WR 38.3%, P&L −₹4,122 / 149 trades)
  ── Weekly Positions (NRML multi-day) ──
 14. NIFTY Iron Fly Weekly Bot    — Short Iron Fly 4-leg NRML, 10 lots, VIX≥12+MA20, Wed entry (paper)
 15. SENSEX Iron Fly Weekly Bot   — Short Iron Fly 4-leg NRML, 1 lot (20 units), MA20 only, Fri entry (paper)
 16. BANKNIFTY Iron Fly Monthly Bot — Short Iron Fly 4-leg NRML, 10 lots, ADX<25+VIX≥12, monthly cycle (paper)

Run:
    cd ~/Developer/fyers_cs/openalgo
    streamlit run live_trading/streamlit_dashboard.py

Opens automatically at http://localhost:8501
Refreshes every 3 seconds.
"""

import asyncio
from collections import OrderedDict, deque
import json
import logging
import os
import queue
import re
import sys
import threading
import time
from datetime import date, datetime
from pathlib import Path

from dotenv import load_dotenv, dotenv_values

import pandas as pd
import requests
import streamlit as st

# ── Logging ───────────────────────────────────────────────────────────────────
# live_trading/-layer code, not core OpenAlgo — follows the bot logging
# convention (see _template_bot.py), not utils/logging.py's Flask-request-scoped
# centralized logger. Path(__file__) is not symlink-resolved, so this correctly
# writes to this instance's own live_trading/logs/ dir.
LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "streamlit_dashboard.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger(__name__)

st.set_page_config(
    page_title="OpenAlgo Unified Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Workspaces ───────────────────────────────────────────────────────────────
# fyers_crk was decommissioned and consolidated into this instance on 2026-09-26
# (see CLAUDE.md); the "CRK" entry was removed here accordingly.
WORKSPACES = {
    "CS":  {"name": "Sumana (CS)", "root": Path("/Users/ramakrishna/Developer/fyers_cs/openalgo")}
}

@st.cache_data(ttl="5m")
def get_ws_env(ws_id: str):
    return dotenv_values(WORKSPACES[ws_id]["root"] / ".env")

def get_workspace_paths(ws_id: str):
    root = WORKSPACES[ws_id]["root"]
    live_trading = root / "live_trading"
    logs = live_trading / "logs"
    
    # ema_logs retired 2026-06-04 (EMA Swing Scanner retired)
    nts_obi_logs = live_trading / "retired" / "nifty_trend_seller_obi" / "logs"  # RETIRED 2026-10-13 — archived
    # equity_obi_logs retired 2026-06-19 (Equity OBI Bot retired — WR 38.3%, P&L −₹4,122)

    state_files = {
        "NIFTY_BB_OB": logs / "nifty_bb_overbought_state.json",
        "NIFTY_BB_CE": logs / "nifty_bb_ce_sell_state.json",
        "NIFTY_TS":    logs / "nifty_trend_seller_state.json",
        "SENSEX_TS":   logs / "sensex_trend_seller_state.json",
        # "GAP_FADE":  retired 2026-06-24 — no post-cost edge on equity intraday
        # "GAP_FADE_EOD": retired 2026-06-04
        "HTF_PO3":     logs / "htf_po3_state.json",
        # "BNF_BB_OPT": retired 2026-09-26 — no longer needed
        "BNF_BB_OC":   live_trading / "retired" / "banknifty_bb_opening_candle_bot" / "logs" / "banknifty_bb_opening_candle_state.json",  # RETIRED 2026-10-13 — archived
        "BB_MEAN_REV": logs / "bb_mean_reversion_state.json",
        # "HA_OPTIONS":  retired 2026-07-10 — failed Stage 11 paper-trading gate
        # "EMA_SWING":   retired 2026-06-04
        "NTS_OBI":     nts_obi_logs / "nts_obi_state.json",
        "NIFTY_MACD_MAP": logs / "nifty_macd_map_state.json",
        "NIFTY_EMA_SPREAD":    logs / "nifty_ema_spread_state.json",
        "BANKNIFTY_EMA_SPREAD": logs / "banknifty_ema_spread_state.json",
        "SENSEX_EMA_SPREAD":   logs / "sensex_ema_spread_state.json",
        "NIFTY_EOD_HOLD": logs / "nifty_eod_hold_state.json",
        # "EQUITY_OBI":     retired 2026-06-19
        "IRON_FLY_WEEKLY": logs / "nifty_iron_fly_weekly_state.json",
        "SENSEX_IRON_FLY_WEEKLY": logs / "sensex_iron_fly_weekly_state.json",
        "BNF_IRON_FLY_MONTHLY": logs / "banknifty_iron_fly_monthly_state.json",
        "FLAT_BLUE_LINE_MONTHLY": logs / "flat_blue_line_monthly_state.json",
        "NIFTY_MA_CROSS_SELLER": logs / "nifty_ma_cross_seller_state.json",
        "MACD_M2_SELL": logs / "macd_m2_sell_options_state.json",
        "BANKNIFTY_TREND_PULLBACK_POSITIONAL": logs / "banknifty_trend_pullback_positional_state.json",
        "NIFTY_GEX_ICT_V2": logs / "nifty_gex_ict_v2_bot_state.json",
        "NIFTY_ICT_FVG_SWEEP": logs / "nifty_ict_fvg_sweep_state.json",
        "NIFTY_ATM_STRADDLE": logs / "nifty_atm_straddle_scalp_state.json",
        "ATM_POC_REVERSION": logs / "atm_poc_reversion_state.json",
        "VP_SWING_SCREENER": logs / "vp_swing_screener_state.json",
        "VP_SWING_SCREENER_DAILY": logs / "vp_swing_screener_daily_state.json",
        "NIFTY_MICROCAP_SCREENER": logs / "nifty_microcap_screener_state.json",
        "NIFTY50_SCREENER": logs / "nifty50_screener_state.json",
    }
    
    return {
        "ROOT": root,
        "LOGS_DIR": logs,
        "NTS_OBI_LOGS_DIR": nts_obi_logs,
        # "EQUITY_OBI_LOGS_DIR": retired 2026-06-19
        "REGISTRY_FILE": logs / "launcher_registry.json",
        "COMMANDS_FILE": logs / "bot_commands.json",
        "STATE_FILES": state_files
    }

# Default globals (initially CS; updated in main() based on selection)
WS_PATHS = get_workspace_paths("CS")
WS_ENV   = get_ws_env("CS")
LOGS_DIR      = WS_PATHS["LOGS_DIR"]
NTS_OBI_LOGS_DIR   = WS_PATHS["NTS_OBI_LOGS_DIR"]
# EQUITY_OBI_LOGS_DIR removed — RETIRED 2026-06-19
REGISTRY_FILE = WS_PATHS["REGISTRY_FILE"]
COMMANDS_FILE = WS_PATHS["COMMANDS_FILE"]
STATE_FILES   = WS_PATHS["STATE_FILES"]

def render_research_findings_tab(research_subpath: str) -> None:
    """Render a research results_summary.md (or equivalent) inside a styled container."""
    path = Path("/Users/ramakrishna/Developer/options_data/research") / research_subpath
    if not path.exists():
        st.warning(f"Research file not found: {research_subpath}")
        return
    try:
        content = path.read_text(encoding="utf-8")
    except Exception as e:
        logger.exception(f"Could not read research file: {research_subpath}")
        st.error(f"Could not read research file: {e}")
        return
    st.markdown(
        '<div style="background:#0d1117;border:1px solid #21262d;border-radius:10px;'
        'padding:24px 28px;line-height:1.7;font-size:0.92em;">',
        unsafe_allow_html=True,
    )
    st.markdown(content)
    st.markdown("</div>", unsafe_allow_html=True)

def _dark_tearsheet(html: str) -> str:
    """Tearsheets follow the OS theme; force their own dark palette to match this dashboard.
    index.html switches on data-theme, openstatz.html on its saved 'openstatz-theme' (class .dark)."""
    force = ('<script>document.documentElement.dataset.theme="dark";'
             'try{localStorage.setItem("openstatz-theme","dark")}catch(e){}</script>')
    # OpenStatz dark palette: faint labels and white heatmap text are too low-contrast as shipped.
    css = ('<style>html.dark{--text-faint:#a1a1aa;--heat-pos:#15803d;--heat-neg:#b91c1c}'
           'html.dark .opacity-60{opacity:1}</style>')
    anchor = "<head>" if "<head>" in html else "<meta"
    html = html.replace(anchor, anchor + force, 1) if anchor == "<head>" else html.replace(anchor, force + anchor, 1)
    return html.replace("</head>", css + "</head>", 1) if "</head>" in html else html + css


def render_research_tearsheet(study: str) -> None:
    """Embed research/<study>/tearsheet/index.html (strategy card; OpenStatz via the radio) read-only."""
    import streamlit.components.v1 as components
    base = Path("/Users/ramakrishna/Developer/options_data/research") / study / "tearsheet"
    view = st.radio("View", ["Strategy card", "OpenStatz"], horizontal=True,
                    key=f"ts_view_{study}", label_visibility="collapsed")
    path = base / ("index.html" if view == "Strategy card" else "openstatz.html")
    try:
        html = path.read_text(encoding="utf-8")
    except OSError:
        st.warning(f"Tearsheet not found: {path}. Run research/{study}/tearsheet.py")
        return
    components.html(_dark_tearsheet(html), height=1800, scrolling=True)

BOT_LOG_DIR = Path(__file__).resolve().parent / "logs"   # OpenAlgo bots' own .log files

_LOG_BAD = ("WARNING", "ERROR", "CRITICAL", "Traceback", "Exception")
_LOG_KEY = ("🎯", "✅", "⛔", "📝", "📒", "🛑", "🔀", "🔄", "SIGNAL", "ENTRY", "EXIT", "BLOCKED", "FILLED", "STOP", "SL_HIT")


def render_bot_log_tab(path, key: str | None = None, max_lines: int = 100) -> None:
    """Tail a bot log file in a fixed-height scrollable box.
    View: All / Key events (signals, entries, exits, blocks — heartbeats hidden) / Warnings+errors.
    Multi-line log records (e.g. heartbeat blocks) are kept together. Newest first by default."""
    path = Path(path)
    if not path.exists():
        st.info(f"No log file yet: {path}")
        return
    key = key or f"log_{path.stem}"
    c1, c2, c3, c4 = st.columns([2.6, 2.4, 1, 1.1])
    q = c1.text_input("Filter", key=f"{key}_q", placeholder="text to match (case-insensitive)",
                      label_visibility="collapsed")
    view = c2.radio("View", ["All", "Key events", "Warnings/errors"], horizontal=True, key=f"{key}_view",
                    label_visibility="collapsed")
    opts = [25, 50, 100, 300, 1000]
    n = c3.selectbox("Records", opts, index=opts.index(max_lines) if max_lines in opts else 2,
                     key=f"{key}_n", label_visibility="collapsed")
    newest_first = c4.toggle("Newest first", value=True, key=f"{key}_nf")
    try:
        size = path.stat().st_size
        with path.open("rb") as fh:
            fh.seek(max(0, size - 600_000))
            raw = fh.read().decode("utf-8", errors="replace").splitlines()
        if size > 600_000:
            raw = raw[1:]                      # first line is probably cut mid-way
    except OSError as e:
        st.error(f"Could not read {path}: {e}")
        return
    # group continuation lines (those not starting with a timestamp) under their record header
    recs: list[str] = []
    for l in raw:
        if recs and not l[:4].isdigit():
            recs[-1] += "\n" + l
        else:
            recs.append(l)
    if view == "Key events":
        recs = [r for r in recs if "💓" not in r and any(t in r for t in _LOG_KEY)]
    elif view == "Warnings/errors":
        recs = [r for r in recs if any(t in r for t in _LOG_BAD)]
    if q:
        ql = q.lower()
        recs = [r for r in recs if ql in r.lower()]
    recs = recs[-n:]
    if newest_first:
        recs = recs[::-1]
    mtime = datetime.fromtimestamp(path.stat().st_mtime)
    age = (datetime.now() - mtime).total_seconds()
    st.caption(f"`{path}` · last written {mtime:%Y-%m-%d %H:%M:%S} ({age:,.0f}s ago) · "
               f"{len(recs)} record(s), {'newest' if newest_first else 'oldest'} first · scroll inside the box")
    with st.container(height=340, border=True):
        st.code("\n".join(recs) if recs else "(no matching records)", language="log", wrap_lines=True)


def _get_api_key(): 
    return WS_ENV.get("OPENALGO_API_KEY", "")

def _get_host():    
    return WS_ENV.get("HOST_SERVER", "http://127.0.0.1:5000")

# Setup the singleton price cache logic
_WS_LTP_CACHE:    dict[str, float] = {}       # "SYMBOL" -> ltp
_WS_CACHE_LOCK    = threading.Lock()
_WS_THREAD_STARTED = False
_GLOBAL_SUB_LIST: list[tuple[str, str]] = []   # shared across connections

def _ws_cache_thread():
    async def _manage_ws_connection(ws_id: str, url: str, key: str):
        import websockets
        retry = 5
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=30) as ws:
                    await ws.send(json.dumps({"action": "authenticate", "api_key": key}))
                    await asyncio.sleep(0.5)
                    subscribed = set()
                    while True:
                        global _GLOBAL_SUB_LIST
                        with _WS_CACHE_LOCK:
                            to_add = [s for s in _GLOBAL_SUB_LIST if s not in subscribed]
                        if to_add:
                            batch = [{"symbol": s[0], "exchange": s[1]} for s in to_add]
                            await ws.send(json.dumps({"action": "subscribe", "mode": "LTP", "symbols": batch}))
                            for s in to_add: subscribed.add(s)
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
                            data = json.loads(raw)
                            if data.get("type") == "market_data":
                                sym = data.get("symbol", "")
                                ltp = (data.get("data") or {}).get("ltp", 0)
                                if sym and ltp and ltp > 0:
                                    with _WS_CACHE_LOCK: _WS_LTP_CACHE[sym] = float(ltp)
                        except asyncio.TimeoutError: continue
            except Exception: await asyncio.sleep(retry)

    async def _main_loop():
        ws_tasks = []
        for ws_id in WORKSPACES:
            env = get_ws_env(ws_id)
            key = env.get("OPENALGO_API_KEY", "")
            url = env.get("WEBSOCKET_URL")
            if not url:
                host = env.get("HOST_SERVER", "http://127.0.0.1:5000")
                url = host.replace("http", "ws") + "/ws"
            ws_tasks.append(_manage_ws_connection(ws_id, url, key))
        await asyncio.gather(*ws_tasks)
    asyncio.run(_main_loop())

def _ensure_ws_cache_thread():
    """Start the background WS thread once per process."""
    global _WS_THREAD_STARTED
    if not _WS_THREAD_STARTED:
        t = threading.Thread(target=_ws_cache_thread, daemon=True, name="DashboardWSCache")
        t.start()
        _WS_THREAD_STARTED = True

# Overwrite _WS_SUB_QUEUE behavior to use our list
def _subscribe_symbol(symbol: str, exchange: str):
    global _GLOBAL_SUB_LIST
    item = (symbol, exchange)
    with _WS_CACHE_LOCK:
        if item not in _GLOBAL_SUB_LIST:
            _GLOBAL_SUB_LIST.append(item)



# ── Custom CSS — Cyber Navy Theme ─────────────────────────────────────────────
st.markdown("""
<style>
  /* ── Global background ── */
  .stApp,
  [data-testid="stAppViewContainer"],
  [data-testid="stMain"] {
    background: #0b0e1a !important;
  }

  /* ── Hide Streamlit's top toolbar, but keep the sidebar show/hide (>>) button.
     The button lives inside the header, so hide the header's chrome rather
     than the header itself. ── */
  header[data-testid="stHeader"] {
    background: transparent !important;
    pointer-events: none;
  }
  /* stToolbar itself holds the >> button, so hide only its other items. */
  [data-testid="stToolbarActions"],
  [data-testid="stMainMenu"],
  [data-testid="stAppDeployButton"],
  [data-testid="stDecoration"],
  [data-testid="stStatusWidget"],
  .stDeployButton { display: none !important; }
  [data-testid="stExpandSidebarButton"],
  [data-testid="stSidebarCollapsedControl"],
  [data-testid="stSidebarCollapseButton"],
  [data-testid="stSidebarCollapseButton"] button { pointer-events: auto; }
  [data-testid="stExpandSidebarButton"],
  [data-testid="stSidebarCollapsedControl"] { visibility: visible !important; }
  [data-testid="stExpandSidebarButton"] *,
  [data-testid="stSidebarCollapsedControl"] * { color: #7fa8cc !important; }
  .stMainBlockContainer, div.block-container { padding-top: 1.5rem !important; }

  /* ── Sidebar ── */
  section[data-testid="stSidebar"] {
    background: #080b15 !important;
    border-right: 1px solid #1e2a45 !important;
  }
  section[data-testid="stSidebar"] > div:first-child { background: transparent !important; }
  section[data-testid="stSidebar"] * { color: #7fa8cc !important; }
  section[data-testid="stSidebar"] .stSelectbox label,
  section[data-testid="stSidebar"] [data-testid="stWidgetLabel"] p {
    color: #00d4ff !important;
    font-size: 0.77rem !important;
    font-weight: 700 !important;
    text-transform: uppercase;
    letter-spacing: 0.07em;
  }
  section[data-testid="stSidebar"] hr { border-color: #1e2a45 !important; }
  section[data-testid="stSidebar"] .stRadio label { font-size: 0.87rem !important; font-weight: 400; }
  section[data-testid="stSidebar"] [data-testid="stRadio"] label:has(input:checked) p {
    color: #00d4ff !important;
    font-weight: 600 !important;
  }
  section[data-testid="stSidebar"] .stButton > button {
    background: #0d1829 !important;
    border: 1px solid #1e3a5a !important;
    color: #00d4ff !important;
    width: 100%;
  }
  /* menu rows with a Paper / Live mark: keep the same line spacing as the plain items */
  section[data-testid="stSidebar"] [class*="st-key-navrow_"] button {
    width: auto; min-height: 0; height: 1.4rem; padding: 0 .4rem; white-space: nowrap;
  }
  section[data-testid="stSidebar"] [class*="st-key-navrow_"] button p { font-size: 0.7rem; }
  section[data-testid="stSidebar"] [data-testid="stRadioGroup"] { min-height: 0; }  /* one-item groups */
  section[data-testid="stSidebar"] div:has(> [class*="st-key-navrow_"]),
  section[data-testid="stSidebar"] div:has(> [class*="st-key-navrow_"]) + div:has([data-testid="stRadio"]) {
    margin-top: -1rem;
  }
  section[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p {
    color: #7290b8 !important;
    font-size: 0.78rem !important;
  }

  /* ── Metric cards ── */
  [data-testid="stMetric"] {
    background: #0d1120 !important;
    border: 1px solid #1e2a45 !important;
    border-radius: 8px !important;
    padding: 10px 14px !important;
  }
  [data-testid="stMetricValue"] {
    font-size: 1.3rem !important;
    font-weight: 700 !important;
    color: #c8dff0 !important;
  }
  [data-testid="stMetricLabel"] p {
    font-size: 0.73rem !important;
    font-weight: 700 !important;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: #7290b8 !important;
  }
  [data-testid="stMetricDelta"] { font-size: 0.8rem !important; }

  /* ── Headings ── */
  .stMainBlockContainer h1, div.block-container h1 {
    color: #00d4ff !important; font-size: 1.45rem !important; font-weight: 700 !important;
    letter-spacing: 0.04em; border-bottom: 1px solid #1e2a45; padding-bottom: 6px;
  }
  .stMainBlockContainer h2, div.block-container h2 {
    color: #00d4ff !important; font-size: 1.2rem !important; font-weight: 700 !important;
  }
  .stMainBlockContainer h3, div.block-container h3 {
    color: #00d4ff !important; font-size: 1.05rem !important; font-weight: 700 !important;
    letter-spacing: 0.03em;
  }
  .stMainBlockContainer h4, div.block-container h4 {
    color: #7fa8cc !important; font-size: 0.92rem !important; font-weight: 600 !important;
  }

  /* ── Body & markdown text ── */
  .stMarkdown p, .stMarkdown li { color: #7fa8cc !important; }
  .stMarkdown strong, .stMarkdown b { color: #c8dff0 !important; }
  p { color: #7fa8cc !important; }
  small { color: #7290b8 !important; }

  /* ── Markdown tables ── */
  .stMarkdown th, .stMarkdown td { color: #c8dff0 !important; border-color: #2a3a5a !important; }
  .stMarkdown th { background: #0d1120 !important; }

  /* ── Links inside code blocks (bot logs) ── */
  [data-testid="stCode"] .token.url { color: #7ab8ff !important; }

  /* ── Quotes (Streamlit fades them) and multiselect chips (white on cyan) ── */
  .stMarkdown blockquote { opacity: 1 !important; }
  [data-testid="stMultiSelectTagsContainer"] [data-tag], [data-testid="stMultiSelectTagsContainer"] [data-tag] *, [data-baseweb="tag"] span { color: #06121f !important; }
  [data-testid="stMultiSelectTagsContainer"] [data-tag] svg, [data-baseweb="tag"] svg { fill: #06121f !important; }

  /* ── Containers & expanders ── */
  [data-testid="stExpander"] {
    background: #0d1120 !important;
    border: 1px solid #1e2a45 !important;
    border-radius: 8px !important;
  }
  [data-testid="stExpander"] summary p { color: #7fa8cc !important; font-size: 0.9rem !important; }
  div[data-testid="stVerticalBlockBorderWrapper"] > div {
    background: #0d1120 !important;
    border: 1px solid #1e2a45 !important;
    border-radius: 10px !important;
    padding: 14px !important;
  }

  /* ── Dataframe ── */
  [data-testid="stDataFrame"] { border: 1px solid #1e2a45 !important; border-radius: 8px !important; }

  /* ── Buttons (main area) ── */
  .stButton > button {
    background: #0d1829 !important;
    border: 1px solid #1e3a5a !important;
    color: #00d4ff !important;
    border-radius: 6px !important;
    font-size: 0.85rem !important;
    font-weight: 600 !important;
    letter-spacing: 0.03em;
  }
  .stButton > button:hover {
    background: #1a2a4a !important;
    border-color: #00d4ff !important;
  }
  .stButton > button:disabled {
    color: #7290b8 !important;
    border-color: #111829 !important;
    background: #080b15 !important;
  }

  /* ── Select / dropdowns ── */
  [data-baseweb="select"] > div,
  [data-baseweb="input"] > div {
    background: #0d1120 !important;
    border-color: #1e2a45 !important;
    color: #7fa8cc !important;
  }

  /* ── Dividers ── */
  hr { border-color: #1e2a45 !important; opacity: 0.8 !important; }

  /* ── Progress bar ── */
  [data-testid="stProgressBar"] > div { background: #0d1120 !important; border: 1px solid #1e2a45 !important; border-radius: 6px !important; }
  [data-testid="stProgressBar"] > div > div { background: linear-gradient(90deg, #00d4ff, #00e599) !important; border-radius: 6px !important; }

  /* ── Alerts ── */
  [data-testid="stAlert"] { border-radius: 8px !important; border-width: 1px !important; }
  div[data-testid="stAlert"][data-baseweb="notification"] { background: #0d1120 !important; }

  /* ── Captions ── */
  /* Streamlit fades captions with opacity, which dims the colour below readable. */
  [data-testid="stCaptionContainer"] { opacity: 1 !important; }
  [data-testid="stCaptionContainer"] p { color: #7290b8 !important; font-size: 0.78rem !important; }

  /* ── Signal banners ── */
  .signal-banner-on {
    background: #031a0c; border: 1px solid #00e599; border-radius: 8px;
    padding: 12px 18px; color: #00e599; font-weight: 700; font-size: 1.0rem;
  }
  .signal-banner-off {
    background: #0d1120; border: 1px solid #1e2a45; border-radius: 8px;
    padding: 12px 18px; color: #86a3c6; font-size: 0.92rem;
  }
  .signal-banner-wait {
    background: #170e00; border: 1px solid #f5a623; border-radius: 8px;
    padding: 12px 18px; color: #f5a623; font-size: 0.92rem;
  }

  /* ── Research badge ── */
  .research-badge {
    font-size: 0.79rem; color: #7290b8; font-style: italic;
    margin-bottom: 8px; padding-bottom: 6px; border-bottom: 1px solid #1e2a45;
  }

  /* ── Condition rows ── */
  .condition-row { font-size: 0.91rem; line-height: 1.85; color: #7fa8cc; }

  /* ── Scrollbar ── */
  ::-webkit-scrollbar { width: 5px; height: 5px; }
  ::-webkit-scrollbar-track { background: #080b15; }
  ::-webkit-scrollbar-thumb { background: #1e2a45; border-radius: 3px; }
  ::-webkit-scrollbar-thumb:hover { background: #2a3a5a; }
</style>
""", unsafe_allow_html=True)

# ── Paths ──────────────────────────────────────────────────────────────────────
# Bot metadata (common across all workspaces)
BOT_META = {
    "NIFTY_BB_CE": {
        "name":     "Nifty BB Call Sell",
        "script":   "nifty_bb_ce_sell_bot.py",
        "research": "Forward test only — not validated",
    },
    "NIFTY_BB_OB": {
        "name":     "Nifty BB Overbought",
        "script":   "nifty_bb_overbought_bot.py",
        "research": "IS +3.63 | OOS +10.65 | MC 100%",
    },
    "NIFTY_TS": {
        "name":     "Nifty Trend Seller",
        "script":   "nifty_trend_seller_bot.py",
        "research": "OOS +1.735 | MC 99.2% | 10/10 stages",
    },
    "SENSEX_TS": {
        "name":     "SENSEX Trend Seller",
        "script":   "sensex_trend_seller_bot.py",
        "research": "OOS +2.181 | WR 73.5% | SHORT-ONLY",
    },
    # "GAP_FADE": RETIRED 2026-06-24 — no post-cost edge on equity intraday
    # "GAP_FADE_EOD": RETIRED 2026-06-04
    "HTF_PO3": {
        "name":     "HTF PO3 Bot",
        "script":   "htf_po3_bot.py",
        "research": "IS NIFTY +7.70 / BNF +5.96 | OOS +4.92/+4.96 | 10/10 stages",
    },
    "BNF_BB_OC": {
        "name":     "BNF BB Opening Candle",
        "script":   "banknifty_bb_opening_candle_bot.py",
        "research": "OOS +5.52 pts (BNF) · MC 100% · WF 11/13 | 8/8 stages",
    },
    "BB_MEAN_REV": {
        "name":     "BB Mean Reversion",
        "script":   "bb_mean_reversion_bot.py",
        "research": "IS +1.008 | OOS +2.425 | MC 97.3% | NatRR≥1.25 | 10/10 stages",
    },
    # "HA_OPTIONS": retired 2026-07-10 — failed Stage 11 paper-trading gate
    # "EMA_SWING": RETIRED 2026-06-04
    "NTS_OBI": {
        "name":     "NTS + OBI Gate",
        "script":   "nifty_trend_seller_obi_bot.py",
        "research": "NTS OOS +1.735 | OBI depth-50 gate | 15-session experiment",
    },
    "NIFTY_MACD_MAP": {
        "name":     "Nifty MACD Map",
        "script":   "nifty_macd_map_bot/nifty_macd_map_bot.py",
        "research": "OOS Sharpe 8.99 | WR 78.9% | 38 trades | 10/10 stages",
    },
    "NIFTY_EMA_SPREAD": {
        "name":     "NIFTY EMA Spread Bot",
        "script":   "nifty_ema_spread_bot/nifty_ema_spread_bot.py",
        "research": "OOS Sharpe 6.14 | WR 57.9% | 428 trades | 10/10 stages | 13/13 WF windows",
    },
    "BANKNIFTY_EMA_SPREAD": {
        "name":     "BANKNIFTY EMA Spread Bot",
        "script":   "banknifty_ema_spread_bot/banknifty_ema_spread_bot.py",
        "research": "OOS Sharpe 3.00 | WR 60.1% | 193 trades | Stage 9 confirm",
    },
    "SENSEX_EMA_SPREAD": {
        "name":     "SENSEX EMA Spread Bot",
        "script":   "sensex_ema_spread_bot/sensex_ema_spread_bot.py",
        "research": "OOS Sharpe 2.90 | WR 58.1% | 353 trades | Stage 9 confirm",
    },
    "NIFTY_EOD_HOLD": {
        "name":     "NIFTY EOD Hold Bot",
        "script":   "nifty_eod_hold_bot.py",
        "research": "OOS +2.867/+2.353 | WR 73%/75% | 10/10 stages",
    },
    # "EQUITY_OBI": retired 2026-06-19 — WR 38.3%, P&L −₹4,122 (149 trades, 23 sessions)
    "IRON_FLY_WEEKLY": {
        "name":     "NIFTY Iron Fly Weekly",
        "script":   "nifty_iron_fly_weekly_bot.py",
        "research": "OOS +1.87 | WR 65.2% | SL ₹20K | 10 lots NRML | 10/10 stages",
    },
    "SENSEX_IRON_FLY_WEEKLY": {
        "name":     "SENSEX Iron Fly Weekly",
        "script":   "sensex_iron_fly_weekly_bot.py",
        "research": "OOS +4.227 | WR 81.0% | PT 50% | 1 lot BFO | 10/10 stages",
    },
    "BNF_IRON_FLY_MONTHLY": {
        "name":     "BANKNIFTY Iron Fly Monthly",
        "script":   "banknifty_iron_fly_monthly_bot/main.py",
        "research": "OOS +1.555 | WR 85.7% | 10 lots NRML monthly | 10/10 stages",
    },
    "FLAT_BLUE_LINE_MONTHLY": {
        "name":     "Flat Blue Line Monthly",
        "script":   "flat_blue_line_monthly_bot/flat_blue_line_monthly_bot.py",
        "research": "NIFTY OOS +1.77 WR 71% | BN OOS +2.86 WR 85% | 6-leg NRML monthly | 10/10 stages",
    },
    "NIFTY_MA_CROSS_SELLER": {
        "name":     "NIFTY MA Cross Seller",
        "script":   "nifty_ma_cross_seller_bot/nifty_ma_cross_seller_bot.py",
        "research": "OOS +2.00 (w/ Week-2 filter) | WR 58.6% | SL 3× | NRML overnight | 10/10 stages",
    },
    "MACD_M2_SELL": {
        "name":     "MACD M2 Sell Options",
        "script":   "macd_m2_sell_options_bot/macd_m2_sell_options_bot.py",
        "research": "IS +9.42 OOS +6.16 | WR 71% | SL 1.5× | WF 10/10 | 8/8 gates | NIFTY+BANKNIFTY",
    },
    "BANKNIFTY_TREND_PULLBACK_POSITIONAL": {
        "name":     "BANKNIFTY Trend Pullback Positional",
        "script":   "banknifty_trend_pullback_positional_bot/banknifty_trend_pullback_positional_bot.py",
        "research": "IS+OOS Sharpe 1.850 WR 60.0% | Net +₹1.01M | SL 2.5× keep50% | NRML positional | 9/10 stages (Stage 9 skipped)",
    },
    "NIFTY_GEX_ICT_V2": {
        "name":     "Nifty GEX ICT V2",
        "script":   "nifty_gex_ict_v2_bot/nifty_gex_ict_v2_bot.py",
        "research": "IS+OOS Sharpe 2.48 | n=239 | Net +₹143,993 | MC 100% | Bootstrap 2.51 | WF avg OOS 4.01 | NIFTY-only 9/9 stages",
    },
    "NIFTY_ICT_FVG_SWEEP": {
        "name":     "Nifty ICT FVG Sweep",
        "script":   "nifty_ict_fvg_sweep_bot/nifty_ict_fvg_sweep_bot.py",
        "research": "IS Sharpe 3.967 | OOS Sharpe 7.097 | MC 95.3% | WR 57.9% | 10 lots BUY CE/PE | ALL 10 stages pass",
    },
    "NIFTY_ATM_STRADDLE": {
        "name":     "NIFTY ATM Straddle Scalp",
        "script":   "nifty_atm_straddle_scalp_bot/nifty_atm_straddle_scalp_bot.py",
        "research": "Champion 10:30_sl20_tgt0.75 | SL 20% breakeven trail | Target 0.75% margin | 10 lots | ALL 0-11 stages pass",
    },
    "ATM_POC_REVERSION": {
        "name":     "ATM POC Reversion",
        "script":   "atm_poc_reversion_bot/atm_poc_reversion_bot.py",
        "research": "IS Sharpe 3.005 | OOS 13.088 (short-window) | Bootstrap median 2.643 | WF 73.2% (near-miss, locked) | 10 lots | Live SL Rs60 (not backtest-validated) | ALL 11 stages pass | Round-2 correction (2026-08-30): confirmed-close fills, B_THRESH=15min",
    },
    "VP_SWING_SCREENER": {
        "name":     "VP Swing Screener",
        "script":   "vp_swing_screener/vp_swing_screener.py",
        "research": "IS+OOS Sharpe 4.0/5.2 | WR ~69% | n=3,907 | 53-stock NIFTY50 | 60min swing, target=POC, SL=3% | SIGNAL-ONLY, no live orders",
    },
    "VP_SWING_SCREENER_DAILY": {
        "name":     "VP Swing Screener (Daily)",
        "script":   "vp_swing_screener_daily/vp_swing_screener_daily.py",
        "research": "IS+OOS Sharpe 6.27/6.65 | WR 74.0% | n=2,937 | 53-stock NIFTY50 | daily-bar swing, target=POC, SL=3%, PD=10 | Stage 13 capital Rs.50L | SIGNAL-ONLY, no live orders",
    },
    "NIFTY_MICROCAP_SCREENER": {
        "name":     "NIFTY Microcap Screener",
        "script":   "nifty_microcap_screener/nifty_microcap_screener.py",
        "research": "12-1 momentum, monthly rebalance, top-15% long, equal-weighted (Stage-2 champion, Sharpe 1.66) | 250-stock NIFTY Microcap 250 | no price-based stop/target — exit = dropped from top-15% | Capital Rs.10L | SIGNAL-ONLY, no live orders",
    },
    "NIFTY50_SCREENER": {
        "name":     "NIFTY50 Screener",
        "script":   "nifty50_screener/nifty50_screener.py",
        "research": "12-1 momentum, monthly rebalance, top-20% long, equal-weighted (champion config, Sharpe ~1.05) | 82-stock NIFTY50 eligible universe | no price-based stop/target — exit = dropped from top-20% | Capital Rs.10L, SWP Rs.9,000/month | NOT recommended for full-size live deployment per results_summary.md Section 12 (5/6 hard gates fail) | SIGNAL-ONLY, no live orders",
    },
}

NIFTY_LOT_SIZE    = 65   # used in NTS_OBI MTM calculation (updated Dec 2025 revision)
LOTS              = 10   # default number of lots per options trade

# ══════════════════════════════════════════════════════════════════════════════
#  BOT CONTROL — registry reader + command sender
# ══════════════════════════════════════════════════════════════════════════════



# ══════════════════════════════════════════════════════════════════════════════
#  BOT CONTROL — registry reader + command sender
# ──────────────────────────────────────────────────────────────────────────────

def _load_registry() -> dict:
    """Load registry for the currently selected workspace."""
    data = _load(REGISTRY_FILE) if REGISTRY_FILE.exists() else None
    return data or {}


def _send_command(action: str, bot_name: str = "") -> None:
    """Send command to the currently selected workspace."""
    try:
        existing: list = []
        if COMMANDS_FILE.exists():
            try:
                existing = json.loads(COMMANDS_FILE.read_text()) or []
            except Exception:
                existing = []
        from datetime import datetime as _dt
        existing.append({
            "action": action,
            "bot":    bot_name,
            "ts":     _dt.now().isoformat(),
        })
        COMMANDS_FILE.write_text(json.dumps(existing, indent=2))
    except Exception as exc:
        logger.exception("Failed to write command")
        st.error(f"Failed to write command: {exc}")


# ══════════════════════════════════════════════════════════════════════════════
#  BOT CONTROL — render panel
# ══════════════════════════════════════════════════════════════════════════════

def render_bot_controls() -> None:
    st.subheader("⚙️ Bot Controls")
    registry = _load_registry()
    if not registry:
        st.error("⚠️ Launcher registry not found for selected account.")
        return
        
    launcher_pid = registry.get("launcher_pid", "—")
    updated_at   = registry.get("updated_at", "")
    bots_status  = registry.get("bots", {})
    
    mc1, mc2, mc3 = st.columns(3)
    mc1.metric("Launcher PID", str(launcher_pid))
    mc2.metric("Registry Updated", updated_at[11:19] if len(updated_at) > 18 else updated_at)
    mc3.metric("Running Bots", f"{sum(1 for b in bots_status.values() if b.get('status') == 'running')} / {len(bots_status)}")

    bc1, bc2, _bc3 = st.columns([2, 2, 6])
    if bc1.button("▶ Start All", key="start_all_btn"):
        _send_command("start_all")
        st.rerun()
    if bc2.button("■ Stop All", key="stop_all_btn"):
        _send_command("stop_all")
        st.rerun()
    
    st.markdown("---")

    # ── Per-bot rows ──────────────────────────────────────────────────────────
    st.markdown("**Per-Bot Controls**")

    # Header row
    hdr = st.columns([4, 2, 1, 1, 2])
    hdr[0].markdown("**Bot**")
    hdr[1].markdown("**Status**")
    hdr[2].markdown("**Start**")
    hdr[3].markdown("**Stop**")
    hdr[4].markdown("**PID**")
    st.markdown("<hr style='margin:4px 0'>", unsafe_allow_html=True)

    for bot_name, bot_info in bots_status.items():
        status     = bot_info.get("status", "unknown")
        pid        = bot_info.get("pid")
        is_infra   = bot_info.get("is_infra", False)
        is_sched   = bot_info.get("is_daily_scheduler", False)

        is_running = (status == "running")
        status_dot = "🟢" if is_running else "🔴"
        tag        = " *(infra)*" if is_infra else (" *(daily)*" if is_sched else "")

        row = st.columns([4, 2, 1, 1, 2])
        row[0].markdown(f"{status_dot} **{bot_name}**{tag}")
        row[1].markdown(
            f"<span style='color:{'#4ade80' if is_running else '#f87171'}'>"
            f"{status.upper()}</span>",
            unsafe_allow_html=True,
        )

        safe_name = bot_name.replace(" ", "_").replace("+", "plus")

        with row[2]:
            if st.button(
                "▶",
                key=f"ctrl_start_{safe_name}",
                disabled=is_running,
                help=f"Start {bot_name}",
                width='stretch',
            ):
                _send_command("start", bot_name)
                st.toast(f"▶ Starting {bot_name}…", icon="🚀")
                time.sleep(0.5)
                st.rerun()

        with row[3]:
            if st.button(
                "■",
                key=f"ctrl_stop_{safe_name}",
                disabled=not is_running,
                help=f"Stop {bot_name}",
                width='stretch',
            ):
                _send_command("stop", bot_name)
                st.toast(f"■ Stopping {bot_name}…", icon="🛑")
                time.sleep(0.5)
                st.rerun()

        row[4].markdown(f"<small>{pid or '—'}</small>", unsafe_allow_html=True)

    st.markdown("---")
    st.caption(
        "Commands are written to `live_trading/logs/bot_commands.json` and picked up "
        "by the launcher within ~5 seconds.  The registry refreshes every 5 seconds."
    )


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def _load(path: Path) -> dict | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text())
    except Exception:
        return None


def _read_jsonl_tail(path: Path, limit: int = 500) -> list[dict]:
    """Return up to the last `limit` parsed records from a JSONL file, oldest→newest."""
    if not path.exists():
        return []
    try:
        with path.open("r") as f:
            lines = deque(f, maxlen=limit)
    except Exception:
        return []
    out = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            continue
    return out


def _staleness(last_update_str: str) -> tuple[float, str]:
    """Return (seconds_ago, human_label)."""
    try:
        dt  = datetime.fromisoformat(last_update_str)
        now = datetime.now(dt.tzinfo) if dt.tzinfo else datetime.now()
        diff = (now - dt).total_seconds()
        if diff < 10:
            return diff, f"🟢 {diff:.1f}s ago"
        if diff < 30:
            return diff, f"🟡 {diff:.0f}s ago"
        return diff, f"🔴 {diff:.0f}s ago (STALE)"
    except Exception:
        return 9999, "⚫ unknown"


def _process_running(script_name: str) -> bool:
    """Check if a bot script is running via psutil."""
    try:
        import psutil
        for proc in psutil.process_iter(["cmdline"]):
            try:
                cmd = " ".join(proc.info.get("cmdline") or [])
                if script_name in cmd:
                    return True
            except Exception:
                pass
    except ImportError:
        pass
    return False


def _positionbook_ltps(symbols: set, pb: dict | None = None) -> dict:
    """Fetch live LTPs from OpenAlgo positionbook for the given symbol set.

    Accepts an optional pre-fetched positionbook to avoid a redundant HTTP call.
    """
    if pb is None:
        pb = _fetch_positionbook_full()
    return {
        sym: d["ltp"]
        for sym, d in pb.items()
        if sym in symbols and d["ltp"]
    }


def _fetch_positionbook_full() -> dict:
    """Fetch ALL positions from OpenAlgo positionbook for the selected workspace."""
    try:
        api_key = _get_api_key()
        host    = _get_host()
        if not api_key:
            return {}
        resp = requests.post(
            f"{host}/api/v1/positionbook",
            json={"apikey": api_key},
            timeout=4,
        )
        data = resp.json()
        if data.get("status") != "success":
            return {}
        result = {}
        for pos in data.get("data", []):
            sym = pos.get("symbol", "")
            if not sym:
                continue
            entry = {
                "quantity":      int(pos.get("quantity", 0)),
                "average_price": float(pos.get("average_price") or 0),
                "ltp":           float(pos.get("ltp") or 0),
                "pnl":           float(pos.get("pnl") or 0),
                "exchange":      pos.get("exchange", ""),
                "product":       pos.get("product", ""),
                "strategy":      pos.get("strategy", ""),
                # Buy/sell breakdown — non-zero even for flat positions
                "buy_qty":       int(pos.get("buy_qty", 0) or 0),
                "sell_qty":      int(pos.get("sell_qty", 0) or 0),
                "buy_avg":       float(pos.get("buy_avg", 0) or 0),
                "sell_avg":      float(pos.get("sell_avg", 0) or 0),
            }
            if sym not in result:
                result[sym] = entry
                result[sym]["_all"] = [entry]
            else:
                # Same symbol, different strategy — accumulate for flat catch-all
                result[sym]["_all"].append(entry)
                # Keep open position as primary (qty != 0 takes precedence)
                if entry["quantity"] != 0 and result[sym]["quantity"] == 0:
                    strategy_saved = result[sym]["strategy"]
                    all_saved      = result[sym]["_all"]
                    result[sym]    = entry
                    result[sym]["strategy"] = strategy_saved or entry["strategy"]
                    result[sym]["_all"]     = all_saved
        return result
    except Exception:
        return {}


def _option_exchange(symbol: str) -> str:
    """Derive the correct exchange from an option symbol name.

    BSE derivatives (BFO): symbols starting with SENSEX or BANKEX.
    NSE derivatives (NFO): NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, etc.
    """
    s = symbol.upper()
    if s.startswith(("SENSEX", "BANKEX")):
        return "BFO"
    return "NFO"


def _quotes_ltps(sym_exchange: dict) -> dict:
    """Return live LTPs for the given symbols.

    Strategy (fastest → slowest, stops when all symbols are satisfied):
      1. WebSocket LTP cache — populated by the background thread in real-time.
         Any symbol not yet in the cache is enqueued for WS subscription so it
         will appear on subsequent refreshes.
      2. REST fallback via /api/v1/multiquotes — used only for symbols not yet
         in the cache (typically only on the very first refresh after startup).

    This eliminates the 429 rate-limit errors caused by polling the Fyers REST
    quotes API on every 3-second dashboard refresh.
    """
    if not sym_exchange:
        return {}

    # Ensure background WS thread is running
    _ensure_ws_cache_thread()

    result: dict[str, float] = {}
    need_rest: dict[str, str] = {}

    with _WS_CACHE_LOCK:
        cache_snapshot = dict(_WS_LTP_CACHE)

    for sym, exch in sym_exchange.items():
        if not sym:
            continue
        if sym in cache_snapshot:
            result[sym] = cache_snapshot[sym]
        else:
            # Not in cache yet — enqueue for WS subscription
            _subscribe_symbol(sym, exch)
            need_rest[sym] = exch

    # REST fallback for symbols not yet in cache (cold-start only)
    if need_rest:
        try:
            api_key = _get_api_key()
            host    = _get_host()

            if api_key:
                symbols_list = [
                    {"symbol": s, "exchange": e}
                    for s, e in need_rest.items()
                ]
                resp = requests.post(
                    f"{host}/api/v1/multiquotes",
                    json={"apikey": api_key, "symbols": symbols_list},
                    timeout=5,
                )
                data = resp.json()
                if data.get("status") == "success":
                    for item in data.get("results", []):
                        s   = item.get("symbol", "")
                        ltp = (item.get("data") or {}).get("ltp")
                        if s and ltp not in (None, "", 0):
                            result[s] = float(ltp)
                            # Seed the cache so next refresh is WS-only
                            with _WS_CACHE_LOCK:
                                _WS_LTP_CACHE[s] = float(ltp)
        except Exception:
            pass

    return result


def _all_ltps(sym_exchange: dict, pb: dict | None = None) -> dict:
    """Get LTPs from positionbook first; fall back to quotes API for missing symbols.

    Args:
        sym_exchange: {symbol: exchange} mapping from _collect_all_open_symbols()
        pb: optional pre-fetched positionbook to avoid a redundant HTTP call
    """
    symbols  = set(sym_exchange.keys())
    pb_ltps  = _positionbook_ltps(symbols, pb=pb)
    missing  = symbols - set(pb_ltps.keys())
    if missing:
        missing_map = {s: sym_exchange[s] for s in missing}
        pb_ltps.update(_quotes_ltps(missing_map))
    return pb_ltps


def _collect_all_open_symbols() -> dict:
    """Collect every open position symbol across ALL bots.

    Returns a {symbol: exchange} dict used by _all_ltps() for a single
    multiquotes call that covers options (NFO/BFO), equities (NSE), etc.

    Exchange rules:
      • Options: derived from symbol prefix via _option_exchange()
            SENSEX/BANKEX → BFO   |   everything else → NFO
      • Gap Fade equities  → NSE
      • EMA Swing equities → NSE
    """
    sym_exchange: dict[str, str] = {}

    def _add_opt(symbol: str) -> None:
        if symbol:
            sym_exchange[symbol] = _option_exchange(symbol)

    def _add_eq(symbol: str) -> None:
        if symbol:
            sym_exchange[symbol] = "NSE"

    # ── Options bots ─────────────────────────────────────────────────────────
    for key in ("NIFTY_BB_OB", "NIFTY_TS", "SENSEX_TS"):
        state = _active_state(key)
        if not state:
            continue
        if key == "NIFTY_BB_OB":
            t = state.get("active_trade")
            if t:
                _add_opt(t.get("symbol", ""))
        else:
            for leg_dict in state.get("active_trades", {}).values():
                if leg_dict and isinstance(leg_dict, dict):
                    _add_opt(leg_dict.get("symbol", ""))

    ce_state = _active_state("NIFTY_BB_CE") or {}
    if ce_state.get("active_trade"):
        _add_opt(ce_state["active_trade"].get("symbol", ""))

    # HTF PO3 bot — two independent state machines keyed by index symbol
    po3_state = _active_state("HTF_PO3")
    if po3_state:
        for sym_key in ("NIFTY", "BANKNIFTY"):
            instrument = po3_state.get(sym_key, {})
            if isinstance(instrument, dict):
                active = instrument.get("active")
                if active and isinstance(active, dict):
                    _add_opt(active.get("symbol", ""))

    # BNF BB Opening Candle bot — three simultaneous legs (BNF CE, BNF PE, SENSEX PE)
    bnf_oc_state = _active_state("BNF_BB_OC")
    if bnf_oc_state:
        for leg_data in bnf_oc_state.get("legs", {}).values():
            if isinstance(leg_data, dict) and leg_data.get("status") == "ACTIVE":
                _add_opt(leg_data.get("symbol", ""))

    # BB Mean Reversion bot
    bbmr_state = _active_state("BB_MEAN_REV")
    if bbmr_state:
        t = bbmr_state.get("active_trade")
        if t and isinstance(t, dict):
            _add_opt(t.get("symbol", ""))

    # HA Options bot — RETIRED 2026-07-10, failed Stage 11 paper-trading gate

    # NTS + OBI Gate bot — single option leg (ATM CE)
    nts_obi_state = _active_state("NTS_OBI")
    if nts_obi_state:
        trade = nts_obi_state.get("active_trade")
        if trade and isinstance(trade, dict):
            _add_opt(trade.get("symbol", ""))

    # NIFTY EMA Spread — long + short legs (2-leg debit spread)
    nifty_ema_spread_state = _active_state("NIFTY_EMA_SPREAD")
    if nifty_ema_spread_state:
        pos = nifty_ema_spread_state.get("position")
        if pos and isinstance(pos, dict):
            _add_opt(pos.get("long_sym",  ""))
            _add_opt(pos.get("short_sym", ""))

    # BANKNIFTY EMA Spread — long + short legs
    bnf_ema_spread_state = _active_state("BANKNIFTY_EMA_SPREAD")
    if bnf_ema_spread_state:
        pos = bnf_ema_spread_state.get("position")
        if pos and isinstance(pos, dict):
            _add_opt(pos.get("long_sym",  ""))
            _add_opt(pos.get("short_sym", ""))

    # SENSEX EMA Spread — long + short legs
    sensex_ema_spread_state = _active_state("SENSEX_EMA_SPREAD")
    if sensex_ema_spread_state:
        pos = sensex_ema_spread_state.get("position")
        if pos and isinstance(pos, dict):
            _add_opt(pos.get("long_sym",  ""))
            _add_opt(pos.get("short_sym", ""))

    # NIFTY MACD Map bot — independent PE and CE legs
    macd_map_state = _active_state("NIFTY_MACD_MAP")
    if macd_map_state:
        for leg_key in ("active_pe", "active_ce"):
            t = macd_map_state.get(leg_key)
            if t and isinstance(t, dict):
                _add_opt(t.get("symbol", ""))

    # MACD M2 Sell Options bot — multi-instrument, keyed by instrument name
    macd_m2_state = _active_state("MACD_M2_SELL")
    if macd_m2_state:
        for pos in macd_m2_state.get("positions", {}).values():
            if isinstance(pos, dict):
                _add_opt(pos.get("opt_symbol", ""))

    # ── Equity bots ───────────────────────────────────────────────────────────
    # Pre-Open Gap Fade — equity positions on NSE (open between 09:15–10:00)
    # Gap Fade Pre-Open — RETIRED 2026-06-24
    # Gap Fade EOD — RETIRED 2026-06-04
    # EMA Swing Scanner — RETIRED 2026-06-04

    # Equity OBI bot — active positions and ghosts
    # equity_obi_state removed — RETIRED 2026-06-19

    # VP Swing Screener (60-min) — equity long positions on NSE
    vp_swing_state = _active_state("VP_SWING_SCREENER")
    if vp_swing_state:
        for pos in vp_swing_state.get("open_positions", []):
            if isinstance(pos, dict):
                _add_eq(pos.get("symbol", ""))

    # VP Swing Screener (Daily) — equity long positions on NSE
    vp_swing_daily_state = _active_state("VP_SWING_SCREENER_DAILY")
    if vp_swing_daily_state:
        for pos in vp_swing_daily_state.get("open_positions", []):
            if isinstance(pos, dict):
                _add_eq(pos.get("symbol", ""))

    # NIFTY Microcap Screener — equity long positions on NSE, plus symbols
    # that fell out of the top decile (still need an LTP for the dashboard's
    # "Confirm Exit" price)
    # Read live from rebalance_db, not the JSON cache -- a same-day Confirm
    # writes straight to the DB and must get an LTP this render, not only
    # after tomorrow's scan resyncs the cache.
    for pos in _microcap_db().list_open_positions():
        _add_eq(pos.get("symbol", ""))

    # NIFTY50 Screener — same reasoning as NIFTY Microcap Screener above,
    # own rebalance_db, own top-20% ranking.
    for pos in _nifty50_db().list_open_positions():
        _add_eq(pos.get("symbol", ""))

    # ── NIFTY Iron Fly Weekly — 4 NRML legs (SELL CE, SELL PE, BUY CE, BUY PE) ─
    iron_fly_state = _active_state("IRON_FLY_WEEKLY")
    if iron_fly_state and not iron_fly_state.get("closed", True):
        legs = iron_fly_state.get("legs", {})
        for leg_key in ("sell_ce", "sell_pe", "buy_ce", "buy_pe"):
            leg = legs.get(leg_key, {})
            _add_opt(leg.get("symbol", ""))

    # ── SENSEX Iron Fly Weekly — 4 NRML legs (BFO; _add_opt routes SENSEX* → BFO) ─
    sensex_if_state = _active_state("SENSEX_IRON_FLY_WEEKLY")
    if sensex_if_state and not sensex_if_state.get("closed", True):
        legs = sensex_if_state.get("legs", {})
        for leg_key in ("sell_ce", "sell_pe", "buy_ce", "buy_pe"):
            leg = legs.get(leg_key, {})
            _add_opt(leg.get("symbol", ""))

    # ── BANKNIFTY Iron Fly Monthly — 4 NRML legs ──────────────────────────────
    bnf_if_state = _active_state("BNF_IRON_FLY_MONTHLY")
    if bnf_if_state and not bnf_if_state.get("closed", True):
        legs = bnf_if_state.get("legs", {})
        for leg_key in ("sell_ce", "sell_pe", "buy_ce", "buy_pe"):
            leg = legs.get(leg_key, {})
            _add_opt(leg.get("symbol", ""))

    # ── NIFTY ATM Straddle Scalp — 2 MIS legs (SELL CE, SELL PE) ──────────────
    straddle_state = _active_state("NIFTY_ATM_STRADDLE")
    if (straddle_state and not straddle_state.get("closed", True)
            and straddle_state.get("trade_date") == datetime.now().date().isoformat()):
        legs = straddle_state.get("legs", {})
        for leg_key in ("sell_ce", "sell_pe"):
            leg = legs.get(leg_key, {})
            _add_opt(leg.get("symbol", ""))

    # ── Flat Blue Line Monthly — 6 NRML legs per instrument (NIFTY + BANKNIFTY) ─
    fbl_state = _active_state("FLAT_BLUE_LINE_MONTHLY")
    if fbl_state:
        for inst in ("NIFTY", "BANKNIFTY"):
            inst_state = fbl_state.get(inst, {})
            if not inst_state.get("closed", True):
                legs = inst_state.get("legs", {})
                for leg_key in ("atm_c", "atm_p", "sc", "sp", "hc", "hp"):
                    leg = legs.get(leg_key, {})
                    _add_opt(leg.get("symbol", ""))

    # ── NIFTY MA Cross Seller — 1 NRML leg (overnight ATM CE or PE) ───────────
    ma_cross_state = _active_state("NIFTY_MA_CROSS_SELLER")
    if ma_cross_state:
        t = ma_cross_state.get("active_trade")
        if t and isinstance(t, dict):
            _add_opt(t.get("symbol", ""))

    # ── NIFTY GEX ICT V2 — 1 MIS leg (breakout ATM CE or PE) ──────────────────
    gex_ict_v2_state = _active_state("NIFTY_GEX_ICT_V2")
    if gex_ict_v2_state:
        t = gex_ict_v2_state.get("active_trade")
        if t and isinstance(t, dict):
            _add_opt(t.get("symbol", ""))

    # ── BANKNIFTY Trend Pullback Positional — 1 NRML leg (SELL ATM CE/PE) ─────
    bnf_tpp_state = _active_state("BANKNIFTY_TREND_PULLBACK_POSITIONAL")
    if bnf_tpp_state:
        pos = bnf_tpp_state.get("position")
        if pos and isinstance(pos, dict):
            _add_opt(pos.get("opt_symbol", ""))

    return sym_exchange


def _tick(ok: bool) -> str:
    return "✅" if ok else "❌"


def _pnl_str(val: float, show_sign: bool = True) -> str:
    sign  = "+" if val > 0 and show_sign else ""
    color = "#00e599" if val > 0 else ("#f87171" if val < 0 else "#86a3c6")
    return f'<span style="color:{color};font-weight:700">{sign}₹{val:,.0f}</span>'


def _entry_window_open(window_str: str) -> bool:
    """Parse 'HH:MM–HH:MM' and check if now is within it."""
    try:
        parts   = window_str.replace("–", "-").split("-")
        sh, sm  = map(int, parts[0].strip().split(":"))
        eh, em  = map(int, parts[1].strip().split(":"))
        now_min = datetime.now().hour * 60 + datetime.now().minute
        return (sh * 60 + sm) <= now_min <= (eh * 60 + em)
    except Exception:
        return False


def _bb_progress(close: float, lower: float, upper: float) -> tuple[float, str]:
    """Return (0–1 progress value, band description) for the BB visual."""
    span = upper - lower
    if span <= 0:
        return 0.5, "—"
    pct = (close - lower) / span
    pct = max(0.0, min(1.0, pct))
    label_zone = (
        "🔴 Above upper (OVERBOUGHT)" if close > upper else
        "🟢 Below lower (OVERSOLD)"   if close < lower else
        "⚪ Inside bands"
    )
    return pct, label_zone


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 1 — BOT HEARTBEATS
# ══════════════════════════════════════════════════════════════════════════════

def render_heartbeats():
    st.subheader("🤖 Bot Heartbeats")

    keys_in_order = [
        # Options bots (intraday)
        "NIFTY_BB_CE", "NIFTY_BB_OB", "NIFTY_TS", "SENSEX_TS", "HTF_PO3",
        "BNF_BB_OC", "BB_MEAN_REV", "NIFTY_MACD_MAP", "NIFTY_EOD_HOLD", "NTS_OBI",
        "NIFTY_EMA_SPREAD", "BANKNIFTY_EMA_SPREAD", "SENSEX_EMA_SPREAD",
        "IRON_FLY_WEEKLY", "SENSEX_IRON_FLY_WEEKLY", "BNF_IRON_FLY_MONTHLY",
        "MACD_M2_SELL", "NIFTY_ATM_STRADDLE", "ATM_POC_REVERSION",
        # Stock bots
        # "GAP_FADE",  # RETIRED 2026-06-24
        # "GAP_FADE_EOD", "EMA_SWING",  # RETIRED 2026-06-04
        # "EQUITY_OBI",  # RETIRED 2026-06-19
    ]

    # ── Header ────────────────────────────────────────────────────────────────
    hdr = st.columns([0.4, 3.2, 2.2, 5.2])
    hdr[0].markdown("<small>**●**</small>", unsafe_allow_html=True)
    hdr[1].markdown("<small>**Bot**</small>", unsafe_allow_html=True)
    hdr[2].markdown("<small>**Status**</small>", unsafe_allow_html=True)
    hdr[3].markdown("<small>**Research / Notes**</small>", unsafe_allow_html=True)
    st.markdown("<hr style='margin:2px 0 6px 0; opacity:0.3'>", unsafe_allow_html=True)

    for key in keys_in_order:
        meta = BOT_META[key]

        # ── Determine status for each bot type ────────────────────────────────
        state = _load(STATE_FILES[key])
        if not state:
            dot, status, color = "⚫", "OFFLINE", "#f87171"
        else:
            ts_key = "last_update" if "last_update" in state else "updated_at"
            _, label = _staleness(state.get(ts_key, ""))
            # Strip the leading emoji from the label — we render it separately
            time_part = label.split(" ", 1)[1] if " " in label else label
            if "🟢" in label:
                dot, status, color = "🟢", time_part, "#4ade80"
            elif "🟡" in label:
                dot, status, color = "🟡", time_part, "#fbbf24"
            else:
                dot, status, color = "🔴", time_part, "#f87171"

        # ── Render one row ────────────────────────────────────────────────────
        row = st.columns([0.4, 3.2, 2.2, 5.2])
        row[0].markdown(dot)
        row[1].markdown(f"**{meta['name']}**")
        row[2].markdown(
            f"<span style='color:{color}; font-size:0.88em'>{status}</span>",
            unsafe_allow_html=True,
        )
        row[3].markdown(
            f"<span style='color:#9ca3af; font-size:0.82em'>{meta['research']}</span>",
            unsafe_allow_html=True,
        )
        st.markdown("<hr style='margin:3px 0; opacity:0.12'>", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS — today's-trades DB loader and rich card renderer
# ══════════════════════════════════════════════════════════════════════════════

@st.cache_data(ttl="2s")
def _load_today_trades(bot_name: str) -> list[dict]:
    """Return today's completed trades for *bot_name* from performance.db.

    Columns returned (all present; missing DB columns return None):
        symbol, direction, option_type, entry_time, exit_time,
        entry_price, exit_price, quantity, lots, lot_size,
        gross_pnl, exit_reason, hold_duration_mins, decay_pct, won, source
    """
    import sqlite3
    db_path = LOGS_DIR / "performance.db"
    if not db_path.exists():
        return []
    try:
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cur  = conn.cursor()
        cur.execute(
            """SELECT symbol, direction, option_type, entry_time, exit_time,
                      entry_price, exit_price, quantity, lots, lot_size,
                      gross_pnl, net_pnl, exit_reason, hold_duration_mins, decay_pct, won, source
               FROM trades
               WHERE bot_name = ? AND trade_date = date('now', 'localtime')
               ORDER BY entry_time""",
            (bot_name,),
        )
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        return rows
    except Exception:
        return []


def _render_today_trades_detail(trades: list[dict], compact: bool = False) -> None:
    """Render today's completed trades from performance.db as a styled dashboard section.

    compact=True  → summary table (equity / multi-trade bots, 3+ trades).
    compact=False → metric cards (single/dual-trade options bots, ≤2 trades).

    Renders nothing when *trades* is empty.
    """
    if not trades:
        return

    n = len(trades)
    label = "Today's completed trades" if n > 1 else "Today's completed trade"
    st.markdown(
        f'<div style="display:flex;align-items:center;gap:8px;margin:14px 0 10px;">'
        f'<span style="font-size:12px;font-weight:500;color:#8b9bb4;'
        f'text-transform:uppercase;letter-spacing:0.05em;">{label}</span>'
        f'<hr style="flex:1;border:none;border-top:1px solid rgba(128,128,128,0.2);margin:0 0 0 8px;">'
        f'</div>',
        unsafe_allow_html=True,
    )

    if compact or n > 2:
        # ── Compact table view (equity / high-frequency bots) ──────────────────
        rows = []
        for t in trades:
            gross   = float(t.get("gross_pnl") or 0)
            net     = t.get("net_pnl")
            net_val = float(net) if net is not None else None
            opt     = (t.get("option_type") or "").upper()
            dir_str = (t.get("direction") or "").upper()
            side    = f"{dir_str} {opt}".strip() if opt else dir_str
            rows.append({
                "Symbol":   t.get("symbol", ""),
                "Side":     side,
                "Entry ₹":  round(float(t.get("entry_price") or 0), 2),
                "Exit ₹":   round(float(t.get("exit_price") or 0), 2),
                "Qty":      t.get("quantity") or 0,
                "Dur (min)": t.get("hold_duration_mins") or 0,
                "Gross P&L": round(gross, 0),
                "Net P&L":  round(net_val, 0) if net_val is not None else round(gross, 0),
                "Reason":   t.get("exit_reason") or "—",
            })
        import pandas as pd
        df = pd.DataFrame(rows)
        pnl_col = "Net P&L"
        st.dataframe(
            df.style
              .map(lambda v: "color: #4ade80; font-weight:600" if v > 0
                             else ("color: #f87171; font-weight:600" if v < 0 else ""),
                   subset=["Gross P&L", "Net P&L"])
              .format({"Entry ₹": "₹{:.2f}", "Exit ₹": "₹{:.2f}",
                       "Gross P&L": lambda v: f"+₹{v:,.0f}" if v >= 0 else f"-₹{abs(v):,.0f}",
                       "Net P&L":   lambda v: f"+₹{v:,.0f}" if v >= 0 else f"-₹{abs(v):,.0f}"}),
            width="stretch", hide_index=True,
        )
        net_total   = sum(float(t.get("net_pnl") or t.get("gross_pnl") or 0) for t in trades)
        gross_total = sum(float(t.get("gross_pnl") or 0) for t in trades)
        wins  = sum(1 for t in trades if t.get("won", 0))
        sc1, sc2, sc3 = st.columns(3)
        pnl_dir = "normal" if net_total >= 0 else "inverse"
        cost_total = gross_total - net_total
        cost_str   = f"  (cost ₹{cost_total:,.0f})" if abs(cost_total) > 1 else ""
        sc1.metric("Total Net P&L",
                   f"{'+'if net_total>=0 else ''}₹{net_total:,.0f}",
                   delta=f"gross ₹{gross_total:+,.0f}{cost_str}",
                   delta_color=pnl_dir)
        sc2.metric("Trades Today", n)
        sc3.metric("Win / Loss", f"{wins} / {n - wins}")
    else:
        # ── Rich card view (single-trade or dual-leg options bots) ────────────
        for t in trades:
            won       = bool(t.get("won", 0))
            gross     = float(t.get("gross_pnl") or 0)
            _net      = t.get("net_pnl")
            net       = float(_net) if _net is not None else None
            entry_p   = float(t.get("entry_price") or 0)
            exit_p    = float(t.get("exit_price") or 0)
            qty       = int(t.get("quantity") or 0)
            lots      = t.get("lots")
            lot_size  = t.get("lot_size")
            dur       = t.get("hold_duration_mins") or 0
            decay     = t.get("decay_pct")
            reason    = t.get("exit_reason") or "—"
            opt_type  = (t.get("option_type") or "").upper()
            direction = (t.get("direction") or "").upper()
            symbol    = t.get("symbol", "")
            source    = t.get("source") or "paper"
            entry_t   = (t.get("entry_time") or "")[:16].replace("T", " ")
            exit_t    = (t.get("exit_time") or "")[:16].replace("T", " ")
            pnl_sign  = "+" if gross >= 0 else ""
            side_lbl  = f"{direction} {opt_type}".strip() if opt_type else direction
            outcome   = "🟢 WIN" if won else "🔴 LOSS"

            with st.container(border=True):
                h1, h2, h3 = st.columns([4, 1, 1])
                h1.markdown(f"**{symbol}**")
                h2.markdown(f"`{side_lbl}`")
                h3.markdown(f"**{outcome}**")

                t1, t2, t3, t4, t5, t6 = st.columns(6)
                t1.metric("Entry ₹", f"{entry_p:.2f}", help=f"at {entry_t}")
                t2.metric("Exit ₹",  f"{exit_p:.2f}",  help=f"at {exit_t}")
                qty_help = f"{lots}L × {lot_size}" if lots and lot_size else str(qty)
                t3.metric("Qty", f"{qty:,}", help=qty_help)
                if decay is not None:
                    t4.metric("Decay %",  f"{decay:+.2f}%")
                else:
                    move_pct = (exit_p - entry_p) / entry_p * 100 if entry_p else 0
                    t4.metric("Move %", f"{move_pct:+.2f}%")
                t5.metric("Duration", f"{dur} min")
                if net is not None:
                    cost = gross - net
                    net_sign = "+" if net >= 0 else "-"
                    t6.metric(
                        "Net P&L", f"{net_sign}₹{abs(net):,.0f}",
                        delta=f"gross ₹{gross:+,.0f}  cost ₹{cost:,.0f}",
                        delta_color="normal" if net >= 0 else "inverse",
                    )
                else:
                    t6.metric(
                        "Gross P&L", f"{pnl_sign}₹{gross:,.0f}",
                        delta_color="normal" if gross >= 0 else "inverse",
                    )
                st.caption(
                    f"Exit reason: **{reason}** &nbsp;|&nbsp; "
                    f"entry {entry_t} → exit {exit_t} &nbsp;|&nbsp; "
                    f"source: {source}"
                )


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 2 — PORTFOLIO SNAPSHOT (all bots combined)
# ══════════════════════════════════════════════════════════════════════════════

def _render_csf_table(rows: list[dict], closed: bool) -> None:
    cols = ["Bot", "Symbol", "Side", "Qty", "Entry ₹"] + (["Exit ₹", "Net ₹"] if closed else []) + ["Since"]
    money = lambda v: "—" if pd.isna(v) else f"₹{v:,.2f}"
    df = pd.DataFrame(rows)[cols]
    st.dataframe(df.style.format({c: money for c in ("Entry ₹", "Exit ₹", "Net ₹") if c in cols}
                                 | {"Qty": lambda v: "—" if pd.isna(v) else f"{v:,.0f}"}),
                 width="stretch", hide_index=True)


def _render_csf_mode(open_count: int, closed_rows: list[dict], booked: float, empty_text: str) -> None:
    """One mode's cs_fyers rows with its own totals. Live and paper are never added together."""
    if not open_count and not closed_rows and not booked:
        st.caption(empty_text)
        return
    nets = [r["Net ₹"] for r in closed_rows if r["Net ₹"] is not None]
    c1, c2, c3 = st.columns(3)
    c1.metric("Open legs", open_count)
    c2.metric("Closed today", len(closed_rows))
    c3.metric("Realised today (net)", f"₹{booked:+,.0f}", help="After costs. The same figure as on the Live Board.")
    if abs(booked - sum(nets)) >= 1:
        st.caption(f"₹{booked - sum(nets):+,.0f} of this was booked on legs already closed inside positions that "
                   "are still open. Those legs are listed here once the whole position closes.")
    if closed_rows:
        st.markdown("**Closed today**")
        _render_csf_table(closed_rows, closed=True)
    if len(nets) < len(closed_rows):
        st.caption(f"{len(closed_rows) - len(nets)} closed leg(s) have no net P&L of their own and are not in the total.")


def _active_state(key: str) -> dict | None:
    """A bot's state for the Overview; nothing once the bot is retired."""
    from live_trading import live_board

    path = STATE_FILES.get(key)
    return None if live_board.retired_state(key, path) else _load(path)


def _render_csf_open(legs: list[dict], empty_text: str) -> None:
    """Open cs_fyers legs as the Live Board has them. Live and paper are never added together."""
    if not legs:
        st.caption(empty_text)
        return
    priced = [x["MTM ₹"] for x in legs if x["MTM ₹"] is not None]
    st.metric("Open MTM (gross, as on the Live Board)", f"₹{sum(priced):+,.0f}" if priced else "—",
              help=f"{len(legs) - len(priced)} leg(s) without a live price are left out.")
    money = lambda v: "—" if pd.isna(v) else f"₹{v:,.2f}"
    df = pd.DataFrame(legs)[["Bot", "Symbol", "Side", "Qty", "Entry ₹", "LTP ₹", "MTM ₹"]]
    st.dataframe(df.style.format({"Entry ₹": money, "LTP ₹": money, "MTM ₹": money,
                                  "Qty": lambda v: "—" if pd.isna(v) else f"{v:,.0f}"}),
                 width="stretch", hide_index=True)


def _render_csf_sections() -> None:
    """Live (real money) from cs_fyers, then the start of the Paper section with the cs_fyers paper bots."""
    from live_trading import live_board
    from live_trading.csf_snapshot import LIVE, PAPER, collect
    _, closed_rows, warnings = collect(SPIKE_FADE_LOGS)
    board, _ = live_board.current_rows(SPIKE_FADE_LOGS, BOT_LOG_DIR, datetime.now())
    csf_keys = {b.key for b in live_board.ROSTER if not b.openalgo}
    mine = [r for r in board if r.key in csf_keys]
    legs = live_board.open_legs(mine)
    booked = lambda mode: sum(r.realised or 0 for r in mine if r.mode == mode)
    pick = lambda rows, mode: [r for r in rows if r["Mode"] == mode]

    st.markdown("### 🔴 Live (real money)")
    _render_csf_open(pick(legs, LIVE), "No open live positions.")
    _render_csf_mode(len(pick(legs, LIVE)), pick(closed_rows, LIVE), booked(LIVE), "No live trades closed today.")
    st.markdown("---")
    st.markdown("### 📝 Paper")
    st.markdown("#### cs_fyers bots")
    _render_csf_open(pick(legs, PAPER), "No open paper positions.")
    _render_csf_mode(len(pick(legs, PAPER)), pick(closed_rows, PAPER), booked(PAPER), "No paper trades closed today.")
    for warning in warnings:
        st.caption(f"⚠️ {warning}")
    st.markdown("---")
    st.markdown("#### OpenAlgo sandbox bots")


def render_portfolio_snapshot(ltps: dict, positionbook: dict | None = None):
    st.subheader("💰 Portfolio Snapshot")

    # ── Ground truth: use pre-fetched positionbook (avoids duplicate HTTP call) ─
    if positionbook is None:
        positionbook = _fetch_positionbook_full()
    pb_available = bool(positionbook)

    state_symbols: set[str] = set()
    open_state_symbols: set[str] = set()  # symbols with active open state (per-bot guard for closed fallback)
    open_rows   = []   # live positions — show LTP, SL, TGT, live MTM
    closed_rows = []   # realised positions — show Exit ₹, Reason, Net P&L

    def _pb_is_open(sym: str) -> bool:
        if not pb_available: return True
        entry = positionbook.get(sym)
        return entry is not None and entry["quantity"] != 0

    def _pb_ltp(sym: str, fallback: float) -> float:
        entry = positionbook.get(sym)
        if entry and entry["ltp"]: return entry["ltp"]
        return ltps.get(sym, fallback)

    def _pb_pnl(sym: str) -> float | None:
        entry = positionbook.get(sym)
        if entry and entry["quantity"] == 0: return entry["pnl"]
        return None

    def _pb_avg(sym: str) -> float:
        entry = positionbook.get(sym)
        return entry["average_price"] if entry else 0.0

    def _add_open(bot, sym, side, entry, ltp, sl, tgt, qty, pnl, since):
        state_symbols.add(sym)
        open_state_symbols.add(sym)
        if pb_available and sym in positionbook and positionbook[sym]["quantity"] == 0:
            broker_pnl = positionbook[sym]["pnl"]
            broker_avg = positionbook[sym]["average_price"]
            exit_px = broker_avg if broker_avg else ltp
            closed_rows.append({
                "Bot": bot, "Symbol": sym, "Side": side,
                "Entry ₹": entry, "Exit ₹": exit_px,
                "Qty": qty, "Net P&L ₹": broker_pnl,
                "Reason": "⚠️ state stale (broker: flat)",
            })
            return
        open_rows.append({
            "Bot": bot, "Symbol": sym, "Side": side,
            "Entry ₹": entry, "LTP ₹": ltp, "SL ₹": sl, "TGT ₹": tgt,
            "Qty": qty, "MTM ₹": pnl, "Since": since,
        })

    def _add_closed(bot, sym, side, entry, exit_px, qty, net_pnl, reason):
        # Callers pass the leg's gross P&L from bot state. The sandbox
        # positionbook P&L used to override it, but that figure is per symbol,
        # summed across every bot that traded the symbol today, so it leaked
        # one bot's P&L into another's row (fixed 2026-10-07). Deduct the
        # leg's round-trip charges with the trade_logger formula instead.
        state_symbols.add(sym)
        final_pnl = net_pnl
        try:
            from live_trading.shared.trade_logger import _cost_round_trip
            if net_pnl is not None and entry and exit_px is not None and qty:
                _dir = "buy" if re.search(r"\b(BUY|LONG)\b", str(side).upper()) else "sell"
                _inst = next((i for i in ("BANKNIFTY", "SENSEX", "BANKEX", "NIFTY")
                              if str(sym).upper().split(":")[-1].startswith(i)), "NIFTY")
                final_pnl = net_pnl - _cost_round_trip(
                    float(entry), float(exit_px), int(qty), 1, _inst, _dir)
        except Exception:
            pass
        closed_rows.append({
            "Bot": bot, "Symbol": sym, "Side": side,
            "Entry ₹": entry, "Exit ₹": exit_px,
            "Qty": qty, "Net P&L ₹": final_pnl, "Reason": reason,
        })

    def _add_closed_from_db(bot, sym, side, entry, exit_px, qty, pnl, reason):
        """Like _add_closed but trusts the passed pnl directly (no positionbook override).
        Use when the source is performance_db, which is always more reliable than sandbox P&L."""
        state_symbols.add(sym)
        closed_rows.append({
            "Bot": bot, "Symbol": sym, "Side": side,
            "Entry ₹": entry, "Exit ₹": exit_px,
            "Qty": qty, "Net P&L ₹": pnl, "Reason": reason,
        })

    def _strategy_key(bot: str) -> str:
        """Collapse a per-leg 'Bot' label down to its parent strategy name.

        Multi-leg bots label each leg as "{strategy} ({leg_id})", e.g.
        "FBL NIFTY (atm_c)", "BNF IF (sc)", "Iron Fly (sell_ce)". Stripping the
        trailing parenthetical groups simultaneous legs back into one strategy
        so combined MTM can be shown instead of a row per leg. Single-leg bots
        (no parenthetical suffix) pass through unchanged and form size-1 groups.
        """
        return re.sub(r"\s*\([^)]*\)\s*$", "", bot).strip()

    def _group_rows_by_strategy(rows: list[dict]) -> "OrderedDict[str, list[dict]]":
        """Bucket rows (open or closed) by parent strategy, preserving first-seen order."""
        groups: "OrderedDict[str, list[dict]]" = OrderedDict()
        for r in rows:
            groups.setdefault(_strategy_key(r["Bot"]), []).append(r)
        return groups

    def _summarize_strategy(strategy: str, legs: list[dict]) -> dict:
        """Combined-MTM summary row for one strategy's open legs."""
        since_set = {r["Since"] for r in legs}
        since = next(iter(since_set)) if len(since_set) == 1 else "multiple"
        return {
            "Strategy": strategy, "Legs": len(legs),
            "Combined MTM ₹": sum(r["MTM ₹"] for r in legs), "Since": since,
        }

    def _summarize_closed_strategy(strategy: str, legs: list[dict]) -> dict:
        """Combined-P&L summary row for one strategy's closed legs."""
        reason_set = {r["Reason"] for r in legs}
        reason = next(iter(reason_set)) if len(reason_set) == 1 else "multiple"
        return {
            "Strategy": strategy, "Legs": len(legs),
            "Combined P&L ₹": sum(r["Net P&L ₹"] for r in legs), "Reason": reason,
        }

    # (Rest of the bot-specific logic follows below)
    # _load_today_trades is now a module-level function above render_portfolio_snapshot.

    # ── BB Overbought ──────────────────────────────────────────────────────────
    state = _active_state("NIFTY_BB_OB")
    if state:
        t = state.get("active_trade")
        if t:
            sym   = t.get("symbol", "")
            entry = float(t.get("entry_prem", 0))
            sl    = float(t.get("sl_prem", 0))
            e4    = float(t.get("e4_target", entry * 0.7))
            qty   = int(t.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (entry - ltp) * qty
            since = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open("BB Overbought", sym, "SELL PE", entry, ltp, sl, e4, qty, pnl, since)

    # ── Nifty BB Call Sell ─────────────────────────────────────────────────────
    state = _active_state("NIFTY_BB_CE") or {}
    t = state.get("active_trade")
    if t:
        entry, qty = float(t["entry"]), int(t["qty"])
        ltp = ltps.get(t["symbol"], entry)
        _add_open("BB Call Sell", t["symbol"], "SELL CE", entry, ltp, float(t["stop"]), float(t["target"]), qty,
                  (entry - ltp) * qty, t.get("entry_time", "")[:16].replace("T", " "))
    for t in _load_today_trades("nifty_bb_ce_sell_bot"):
        _add_closed_from_db("BB Call Sell", t["symbol"], "SELL CE", t["entry_price"], t["exit_price"],
                            t["quantity"], t["net_pnl"] if t.get("net_pnl") is not None else t["gross_pnl"],
                            t["exit_reason"])

    # ── Nifty Trend Seller ─────────────────────────────────────────────────────
    state = _active_state("NIFTY_TS")
    if state:
        for leg, t in state.get("active_trades", {}).items():
            if not t:
                continue
            sym   = t.get("symbol", "")
            entry = float(t.get("entry_prem", 0))
            sl    = float(t.get("sl_prem", 0))
            qty   = int(t.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (entry - ltp) * qty
            since = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open(f"Nifty TS ({leg})", sym, f"SELL {leg}", entry, ltp, sl, sl / 2, qty, pnl, since)
        # Closed today — state clears active_trades on exit; fall back to performance_db
        for t in _load_today_trades("nifty_trend_seller_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = "PE" if sym.upper().endswith("PE") else "CE"
                _add_closed_from_db(
                    f"Nifty TS ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── SENSEX Trend Seller ────────────────────────────────────────────────────
    state = _active_state("SENSEX_TS")
    if state:
        ce = state.get("active_trades", {}).get("CE")
        if ce:
            sym   = ce.get("symbol", "")
            entry = float(ce.get("entry_prem", 0))
            sl    = float(ce.get("sl_prem", 0))
            qty   = int(ce.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (entry - ltp) * qty
            since = ce.get("entry_time", "")[:16].replace("T", " ")
            _add_open("SENSEX TS (CE)", sym, "SELL CE", entry, ltp, sl, sl / 2, qty, pnl, since)
        # Closed today — fall back to performance_db
        for t in _load_today_trades("sensex_trend_seller_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                _add_closed_from_db(
                    "SENSEX TS (CE)", sym, "SELL CE",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── HTF PO3 ────────────────────────────────────────────────────────────────
    state = _active_state("HTF_PO3")
    if state:
        _htf_db_loaded = False  # load perf_db trades at most once per refresh
        for sym_key, label in (("NIFTY", "NIFTY PE"), ("BANKNIFTY", "BNIFTY PE")):
            instrument = state.get(sym_key, {})
            if not isinstance(instrument, dict):
                continue
            active = instrument.get("active")
            if active:
                # Position still open — show as live
                sym   = active.get("symbol", "")
                entry = float(active.get("entry_prem", 0))
                sl    = float(active.get("sl_prem", entry * 2))
                tgt   = float(active.get("tgt_prem", entry * 0.7))
                qty   = int(active.get("qty", 0))
                ltp   = ltps.get(sym, entry)
                pnl   = (entry - ltp) * qty
                since = active.get("entry_time", "")[:16].replace("T", " ")
                _add_open(f"HTF PO3 ({label})", sym, "SELL PE", entry, ltp, sl, tgt, qty, pnl, since)
            elif instrument.get("session_traded") and not _htf_db_loaded:
                # Traded and closed today — state doesn't retain the symbol after
                # close, so read from performance_db (authoritative P&L).
                _htf_db_loaded = True  # prevent duplicate rows if both NIFTY & BNF were traded
                for t in _load_today_trades("htf_po3_bot"):
                    sym = t["symbol"]
                    lbl = "BNIFTY PE" if "BANKNIFTY" in sym.upper() else "NIFTY PE"
                    _add_closed_from_db(
                        f"HTF PO3 ({lbl})", sym, "SELL",
                        t["entry_price"], t["exit_price"],
                        t["quantity"], t["gross_pnl"], t["exit_reason"],
                    )

    # ── BankNifty BB Opening Candle (3 independent simultaneous legs) ──────────
    state = _active_state("BNF_BB_OC")
    if state and state.get("legs"):
        legs = state["legs"]
        any_closed_today = False
        for leg_key, leg_label, opt_type in (
            ("BNF_CE",    "BANKNIFTY CE", "CE"),
            ("BNF_PE",    "BANKNIFTY PE", "PE"),
            ("SENSEX_PE", "SENSEX PE",    "PE"),
        ):
            leg = legs.get(leg_key, {})
            if not isinstance(leg, dict):
                continue
            status = leg.get("status", "")
            if status == "ACTIVE":
                sym   = leg.get("symbol", "")
                entry = float(leg.get("fill_price", 0))
                sl    = float(leg.get("sl_price", 0))
                tgt   = float((leg.get("bb_now") or {}).get("sma", 0))
                qty   = int(leg.get("qty", 0))
                ltp   = ltps.get(sym, entry)
                pnl   = (entry - ltp) * qty
                since = (leg.get("entry_time") or "")[:16].replace("T", " ")
                _add_open(f"BNF BB OC ({leg_label})", sym, f"SELL {opt_type}", entry, ltp, sl, tgt, qty, pnl, since)
            elif status == "CLOSED":
                any_closed_today = True
        if any_closed_today:
            # Legs close independently and the state doesn't retain exit price/time
            # once CLOSED — use performance_db as the authoritative source, same as
            # every other bot's "closed today" fallback.
            for t in _load_today_trades("banknifty_bb_opening_candle_bot"):
                sym      = t["symbol"]
                opt_type = "PE" if sym.upper().endswith("PE") else "CE"
                _add_closed_from_db(
                    f"BNF BB OC ({opt_type})", sym, "SELL",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── HA Options Bot — RETIRED 2026-07-10, failed Stage 11 paper-trading gate ─

    # ── BB Mean Reversion ─────────────────────────────────────────────────────
    state = _active_state("BB_MEAN_REV")
    if state:
        t = state.get("active_trade")
        if t and isinstance(t, dict):
            sym   = t.get("symbol", "")
            entry = float(t.get("entry_opt", 0))   # the bot BUYS this put
            sl    = float(t.get("sl_opt", 0))
            tgt   = float(t.get("tp_opt", 0))
            qty   = int(t.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (ltp - entry) * qty if entry else 0.0
            since = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open("BB Mean Rev", sym, "BUY PE", entry, ltp, sl, tgt, qty, pnl, since)
        # Closed today — fall back to performance_db
        for t in _load_today_trades("bb_mean_reversion_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = "PE" if sym.upper().endswith("PE") else "CE"
                _add_closed_from_db(
                    f"BB Mean Rev ({opt})", sym, f"BUY {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── NTS + OBI Gate ────────────────────────────────────────────────────────
    state = _active_state("NTS_OBI")
    if state:
        t = state.get("active_trade")
        if t and isinstance(t, dict):
            sym   = t.get("symbol", "")
            entry = float(t.get("entry_prem", 0))
            sl    = float(t.get("sl_prem", 0))
            qty   = int(t.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (entry - ltp) * qty
            since = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open("NTS+OBI", sym, "SELL CE", entry, ltp, sl, 0.0, qty, pnl, since)
        # Closed today — fall back to performance_db
        for t in _load_today_trades("NTS_OBI"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                _add_closed_from_db(
                    "NTS+OBI", sym, "SELL CE",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── NIFTY MACD Map ─────────────────────────────────────────────────────────
    state = _active_state("NIFTY_MACD_MAP")
    if state:
        for leg_key, label in (("active_pe", "SELL PE"), ("active_ce", "SELL CE")):
            t = state.get(leg_key)
            if not t or not isinstance(t, dict):
                continue
            sym   = t.get("symbol", "")
            entry = float(t.get("entry_prem", 0))
            sl    = float(t.get("sl_prem", 0))
            qty   = int(t.get("qty", 0))
            ltp   = ltps.get(sym, entry)
            pnl   = (entry - ltp) * qty
            since = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open(f"MACD Map ({leg_key[-2:].upper()})", sym, label, entry, ltp, sl, 0.0, qty, pnl, since)
        # Closed today — state clears active_pe/active_ce on exit; fall back to performance_db
        for t in _load_today_trades("nifty_macd_map_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = "PE" if sym.upper().endswith("PE") else "CE"
                _add_closed_from_db(
                    f"MACD Map ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── BANKNIFTY Trend Pullback Positional (NRML positional, single ATM leg) ──
    state = _active_state("BANKNIFTY_TREND_PULLBACK_POSITIONAL")
    if state:
        pos = state.get("position")
        if pos and isinstance(pos, dict):
            sym      = pos.get("opt_symbol", "")
            opt_type = pos.get("opt_type", "?")
            entry    = float(pos.get("credit", 0))
            sl       = float(pos.get("sl_level", 0))
            tgt      = float(pos.get("tgt_level", 0))
            qty      = int(pos.get("quantity", 0))
            ltp      = ltps.get(sym, entry)
            pnl      = (entry - ltp) * qty
            since    = (pos.get("entry_time") or "")[:16].replace("T", " ")
            _add_open(f"BNF Trend Pullback ({opt_type})", sym, f"SELL {opt_type}",
                      entry, ltp, sl, tgt, qty, pnl, since)
        # Closed today — state clears position on exit; fall back to performance_db
        for t in _load_today_trades("banknifty_trend_pullback_positional_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = "PE" if sym.upper().endswith("PE") else "CE"
                _add_closed_from_db(
                    f"BNF Trend Pullback ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── EMA Spread Bots (NRML 2-leg debit spread — long ATM + short OTM) ───────
    for _ema_key, _ema_label, _ema_bot in (
        ("NIFTY_EMA_SPREAD",    "NIFTY EMA Spread",    "nifty_ema_spread_bot"),
        ("BANKNIFTY_EMA_SPREAD","BANKNIFTY EMA Spread","banknifty_ema_spread_bot"),
        ("SENSEX_EMA_SPREAD",   "SENSEX EMA Spread",   "sensex_ema_spread_bot"),
    ):
        state = _active_state(_ema_key)
        if state:
            pos = state.get("position")
            if pos and isinstance(pos, dict):
                long_sym  = pos.get("long_sym", "")
                short_sym = pos.get("short_sym", "")
                entry_deb = float(pos.get("entry_debit", 0))
                qty       = int(pos.get("qty", 0))
                entry_t   = (pos.get("entry_time") or "")[:16].replace("T", " ")
                long_ltp  = ltps.get(long_sym, 0.0)
                short_ltp = ltps.get(short_sym, 0.0)
                spread_val= long_ltp - short_ltp
                pnl       = (spread_val - entry_deb) * qty
                _add_open(f"{_ema_label} (Long)", long_sym, "BUY  CE/PE",
                          entry_deb, long_ltp, 0.0, 0.0, qty, pnl, entry_t)
                _add_open(f"{_ema_label} (Short)", short_sym, "SELL CE/PE",
                          0.0, short_ltp, 0.0, 0.0, qty, 0.0, entry_t)
            # Closed today — fall back to performance_db
            for t in _load_today_trades(_ema_bot):
                sym = t["symbol"]
                if sym not in open_state_symbols:
                    opt = "PE" if sym.upper().endswith("PE") else "CE"
                    _add_closed_from_db(
                        _ema_label, sym, f"SPREAD {opt}",
                        t["entry_price"], t["exit_price"],
                        t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                    )

    # ── NIFTY Iron Fly Weekly (NRML 4-leg short iron fly) ─────────────────────
    state = _active_state("IRON_FLY_WEEKLY")
    if state and state.get("legs"):
        qty      = int(state.get("qty", 0))
        legs     = state.get("legs", {})
        entry_t  = (state.get("entry_time") or "")[:16].replace("T", " ")
        sl_total = float(state.get("stop_loss_total", 20000))
        net_cr   = float(state.get("net_credit_per_unit", 0))
        closed   = state.get("closed", False)
        exit_rsn = state.get("exit_reason")

        for leg_key, label, side in (
            ("sell_ce", "NIFTY Iron Fly (Sell CE)", "SELL CE"),
            ("sell_pe", "NIFTY Iron Fly (Sell PE)", "SELL PE"),
            ("buy_ce",  "NIFTY Iron Fly (Buy CE)",  "BUY  CE"),
            ("buy_pe",  "NIFTY Iron Fly (Buy PE)",  "BUY  PE"),
        ):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym   = leg.get("symbol", "")
            entry = float(leg.get("entry_prem", 0))
            ltp   = ltps.get(sym, entry)

            # MTM: sell legs profit when ltp falls, buy legs profit when ltp rises
            if "sell" in leg_key:
                pnl = (entry - ltp) * qty
                sl  = entry * 2.0   # rough per-leg reference (combined SL managed by bot)
                tgt = 0.0
            else:
                pnl = (ltp - entry) * qty
                sl  = 0.0
                tgt = 0.0

            if closed:
                # NRML weekly — state persists; only show as closed today if exit was today
                exit_time_str = (state.get("exit_time") or "")
                exited_today  = exit_time_str[:10] == datetime.now().date().isoformat()
                if exited_today:
                    exit_px = ltp  # best available when closed
                    reason  = exit_rsn or "exited"
                    _add_closed(f"NIFTY Iron Fly ({leg_key})", sym, side, entry, exit_px, qty, pnl, reason)
            else:
                _add_open(f"NIFTY Iron Fly ({leg_key})", sym, side, entry, ltp, sl, tgt, qty, pnl, entry_t)

    # ── BANKNIFTY Iron Fly Monthly (NRML 4-leg short iron fly) ────────────────
    state = _active_state("BNF_IRON_FLY_MONTHLY")
    if state and state.get("legs"):
        qty      = int(state.get("qty", 0))
        legs     = state.get("legs", {})
        entry_t  = (state.get("entry_time") or "")[:16].replace("T", " ")
        closed   = state.get("closed", False)
        exit_rsn = state.get("exit_reason")

        for leg_key, label, side in (
            ("sell_ce", "BNF IF (Sell CE)", "SELL CE"),
            ("sell_pe", "BNF IF (Sell PE)", "SELL PE"),
            ("buy_ce",  "BNF IF (Buy CE)",  "BUY  CE"),
            ("buy_pe",  "BNF IF (Buy PE)",  "BUY  PE"),
        ):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym   = leg.get("symbol", "")
            entry = float(leg.get("entry_prem", 0))
            ltp   = ltps.get(sym, entry)

            if "sell" in leg_key:
                pnl = (entry - ltp) * qty
            else:
                pnl = (ltp - entry) * qty
            sl, tgt = 0.0, 0.0   # no per-leg stop or target: the bot exits the whole fly on its MTM

            if closed:
                # NRML monthly — state persists; only show as closed today if exit was today
                exit_time_str = (state.get("exit_time") or "")
                exited_today  = exit_time_str[:10] == datetime.now().date().isoformat()
                if exited_today:
                    _add_closed(f"BNF IF ({leg_key})", sym, side, entry, ltp, qty, pnl, exit_rsn or "exited")
            else:
                _add_open(f"BNF IF ({leg_key})", sym, side, entry, ltp, sl, tgt, qty, pnl, entry_t)

    # ── NIFTY ATM Straddle Scalp (MIS 2-leg short straddle, breakeven trail) ────
    state = _active_state("NIFTY_ATM_STRADDLE")
    # MIS intraday — state file persists after the session; only today's trade belongs here
    if state and state.get("legs") and state.get("trade_date") == datetime.now().date().isoformat():
        qty       = int(state.get("qty", 0))
        legs      = state.get("legs", {})
        entry_t   = (state.get("entry_time") or "")[:16].replace("T", " ")
        target_rs = float(state.get("target_rs", 0))
        closed    = state.get("closed", False)
        exit_rsn  = state.get("exit_reason")

        for leg_key, side in (("sell_ce", "SELL CE"), ("sell_pe", "SELL PE")):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym        = leg.get("symbol", "")
            entry      = float(leg.get("entry_prem", 0))
            leg_closed = leg.get("closed", False)

            if leg_closed:
                exit_px = float(leg.get("exit_prem", entry))
                pnl     = (entry - exit_px) * qty
                _add_closed(f"NIFTY ATM Straddle ({leg_key})", sym, side, entry, exit_px, qty, pnl,
                            leg.get("exit_reason") or exit_rsn or "exited")
            else:
                ltp = ltps.get(sym, entry)
                pnl = (entry - ltp) * qty
                sl  = float(leg.get("sl_level", entry * 1.20))
                _add_open(f"NIFTY ATM Straddle ({leg_key})", sym, side, entry, ltp, sl, target_rs, qty, pnl, entry_t)

    # ── ATM POC Reversion (MIS, per-option short/long tracks, up to 2 adds) ─────
    state = _active_state("ATM_POC_REVERSION")
    # MIS intraday — skip a previous session's state left behind on a day the bot didn't run
    if state and state.get("tracks") and state.get("date") == datetime.now().date().isoformat():
        for opt_type, track in state.get("tracks", {}).items():
            sym = track.get("symbol", "")
            for direction, label in (("short", "SELL"), ("long", "BUY")):
                dir_state = (track.get("state") or {}).get(direction)
                if not dir_state or not dir_state.get("entered"):
                    continue
                legs = dir_state.get("legs", [])
                qty = sum(leg["qty"] for leg in legs)
                if qty <= 0:
                    continue
                avg_entry = sum(leg["price"] * leg["qty"] for leg in legs) / qty
                side = f"{label} {opt_type}"
                entry_t = (legs[0].get("dt") or "")[:16].replace("T", " ")
                bot_label = f"ATM POC Reversion ({opt_type}-{direction})"

                if dir_state.get("closed"):
                    exit_px = float(dir_state.get("exit_price", avg_entry))
                    pnl = (
                        (avg_entry - exit_px) if direction == "short" else (exit_px - avg_entry)
                    ) * qty
                    _add_closed(bot_label, sym, side, avg_entry, exit_px, qty, pnl,
                                dir_state.get("exit_reason") or "exited")
                else:
                    ltp = ltps.get(sym, avg_entry)
                    pnl = ((avg_entry - ltp) if direction == "short" else (ltp - avg_entry)) * qty
                    sl  = float(dir_state.get("sl_price") or 0)
                    tgt = float(dir_state.get("target") or 0)
                    _add_open(bot_label, sym, side, avg_entry, ltp, sl, tgt, qty, pnl, entry_t)

    # ── SENSEX Iron Fly Weekly (NRML 4-leg short iron fly, BFO) ─────────────────
    state = _active_state("SENSEX_IRON_FLY_WEEKLY")
    if state and state.get("legs"):
        qty      = int(state.get("qty", 0))
        legs     = state.get("legs", {})
        entry_t  = (state.get("entry_time") or "")[:16].replace("T", " ")
        net_cr   = float(state.get("net_credit_per_unit", 0))
        closed   = state.get("closed", False)
        exit_rsn = state.get("exit_reason")

        for leg_key, label, side in (
            ("sell_ce", "SENSEX IF (sell_ce)", "SELL CE"),
            ("sell_pe", "SENSEX IF (sell_pe)", "SELL PE"),
            ("buy_ce",  "SENSEX IF (buy_ce)",  "BUY  CE"),
            ("buy_pe",  "SENSEX IF (buy_pe)",  "BUY  PE"),
        ):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym   = leg.get("symbol", "")
            entry = float(leg.get("entry_prem", 0))
            ltp   = ltps.get(sym, entry)

            if "sell" in leg_key:
                pnl = (entry - ltp) * qty
                sl  = entry * 2.0
                tgt = net_cr * 0.5 * qty if not closed else 0.0
            else:
                pnl = (ltp - entry) * qty
                sl  = 0.0
                tgt = 0.0

            if closed:
                exit_time_str = (state.get("exit_time") or "")
                exited_today  = exit_time_str[:10] == datetime.now().date().isoformat()
                if exited_today:
                    _add_closed(label, sym, side, entry, ltp, qty, pnl, exit_rsn or "exited")
            else:
                _add_open(label, sym, side, entry, ltp, sl, tgt, qty, pnl, entry_t)

    # ── Flat Blue Line Monthly (NRML 6-leg modified iron fly: NIFTY + BANKNIFTY)
    #    NOTE: previously missing from this aggregator entirely — its open
    #    positions fell through to the generic "📊 Broker" catch-all instead
    #    of showing under the bot's own name. Per-leg SL/TGT aren't meaningful
    #    here (the strategy manages combined breakevens/profit-target across
    #    all 6 legs — see be_lower/be_upper/profit_target in the state), so
    #    those columns are passed as 0.0, matching the Iron Fly/BNF IF pattern
    #    for non-primary legs.
    fbl_state = _active_state("FLAT_BLUE_LINE_MONTHLY")
    if fbl_state:
        for instrument in ("NIFTY", "BANKNIFTY"):
            inst_state = fbl_state.get(instrument) if isinstance(fbl_state, dict) else None
            if not inst_state or not inst_state.get("legs"):
                continue
            legs     = inst_state.get("legs", {})
            entry_t  = (inst_state.get("entry_time") or "")[:16].replace("T", " ")
            closed   = inst_state.get("closed", False)
            exit_rsn = inst_state.get("exit_reason")

            for leg_key in ("atm_c", "atm_p", "sc", "sp", "hc", "hp"):
                leg = legs.get(leg_key, {})
                if not leg:
                    continue
                sym    = leg.get("symbol", "")
                entry  = float(leg.get("entry_prem", 0))
                qty    = int(leg.get("qty", 0))
                action = leg.get("action", "BUY")
                opt    = "CE" if leg_key.endswith("_c") else "PE"
                side   = f"{action} {opt}"
                ltp    = ltps.get(sym, entry)
                label  = f"FBL {instrument} ({leg_key})"

                if action == "SELL":
                    pnl = (entry - ltp) * qty
                else:
                    pnl = (ltp - entry) * qty

                if closed:
                    # Only add to today's closed panel if the exit happened today.
                    # FBL is NRML monthly — the state file persists across days, so a
                    # position closed last week would otherwise reappear in "Closed Today"
                    # every morning until the bot is next restarted.
                    exit_time_str = inst_state.get("exit_time", "") or ""
                    exited_today  = exit_time_str[:10] == datetime.now().date().isoformat()
                    if exited_today:
                        _add_closed(label, sym, side, entry, ltp, qty, pnl, exit_rsn or "exited")
                    # else: closed on a previous day — skip from today's portfolio view
                else:
                    _add_open(label, sym, side, entry, ltp, 0.0, 0.0, qty, pnl, entry_t)

    # Gap Fade Pre-Open — RETIRED 2026-06-24 (no post-cost edge on equity intraday)
    # Gap Fade EOD — RETIRED 2026-06-04

    # ── NIFTY MA Cross Seller (NRML overnight, 1 leg: ATM CE or PE) ───────────
    ma_cross_state = _active_state("NIFTY_MA_CROSS_SELLER")
    if ma_cross_state:
        t = ma_cross_state.get("active_trade")
        if t and isinstance(t, dict):
            sym      = t.get("symbol", "")
            opt_type = t.get("opt_type", "CE")
            entry    = float(t.get("entry_prem", 0))
            sl       = float(t.get("sl_prem", 0))
            qty      = int(t.get("qty", 0))
            ltp      = ltps.get(sym, entry)
            pnl      = (entry - ltp) * qty
            since    = t.get("entry_ts", "")[:16].replace("T", " ")
            _add_open(
                f"MA Cross ({opt_type})", sym, f"SELL {opt_type}",
                entry, ltp, sl, 0.0, qty, pnl, since,
            )
        # Closed today — fall back to performance_db
        for t in _load_today_trades("nifty_ma_cross_seller_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = t.get("option_type") or ("PE" if sym.upper().endswith("PE") else "CE")
                _add_closed_from_db(
                    f"MA Cross ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── MACD M2 Sell Options (multi-instrument, keyed by instrument name) ────
    macd_m2_state = _active_state("MACD_M2_SELL")
    if macd_m2_state:
        for inst, pos in macd_m2_state.get("positions", {}).items():
            if not isinstance(pos, dict):
                continue
            sym      = pos.get("opt_symbol", "")
            opt_type = pos.get("opt_type", "?")
            entry    = float(pos.get("credit", 0))
            sl       = float(pos.get("sl_level", 0))
            tgt      = float(pos.get("tgt_level", 0))
            qty      = int(pos.get("quantity", 0))
            ltp      = ltps.get(sym, entry)
            pnl      = (entry - ltp) * qty
            since    = pos.get("entry_time", "")[:16].replace("T", " ")
            _add_open(
                f"MACD M2 Sell ({inst})", sym, f"SELL {opt_type}",
                entry, ltp, sl, tgt, qty, pnl, since,
            )
        # Closed today — fall back to performance_db
        for t in _load_today_trades("macd_m2_sell_options_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = t.get("option_type") or ("PE" if sym.upper().endswith("PE") else "CE")
                _add_closed_from_db(
                    f"MACD M2 Sell ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── NIFTY GEX ICT V2 (breakout-only, sell-side, 1 leg: ATM CE or PE) ─────
    gex_ict_v2_state = _active_state("NIFTY_GEX_ICT_V2")
    if gex_ict_v2_state:
        t = gex_ict_v2_state.get("active_trade")
        if t and isinstance(t, dict):
            sym      = t.get("symbol", "")
            opt_type = t.get("opt_type", "CE")
            entry    = float(t.get("entry_prem", 0))
            sl, tgt  = 0.0, 0.0   # its stop and target are NIFTY index levels, not option prices
            qty      = int(t.get("qty", 0))
            ltp      = ltps.get(sym, entry)
            pnl      = (entry - ltp) * qty
            since    = t.get("entry_time", "")[:16].replace("T", " ")
            _add_open(
                f"GEX ICT V2 ({opt_type})", sym, f"SELL {opt_type}",
                entry, ltp, sl, tgt, qty, pnl, since,
            )
        # Closed today — fall back to performance_db
        for t in _load_today_trades("nifty_gex_ict_v2_bot"):
            sym = t["symbol"]
            if sym not in open_state_symbols:
                opt = t.get("option_type") or ("PE" if sym.upper().endswith("PE") else "CE")
                _add_closed_from_db(
                    f"GEX ICT V2 ({opt})", sym, f"SELL {opt}",
                    t["entry_price"], t["exit_price"],
                    t["quantity"], t.get("net_pnl") or t["gross_pnl"], t["exit_reason"],
                )

    # ── Equity OBI Bot — RETIRED 2026-06-19 ───────────────────────────────────

    # ── VP Swing Screener (signal-only — positions reflect manually-executed
    #    candidates, reconciled against the real broker positionbook by symbol
    #    exactly like every order-placing bot's block above; the screener
    #    itself never calls placeorder()) ────────────────────────────────────
    vp_state = _active_state("VP_SWING_SCREENER")
    if vp_state:
        for pos in vp_state.get("open_positions", []):
            sym    = pos.get("symbol", "")
            entry  = float(pos.get("entry_price") or 0)
            stop   = float(pos.get("stop") or 0)
            target = float(pos.get("target_poc") or 0)
            qty    = int(pos.get("qty") or 0)
            ltp    = ltps.get(sym, entry)
            pnl    = (ltp - entry) * qty  # long equity
            since  = pos.get("since", "")
            _add_open("VP Swing Screener", sym, "BUY", entry, ltp, stop, target, qty, pnl, since)
        # No performance_db fallback here: the screener never logs trades via
        # log_trade_to_db() (see live_trading/shared/bot_registry.py's own
        # docstring re: bots with zero performance.db rows) — _add_open's
        # built-in stale-state detection (positionbook flat, state still
        # listing the symbol) is the only "closed" signal available for it.

    # ── VP Swing Screener (Daily) — same signal-only reconciliation pattern
    #    as the 60-min screener above, just against its own state file. ────
    vp_daily_state = _active_state("VP_SWING_SCREENER_DAILY")
    if vp_daily_state:
        for pos in vp_daily_state.get("open_positions", []):
            sym    = pos.get("symbol", "")
            entry  = float(pos.get("entry_price") or 0)
            stop   = float(pos.get("stop") or 0)
            target = float(pos.get("target_poc") or 0)
            qty    = int(pos.get("qty") or 0)
            ltp    = ltps.get(sym, entry)
            pnl    = (ltp - entry) * qty  # long equity
            since  = pos.get("since", "")
            _add_open("VP Swing Screener (Daily)", sym, "BUY", entry, ltp, stop, target, qty, pnl, since)

    # ── NIFTY Microcap Screener — same signal-only reconciliation pattern as
    #    the VP Swing screeners above, but with no stop/target (this
    #    strategy has neither — a position exits by dropping out of the
    #    next month's top-15% ranking, not a price trigger). ────────────
    # Read live from rebalance_db, not the JSON cache -- see the identical
    # comment on the LTP-collection site above.
    for pos in _microcap_db().list_open_positions():
        sym    = pos.get("symbol", "")
        entry  = float(pos.get("entry_price") or 0)
        qty    = int(pos.get("qty") or 0)
        ltp    = ltps.get(sym, entry)
        pnl    = (ltp - entry) * qty  # long equity
        since  = pos.get("since", "")
        _add_open("NIFTY Microcap Screener", sym, "BUY", entry, ltp, 0.0, 0.0, qty, pnl, since)

    # ── NIFTY50 Screener — same signal-only reconciliation pattern as the
    #    NIFTY Microcap Screener above, own rebalance_db, own top-20%
    #    ranking, no stop/target either. ────────────────────────────────
    for pos in _nifty50_db().list_open_positions():
        sym    = pos.get("symbol", "")
        entry  = float(pos.get("entry_price") or 0)
        qty    = int(pos.get("qty") or 0)
        ltp    = ltps.get(sym, entry)
        pnl    = (ltp - entry) * qty  # long equity
        since  = pos.get("since", "")
        _add_open("NIFTY50 Screener", sym, "BUY", entry, ltp, 0.0, 0.0, qty, pnl, since)

    # ── Untracked positions (positionbook entries with no matching state file) ──
    # Appears when: position placed manually from OpenAlgo UI, bot crashed before
    # writing state, or a bot not yet integrated into the dashboard.
    _STRATEGY_LABEL = {
        "HTF_PO3_SELL_PE":          "HTF PO3",
        "HTF_PO3_SELL_CE":          "HTF PO3",
        "HTF_PO3_MANUAL_CLOSE":     "HTF PO3 (manual)",
        "HA_OPTIONS":               "HA Options",
        "NIFTY_IRON_FLY_WEEKLY":    "NIFTY Iron Fly",
        "SENSEX_IRON_FLY_WEEKLY":   "SENSEX Iron Fly",
        "BNF_IRON_FLY_MONTHLY":     "BNF Iron Fly",
        "SENSEX_TREND_SELLER":      "SENSEX TS",
        "NIFTY_TREND_SELLER":       "Nifty TS",
        "BB_OVERBOUGHT":            "BB Overbought",
        "BNF_BB_OC":                "BNF BB OC",
        "MACD_M2_SELL_OPTIONS":     "MACD M2 Sell",
        "NIFTY_GEX_ICT_V2":         "NIFTY GEX ICT V2",
        "NIFTY_ATM_STRADDLE_SCALP": "NIFTY ATM Straddle",
    }

    def _pb_bot_label(pb_entry: dict) -> str:
        strat = (pb_entry.get("strategy") or "").strip()
        return _STRATEGY_LABEL.get(strat, f"📊 Broker" if not strat else f"📊 {strat}")

    if pb_available:
        for sym, pb in positionbook.items():
            if sym in state_symbols:
                continue  # already accounted for above
            # Iterate all per-strategy entries for this symbol (handles same symbol
            # appearing under multiple strategies, e.g. an orphaned trade + manual close)
            for pb_entry in pb.get("_all", [pb]):
                qty = pb_entry["quantity"]
                ltp = pb_entry["ltp"]
                pnl = pb_entry["pnl"]
                avg = pb_entry["average_price"]
                bot_label = _pb_bot_label(pb_entry)
                if qty != 0:
                    # Still open — show as an untracked open position.
                    open_side     = "SELL" if qty < 0 else "BUY"
                    buy_avg_open  = pb_entry.get("buy_avg", 0.0)
                    sell_avg_open = pb_entry.get("sell_avg", 0.0)
                    if open_side == "SELL" and sell_avg_open:
                        entry_open = sell_avg_open
                    elif open_side == "BUY" and buy_avg_open:
                        entry_open = buy_avg_open
                    else:
                        entry_open = avg
                    open_rows.append({
                        "Bot": bot_label, "Symbol": sym, "Side": open_side,
                        "Entry ₹": entry_open, "LTP ₹": ltp,
                        "SL ₹": 0.0, "TGT ₹": 0.0,
                        "Qty": abs(qty), "MTM ₹": pnl, "Since": "—",
                    })
                elif pnl != 0:
                    # Flat with non-zero realized P&L — show as closed broker position.
                    buy_qty   = pb_entry.get("buy_qty", 0)
                    sell_qty  = pb_entry.get("sell_qty", 0)
                    buy_avg   = pb_entry.get("buy_avg", 0.0)
                    sell_avg  = pb_entry.get("sell_avg", 0.0)
                    is_option = sym.upper().endswith(("CE", "PE"))
                    if sell_qty > buy_qty:
                        side       = "SELL"
                        entry_px   = sell_avg
                        traded_qty = sell_qty
                    elif buy_qty > sell_qty:
                        side       = "BUY"
                        entry_px   = buy_avg
                        traded_qty = buy_qty
                    else:
                        if is_option:
                            side, entry_px, traded_qty = "SELL", sell_avg, sell_qty
                        else:
                            side, entry_px, traded_qty = "BUY", buy_avg, buy_qty
                    if traded_qty == 0:
                        continue  # round-trip with no qty breakdown — skip (noise)
                    closed_rows.append({
                        "Bot": bot_label, "Symbol": sym, "Side": side,
                        "Entry ₹": entry_px, "Exit ₹": ltp,
                        "Qty": traded_qty, "Net P&L ₹": pnl, "Reason": "broker record",
                    })

    _render_csf_sections()

    # ── Nothing at all ─────────────────────────────────────────────────────────
    if not open_rows and not closed_rows:
        st.info("No positions today across the OpenAlgo sandbox bots.")
        return

    # ── Compute totals for summary cards ──────────────────────────────────────
    live_mtm   = sum(r["MTM ₹"]     for r in open_rows)
    realized   = sum(r["Net P&L ₹"] for r in closed_rows)
    grand_total = live_mtm + realized

    wins_closed = sum(1 for r in closed_rows if r["Net P&L ₹"] > 0)
    wr_str = (f"{wins_closed}/{len(closed_rows)} wins"
              if closed_rows else "—")

    # ── Summary metric cards ───────────────────────────────────────────────────
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("🟢 Open Positions",  len(open_rows))
    c2.metric("📁 Closed Today",    len(closed_rows), help=wr_str)
    c3.metric("Open MTM (paper)",
              f"{'+'if live_mtm>=0 else ''}₹{live_mtm:,.0f}",
              delta=None)
    c4.metric("Realized P&L",
              f"{'+'if realized>=0 else ''}₹{realized:,.0f}",
              delta=None)
    screened = [r for r in open_rows if "Screener" in r["Bot"]]
    if screened:
        held = sum(r["MTM ₹"] for r in screened)
        st.caption(f"Open MTM above includes ₹{held:+,.0f} on {len(screened)} screener holding(s), which are not bot "
                   f"trades and are not on the Live Board. Bots alone: ₹{live_mtm - held:+,.0f}.")

    st.markdown("---")

    # ── Shared stylers ─────────────────────────────────────────────────────────
    def _color_pnl(v):
        return ("color:#00e599;font-weight:700" if v > 0
                else "color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

    def _fmt_pnl(v):
        return f"{'+'if v>0 else ''}₹{v:,.0f}"

    def _fmt_px(v):
        return f"₹{v:.2f}" if v else "—"

    def _fmt_tgt(v):
        return f"₹{v:.2f}" if v and v > 0 else "—"

    def _subtotal_html(label: str, value: float) -> str:
        color = "#00e599" if value >= 0 else "#f87171"
        sign  = "+" if value >= 0 else ""
        return (
            f'<div style="text-align:right;padding:4px 8px;margin-top:2px;'
            f'font-size:0.88em;color:{color};font-weight:700;letter-spacing:0.02em;">'
            f'<span style="color:#7290b8;font-weight:400">{label}:</span>'
            f'&nbsp;&nbsp;{sign}₹{value:,.0f}</div>'
        )

    # ── Open positions (grouped by parent strategy, with per-strategy drill-down) ─
    if open_rows:
        leg_groups   = _group_rows_by_strategy(open_rows)
        grouped_open = [_summarize_strategy(name, legs) for name, legs in leg_groups.items()]
        st.markdown(
            f"#### 🟢 Open Positions &nbsp; "
            f"<span style='font-size:0.8em;color:#7290b8'>"
            f"({len(grouped_open)} {'strategy' if len(grouped_open)==1 else 'strategies'} · "
            f"{len(open_rows)} {'leg' if len(open_rows)==1 else 'legs'})</span>",
            unsafe_allow_html=True)
        df_grouped = pd.DataFrame(grouped_open)
        styled_grouped = (
            df_grouped.style
            .map(_color_pnl, subset=["Combined MTM ₹"])
            .format({"Combined MTM ₹": _fmt_pnl})
        )
        st.dataframe(styled_grouped, width='stretch', hide_index=True)
        st.markdown(_subtotal_html("Open MTM subtotal", live_mtm), unsafe_allow_html=True)

        # One expander per multi-leg strategy — click to reveal just its own legs.
        # Single-leg "strategies" already show their full info in the summary row
        # above, so they're skipped here to avoid a wall of one-row expanders.
        leg_cols = ["Bot", "Symbol", "Side", "Entry ₹", "LTP ₹", "SL ₹", "TGT ₹", "Qty", "MTM ₹", "Since"]
        for name, legs in leg_groups.items():
            if len(legs) <= 1:
                continue
            combined = sum(r["MTM ₹"] for r in legs)
            sign = "+" if combined >= 0 else ""
            with st.expander(f"{name} — {len(legs)} legs — {sign}₹{combined:,.0f}"):
                df_leg = pd.DataFrame(legs)[leg_cols]
                styled_leg = (
                    df_leg.style
                    .map(_color_pnl, subset=["MTM ₹"])
                    .format({
                        "Entry ₹": _fmt_px,
                        "LTP ₹":   _fmt_px,
                        "SL ₹":    _fmt_px,
                        "TGT ₹":   _fmt_tgt,
                        "MTM ₹":   _fmt_pnl,
                    })
                )
                st.dataframe(styled_leg, width='stretch', hide_index=True)
    else:
        st.markdown("#### 🟢 Open Positions")
        st.caption("No open sandbox positions right now.")

    st.markdown("---")

    # ── Closed positions ───────────────────────────────────────────────────────
    if closed_rows:
        n_wins  = sum(1 for r in closed_rows if r["Net P&L ₹"] > 0)
        n_total = len(closed_rows)
        wr_pct  = n_wins / n_total * 100
        closed_leg_groups = _group_rows_by_strategy(closed_rows)
        grouped_closed    = [_summarize_closed_strategy(name, legs) for name, legs in closed_leg_groups.items()]
        st.markdown(
            f"#### 📁 Closed Positions &nbsp; "
            f"<span style='font-size:0.8em;color:#7290b8'>"
            f"({len(grouped_closed)} {'strategy' if len(grouped_closed)==1 else 'strategies'} · "
            f"{n_total} {'trade' if n_total==1 else 'trades'} · {n_wins}W / {n_total-n_wins}L · WR {wr_pct:.0f}%)</span>",
            unsafe_allow_html=True,
        )
        df_grouped_closed = pd.DataFrame(grouped_closed)
        styled_grouped_closed = (
            df_grouped_closed.style
            .map(_color_pnl, subset=["Combined P&L ₹"])
            .format({"Combined P&L ₹": _fmt_pnl})
        )
        st.dataframe(styled_grouped_closed, width='stretch', hide_index=True)
        st.markdown(_subtotal_html("Realized subtotal", realized), unsafe_allow_html=True)

        # One expander per multi-leg strategy — click to reveal just its own trades.
        closed_leg_cols = ["Bot", "Symbol", "Side", "Entry ₹", "Exit ₹", "Qty", "Net P&L ₹", "Reason"]
        for name, legs in closed_leg_groups.items():
            if len(legs) <= 1:
                continue
            combined = sum(r["Net P&L ₹"] for r in legs)
            sign = "+" if combined >= 0 else ""
            with st.expander(f"{name} — {len(legs)} legs — {sign}₹{combined:,.0f}"):
                df_leg = pd.DataFrame(legs)[closed_leg_cols]
                styled_leg = (
                    df_leg.style
                    .map(_color_pnl, subset=["Net P&L ₹"])
                    .format({
                        "Entry ₹":   _fmt_px,
                        "Exit ₹":    _fmt_px,
                        "Net P&L ₹": _fmt_pnl,
                    })
                )
                st.dataframe(styled_leg, width='stretch', hide_index=True)

        with st.expander(f"All closed trades ({n_total})"):
            df_closed = pd.DataFrame(closed_rows)
            styled_closed = (
                df_closed.style
                .map(_color_pnl, subset=["Net P&L ₹"])
                .format({
                    "Entry ₹":  _fmt_px,
                    "Exit ₹":   _fmt_px,
                    "Net P&L ₹": _fmt_pnl,
                })
            )
            st.dataframe(styled_closed, width='stretch', hide_index=True)
    else:
        st.markdown("#### 📁 Closed Positions")
        st.caption("No closed positions yet today.")

    # ── Grand total ────────────────────────────────────────────────────────────
    gt_color = "#00e599" if grand_total >= 0 else "#f87171"
    gt_bg    = "#031a0c"  if grand_total >= 0 else "#1a0505"
    gt_sign  = "+" if grand_total >= 0 else ""
    st.markdown(
        f'<div style="margin-top:16px;padding:12px 18px;border-radius:8px;'
        f'background:{gt_bg};border:1px solid {gt_color};border-left:3px solid {gt_color};">'
        f'<span style="font-size:0.82em;font-weight:700;text-transform:uppercase;'
        f'letter-spacing:0.07em;color:#7290b8;">Total Gross MTM (OpenAlgo sandbox only)</span>'
        f'&nbsp;&nbsp;&nbsp;'
        f'<span style="font-size:1.35em;font-weight:700;color:{gt_color};">'
        f'{gt_sign}₹{grand_total:,.0f}</span>'
        f'</div>',
        unsafe_allow_html=True,
    )


# ══════════════════════════════════════════════════════════════════════════════
#  SHARED STRATEGY-TAB FRAMEWORK
#  ----------------------------------------------------------------------------
#  Every bot panel exposes three tabs — Overview · Strategy Flowchart · Live
#  Decision State. The flowchart and decision-state tabs are generated from a
#  compact per-bot spec by the helpers below so all bots stay visually
#  consistent with the NIFTY MACD Map / MA Cross reference panels and there is
#  ONE place to evolve the styling. Do not hand-roll per-bot HTML for these two
#  tabs — feed a spec to render_strategy_flowchart() / render_decision_state().
# ══════════════════════════════════════════════════════════════════════════════

_FLOW_CSS = """
<style>
  .fc-wrap { font-family: 'Inter', 'Segoe UI', sans-serif; padding: 8px 0; }
  .fc-node {
    display: inline-flex; align-items: center; justify-content: center;
    text-align: center; border-radius: 10px; font-weight: 600;
    font-size: 13px; line-height: 1.35; padding: 10px 16px;
    box-shadow: 0 2px 8px rgba(0,0,0,.25);
  }
  .fc-start  { background: #6a4fe0; color: #fff; border-radius: 24px; padding: 10px 24px; }
  .fc-action { background: #1e40af; color: #dbeafe; }
  .fc-check  { background: #064e3b; color: #6ee7b7; border-radius: 50px; }
  .fc-block  { background: #7f1d1d; color: #fca5a5; }
  .fc-entry  { background: #14532d; color: #86efac; }
  .fc-exit   { background: #78350f; color: #fde68a; }
  .fc-monitor{ background: #1e3a5f; color: #93c5fd; }
  .fc-arrow  { color: #8b9bb4; font-size: 20px; line-height: 1; user-select: none; }
  .fc-row    { display: flex; align-items: center; gap: 6px; margin: 4px 0; justify-content: center; }
  .fc-col    { display: flex; flex-direction: column; align-items: center; gap: 0; }
  .fc-split  { display: flex; gap: 24px; align-items: flex-start; justify-content: center; margin-top: 8px; }
  .fc-branch { display: flex; flex-direction: column; align-items: center; gap: 4px; }
  .fc-yes    { color: #4ade80; font-size: 11px; font-weight: 700; }
  .fc-no     { color: #f87171; font-size: 11px; font-weight: 700; }
</style>
"""

_FLOW_LEGEND = """
<div style="margin-top:24px;padding:12px 16px;background:#0f172a;border-radius:8px;
            display:flex;gap:20px;flex-wrap:wrap;font-size:11px;">
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#064e3b;margin-right:6px"></span><span style="color:#94a3b8">Decision check</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e40af;margin-right:6px"></span><span style="color:#94a3b8">Action / process</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#7f1d1d;margin-right:6px"></span><span style="color:#94a3b8">Blocked / skip</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#14532d;margin-right:6px"></span><span style="color:#94a3b8">Entry order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#78350f;margin-right:6px"></span><span style="color:#94a3b8">Exit order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e3a5f;margin-right:6px"></span><span style="color:#94a3b8">Monitor loop</span></div>
</div>
"""


def _fc_sub(sub: str) -> str:
    return f'<br><span style="font-weight:400;font-size:11px">{sub}</span>' if sub else ""


# --- Flowchart step builders. Each returns (row_html, outgoing_arrow_label). ---
def fc_start(text: str):
    return (f'<div class="fc-node fc-start">{text}</div>', "↓")

def fc_action(text: str, sub: str = ""):
    return (f'<div class="fc-node fc-action">{text}{_fc_sub(sub)}</div>', "↓")

def fc_check(text: str, sub: str = ""):
    return (f'<div class="fc-node fc-check">{text}{_fc_sub(sub)}</div>', "↓")

def fc_monitor(text: str, sub: str = ""):
    return (f'<div class="fc-node fc-monitor">{text}{_fc_sub(sub)}</div>', "↓")

def fc_entry(text: str, sub: str = ""):
    return (f'<div class="fc-node fc-entry">{text}{_fc_sub(sub)}</div>', "↓")

def fc_exit(text: str, sub: str = ""):
    return (f'<div class="fc-node fc-exit">{text}{_fc_sub(sub)}</div>', "↓")

def fc_filter(text: str, no_label: str = "Skip / no trade"):
    """A gating check with an inline 'NO → blocked' branch; flow continues on YES."""
    html = (
        f'<div class="fc-node fc-check" style="font-size:11px">{text}</div>'
        f'<div class="fc-no" style="margin-left:6px">NO →</div>'
        f'<div class="fc-node fc-block" style="font-size:11px;margin-left:6px">{no_label}</div>'
    )
    return (html, "↓ YES")

def fc_split(left_title: str, left_node: str, right_title: str, right_node: str):
    """Terminal two-way branch, e.g. bullish→SELL PE / bearish→SELL CE."""
    html = (
        '<div class="fc-split">'
        f'<div class="fc-branch"><div class="fc-no">{left_title}</div>'
        f'<div class="fc-arrow">↓</div>{left_node}</div>'
        f'<div class="fc-branch"><div class="fc-yes">{right_title}</div>'
        f'<div class="fc-arrow">↓</div>{right_node}</div>'
        '</div>'
    )
    return (html, "↓")

def fc_node_exit(text: str, sub: str = ""):
    return f'<div class="fc-node fc-exit">{text}{_fc_sub(sub)}</div>'

def fc_node_entry(text: str, sub: str = ""):
    return f'<div class="fc-node fc-entry">{text}{_fc_sub(sub)}</div>'

def fc_note(text: str):
    html = (
        '<div class="fc-node" style="background:#7b61ff22;border:1px solid #7b61ff;'
        f'color:#c4b5fd;font-size:12px">{text}</div>'
    )
    return (html, "↓")


def render_strategy_flowchart(title: str, caption: str, steps: list):
    """Render a vertical flowchart from a list of (html, arrow) step tuples."""
    rows = []
    for i, (html, arrow) in enumerate(steps):
        rows.append(f'<div class="fc-row">{html}</div>')
        if i < len(steps) - 1:
            rows.append(f'<div class="fc-arrow">{arrow}</div>')
    body = "".join(rows)
    full = f'{_FLOW_CSS}<div class="fc-wrap"><div class="fc-col">{body}</div>{_FLOW_LEGEND}</div>'
    st.markdown(f"#### {title}")
    st.caption(caption)
    st.iframe(full, height="content")


def _decision_frow(icon: str, name: str, ok: bool, note: str = ""):
    colour = "#00c875" if ok else "#f87171"
    badge = "✅ PASS" if ok else "❌ BLOCK"
    st.markdown(
        f'<div style="display:flex;align-items:center;padding:7px 12px;'
        f'margin:3px 0;background:#0f172a;border-radius:7px;gap:10px;">'
        f'<span style="font-size:1.2em">{icon}</span>'
        f'<span style="flex:1;color:#e2e8f0;font-size:.9em">{name}</span>'
        f'<span style="font-size:.8em;color:#8b9bb4">{note}</span>'
        f'<span style="background:{colour}22;color:{colour};font-size:.75em;'
        f'font-weight:700;padding:2px 8px;border-radius:4px">{badge}</span>'
        f'</div>',
        unsafe_allow_html=True,
    )


def render_readiness(icon: str, msg: str, colour: str):
    st.markdown(
        f'<div style="background:{colour}22;border:1.5px solid {colour};'
        f'border-radius:10px;padding:16px 20px;font-size:1em;">'
        f'<span style="font-size:1.5em">{icon}</span> '
        f'<strong style="color:{colour}">{msg}</strong>'
        f'</div>',
        unsafe_allow_html=True,
    )


def render_decision_state(
    state: dict,
    *,
    key: str,
    updates_note: str,
    metrics: list,
    filters: list,
    readiness: tuple,
    checklist_title: str = "🔍 Entry Filter Checklist",
    checklist_caption: str = "All gates must be GREEN for a signal to fire",
):
    """Render the Live Decision State tab from a per-bot spec.

    metrics  : list of (label, value) | (label, value, delta) | (label, value, delta, delta_color)
    filters  : list of (icon, name, ok_bool, note)
    readiness: (icon, msg, colour)
    """
    if not state:
        st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")
        return

    updated_at = state.get("updated_at") or state.get("last_update", "")
    updated_fmt = updated_at[:19].replace("T", " ") if updated_at else "—"
    st.caption(f"State file last written: **{updated_fmt}** · {updates_note}")

    if st.button("🔄 Refresh Now", key=f"refresh_{key}"):
        st.rerun()

    st.markdown("---")

    if metrics:
        for i in range(0, len(metrics), 4):
            chunk = metrics[i:i + 4]
            cols = st.columns(len(chunk))
            for col, m in zip(cols, chunk):
                label, value = m[0], m[1]
                delta = m[2] if len(m) > 2 else None
                dcolor = m[3] if len(m) > 3 else "off"
                if delta is None:
                    col.metric(label, value)
                else:
                    col.metric(label, value, delta=delta, delta_color=dcolor)
        st.markdown("---")

    st.markdown(f"### {checklist_title}")
    if checklist_caption:
        st.caption(checklist_caption)
    for icon, name, ok, note in filters:
        _decision_frow(icon, name, ok, note)

    st.markdown("---")
    st.markdown("### 🎯 Signal Readiness")
    render_readiness(*readiness)


# ══════════════════════════════════════════════════════════════════════════════
#  PERFORMANCE HUB — shared config, fleet status, per-bot tab, hub page
# ══════════════════════════════════════════════════════════════════════════════

# Bot lifecycle config — single source of truth is live_trading/shared/bot_registry.py,
# shared with performance_review.py. Do not hand-maintain a separate list here; edit
# the registry instead. This derives the "retired" display string from status_date.
import sys as _sys
_sys.path.insert(0, str(Path(__file__).parent.parent))
from live_trading.shared.bot_registry import (
    BOT_REGISTRY, BOT_META as _REGISTRY_BOT_META,
    status_in_workspace as _status_in_workspace,
)

def _fmt_registry_date(iso: str | None) -> str:
    if not iso:
        return ""
    y, m, d = iso.split("-")
    months = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    return f"{d} {months[int(m)]} {y}"

BOT_LIFECYCLE: list[dict] = [
    {**b, "retired": _fmt_registry_date(b.get("status_date"))} if b["status"] == "retired" else dict(b)
    for b in BOT_REGISTRY
]

STAGE11_TARGET = 20


@st.cache_data(ttl=300)
def _load_perf_fleet(ws: str, days: int = 30):
    """Return (sessions_dict, bots_dict) from the selected workspace's performance.db; cached 5 min."""
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.performance_review import (
            fetch_stage11_sessions, fetch_per_bot, _connect,
        )
        from datetime import date, timedelta
        db_path = WORKSPACES[ws]["root"] / "live_trading" / "logs" / "performance.db"
        con = _connect(db_path)
        sessions = fetch_stage11_sessions(con)
        end = date.today()
        start = end - timedelta(days=days - 1)
        bots = {b["bot_name"]: b for b in fetch_per_bot(con, start, end)}
        con.close()
        return sessions, bots
    except Exception:
        return {}, {}


@st.cache_data(ttl=300)
def _load_perf_bot(ws: str, bot_name: str, days: int):
    """Per-bot perf data for the Performance tab; cached 5 min."""
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.performance_review import (
            fetch_portfolio_summary, fetch_daily_pnl,
            fetch_exit_reasons, fetch_recent_trades, _connect,
        )
        from datetime import date, timedelta
        db_path = WORKSPACES[ws]["root"] / "live_trading" / "logs" / "performance.db"
        con = _connect(db_path)
        end = date.today()
        start = end - timedelta(days=days - 1)
        summary = fetch_portfolio_summary(con, start, end, bot_filter=bot_name)
        daily   = fetch_daily_pnl(con, start, end, bot_filter=bot_name)
        reasons = fetch_exit_reasons(con, start, end, bot_filter=bot_name)
        recent  = fetch_recent_trades(con, 500, start, end, bot_filter=bot_name)
        con.close()
        return summary, daily, reasons, recent
    except Exception:
        return {}, [], [], []


def _fmt_pnl(val, sign=True):
    if val is None:
        return "—"
    if val >= 0:
        prefix = "+" if sign else ""
        return f"{prefix}₹{val:,.0f}"
    return f"-₹{abs(val):,.0f}"


def _fmt_hold(mins):
    """Convert hold_duration_mins to human-readable string.
    Short (intraday): '47m' or '1h 23m'.
    Long (positional): '3d 4h' or '12d 6h'.
    """
    if not mins:
        return "—"
    mins = int(mins)
    if mins < 60:
        return f"{mins}m"
    hours, rem_m = divmod(mins, 60)
    if hours < 24:
        return f"{hours}h {rem_m}m" if rem_m else f"{hours}h"
    days, rem_h = divmod(hours, 24)
    return f"{days}d {rem_h}h" if rem_h else f"{days}d"


# Bots that hold positions for multiple days — trade table grouped by session date.
_POSITIONAL_BOTS = {
    "nifty_iron_fly_weekly_bot",
    "sensex_iron_fly_weekly_bot",
    "banknifty_iron_fly_monthly_bot",
    "flat_blue_line_monthly_bot",
}


# cs_fyers paper bots (own Fyers feed, own SQLite journals) — not in BOT_REGISTRY.
# Each entry: (label, db/state name, universe, sessions SQL, trades SQL -> (n, net), extra-note fn)
_CSF_FLEET = [
    ("Straddle Spike-Fade", "straddle_spike_fade_paper", "NIFTY/BN/SENSEX",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(pnl_quote_net_rs) net FROM days WHERE fill_ts IS NOT NULL AND pnl_quote_net_rs IS NOT NULL",
     "quote-track net · go-live gate 20 trades"),
    ("Straddle Scalp (cs_fyers)", "straddle_scalp_live", "NIFTY",
     "SELECT COUNT(DISTINCT trade_date) n, MIN(trade_date) d0 FROM trades",
     "SELECT COUNT(*) n, SUM(pnl) net FROM trades WHERE status='CLOSED'",
     "PAPER 10 lots · live cap 1 lot"),
    ("Structure Sell", "structure_sell_paper", "NIFTY/BN/SENSEX",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM signals",
     "SELECT COUNT(DISTINCT sig_key) n, SUM(CASE WHEN rr=1.5 THEN net_rs END) net FROM tracks WHERE net_rs IS NOT NULL",
     None),
    ("FVG Reversal", "fvg_reversal_paper", "NIFTY",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM signals",
     "SELECT COUNT(DISTINCT c3_ts) n, SUM(CASE WHEN sl_kind='c3' AND rr=3 THEN net_rs END) net FROM tracks WHERE net_rs IS NOT NULL",
     None),
    ("EMA Cross Sell", "ema_cross_sell_paper", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM day",
     "SELECT COUNT(*) n, SUM(net_rs) net FROM trades WHERE net_rs IS NOT NULL",
     None),
    ("VWAP RSI Div Sell", "vwap_rsi_div_sell_paper", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM day",
     "SELECT COUNT(*) n, SUM(net_rs) net FROM trades WHERE net_rs IS NOT NULL",
     "~5–6 trades/yr expected"),
    ("Time-Value Seller", "time_value_sell_paper", "NIFTY",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM baskets",
     "SELECT COUNT(*) n, SUM(net_rs) net FROM baskets WHERE status='CLOSED'",
     "review ~2026-10-20"),
    ("Iron Fly Positional TP", "nifty_iron_fly_positional_tp", "NIFTY",
     "SELECT COUNT(DISTINCT trade_date) n, MIN(trade_date) d0 FROM trades",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "paper 27 lots · decide by 2026-12-31"),
    ("NIFTY BTST Option Buying", "nifty_btst_option_buying", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "PAPER until flag flipped · 1 lot per side · BTST"),
    ("BANKNIFTY BTST Breakout", "banknifty_btst_breakout", "BANKNIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "PAPER until flag flipped · 1 lot per side · review after 3 months"),
    ("Expiry Straddle Sell", "expiry_straddle_sell_paper", "NIFTY/BN/SENSEX",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(pnl_quote_net_rs) net FROM days WHERE entry_ts IS NOT NULL AND exit_kind IS NOT NULL",
     "review after ≥10 expiry days · 09:16 only"),
    ("Straddle + Wing (weekly)", "nifty_straddle_wing_paper", "NIFTY",
     "SELECT COUNT(DISTINCT week_id) n, MIN(start_day) d0 FROM weeks",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM weeks WHERE status='DONE'",
     "data-gathering · ≥26 completed weeks · 10 lots"),
    ("Triple Calendar (NIFTY)", "nifty_triple_calendar_paper", "NIFTY",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM positions WHERE status='CLOSED'",
     "research rejected (OOS) · measuring fills · 10 lots × 3"),
    ("Open Strangle ±300 · rs20 stop", "nifty_open_strangle300_rs20", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM sessions WHERE bot_name='nifty_open_strangle300_rs20' AND status<>'SKIPPED'",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM sessions WHERE bot_name='nifty_open_strangle300_rs20' AND status='CLOSED'",
     "09:15:30 · combined +20 pts stop · 10 lots/leg · review ≥20 sessions"),
    ("Open Strangle ±300 · leg75 stop", "nifty_open_strangle300_leg75", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM sessions WHERE bot_name='nifty_open_strangle300_leg75' AND status<>'SKIPPED'",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM sessions WHERE bot_name='nifty_open_strangle300_leg75' AND status='CLOSED'",
     "09:15:30 · per-leg 1.75x stop · 10 lots/leg · review ≥20 sessions"),
    ("Range Lock (NIFTY)", "nifty_range_lock", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM sessions WHERE bot_name='nifty_range_lock'",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM sessions WHERE bot_name='nifty_range_lock' AND status='TRADED'",
     "09:35 hedged short strangle · 10 lots · paper first, review ≥20 sessions"),
    ("BN ATM Carry Sell", "banknifty_atm_carry_sell_paper", "BANKNIFTY",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM days",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM cycles WHERE status='CLOSED'",
     "post-hoc spec (gate 6/7) · 10 lots/leg · independent test"),
    ("Open Estimate", "open_estimate_paper", "NIFTY/BN/SENSEX",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM orders",
     "SELECT COUNT(*) n, SUM(lim_net) net FROM marks WHERE lim_net IS NOT NULL",
     "shadow limit orders · lim_net basis"),
    ("Open Estimate Sell", "open_estimate_sell_paper", "NIFTY/BN/SENSEX",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days WHERE status IN ('TRADED','NO_SIGNAL')",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "sells legs at/above the estimate · 1 lot · ₹10L cap · 40-session test"),
    ("Second Swing Sell", "second_swing_sell_paper", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days WHERE status='RAN'",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "1m second lower high / higher low · sells ATM · 10 lots · judged 1 Jan to 26 Feb 2027"),
    ("SMC Sweep Sell", "smc_sweep_sell_paper", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days WHERE status='RAN'",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE status='CLOSED'",
     "5s sweep / CHoCH / 50% retrace · sells ATM · 10 lots · execution review 26 Feb 2027"),
    ("Open Pair (cs_fyers)", "sensex_bnf_open_pair_live", "SENSEX/BANKNIFTY",
     "SELECT COUNT(DISTINCT trade_date) n, MIN(trade_date) d0 FROM sessions WHERE status IN ('CLOSED','ABORTED','OPEN')",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM sessions WHERE status='CLOSED'",
     "PAPER until flag flipped · 1 lot/leg · unvalidated experiment"),
    ("NIFTY Expiry Hourly Straddle", "nifty_expiry_hourly_straddle_live", "NIFTY",
     "SELECT COUNT(*) n, MIN(date) d0 FROM days WHERE n_slots_traded > 0",
     "SELECT COUNT(*) n, SUM(net_pnl) net FROM trades WHERE closed=1 AND entry_price IS NOT NULL",
     "PAPER until flag flipped · NIFTY expiry days only · 4 lots × 6 hourly slots · stop −₹1.2 L"),
    ("ICT FVG Sweep", "nifty_ict_fvg_sweep_paper", "NIFTY",
     "SELECT COUNT(DISTINCT date) n, MIN(date) d0 FROM trades",
     "SELECT COUNT(*) n, SUM(pnl_quote_net_rs) net FROM trades WHERE status='DONE'",
     "Stage 11 paper accumulation · 10 lots"),
    ("Put BWB NIFTY", "put_bwb_paper", "NIFTY",
     "SELECT COUNT(DISTINCT substr(ts,1,10)) n, MIN(substr(ts,1,10)) d0 FROM marks",
     "SELECT COUNT(*) n, SUM(net_quote) net FROM cycles WHERE status='CLOSED' AND shadow=0",
     "monthly · Oct cycle is a shadow · first real entry 10-26"),
    ("Put BWB BANKNIFTY", "put_bwb_paper_banknifty", "BANKNIFTY",
     "SELECT COUNT(DISTINCT substr(ts,1,10)) n, MIN(substr(ts,1,10)) d0 FROM marks",
     "SELECT COUNT(*) n, SUM(net_quote) net FROM cycles WHERE status='CLOSED' AND shadow=0",
     "monthly · Oct cycle is a shadow · first real entry 10-26"),
]


def _csf_track_note(name: str) -> str:
    """Per-variant net for the multi-track bots, so one headline track doesn't hide the others."""
    if name == "structure_sell_paper":
        rows = _paper_db(name, "SELECT rr, SUM(net_rs) net FROM tracks WHERE net_rs IS NOT NULL GROUP BY rr ORDER BY rr")
        lab = {0.0: "no-tgt", 1.5: "RR1.5", 3.0: "RR3"}
        return "net shown = RR1.5 · " + " · ".join(f"{lab.get(r['rr'], r['rr'])} {_fmt_pnl(r['net'])}" for r in rows)
    if name == "fvg_reversal_paper":
        rows = _paper_db(name, "SELECT sl_kind, SUM(net_rs) net FROM tracks WHERE net_rs IS NOT NULL AND rr=3 GROUP BY sl_kind")
        return "net shown = c3 stop RR3 · " + " · ".join(f"{r['sl_kind']}-stop RR3 {_fmt_pnl(r['net'])}" for r in rows)
    return ""


# Bots that journal several bot_name keys from one process: key -> shared db / state file name.
_CSF_ALIAS = {"nifty_open_strangle300_rs20": "nifty_open_strangle300_paper",
              "nifty_open_strangle300_leg75": "nifty_open_strangle300_paper"}


# Retired 2026-12-26 (user decision); history stays visible. research/studies/bot_retirement_check
# journal name -> (nav label, table label, universe, why). None = no nav page / same bot as the row above.
_CSF_RETIRED = {
    'straddle_scalp_live': ('🤖 Straddle Scalp (cs_fyers)', 'Straddle Scalp (cs_fyers)', 'NIFTY', 'Test repeats; below the 10% post-tax bar'),
    'nifty_straddle_scalp_live': (None, None, None, None),
    'sensex_bnf_open_pair_live': ('🤖 Open Pair (cs_fyers)', 'Open Pair', 'SENSEX/BANKNIFTY', 'Old data shows no edge; lost on real trades'),
    'straddle_spike_fade_paper': ('🤖 Straddle Spike-Fade', 'Straddle Spike-Fade', 'NIFTY/BN/SENSEX', 'Test repeats at 4-8% a year before tax'),
    'nifty_triple_calendar_paper': ('🤖 Triple Calendar', 'Triple Calendar', 'NIFTY', 'Backtest rejection repeats'),
    'nifty_expiry_hourly_straddle_live': ('🤖 NIFTY Expiry Hourly Straddle', 'NIFTY Expiry Hourly Straddle', 'NIFTY', 'About 6% a year post-tax'),
    'nifty_expiry_week_positional_straddle': (None, 'NIFTY Expiry Week Positional Straddle', 'NIFTY', 'About 7% a year post-tax, weak evidence'),
    'fvg_reversal_paper': ('🤖 FVG Reversal', 'FVG Reversal', 'NIFTY', 'All 48 tested variants lose'),
    'structure_sell_paper': ('🤖 Structure Sell', 'Structure Sell', 'NIFTY/BN/SENSEX', 'No edge over random entries'),
    'vwap_rsi_div_sell_paper': ('🤖 VWAP RSI Div Sell', 'VWAP RSI Div Sell', 'NIFTY', 'Failed its test gate'),
    'put_bwb_paper': ('📆 Put BWB', 'Put BWB NIFTY', 'NIFTY', '2-6.5% a year compounded'),
    'put_bwb_paper_banknifty': (None, 'Put BWB BANKNIFTY', 'BANKNIFTY', '2-6.5% a year compounded'),
    'banknifty_atm_carry_sell_paper': ('🤖 BN ATM Carry Sell', 'BN ATM Carry Sell', 'BANKNIFTY', 'Rules chosen after seeing results; fails the gate'),
    'nifty_ict_fvg_sweep_paper': ('🤖 Nifty ICT FVG Sweep', 'ICT FVG Sweep (cs_fyers)', 'NIFTY', 'Stricter second test failed'),
    'banknifty_bb_options_crk': ('🤖 BANKNIFTY BB (crk)', 'BANKNIFTY BB Options (crk_fyers)', 'BANKNIFTY', 'Test matching the code loses with realistic fills'),
}
_CSF_RETIRED_NAV = {v[0] for v in _CSF_RETIRED.values() if v[0]}


def _csf_health(name: str) -> tuple[str, str]:
    name = _CSF_ALIAS.get(name, name)
    if name in _CSF_RETIRED:
        return "🛑", "retired 2026-12-26"
    state = _load(SPIKE_FADE_LOGS / f"{name}_state.json") or {}
    today = datetime.now().date().isoformat()
    day = state.get("date") or state.get("trade_date")
    phase = state.get("phase") or "—"
    age = None
    try:
        age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
    except Exception:
        pass
    if not state:
        return "⚫", "no state file"
    if day != today:
        return "⚫", f"not run today (last {day})"
    if phase == "RUNNING":
        if age is not None and age > 300:
            return "🔴", f"RUNNING but heartbeat {int(age // 60)}m old"
        return "🟢", f"RUNNING · {int(age)}s ago" if age is not None else "RUNNING"
    return "⚪", f"{phase} for the day"


def _csf_fleet_rows() -> list[dict]:
    out = []
    for label, name, uni, sess_sql, tr_sql, note in _CSF_FLEET:
        if name in _CSF_RETIRED:
            continue
        s = (_paper_db(name, sess_sql) or [{}])[0]
        t = (_paper_db(name, tr_sql) or [{}])[0]
        icon, health = _csf_health(name)
        notes = " · ".join(x for x in (note, _csf_track_note(name)) if x)
        out.append({
            "": icon, "Bot": label, "Universe": uni,
            "Since": s.get("d0") or "—", "Sessions": s.get("n") or 0,
            "Closed trades": t.get("n") or 0,
            "Net ₹": _fmt_pnl(t.get("net")) if t.get("n") else "—",
            "Today": health, "Notes": notes,
        })
    return out


def _fmt_net(net, known=None, total=None):
    """Net P&L (gross minus modelled costs); '≈' when some trades have no net figure and fall back to gross."""
    if net is None:
        return "n/a"
    s_ = _fmt_pnl(net)
    if known is not None and total and known < total:
        s_ = "≈" + s_
    return s_


def _fleet_card(b: dict, sessions: dict, bots_30d: dict, live: bool) -> None:
    s    = sessions.get(b["bot"], 0)
    perf = bots_30d.get(b["bot"], {})
    gpnl = perf.get("gross_pnl")
    wr   = perf.get("win_rate")
    nt   = perf.get("total")
    with st.container(border=True):
        if b.get("paused"):
            st.markdown(f"**{b['label']}** &nbsp;⏸️ <span style='color:#f0a020;font-size:0.8em'>PAUSED</span>",
                        unsafe_allow_html=True)
            if b.get("paused_reason"):
                st.caption(f"⏸️ {b['paused_reason']}" + (f" ({b['paused_date']})" if b.get("paused_date") else ""))
        else:
            st.markdown(f"**{b['label']}** <span style='color:gray;font-size:0.8em'>· {b.get('universe', '')}</span>",
                        unsafe_allow_html=True)
        c1, c2 = st.columns(2)
        c1.metric("30d gross", _fmt_pnl(gpnl))
        c2.metric("30d net", _fmt_net(perf.get("net_pnl"), perf.get("net_known"), nt),
                  help="Gross minus Fyers statutory costs on the fills. Sandbox fills already include "
                       "bid/ask; '≈' = some trades had no net figure and count at gross; n/a = none had.")
        c3, c4 = st.columns(2)
        c3.metric("Win rate", f"{wr:.0f}%" if wr is not None else "—")
        c4.metric("Trades (30d)", nt if nt is not None else "—")
        if perf.get("last_trade"):
            st.caption(f"Last trade {str(perf['last_trade'])[:10]}")
        if not live:
            st.progress(min(s / STAGE11_TARGET, 1.0), text=f"Sessions {s}/{STAGE11_TARGET}"
                        + ("  ✓ ready for review" if s >= STAGE11_TARGET else ""))


def render_fleet_status():
    """Fleet status — every bot that can run today, across fyers_cs OpenAlgo and cs_fyers."""
    import pandas as _pd
    ws = st.session_state.get("selected_workspace_top", "CS")
    sessions, bots_30d = _load_perf_fleet(ws, days=30)

    live    = [b for b in BOT_LIFECYCLE if _status_in_workspace(b, ws) == "live"]
    paper   = [b for b in BOT_LIFECYCLE if _status_in_workspace(b, ws) == "paper"]
    retired = [b for b in BOT_LIFECYCLE if _status_in_workspace(b, ws) == "retired"]
    paused  = [b for b in live + paper if b.get("paused")]
    csf     = _csf_fleet_rows()
    csf_retired = [{"Bot": label, "Universe": uni, "Retired": "26 Dec 2026", "Why": why}
                   for _, label, uni, why in _CSF_RETIRED.values() if label]

    k = st.columns(5)
    k[0].metric("🟢 Live (real money)", len(live))
    k[1].metric("🔬 OpenAlgo paper", len(paper) - len(paused))
    k[2].metric("🧪 cs_fyers paper", len(csf))
    k[3].metric("⏸️ Paused", len(paused))
    k[4].metric("🗄️ Retired", len(retired) + len(csf_retired))
    st.caption("Real orders only ever go through cs_fyers with its live flag on; fyers_cs OpenAlgo runs in sandbox. "
               "Cards show 30d gross and net (net = gross minus modelled costs, performance.db).")

    st.markdown("#### 🟢 Live — real money")
    if not live:
        st.caption("No bot is trading real money right now. The cs_fyers straddle scalp is the only bot built for "
                   "live, and it runs in PAPER until you flip its live flag.")
    for b in live:
        _fleet_card(b, sessions, bots_30d, live=True)

    st.markdown(f"#### 🔬 fyers_cs OpenAlgo bots — sandbox paper ({len(paper)})")
    st.caption(f"Progress bar = paper sessions toward the {STAGE11_TARGET}-session review.")
    cols = st.columns(3)
    for i, b in enumerate(sorted(paper, key=lambda x: -sessions.get(x["bot"], 0))):
        with cols[i % 3]:
            _fleet_card(b, sessions, bots_30d, live=False)

    st.markdown(f"#### 🧪 cs_fyers paper bots — own feed, own journals ({len(csf)})")
    st.caption("All-time since each bot's first session, net of costs. 🟢 running · ⚪ done for the day · "
               "🔴 stale heartbeat · ⚫ not run today.")
    st.dataframe(_pd.DataFrame(csf), hide_index=True, width="stretch")

    with st.expander(f"🗄️ Retired bots ({len(retired) + len(csf_retired)})"):
        rows = csf_retired + [{"Bot": b["label"], "Universe": b.get("universe", ""), "Retired": b.get("retired") or "—",
                 "Why": b.get("reason") or b.get("retired_reason") or ""}
                for b in sorted(retired, key=lambda x: x.get("status_date") or "", reverse=True)]
        st.dataframe(_pd.DataFrame(rows), hide_index=True, width="stretch")


def render_perf_journal_stats(bot_name: str | None):
    """Shared 📒 Journal & stats section for every performance.db-based OpenAlgo bot.

    All-time view over the bot's closed trades: headline metrics (gross AND net),
    equity curve, breakdowns by exit reason / option type / weekday / entry hour /
    hold time, and the full trade log with CSV download. Optional signal context is
    parsed from `notes` and joined from `{bot}_decisions.jsonl` when present.
    """
    if not bot_name:
        return
    import sqlite3 as _sq
    import pandas as _pd
    ws = st.session_state.get("selected_workspace_top", "CS")
    db = WORKSPACES[ws]["root"] / "live_trading" / "logs" / "performance.db"
    try:
        con = _sq.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        df = _pd.read_sql_query("SELECT * FROM trades WHERE bot_name=? ORDER BY entry_time", con, params=(bot_name,))
        con.close()
    except Exception as e:
        st.info(f"Journal unavailable: {e}")
        return
    st.markdown("---")
    st.markdown("### 📒 Journal & stats (all-time)")
    if df.empty:
        st.info(f"No closed trades recorded for **{bot_name}** yet.")
        return
    df["pnl"] = df["net_pnl"].where(df["net_pnl"].notna(), df["gross_pnl"]).fillna(0.0)
    df["gross"] = df["gross_pnl"].fillna(0.0)
    df["costs"] = df["gross"] - df["pnl"]
    has_net = df["net_pnl"].notna().any()
    n = len(df); wins = int((df["pnl"] > 0).sum()); loss = n - wins
    gw = df.loc[df.pnl > 0, "pnl"].sum(); gl = -df.loc[df.pnl <= 0, "pnl"].sum()
    eq = df["pnl"].cumsum(); dd = (eq - eq.cummax()).min()
    c = st.columns(6)
    c[0].metric("Trades", n)
    c[1].metric("Win rate", f"{wins / n * 100:.0f}%")
    c[2].metric("Net P&L" if has_net else "P&L (gross; net n/a)", _fmt_pnl(df.pnl.sum()))
    c[3].metric("Expectancy/trade", _fmt_pnl(df.pnl.mean()))
    c[4].metric("Profit factor", f"{gw / gl:.2f}" if gl > 0 else "∞")
    c[5].metric("Max drawdown", _fmt_pnl(dd))
    c = st.columns(4)
    c[0].metric("Gross P&L", _fmt_pnl(df.gross.sum()))
    c[1].metric("Costs (gross−net)", _fmt_pnl(-df.costs.sum()) if has_net else "n/a")
    c[2].metric("Avg win", _fmt_pnl(df.loc[df.pnl > 0, "pnl"].mean() if wins else None))
    c[3].metric("Avg loss", _fmt_pnl(df.loc[df.pnl <= 0, "pnl"].mean() if loss else None))
    if not has_net:
        st.warning("net_pnl is not recorded for this bot — figures above are GROSS of brokerage/charges/slippage.")
    from live_trading.shared.bot_registry import BOT_REGISTRY
    from live_trading.shared.hurdle import hurdle_line
    reg = next((b for b in BOT_REGISTRY if b["bot"] == bot_name), {})
    first = str(df["entry_time"].dropna().min() if df["entry_time"].notna().any() else df["trade_date"].min())
    if has_net and first[:4].isdigit():
        st.caption(hurdle_line(float(df.pnl.sum()), reg.get("capital"), first, date.today()))
    else:
        st.caption(hurdle_line(0.0, None, "2000-01-01", date.today()).split(" Not scored")[0]
                   + " Not scored: net P&L or trade dates are missing.")
    st.markdown("**Cumulative P&L**")
    cum = _pd.DataFrame({"cum": eq.values}, index=_pd.to_datetime(df["entry_time"], errors="coerce"))
    st.line_chart(cum, height=200)

    def _grp(col, title):
        g = df.groupby(col, dropna=False, observed=True).agg(trades=("pnl", "size"), wins=("pnl", lambda x: int((x > 0).sum())),
                                              net=("pnl", "sum"), avg=("pnl", "mean")).reset_index()
        g["win %"] = (g["wins"] / g["trades"] * 100).round(0)
        g["net"] = g["net"].round(0); g["avg"] = g["avg"].round(0)
        st.markdown(f"**{title}**")
        st.dataframe(g.drop(columns="wins"), hide_index=True, width="stretch")

    et = _pd.to_datetime(df["entry_time"], errors="coerce")
    df["weekday"] = et.dt.day_name(); df["entry hour"] = et.dt.hour
    df["hold"] = _pd.cut(df["hold_duration_mins"].fillna(0), [-1, 15, 60, 180, 100000],
                         labels=["<15m", "15-60m", "1-3h", ">3h"])
    c1, c2 = st.columns(2)
    with c1:
        _grp("exit_reason", "By exit reason")
        _grp("weekday", "By weekday")
    with c2:
        _grp("option_type", "By option type / side")
        _grp("entry hour", "By entry hour")
    _grp("hold", "By hold time")
    if "instrument" in df and df["instrument"].nunique() > 1:
        _grp("instrument", "By instrument")
    # entry/exit price based slippage proxy is not available for these bots (no signal price stored)
    st.markdown("**Trade log** (newest first)")
    cols = ["trade_date", "instrument", "symbol", "option_type", "direction", "lots", "entry_time", "entry_price",
            "exit_time", "exit_price", "exit_reason", "gross", "costs", "pnl", "hold_duration_mins", "source", "notes"]
    log = df[[x for x in cols if x in df.columns or x in ("gross", "costs", "pnl")]].iloc[::-1]
    st.dataframe(log, hide_index=True, width="stretch")
    st.download_button("⬇️ CSV", log.to_csv(index=False).encode(), file_name=f"{bot_name}_journal.csv",
                       key=f"jcsv_{bot_name}")


def render_bot_performance_tab(bot_name: str | None):
    """Content for the 📒 Journal & stats tab on any OpenAlgo bot panel (period summary + all-time journal)."""
    _render_bot_performance_core(bot_name)
    render_perf_journal_stats(bot_name)


def _render_bot_performance_core(bot_name: str | None):
    """Content for the 📈 Performance tab on any bot panel page."""
    if bot_name is None:
        st.info("No performance tracking configured for this bot yet.")
        return

    days_opt = st.radio(
        "Period", ["7 days", "30 days", "90 days"], index=1,
        horizontal=True, key=f"perf_days_{bot_name}",
    )
    days = {"7 days": 7, "30 days": 30, "90 days": 90}[days_opt]

    ws = st.session_state.get("selected_workspace_top", "CS")
    summary, daily, reasons, recent = _load_perf_bot(ws, bot_name, days)

    if not summary:
        st.info(f"No trades recorded for **{bot_name}** in the last {days} days.")
        return

    total   = summary.get("total_trades", 0) or 0
    wins    = summary.get("wins", 0) or 0
    gpnl    = summary.get("gross_pnl") or 0
    apnl    = summary.get("avg_pnl") or 0
    best_d  = summary.get("best_day")
    worst_d = summary.get("worst_day")

    c1, c2, c3, c4, c5, c6, c7 = st.columns(7)
    c1.metric("Gross P&L",  _fmt_pnl(gpnl))
    c2.metric("Net P&L",    _fmt_net(summary.get("net_pnl"), summary.get("net_known"), total))
    c3.metric("Win rate",   f"{wins/total*100:.1f}%" if total else "—")
    c4.metric("Trades",     total)
    c5.metric("Avg/trade",  _fmt_pnl(apnl))
    c6.metric("Best day",   _fmt_pnl(best_d[1]  if best_d  else None))
    c7.metric("Worst day",  _fmt_pnl(worst_d[1] if worst_d else None))

    if daily:
        st.markdown("**Daily P&L**")
        df_d = pd.DataFrame(daily, columns=["date", "pnl", "trades"])
        df_d["date"] = pd.to_datetime(df_d["date"])
        st.bar_chart(df_d.set_index("date")[["pnl"]], height=200)

    if reasons:
        st.markdown("**Exit reasons**")
        df_r = pd.DataFrame(reasons, columns=["Reason", "Count", "Wins", "P&L"])
        df_r["Win %"] = (df_r["Wins"] / df_r["Count"] * 100).round(1).astype(str) + "%"
        df_r["P&L"]   = df_r["P&L"].apply(_fmt_pnl)
        st.dataframe(df_r[["Reason", "Count", "Win %", "P&L"]], width="stretch", hide_index=True)

    if recent:
        MONTHS = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
                  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

        def _dt(raw_ts):
            raw_ts = str(raw_ts)
            try:
                m = int(raw_ts[5:7])
                return f"{raw_ts[8:10]} {MONTHS[m]} {raw_ts[11:16]}"
            except Exception:
                return raw_ts[:16]

        def _date_only(raw_ts):
            raw_ts = str(raw_ts)
            try:
                m = int(raw_ts[5:7])
                return f"{raw_ts[8:10]} {MONTHS[m]} {raw_ts[0:4]}"
            except Exception:
                return raw_ts[:10]

        if bot_name in _POSITIONAL_BOTS:
            # ── Positional bots: group legs by session date ───────────────────
            st.markdown("**Position log** (grouped by session)")
            from collections import defaultdict
            sessions_map = defaultdict(list)
            for r in recent:
                date_key = str(r[0])[:10]   # YYYY-MM-DD
                sessions_map[date_key].append(r)

            for date_key in sorted(sessions_map, reverse=True):
                legs = sessions_map[date_key]
                session_pnl = sum((r[7] or 0) for r in legs)
                won_session  = session_pnl >= 0
                pnl_str      = _fmt_pnl(session_pnl)
                outcome_icon = "🟢" if won_session else "🔴"

                # Hold: from earliest entry to latest exit (or max hold)
                max_hold = max((r[10] or 0) for r in legs)
                hold_str = _fmt_hold(max_hold)

                # Entry date display
                raw_date = legs[0][0]
                date_disp = _date_only(raw_date)

                with st.expander(
                    f"{outcome_icon} {date_disp}  ·  {pnl_str}  ·  held {hold_str}",
                    expanded=False,
                ):
                    leg_rows = []
                    for r in sorted(legs, key=lambda x: str(x[0])):
                        # Exit time — prefer DB exit_time (r[11]), fall back to computed
                        exit_dt_str = "—"
                        try:
                            raw_exit = str(r[11]) if (len(r) > 11 and r[11]) else None
                            if raw_exit and raw_exit != "None":
                                em = int(raw_exit[5:7])
                                exit_dt_str = f"{raw_exit[8:10]} {MONTHS[em]} {raw_exit[11:16]}"
                            elif r[0] and r[10]:
                                from datetime import datetime, timedelta
                                entry_dt = datetime.fromisoformat(str(r[0]))
                                exit_dt  = entry_dt + timedelta(minutes=int(r[10]))
                                exit_dt_str = f"{exit_dt.day:02d} {MONTHS[exit_dt.month]} {exit_dt.strftime('%H:%M')}"
                        except Exception:
                            pass

                        entry_str = _dt(r[0])
                        hold_str_leg = _fmt_hold(r[10])
                        exit_reason  = str(r[8]) if r[8] else "—"

                        # Try to parse per-leg details from notes field (r[14])
                        # Format: "sell_ce=SYM@PRICE | sell_pe=SYM@PRICE | buy_ce=SYM@PRICE | buy_pe=SYM@PRICE"
                        notes = str(r[14]) if (len(r) > 14 and r[14]) else ""
                        parsed_legs = []
                        if "|" in notes and "@" in notes:
                            try:
                                for part in notes.split("|"):
                                    part = part.strip()
                                    if "=" in part and "@" in part:
                                        role_part, rest = part.split("=", 1)
                                        sym_part, px_part = rest.rsplit("@", 1)
                                        role = role_part.strip().upper().replace("_", " ")
                                        sym  = sym_part.strip()
                                        px   = float(px_part.strip())
                                        parsed_legs.append((role, sym, px))
                            except Exception:
                                parsed_legs = []

                        if parsed_legs:
                            # Expand into one row per leg; combined P&L on last row
                            for i, (role, sym, entry_px) in enumerate(parsed_legs):
                                row_pnl = _fmt_pnl(r[7]) if i == len(parsed_legs) - 1 else "—"
                                leg_rows.append({
                                    "Entry":       entry_str if i == 0 else "",
                                    "Exit":        exit_dt_str if i == 0 else "",
                                    "Leg":         role,
                                    "Symbol":      sym,
                                    "Entry ₹":     f"{entry_px:,.2f}",
                                    "Exit ₹":      "—",
                                    "Combined P&L": row_pnl,
                                    "Exit reason": exit_reason if i == 0 else "",
                                    "Hold":        hold_str_leg if i == 0 else "",
                                })
                        else:
                            # Fallback: single row with whatever data we have
                            sym = str(r[3]) if (r[3] and str(r[3]) != "None") else str(r[2])
                            exit_px = r[6]
                            if not exit_px:
                                try:
                                    entry_px = float(r[5] or 0)
                                    pnl      = float(r[7] or 0)
                                    qty      = int(r[12]) if (len(r) > 12 and r[12]) else 0
                                    if qty and entry_px:
                                        exit_px = entry_px - pnl / qty
                                except Exception:
                                    pass
                            leg_rows.append({
                                "Entry":       entry_str,
                                "Exit":        exit_dt_str,
                                "Leg":         "—",
                                "Symbol":      sym,
                                "Entry ₹":     f"{r[5]:,.2f}" if r[5] else "—",
                                "Exit ₹":      f"{exit_px:,.2f}" if exit_px else "—",
                                "Combined P&L": _fmt_pnl(r[7]),
                                "Exit reason": exit_reason,
                                "Hold":        hold_str_leg,
                            })
                    st.dataframe(
                        pd.DataFrame(leg_rows),
                        width="stretch", hide_index=True,
                    )
        else:
            # ── Intraday bots: flat table ─────────────────────────────────────
            st.markdown("**Recent trades**")
            rows = []
            for r in recent:
                sym = str(r[3]) if (r[3] and str(r[3]) != "None") else str(r[2])
                rows.append({
                    "Date/Time":   _dt(r[0]),
                    "Symbol":      sym,
                    "Gross":       _fmt_pnl(r[7]),
                    "Net":         _fmt_pnl(r[15]) if len(r) > 15 and r[15] is not None else "n/a",
                    "Outcome":     "WIN" if r[9] else "LOSS",
                    "Exit reason": str(r[8]) if r[8] else "—",
                    "Hold":        _fmt_hold(r[10]),
                })
            st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)


def render_performance_hub():
    """📊 Performance Hub — full fleet-level report page."""
    from datetime import date, timedelta

    st.markdown("## 📊 Performance Hub")

    # ── Controls ──────────────────────────────────────────────────────────────
    c_period, c_bot, c_btn = st.columns([2, 2, 1])
    with c_period:
        period_opt = st.selectbox(
            "Period", ["Last 7 days", "Last 30 days", "Last 90 days", "Custom range"],
            index=1, label_visibility="collapsed",
        )
    with c_bot:
        active_bots = [b for b in BOT_LIFECYCLE if b["status"] != "retired"]
        bot_labels  = ["All bots"] + [b["label"] for b in active_bots]
        bot_names   = [None]       + [b["bot"]   for b in active_bots]
        sel_label   = st.selectbox("Bot", bot_labels, index=0, label_visibility="collapsed")
        selected_bot = bot_names[bot_labels.index(sel_label)]
    with c_btn:
        if st.button("↻ Refresh", use_container_width=True):
            _load_perf_fleet.clear()
            _load_perf_bot.clear()
            st.rerun()

    end_dt = date.today()
    if period_opt == "Last 7 days":
        start_dt = end_dt - timedelta(days=6)
    elif period_opt == "Last 30 days":
        start_dt = end_dt - timedelta(days=29)
    elif period_opt == "Last 90 days":
        start_dt = end_dt - timedelta(days=89)
    else:
        cc1, cc2 = st.columns(2)
        start_dt = cc1.date_input("From", value=end_dt - timedelta(days=29))
        end_dt   = cc2.date_input("To",   value=end_dt)

    days = (end_dt - start_dt).days + 1

    # ── Load data ─────────────────────────────────────────────────────────────
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.performance_review import (
            fetch_portfolio_summary, fetch_per_bot, fetch_stage11_sessions,
            fetch_daily_pnl, fetch_exit_reasons, fetch_recent_trades,
            _connect, BOT_META, is_active,
        )
        from live_trading.shared.performance_db import get_db_path
        con = _connect(get_db_path())
        summary  = fetch_portfolio_summary(con, start_dt, end_dt, bot_filter=selected_bot)
        # Dashboard shows active bots only — retired-bot history stays in performance_review.py.
        bots_raw = [b for b in fetch_per_bot(con, start_dt, end_dt, bot_filter=selected_bot)
                    if is_active(b["bot_name"])]
        sessions = fetch_stage11_sessions(con)
        daily    = fetch_daily_pnl(con, start_dt, end_dt, bot_filter=selected_bot)
        reasons  = fetch_exit_reasons(con, start_dt, end_dt, bot_filter=selected_bot)
        recent   = [r for r in fetch_recent_trades(con, 30, start_dt, end_dt, bot_filter=selected_bot)
                    if is_active(str(r[1]))]
        con.close()
    except Exception as exc:
        logger.exception("Could not load performance data")
        st.error(f"Could not load performance data: {exc}")
        return

    period_str = f"{start_dt.strftime('%d %b')} → {end_dt.strftime('%d %b %Y')}"
    st.caption(f"Period: {period_str}")

    # ── Section tabs ──────────────────────────────────────────────────────────
    t_summary, t_bots, t_fleet, t_gate, t_chart, t_reasons, t_trades, t_reconcile = st.tabs([
        "📋 Summary", "🤖 Per-bot", "🏭 Fleet status",
        "🚦 Stage 11", "📈 Daily P&L", "🚪 Exit reasons",
        "📜 Trades", "🔧 Reconcile",
    ], on_change="rerun")

    if t_summary.open:
        with t_summary:
            if not summary:
                st.warning("No trades found for the selected period / bot.")
            else:
                total   = summary.get("total_trades", 0) or 0
                wins    = summary.get("wins", 0) or 0
                gpnl    = summary.get("gross_pnl") or 0
                tdays   = summary.get("trading_days", 1) or 1
                best_d  = summary.get("best_day")
                worst_d = summary.get("worst_day")
                c1, c2, c3, c4, c5, c6, c7 = st.columns(7)
                c1.metric("Gross P&L",  _fmt_pnl(gpnl))
                c2.metric("Net P&L",    _fmt_net(summary.get("net_pnl"), summary.get("net_known"), total))
                c3.metric("Win rate",   f"{wins/total*100:.1f}%" if total else "—")
                c4.metric("Trades",     total)
                c5.metric("Avg/day",    _fmt_pnl(gpnl / tdays if tdays else 0))
                c6.metric("Best day",   _fmt_pnl(best_d[1]  if best_d  else None))
                c7.metric("Worst day",  _fmt_pnl(worst_d[1] if worst_d else None))

    if t_bots.open:
        with t_bots:
            if bots_raw:
                rows = []
                for b in bots_raw:
                    label = BOT_META.get(b["bot_name"], {}).get("label", b["bot_name"])
                    rows.append({
                        "Bot":       label,
                        "Trades":    b["total"],
                        "Win %":     f"{b['win_rate']:.0f}%" if b["win_rate"] else "—",
                        "Gross P&L": _fmt_pnl(b["gross_pnl"]),
                        "Net P&L":   _fmt_net(b.get("net_pnl"), b.get("net_known"), b["total"]),
                        "Costs":     _fmt_pnl(b["gross_pnl"] - b["net_pnl"]) if b.get("net_pnl") is not None
                                     and b["gross_pnl"] is not None else "n/a",
                        "Avg/trade": _fmt_pnl(b["avg_pnl"]),
                        "Best":      _fmt_pnl(b["best_trade"]),
                        "Worst":     _fmt_pnl(b["worst_trade"]),
                    })
                st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
            else:
                st.info("No per-bot data for this period.")

    if t_fleet.open:
        with t_fleet:
            render_fleet_status()

    if t_gate.open:
        with t_gate:
            active = [b for b in BOT_LIFECYCLE if b["status"] in ("live", "paper")]
            cols3  = st.columns(3)
            for i, b in enumerate(active):
                s = sessions.get(b["bot"], 0)
                status = "✅ Passed" if s >= STAGE11_TARGET else (
                    f"🟡 {s}/20" if s >= 15 else f"🔬 {s}/20"
                )
                with cols3[i % 3]:
                    st.markdown(f"<small><b>{b['label']}</b> — {status}</small>",
                                unsafe_allow_html=True)
                    st.progress(min(s / STAGE11_TARGET, 1.0))

    if t_chart.open:
        with t_chart:
            if daily:
                df_d = pd.DataFrame(daily, columns=["date", "pnl", "trades"])
                df_d["date"] = pd.to_datetime(df_d["date"])
                st.bar_chart(df_d.set_index("date")[["pnl"]], height=300)
            else:
                st.info("No daily P&L data for this period.")

    if t_reasons.open:
        with t_reasons:
            if reasons:
                df_r = pd.DataFrame(reasons, columns=["Reason", "Count", "Wins", "P&L"])
                df_r["Win %"] = (df_r["Wins"] / df_r["Count"] * 100).round(1).astype(str) + "%"
                df_r["P&L"]   = df_r["P&L"].apply(_fmt_pnl)
                st.dataframe(df_r[["Reason", "Count", "Win %", "P&L"]],
                             width="stretch", hide_index=True)
            else:
                st.info("No exit reason data for this period.")

    if t_trades.open:
        with t_trades:
            if recent:
                MONTHS = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
                          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

                def _dt_hub(raw_ts):
                    raw_ts = str(raw_ts)
                    try:
                        m = int(raw_ts[5:7])
                        return f"{raw_ts[8:10]} {MONTHS[m]} {raw_ts[11:16]}"
                    except Exception:
                        return raw_ts[:16]

                rows = []
                for r in recent:
                    bn    = str(r[1])
                    label = BOT_META.get(bn, {}).get("label", bn)
                    sym   = str(r[3]) if (r[3] and str(r[3]) != "None") else str(r[2])
                    rows.append({
                        "Date/Time":   _dt_hub(r[0]),
                        "Bot":         label,
                        "Symbol":      sym,
                        "Gross":       _fmt_pnl(r[7]),
                        "Net":         _fmt_pnl(r[15]) if len(r) > 15 and r[15] is not None else "n/a",
                        "Outcome":     "WIN" if r[9] else "LOSS",
                        "Exit reason": str(r[8]) if r[8] else "—",
                        "Hold":        _fmt_hold(r[10]),
                    })
                st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
            else:
                st.info("No trades in this period.")

    if t_reconcile.open:
        with t_reconcile:
            st.caption(
                "Scans bot state files vs the live positionbook. Writes synthetic exit records "
                "for positions the broker closed that the bot never logged."
            )
            dry = st.checkbox("Dry run (preview only — no DB writes)", value=True)
            if st.button("Run reconcile", key="hub_reconcile"):
                with st.spinner("Reconciling…"):
                    try:
                        from live_trading.performance_review import reconcile_stale_trades
                        result = reconcile_stale_trades(dry_run=dry)
                        if result:
                            df_rec = pd.DataFrame([{
                                "Bot":    r["bot_name"],
                                "Symbol": r["symbol"],
                                "P&L":    _fmt_pnl(r.get("gross_pnl")),
                                "Note":   r.get("notes", ""),
                            } for r in result])
                            st.dataframe(df_rec, width="stretch", hide_index=True)
                            if dry:
                                st.info("Dry run — uncheck to write these records.")
                            else:
                                st.success(f"Reconciled {len(result)} trade(s) into performance.db.")
                        else:
                            st.success("Nothing to reconcile — performance.db is in sync.")
                    except Exception as exc:
                        logger.exception("Reconcile failed")
                        st.error(f"Reconcile failed: {exc}")


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 3 — NIFTY BB OVERBOUGHT BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_bb_ce_sell_panel(ltps: dict):
    """10-lot paper forward test: sell NIFTY ATM CE on a 3-sigma 5-min band break."""
    import sqlite3 as _sq
    import pandas as _pd
    BOT = "nifty_bb_ce_sell_bot"
    state = _load(STATE_FILES.get("NIFTY_BB_CE")) or {}
    st.markdown("## 🤖 Nifty BB Call Sell (retired)")
    st.caption("Retired 2026-12-26 before its first session · below the 10% post-tax bar in 2020–2024 · "
               "was built for 10 lots on paper")
    (tab_over, tab_flow, tab_state, tab_research, tab_perf, tab_stats, tab_logs) = st.tabs(
        ["📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings",
         "📈 Performance", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    bb = state.get("bb_snapshot") or {}
    trade = state.get("active_trade")
    if tab_over.open:
        with tab_over:
            if not state:
                st.info("The bot has not written any state yet.")
            else:
                net = state.get("cumulative_net")
                c = st.columns(4)
                c[0].metric("NIFTY", f"{state.get('nifty_ltp', 0):,.1f}")
                c[1].metric("Closed trades", state.get("closed_trades") if state.get("closed_trades") is not None else "—")
                c[2].metric("Cumulative net", _fmt_pnl(net) if net is not None else "unreadable")
                c[3].metric("Last update", str(state.get("last_update", ""))[:19].replace("T", " "))
                if net is not None and net <= -250000:
                    st.error("Stop rule reached: the bot takes no new entries.")
                if trade:
                    ltp = ltps.get(trade["symbol"], trade["entry"])
                    st.markdown(f"**Open:** SELL {trade['qty']} × `{trade['symbol']}` @ ₹{trade['entry']:.2f} · "
                                f"LTP ₹{ltp:.2f} · target ₹{trade['target']:.2f} · stop ₹{trade['stop']:.2f} · "
                                f"gross {_fmt_pnl((trade['entry'] - ltp) * trade['qty'])}")
                else:
                    st.caption("No open position.")
            _render_today_trades_detail(_load_today_trades(BOT))
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY BB Call Sell — Execution Logic",
                "Sell the ATM call when NIFTY closes above its 3σ upper band early in the session.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📚 Load 5-min NIFTY bars", "09:15–15:29 prices only · BB(30, 3σ)"),
                    fc_action("⚡ On each completed 5-min bar"),
                    fc_filter("Bar closes before 10:30?", "⏰ Outside window"),
                    fc_filter("Close &gt; upper band?", "Within bands — wait"),
                    fc_filter("Cumulative net above −₹2,50,000?", "Stop rule reached"),
                    fc_filter("ATM CE premium ≥ ₹150?", "Premium too low"),
                    fc_filter("No position open?", "Already in a trade"),
                    fc_entry("📉 SELL ATM CE (≥ 2 days to expiry)", "MIS · 10 lots"),
                    fc_exit("🎯 Premium ≤ 0.70× entry → EXIT"),
                    fc_exit("🛑 Premium ≥ 2× entry → EXIT"),
                    fc_exit("⏰ 15:14 → EXIT"),
                ],
            )
    if tab_state.open:
        with tab_state:
            close, upper = bb.get("close", 0), bb.get("upper", 0)
            above = bool(bb) and close > upper
            in_win = _entry_window_open("09:15–10:30")
            net = state.get("cumulative_net")
            if trade:
                ready = ("📌", "IN POSITION", "#7b61ff")
            elif not in_win:
                ready = ("⏸", "OUT OF WINDOW", "#94a3b8")
            elif above:
                ready = ("🟢", "Above the upper band", "#00c875")
            else:
                ready = ("🔍", "Within the bands", "#60a5fa")
            render_decision_state(
                state, key="bb_ce", updates_note="Updates every few seconds while the bot runs",
                metrics=[("NIFTY", f"{state.get('nifty_ltp', 0):,.1f}"), ("5m bars", state.get("bars_loaded", 0)),
                         ("Upper band", f"{upper:,.1f}" if upper else "—"),
                         ("Close − upper", f"{close - upper:+.1f}" if bb else "—")],
                filters=[("⏰", "Entry window", in_win, "bar closes before 10:30"),
                         ("📊", "5m close above BB(30, 3σ)", above, f"{close:,.0f} vs {upper:,.0f}" if bb else "no bar"),
                         ("📅", "Expiry resolved", bool(state.get("expiry")), state.get("expiry") or "—"),
                         ("🛑", "Stop rule not reached", net is not None and net > -250000,
                          _fmt_pnl(net) if net is not None else "record unreadable"),
                         ("🔁", "No open position", not trade, "")],
                readiness=ready)
    if tab_research.open:
        with tab_research:
            path = Path.home() / "Developer/research/studies/nifty_bb_ob_replay/results_summary.md"
            if path.exists():
                st.markdown(path.read_text(encoding="utf-8"))
            else:
                st.warning(f"Research file not found: {path}")
    if tab_perf.open:
        with tab_perf:
            _render_bot_performance_core(BOT)
    if tab_stats.open:
        with tab_stats:
            render_perf_journal_stats(BOT)
            try:
                con = _sq.connect(LOGS_DIR / "performance.db", timeout=5)
                d = _pd.read_sql_query("SELECT * FROM trades WHERE bot_name=? ORDER BY exit_time", con, params=(BOT,))
                con.close()
            except Exception as e:
                st.info(f"Context breakdown unavailable: {e}")
                d = _pd.DataFrame()
            if not d.empty:
                ctx = _pd.DataFrame([json.loads(x or "{}") for x in d["notes"]])
                d = _pd.concat([d.reset_index(drop=True), ctx.drop(columns=[c for c in ctx if c in d], errors="ignore")],
                               axis=1)
                st.markdown("**Daily**")
                st.dataframe(d.groupby("trade_date").agg(trades=("net_pnl", "size"), gross=("gross_pnl", "sum"),
                                                        net=("net_pnl", "sum")).iloc[::-1], width="stretch")
                for col, title in (("dte", "By days to expiry"), ("vix", "By India VIX"),
                                   ("above_band_pts", "By points above the band")):
                    if col in d:
                        key = d[col] if col == "dte" else _pd.cut(d[col], 4)
                        st.markdown(f"**{title}**")
                        st.dataframe(d.groupby(key, observed=True)["net_pnl"].agg(["size", "mean", "sum"]).round(0),
                                     width="stretch")
                if "entry_slippage" in d:
                    st.markdown("**Slippage, points per unit (positive = worse than the signal price)**")
                    st.dataframe(d[["trade_date", "symbol", "entry_slippage", "exit_slippage"]].iloc[::-1],
                                 hide_index=True, width="stretch")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_bb_ce_sell_bot.log")


def render_bb_overbought_panel(ltps: dict):
    state = _load(STATE_FILES.get("NIFTY_BB_OB"))
    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _bb_overbought_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY BB Overbought Bot — Execution Logic",
                "Sell ATM PE when NIFTY closes above its 3σ upper band in a mean-revert regime.",
                [
                    fc_start("☀️ Session Start (09:15)"),
                    fc_action("📚 Load 5-min NIFTY history + Daily ADX-14",
                              "Warm BB(30, 3σ) · need ≥ 35 bars"),
                    fc_action("⚡ On each completed 5-min bar"),
                    fc_filter("Bar close in 09:15–10:30 IST?", "⏰ Outside window"),
                    fc_filter("Close &gt; BB(30, 3σ) upper band?", "Within bands — wait"),
                    fc_filter("Daily ADX-14 &lt; 25 (mean-revert regime)?", "📈 Trending day"),
                    fc_filter("ATM PE premium ≥ ₹150 (₹200 expiry day)?", "Premium too low"),
                    fc_filter("No position opened yet today?", "🔁 One trade / session"),
                    fc_entry("📉 SELL ATM weekly PE", "MIS · 1 lot"),
                    fc_monitor("🔍 Monitor PE premium each poll"),
                    fc_exit("🎯 E4 target — premium ≤ 0.70× entry → EXIT"),
                    fc_exit("🛑 Safety SL — premium ≥ 2× entry → EXIT"),
                    fc_exit("⏰ 15:15 IST → EOD EXIT (unconditional)"),
                    fc_note("Whichever exit triggers first closes the position"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES.get("NIFTY_BB_OB"))
                _bb         = state.get("bb_snapshot", {}) if state else {}
                _entry_win  = state.get("entry_window", "09:15–10:30") if state else "09:15–10:30"
                _daily_adx  = state.get("daily_adx") if state else None
                _adx_ok     = (_daily_adx is not None) and (_daily_adx < 25.0)
                _close      = _bb.get("close", 0)
                _upper      = _bb.get("upper", 0)
                _is_ob      = bool(_bb) and _close > _upper
                _in_win     = _entry_window_open(_entry_win)
                _active     = state.get("active_trade") if state else None
                _is_exp     = state.get("is_expiry_day", False) if state else False
                _bars       = state.get("bars_loaded", 0) if state else 0
                _adx_disp   = f"{_daily_adx:.1f}" if _daily_adx is not None else "—"

                if _active:
                    _ready = ("📌", "IN POSITION — monitoring ATM PE for E4 target / SL / EOD exit", "#7b61ff")
                elif not _in_win:
                    _ready = ("⏸", "OUT OF WINDOW — signals only 09:15–10:30 IST", "#94a3b8")
                elif _is_ob and _adx_ok:
                    _ready = ("🟢", "OVERBOUGHT + regime OK — waiting for ATM PE premium ≥ threshold", "#00c875")
                elif _is_ob and not _adx_ok:
                    _ready = ("🔴", f"OVERBOUGHT but ADX filter BLOCKS — trending day (ADX {_adx_disp} ≥ 25)", "#f87171")
                else:
                    _ready = ("🔍", "SCANNING — NIFTY within bands, watching for 3σ breach", "#60a5fa")

                render_decision_state(
                    state,
                    key="bb_ob",
                    updates_note="Updates on each 5-min bar close",
                    metrics=[
                        ("NIFTY", f"{state.get('nifty_ltp', 0):,.1f}" if state else "—"),
                        ("Daily ADX-14", _adx_disp,
                         "✅ < 25" if _adx_ok else ("❌ ≥ 25" if _daily_adx is not None else None),
                         "normal" if _adx_ok else "inverse"),
                        ("5m Bars", f"{_bars}", "✅ warmed" if _bars >= 35 else "⏳ warming", "off"),
                        ("Window", _entry_win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("BB Upper (3σ)", f"{_upper:,.1f}" if _upper else "—"),
                        ("Close vs Upper", f"{_close - _upper:+.1f}" if _bb else "—",
                         "overbought" if _is_ob else "inside", "off"),
                    ],
                    filters=[
                        ("⏰", "Entry window 09:15–10:30 IST", _in_win, _entry_win),
                        ("📊", "NIFTY 5m close > BB(30,3σ) upper", _is_ob,
                         f"{_close:,.0f} vs {_upper:,.0f}" if _bb else "no bar yet"),
                        ("📈", "Daily ADX-14 < 25 (mean-revert)", _adx_ok, f"ADX = {_adx_disp}"),
                        ("📅", "Weekly expiry resolved", bool(state and state.get("expiry")),
                         (state.get("expiry") if state else "") or "—"),
                        ("🔁", "No position open today", not bool(_active),
                         "free" if not _active else "already traded"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("bb_deep_study/study_a_report/STUDY_A_RESULTS.md")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_bb_overbought_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_bb_overbought_bot")


def _bb_overbought_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the phase path leading
    into the currently-open trade."""
    records = _read_jsonl_tail(LOGS_DIR / "nifty_bb_overbought_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _bb_overbought_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📊 Nifty BB Overbought Bot")
        
        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: BB(30,3σ) on 5-min NIFTY bars — OVERBOUGHT → Sell ATM PE  |  '
                'IS Sharpe +3.63  |  OOS +10.65  |  MC 100% stable  |  NIFTY-only (SENSEX/BANKNIFTY fail Stage 9)'
                '</div>',
                unsafe_allow_html=True,
            )
            
            sch1, sch2 = st.columns(2)
            with sch1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    '<div class="condition-row">'
                    '🔍 BB(30,3σ) 5-min upper band touch/cross<br>'
                    '✅ Overbought confluence (Nifty level > Upper BB)<br>'
                    '✅ RSI > 70 preferred (momentum confirmation)<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with sch2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 Stop-loss: 1.5x entry premium<br>'
                    '🎯 Target: Mean reversion to middle BB SMA<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data. Check `live_trading/logs/nifty_bb_overbought_state.json`.")
            return

        nifty      = state.get("nifty_ltp", 0)
        vix        = state.get("vix_ltp", 0)
        daily_adx  = state.get("daily_adx")   # may be None
        adx_ok     = (daily_adx is not None) and (daily_adx < 25.0)
        expiry     = state.get("expiry", "—")
        is_exp_day = state.get("is_expiry_day", False)
        lot_size   = state.get("lot_size", "—")
        n_lots     = state.get("n_lots", 1)
        entry_win  = state.get("entry_window", "09:15–10:30")
        bb_params  = state.get("bb_params", "BB(30, 3σ)")
        bars       = state.get("bars_loaded", 0)
        bb         = state.get("bb_snapshot", {})
        active     = state.get("active_trade")

        # ── Row 1: key metrics ─────────────────────────────────────────────────
        _in_win_bb = _entry_window_open(entry_win)
        c1, c2, c3, c4, c5, c6, c7, c8 = st.columns(8)
        c1.metric("NIFTY", f"{nifty:,.2f}")
        c2.metric(
            "VIX", f"{vix:.2f}",
            delta="—",
            help="VIX is tracked but not used as a filter in this bot"
        )
        if daily_adx is not None:
            c3.metric(
                "Daily ADX-14",
                f"{daily_adx:.1f}",
                delta="✅ < 25 — MR regime" if adx_ok else "❌ ≥ 25 — trending",
                delta_color="normal" if adx_ok else "inverse",
                help="Key filter: ADX ≥ 25 → trending day → entries blocked",
            )
        else:
            c3.metric("Daily ADX-14", "Fetching…", help="Loaded once at session open")

        c4.metric(
            "Expiry",
            expiry,
            delta="⚡ Expiry Day" if is_exp_day else "",
            delta_color="inverse" if is_exp_day else "normal",
            help="Min premium ₹200 on expiry day (vs ₹150 normal)",
        )
        c5.metric("Lot Size", lot_size, help="Fetched dynamically from token DB")
        c6.metric("Lots", n_lots)
        c7.metric(f"{bb_params} Bars", bars, help="5-min bars loaded (need ≥35)")
        c8.metric("Window", entry_win,
                  delta="🟢 OPEN" if _in_win_bb else "🔴 CLOSED",
                  delta_color="off",
                  help="IST — signals only checked inside this window")

        # ── BB Snapshot ────────────────────────────────────────────────────────
        if bb:
            st.markdown("---")
            close = bb.get("close", 0)
            sma   = bb.get("sma", 0)
            upper = bb.get("upper", 0)
            lower = bb.get("lower", 0)
            std   = bb.get("std", 0)
            dist  = bb.get("distance_pct", 0)   # % above upper (positive = overbought)

            b1, b2, b3, b4, b5 = st.columns(5)
            b1.metric("NIFTY Close (5m)", f"{close:,.1f}")
            b2.metric("BB SMA", f"{sma:,.1f}")
            b3.metric(
                "BB Upper (3σ)", f"{upper:,.1f}",
                delta=f"{close - upper:+.1f} pts",
                delta_color="inverse" if close > upper else "normal",
            )
            b4.metric("BB Lower (3σ)", f"{lower:,.1f}")
            b5.metric(
                "Std Dev", f"{std:.1f}",
                help="1σ of 5-min closes over the last 30 bars"
            )

            # Visual progress bar: where is close relative to lower…upper
            prog, zone_label = _bb_progress(close, lower, upper)
            st.caption(f"**Band Position:** {zone_label}  |  Distance from upper: {dist:+.3f}%")
            st.progress(prog)

            # Signal banner
            is_overbought = close > upper
            in_window     = _entry_window_open(entry_win)
            min_prem      = 200.0 if is_exp_day else 150.0

            if active:
                st.markdown(
                    '<div class="signal-banner-on">'
                    '🟢 POSITION ACTIVE — ATM PE Sold | Monitoring E4 target & SL'
                    '</div>',
                    unsafe_allow_html=True,
                )
            elif is_overbought and adx_ok:
                st.markdown(
                    '<div class="signal-banner-wait">'
                    f'🟡 OVERBOUGHT SIGNAL LIVE — waiting for ATM PE ≥ ₹{min_prem:.0f} '
                    f'{"and entry window" if not in_window else "| In window ✅"}'
                    '</div>',
                    unsafe_allow_html=True,
                )
            elif is_overbought and not adx_ok:
                st.markdown(
                    '<div class="signal-banner-off">'
                    '🔴 OVERBOUGHT but ADX filter BLOCKED — trending day (daily ADX ≥ 25), no entry'
                    '</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(
                    '<div class="signal-banner-off">'
                    '⚪ Normal — NIFTY within BB bands. Monitoring for OVERBOUGHT breach.'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Conditions checklist ───────────────────────────────────────────────
        st.markdown("---")
        ch1, ch2 = st.columns(2)

        with ch1:
            st.markdown("**Entry Conditions**")
            if bb:
                is_ob    = bb.get("close", 0) > bb.get("upper", float("inf"))
                in_win   = _entry_window_open(entry_win)
                min_p    = 200.0 if is_exp_day else 150.0
                adx_disp = f"{daily_adx:.1f}" if daily_adx is not None else "?"
                exp_note = "(expiry day)" if is_exp_day else "(normal day)"
                st.markdown(
                    f'<div class="condition-row">'
                    f'{_tick(is_ob)} Close ({bb.get("close",0):,.1f}) > BB Upper ({bb.get("upper",0):,.1f})<br>'
                    f'{_tick(adx_ok)} Daily ADX-14 ({adx_disp}) &lt; 25 (mean-reversion regime)<br>'
                    f'{_tick(in_win)} Entry window open ({entry_win})<br>'
                    f'{_tick(not active)} No existing position (one trade per session)<br>'
                    f'Min premium: ₹{min_p:.0f} {exp_note}'
                    f'</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.info("Warming up — no BB snapshot yet.")

        with ch2:
            st.markdown("**Exit Rules**")
            st.markdown(
                '<div class="condition-row">'
                '🎯 <b>E4 Profit target</b>: premium drops −30% from entry<br>'
                '🛑 <b>Safety SL</b>: premium rises to 2× entry (never triggered in 60 IS+OOS trades at ≥₹150)<br>'
                '⏰ <b>EOD exit</b>: 15:15 IST unconditional close<br>'
                '📦 <b>Sizing</b>: 1 lot flat (scale up after 15+ live trades observed)'
                '</div>',
                unsafe_allow_html=True,
            )

        # ── Active trade ───────────────────────────────────────────────────────
        st.markdown("---")
        st.markdown("**Active Position**")
        if not active:
            st.success("No open position — waiting for OVERBOUGHT signal in window.")
        else:
            sym        = active.get("symbol", "")
            entry      = float(active.get("entry_prem", 0))
            e4         = float(active.get("e4_target", entry * 0.7))
            sl         = float(active.get("sl_prem", entry * 2))
            qty        = int(active.get("qty", 0))
            order_id   = active.get("order_id", "")
            entry_time = active.get("entry_time", "")
            ltp        = ltps.get(sym, entry)

            _render_active_position_lifecycle(
                symbol=sym,
                order_id=order_id,
                entry_price=entry,
                sl_price=sl,
                target_price=e4,
                qty=qty,
                entry_time=entry_time,
                ltp=ltp,
                eod_exit_time="15:14",
                decision_trail=_bb_overbought_entry_decision_trail(entry_time),
            )

        if not active:
            _render_today_trades_detail(_load_today_trades("nifty_bb_overbought_bot"))


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 4 — NIFTY TREND SELLER BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_nts_panel(ltps: dict):
    state = _load(STATE_FILES["NIFTY_TS"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _nts_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "Nifty Trend Seller Bot — Execution Logic",
                "Sell the counter option when 5-condition trend confluence fires on 1-min NIFTY bars.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📚 Load 1-min NIFTY history",
                              "Warm EMA(20) · ADX(14) · RSI(14) · MACD(5,13,3)"),
                    fc_action("⚡ On each completed 1-min bar"),
                    fc_filter("Time inside entry window?", "⏰ Outside window"),
                    fc_filter("VIX ≤ 22?", "🌡️ Volatility too high"),
                    fc_filter("ADX(14) &gt; 30 (strong trend)?", "Trend too weak"),
                    fc_filter("ADX rising vs 5 bars ago?", "Not accelerating"),
                    fc_check("Trend direction + momentum?",
                             "EMA-20 side · RSI · MACD(5,13,3) cross"),
                    fc_split(
                        "BEARISH<br>close&lt;EMA · RSI&lt;45 · MACD↓",
                        fc_node_exit("📉 SELL ATM CE", "MIS · SL 2× entry"),
                        "BULLISH<br>close&gt;EMA · RSI&gt;55 · MACD↑",
                        fc_node_entry("📈 SELL ATM PE", "MIS · SL 2× entry"),
                    ),
                    fc_monitor("🔍 Monitor each leg — SL 2× entry premium"),
                    fc_exit("⏰ 15:14 IST → EOD EXIT (all legs, unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["NIFTY_TS"])
                _ind     = state.get("indicators", {}) if state else {}
                _win     = state.get("entry_window", "10:00–13:00") if state else "10:00–13:00"
                _in_win  = _entry_window_open(_win)
                _vix     = state.get("vix_ltp", 0) if state else 0
                _adx     = _ind.get("adx", 0)
                _adx_old = _ind.get("adx_old", 0)
                _rsi     = _ind.get("rsi", 0)
                _ema     = _ind.get("ema", 0)
                _close   = _ind.get("close", 0)
                _bars    = state.get("bars_loaded", 0) if state else 0
                _active  = state.get("active_trades", {}) if state else {}
                _open    = {k: v for k, v in _active.items() if v}
                _vix_ok  = _vix <= 22
                _adx_ok  = _adx > 30
                _adx_rise = _adx > _adx_old

                if _open:
                    _ready = ("📌", f"IN POSITION — {len(_open)} leg(s) open · monitoring SL / EOD", "#7b61ff")
                elif not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — entries only {_win} IST", "#94a3b8")
                elif _adx_ok and _adx_rise and _vix_ok:
                    _ready = ("🟢", "TREND CONFIRMED — awaiting RSI + MACD direction alignment", "#00c875")
                elif not _vix_ok:
                    _ready = ("🔴", f"BLOCKED — VIX {_vix:.1f} > 22", "#f87171")
                else:
                    _ready = ("🔍", "SCANNING — waiting for strong, accelerating trend", "#60a5fa")

                render_decision_state(
                    state,
                    key="nts",
                    updates_note="Updates on each 1-min bar close",
                    metrics=[
                        ("NIFTY", f"{state.get('nifty_ltp', 0):,.1f}" if state else "—"),
                        ("VIX", f"{_vix:.2f}", "✅ ≤ 22" if _vix_ok else "⚠ > 22",
                         "normal" if _vix_ok else "inverse"),
                        ("ADX(14)", f"{_adx:.1f}", f"{_adx - _adx_old:+.2f}",
                         "normal" if _adx_rise else "inverse"),
                        ("RSI(14)", f"{_rsi:.1f}",
                         "Bull" if _rsi > 55 else ("Bear" if _rsi < 45 else "Neut"), "off"),
                        ("EMA(20)", f"{_ema:,.1f}" if _ema else "—",
                         f"{_close - _ema:+.1f} close" if _ema else None, "off"),
                        ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("Bars", f"{_bars}"),
                    ],
                    filters=[
                        ("⏰", "Entry window open", _in_win, _win),
                        ("🌡️", "VIX ≤ 22", _vix_ok, f"VIX = {_vix:.1f}"),
                        ("💪", "ADX(14) > 30 (strong trend)", _adx_ok, f"ADX = {_adx:.1f}"),
                        ("📈", "ADX rising (vs 5 bars ago)", _adx_rise, f"Δ {_adx - _adx_old:+.2f}"),
                        ("🧭", "Momentum aligned (RSI > 55 or < 45)", (_rsi > 55 or _rsi < 45),
                         f"RSI = {_rsi:.1f}"),
                        ("🔁", "PE leg free", not bool(_active.get("PE")),
                         "open" if not _active.get("PE") else "in position"),
                        ("🔁", "CE leg free", not bool(_active.get("CE")),
                         "open" if not _active.get("CE") else "in position"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("nifty_trend_seller_study/results_summary.md")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_trend_seller_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_trend_seller_bot")


def _nts_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar verdict path
    (confluence build-up) leading into the currently-open leg."""
    records = _read_jsonl_tail(LOGS_DIR / "nifty_trend_seller_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _nts_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📉 Nifty Trend Seller Bot")
        st.markdown(
            '<div class="research-badge">'
            'Research: ADX(14)+RSI(14)+MACD(5,13,3) confluence on 1-min NIFTY bars  |  '
            'OOS Sharpe +1.735 (short-only)  |  MC 99.2% stable  |  10/10 stages  |  '
            'Live bot: combined legs, ADX>30, RSI>55/<45, 5-bar ADX-D  |  '
            'Research-optimal: SHORT-ONLY, ADX>25, RSI<50, 7-bar ADX-D (pending update)'
            '</div>',
            unsafe_allow_html=True,
        )

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            return

        nifty   = state.get("nifty_ltp", 0)
        vix     = state.get("vix_ltp", 0)
        expiry  = state.get("expiry", "—")
        lot_sz  = state.get("lot_size", "—")
        n_lots  = state.get("n_lots", 10)
        window  = state.get("entry_window", "10:00–13:00")
        bars    = state.get("bars_loaded", 0)
        indic   = state.get("indicators", {})
        active  = state.get("active_trades", {})

        # ── Row 1: metrics ─────────────────────────────────────────────────────
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("NIFTY", f"{nifty:,.2f}")
        c2.metric(
            "VIX", f"{vix:.2f}",
            delta="OK ≤22" if vix <= 22 else f"⚠ {vix:.1f} > 22",
            delta_color="normal" if vix <= 22 else "inverse",
        )
        c3.metric("Expiry", expiry)
        c4.metric("Lot Size", lot_sz)
        c5.metric("Lots", n_lots, help="Per leg (CE or PE)")
        c6.metric("Bars Loaded", bars, help="1-min NIFTY bars in rolling window")

        # ── Row 2: live indicator values ───────────────────────────────────────
        if indic:
            st.markdown("---")
            adx, adx_old = indic.get("adx", 0), indic.get("adx_old", 0)
            rsi, ema, close = indic.get("rsi", 0), indic.get("ema", 0), indic.get("close", 0)
            conds = indic.get("conditions", {})
            in_win = _entry_window_open(window)

            i1, i2, i3, i4 = st.columns(4)
            i1.metric("ADX(14)", f"{adx:.1f}", delta=f"{adx - adx_old:+.2f}")
            i2.metric("RSI(14)", f"{rsi:.1f}", delta=("Bull" if rsi > 55 else ("Bear" if rsi < 45 else "Neut")), delta_color="normal" if rsi > 55 else "inverse")
            i3.metric("EMA(20)", f"{ema:.1f}", delta=f"{close - ema:+.1f} (close)")
            i4.metric("Window", window,
                      delta="🟢 OPEN" if in_win else "🔴 CLOSED",
                      delta_color="off",
                      help="IST — signals only accepted inside this window")

            with st.expander("📖 Indicator & Entry Checklist Details"):
                st.markdown(
                    '<div class="condition-row">'
                    '🔍 Live Params: ADX > 30 | RSI > 55 or < 45 | MACD Cross | VIX ≤ 22'
                    '</div>',
                    unsafe_allow_html=True,
                )
                ch1, ch2 = st.columns(2)
                with ch1:
                    st.markdown("**Entry Checklist**")
                    st.markdown(f'<div class="condition-row">Short: {conds.get("ema_ok_short")} EMA | {conds.get("adx_strong")} ADX | {conds.get("rsi_bear")} RSI | {conds.get("macd_cross_dn")} MACD</div>', unsafe_allow_html=True)
                with ch2:
                    st.markdown("**Exit Rules**")
                    st.markdown('<div class="condition-row">🛑 SL: 2x entry premium | 🎯 Target: Uncapped</div>', unsafe_allow_html=True)
        else:
            st.info("Indicator snapshot warming up...")

        # ── Active trades ──────────────────────────────────────────────────────
        st.markdown("---")
        st.markdown("**Active Positions**")

        open_legs = {k: v for k, v in active.items() if v is not None}
        if not open_legs:
            st.success("No open positions.")
        else:
            for leg, t in open_legs.items():
                sym        = t.get("symbol", "")
                entry      = float(t.get("entry_prem", 0))
                sl         = float(t.get("sl_prem", 0))
                qty        = int(t.get("qty", 0))
                order_id   = t.get("order_id", "")
                entry_time = t.get("entry_time", "")
                ltp        = ltps.get(sym, entry)

                st.caption(f"Leg: {leg}")
                _render_active_position_lifecycle(
                    symbol=sym,
                    order_id=order_id,
                    entry_price=entry,
                    sl_price=sl,
                    target_price=None,
                    qty=qty,
                    entry_time=entry_time,
                    ltp=ltp,
                    eod_exit_time="15:14",
                    decision_trail=_nts_entry_decision_trail(entry_time),
                    trail_phase_key="verdict",
                )

        _render_today_trades_detail(_load_today_trades("nifty_trend_seller_bot"))


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 5 — SENSEX TREND SELLER BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_sensex_ts_panel(ltps: dict):
    state = _load(STATE_FILES["SENSEX_TS"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _sensex_ts_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "SENSEX Trend Seller Bot — Execution Logic (SHORT-ONLY)",
                "Sell ATM CE only when the 6-condition bearish confluence fires on 1-min SENSEX bars.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📚 Load 1-min SENSEX history",
                              "Warm EMA(20) · ADX(14) · RSI(14) · MACD(5,13,3)"),
                    fc_action("⚡ On each completed 1-min bar"),
                    fc_filter("Time inside entry window?", "⏰ Outside window"),
                    fc_filter("VIX ≤ 22?", "🌡️ Volatility too high"),
                    fc_filter("Close &lt; EMA(20) (bearish trend)?", "Not bearish"),
                    fc_filter("ADX(14) &gt; 25 (strong trend)?", "Trend too weak"),
                    fc_filter("ADX rising vs 7 bars ago?", "Not accelerating"),
                    fc_filter("RSI(14) &lt; 50 (bearish momentum)?", "Momentum not bearish"),
                    fc_filter("MACD(5,13,3) bearish (line &lt; signal)?", "MACD not bearish"),
                    fc_filter("CE leg free today?", "🔁 One CE / session"),
                    fc_entry("📉 SELL ATM CE (BFO)", "MIS · 10 lots · SL 2× entry"),
                    fc_monitor("🔍 Monitor CE premium — SL 2× entry"),
                    fc_exit("⏰ 15:14 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["SENSEX_TS"])
                _ind     = state.get("indicators", {}) if state else {}
                _win     = state.get("entry_window", "10:00–13:00") if state else "10:00–13:00"
                _in_win  = _entry_window_open(_win)
                _vix     = state.get("vix_ltp", 0) if state else 0
                _adx     = _ind.get("adx", 0)
                _adx_old = _ind.get("adx_old", 0)
                _rsi     = _ind.get("rsi", 0)
                _ema     = _ind.get("ema", 0)
                _close   = _ind.get("close", 0)
                _macd_l  = _ind.get("macd_line", 0)
                _macd_s  = _ind.get("macd_signal", 0)
                _bars    = state.get("bars_loaded", 0) if state else 0
                _ce      = (state.get("active_trades", {}) if state else {}).get("CE")
                _vix_ok    = _vix <= 22
                _bearish   = bool(_ema) and _close < _ema
                _adx_ok    = _adx > 25
                _adx_rise  = _adx > _adx_old
                _rsi_bear  = _rsi < 50
                _macd_bear = _macd_l < _macd_s

                if _ce:
                    _ready = ("📌", "IN POSITION — short ATM CE open · monitoring SL / EOD", "#7b61ff")
                elif not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — entries only {_win} IST", "#94a3b8")
                elif not _vix_ok:
                    _ready = ("🔴", f"BLOCKED — VIX {_vix:.1f} > 22", "#f87171")
                elif _bearish and _adx_ok and _adx_rise:
                    _ready = ("🟢", "BEARISH TREND CONFIRMED — awaiting RSI + MACD alignment", "#00c875")
                else:
                    _ready = ("🔍", "SCANNING — waiting for strong bearish confluence", "#60a5fa")

                render_decision_state(
                    state,
                    key="sensex_ts",
                    updates_note="Updates on each 1-min bar close",
                    metrics=[
                        ("SENSEX", f"{state.get('sensex_ltp', 0):,.1f}" if state else "—"),
                        ("VIX", f"{_vix:.2f}", "✅ ≤ 22" if _vix_ok else "⚠ > 22",
                         "normal" if _vix_ok else "inverse"),
                        ("ADX(14)", f"{_adx:.1f}", f"{_adx - _adx_old:+.2f} vs 7b",
                         "normal" if _adx_rise else "inverse"),
                        ("RSI(14)", f"{_rsi:.1f}", "Bear" if _rsi_bear else "Neut",
                         "inverse" if _rsi_bear else "off"),
                        ("EMA(20)", f"{_ema:,.1f}" if _ema else "—",
                         f"{_close - _ema:+.1f} close" if _ema else None, "off"),
                        ("MACD diff", f"{_macd_l - _macd_s:+.1f}",
                         "Bearish" if _macd_bear else "Bullish", "off"),
                        ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("Bars", f"{_bars}"),
                    ],
                    filters=[
                        ("⏰", "Entry window open", _in_win, _win),
                        ("🌡️", "VIX ≤ 22", _vix_ok, f"VIX = {_vix:.1f}"),
                        ("📉", "Close < EMA(20) — bearish", _bearish,
                         f"{_close:,.0f} vs {_ema:,.0f}" if _ema else "—"),
                        ("💪", "ADX(14) > 25 — strong", _adx_ok, f"ADX = {_adx:.1f}"),
                        ("📈", "ADX rising (vs 7 bars ago)", _adx_rise, f"Δ {_adx - _adx_old:+.2f}"),
                        ("🧭", "RSI(14) < 50 — bearish momentum", _rsi_bear, f"RSI = {_rsi:.1f}"),
                        ("🔀", "MACD bearish (line < signal)", _macd_bear,
                         f"{_macd_l - _macd_s:+.1f}"),
                        ("🔁", "CE leg free today", not bool(_ce),
                         "free" if not _ce else "in position"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("adx_rsi_macd_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("sensex_trend_seller_bot")


def _sensex_ts_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open CE leg."""
    records = _read_jsonl_tail(LOGS_DIR / "sensex_trend_seller_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _sensex_ts_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📉 SENSEX Trend Seller Bot")
        st.markdown(
            '<div class="research-badge">'
            'Research: Stage 9 multi-instrument (2026-03-21)  |  SHORT-ONLY — sell CE on bearish SENSEX signal  |  '
            'OOS Sharpe +2.181  |  WR 73.5%  |  ADX>25, RSI<50, 7-bar ADX-D  |  BFO (BSE F&O)  |  '
            'BANKNIFTY excluded — destructive (OOS −1.225, WR 42.9%)'
            '</div>',
            unsafe_allow_html=True,
        )

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            return

        sensex  = state.get("sensex_ltp", 0)
        vix     = state.get("vix_ltp", 0)
        expiry  = state.get("expiry") or "—"
        lot_sz  = state.get("lot_size", "—")
        n_lots  = state.get("n_lots", 10)
        window  = state.get("entry_window", "10:00–13:00")
        bars    = state.get("bars_loaded", 0)
        indic   = state.get("indicators", {})
        active  = state.get("active_trades", {})
        ce_pos  = active.get("CE")

        # ── Row 1: metrics ─────────────────────────────────────────────────────
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("SENSEX", f"{sensex:,.2f}")
        c2.metric(
            "VIX", f"{vix:.2f}",
            delta="OK ≤22" if vix <= 22 else f"⚠ {vix:.1f} > 22",
            delta_color="normal" if vix <= 22 else "inverse",
        )
        c3.metric("Expiry", expiry, help="BSE weekly — Thursday from Sep 2025")
        c4.metric("Lot Size", lot_sz, help="BSE lot (currently 20 per lot)")
        c5.metric("Lots", n_lots)
        c6.metric("Bars Loaded", bars, help="1-min SENSEX bars in rolling window")

        # ── Row 2: live indicators ─────────────────────────────────────────────
        if indic:
            st.markdown("---")
            st.markdown("**Live Indicator Snapshot** *(updated on each 1-min bar close)*")

            adx      = indic.get("adx", 0)
            adx_old  = indic.get("adx_old", 0)
            rsi      = indic.get("rsi", 0)
            ema      = indic.get("ema", 0)
            close    = indic.get("close", 0)
            macd_l   = indic.get("macd_line", 0)
            macd_s   = indic.get("macd_signal", 0)
            conds    = indic.get("conditions", {})
            macd_diff = macd_l - macd_s
            in_win   = _entry_window_open(window)

            i1, i2, i3, i4, i5 = st.columns(5)
            i1.metric(
                "ADX(14)", f"{adx:.1f}",
                delta=f"{adx - adx_old:+.2f} vs 7b ago",
                delta_color="normal" if adx > adx_old else "inverse",
                help="Research-optimal threshold: >25 (vs NIFTY live-bot's >30)",
            )
            i2.metric(
                "RSI(14)", f"{rsi:.1f}",
                delta="bearish" if rsi < 50 else "neutral",
                delta_color="inverse" if rsi < 50 else "off",
                help="Short threshold: RSI < 50 (research-optimal)",
            )
            i3.metric(
                "EMA(20)", f"{ema:.1f}",
                delta=f"{close - ema:+.1f} (close)",
                delta_color="normal" if close > ema else "inverse",
            )
            i4.metric(
                "MACD(5,13,3)", f"{macd_l:.3f}",
                delta=f"vs signal: {macd_diff:+.3f}",
                delta_color="normal" if macd_diff > 0 else "inverse",
                help=f"Signal line: {macd_s:.3f}",
            )
            i5.metric(
                "Entry Window",
                window,
                delta="🟢 OPEN" if in_win else "🔴 CLOSED",
                delta_color="off",
                help="IST — signals only accepted inside this window",
            )

            # ── Conditions checklist (5 conditions, SHORT-ONLY) ────────────────
            st.markdown("---")
            st.markdown("**SHORT Entry Conditions** *(all 5 required → Sell ATM CE)*")

            c_bear = conds.get("ema_bearish", False)
            c_adx  = conds.get("adx_strong",  False)
            c_rise = conds.get("adx_rising",  False)
            c_rsi  = conds.get("rsi_bearish", False)
            c_macd = conds.get("macd_cross_down", False)
            met    = sum([c_bear, c_adx, c_rise, c_rsi, c_macd])

        # ── Row 2: live indicators ─────────────────────────────────────────────
        if indic:
            st.markdown("---")
            adx, adx_old = indic.get("adx", 0), indic.get("adx_old", 0)
            rsi, ema, close = indic.get("rsi", 0), indic.get("ema", 0), indic.get("close", 0)
            conds = indic.get("conditions", {})
            in_win = _entry_window_open(window)

            i1, i2, i3, i4 = st.columns(4)
            i1.metric("ADX(14)", f"{adx:.1f}", delta=f"{adx - adx_old:+.2f}")
            i2.metric("RSI(14)", f"{rsi:.1f}", delta=("Bearish" if rsi < 50 else "Neutral"), delta_color="inverse" if rsi < 50 else "off")
            i3.metric("EMA(20)", f"{ema:.1f}", delta=f"{close - ema:+.1f} (close)")
            i4.metric("Window", window,
                      delta="🟢 OPEN" if in_win else "🔴 CLOSED",
                      delta_color="off",
                      help="IST — signals only accepted inside this window")

            with st.expander("📖 Indicator & Entry Checklist Details"):
                st.markdown(f'<div class="condition-row">Short Conditions (ADX>25, RSI<50): {conds.get("adx_strong")} ADX | {conds.get("rsi_bearish")} RSI | {conds.get("macd_cross_down")} MACD</div>', unsafe_allow_html=True)
                st.markdown('<div class="condition-row">🛑 SL: 2x entry premium | 🎯 Target: Uncapped</div>', unsafe_allow_html=True)
        else:
            st.info("Indicator snapshot warming up...")

        # ── Active CE position ─────────────────────────────────────────────────
        st.markdown("---")
        st.markdown("**Active CE Position**")
        if not ce_pos:
            st.success("No open CE position — waiting for bearish confluence signal.")
        else:
            sym        = ce_pos.get("symbol", "")
            entry      = float(ce_pos.get("entry_prem", 0))
            sl         = float(ce_pos.get("sl_prem", 0))
            qty        = int(ce_pos.get("qty", 0))
            order_id   = ce_pos.get("order_id", "")
            entry_time = ce_pos.get("entry_time", "")
            ltp        = ltps.get(sym, entry)

            _render_active_position_lifecycle(
                symbol=sym,
                order_id=order_id,
                entry_price=entry,
                sl_price=sl,
                target_price=None,
                qty=qty,
                entry_time=entry_time,
                ltp=ltp,
                eod_exit_time="15:14",
                decision_trail=_sensex_ts_entry_decision_trail(entry_time),
            )

        _render_today_trades_detail(_load_today_trades("sensex_trend_seller_bot"))


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 6 — PRE-OPEN GAP FADE BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_gap_fade_panel(ltps: dict):
    state = _load(STATE_FILES["GAP_FADE"]) if "GAP_FADE" in STATE_FILES else {}
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _gap_fade_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "Pre-Open Gap Fade Bot — Execution Logic",
                "Fade ≥2% pre-open gaps on Nifty-50 stocks at the open; hard time-stop at 10:00.",
                [
                    fc_start("🔔 Pre-open auction (09:08–09:15)"),
                    fc_action("📊 Read IEP for 49 Nifty-50 stocks",
                              "Compute gap % vs previous close"),
                    fc_filter("Any stock gaps ≥ 2%?", "No gap — flat day"),
                    fc_check("Gap direction?"),
                    fc_split(
                        "GAP UP ≥ 2%",
                        fc_node_exit("📉 SHORT (fade up)", "MARKET MIS @ 09:15"),
                        "GAP DOWN ≥ 2%",
                        fc_node_entry("📈 LONG (fade down)", "MARKET MIS @ 09:15"),
                    ),
                    fc_action("⚡ Enter 09:15:05 · place SL-M 0.5% immediately"),
                    fc_monitor("🔍 Monitor each position"),
                    fc_exit("🛑 SL 0.5% against entry → EXIT"),
                    fc_exit("⏰ 10:00 IST → force-close ALL (hard time stop)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["GAP_FADE"]) if "GAP_FADE" in STATE_FILES else {}
                _positions = state.get("positions", {}) if state else {}
                _open      = sum(1 for p in _positions.values() if not p.get("exit_price"))
                _n_sig     = state.get("n_signals", 0) if state else 0
                _win_act   = _entry_window_open("09:15–10:00")

                if _open > 0:
                    _ready = ("📌", f"IN POSITION — {_open} open · monitoring SL 0.5% / 10:00 time-stop", "#7b61ff")
                elif not _win_act:
                    _ready = ("⏸", "SESSION CLOSED — bot trades 09:15–10:00 IST only", "#94a3b8")
                elif _n_sig > 0:
                    _ready = ("✅", f"{_n_sig} gap signal(s) handled — positions exited or none filled", "#00c875")
                else:
                    _ready = ("🔍", "AWAITING 09:15 open scan — no ≥2% gap detected yet", "#60a5fa")

                render_decision_state(
                    state,
                    key="gap_fade",
                    updates_note="Updates through the 09:15–10:00 trading window",
                    metrics=[
                        ("Trade Date", state.get("trade_date", "—") if state else "—"),
                        ("Gap Signals", f"{_n_sig}"),
                        ("Open Positions", f"{_open}"),
                        ("Window", "09:15–10:00", "🟢 ACTIVE" if _win_act else "🔴 CLOSED", "off"),
                    ],
                    filters=[
                        ("⏰", "Trading window 09:15–10:00 IST", _win_act, "active" if _win_act else "closed"),
                        ("📊", "≥2% pre-open gap detected", _n_sig > 0, f"{_n_sig} signal(s)"),
                        ("📈", "Positions currently open", _open > 0, f"{_open} open"),
                        ("🛑", "Per-position SL-M at 0.5%", True, "placed on entry"),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Session State",
                    checklist_caption="Gap fade is a one-shot open scanner; gates reflect today's session.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("preopen_gap_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("preopen_gap_fade_bot")


def _gap_fade_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📈 Pre-Open Gap Fade Bot")
        st.markdown(
            '<div class="research-badge">'
            'Research: Nifty 50 stocks gapping ≥2% at open → fade with market SHORT  |  '
            'SL 0.5%  |  Exit 10:00 AM  |  IS Sharpe +3.86  |  OOS Sharpe +7.26  |  9/10 stages pass'
            '</div>',
            unsafe_allow_html=True,
        )

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            return

        trade_date = state.get("trade_date", "—")
        n_signals  = state.get("n_signals", 0)
        positions  = state.get("positions", {})
        _, age_label = _staleness(state.get("last_update", ""))

        # Summary row
        _gf_in_win = _entry_window_open("09:15–10:00")
        s1, s2, s3, s4, s5, s6 = st.columns(6)
        s1.metric("Trade Date", trade_date)
        s2.metric("Gap Signals", n_signals)
        s3.metric("Open Positions", sum(1 for p in positions.values() if not p.get("exit_price")))
        s4.metric("State Age", age_label.split(" ", 1)[-1] if " " in age_label else age_label)
        s5.metric("Entry", "09:15 IST", help="Market open — first tick")
        s6.metric("Exit", "10:00 IST",
                  delta="🟢 ACTIVE" if _gf_in_win else "🔴 CLOSED",
                  delta_color="off",
                  help="Hard time stop — all positions closed unconditionally")

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Nifty 50 stocks gapping ≥2% at open → fade with market SHORT  |  '
                'SL 0.5%  |  Exit 10:00 AM  |  IS Sharpe +3.86  |  OOS Sharpe +7.26'
                '</div>',
                unsafe_allow_html=True,
            )
            gf_ch1, gf_ch2 = st.columns(2)
            with gf_ch1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    '<div class="condition-row">'
                    '📌 Nifty50 stock gaps ≥2% at pre-open auction vs previous close<br>'
                    '📉 Fade direction: SHORT (sell the gap-up, buy the gap-down)<br>'
                    '⏰ Entry: 09:15 IST at market open (first tick)<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with gf_ch2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 <b>Hard SL</b>: 0.5% from entry price<br>'
                    '⏰ <b>Time Stop</b>: 10:00 AM — all positions closed unconditionally<br>'
                    '🎯 <b>Profit Target</b>: Uncapped (rides the gap fill)<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not positions:
            st.info("No positions today.")
            return

        rows = []
        for sym, p in positions.items():
            entry    = float(p.get("entry_price") or 0)
            # Live LTP from multiquotes; fall back to bot's cached current_price
            state_ltp = float(p.get("current_price") or entry)
            ltp       = ltps.get(sym, state_ltp)
            qty      = int(p.get("quantity") or 0)
            side     = p.get("direction", "SHORT")
            sl       = float(p.get("sl_price") or 0)
            exit_p   = p.get("exit_price")
            net_pnl  = p.get("net_pnl")
            if exit_p:
                if net_pnl is not None:
                    # post-10:05: on_log_pnl has computed net P&L (cost-adjusted)
                    pnl = float(net_pnl)
                else:
                    # intraday: on_log_pnl hasn't run yet — compute gross realized P&L
                    # from the actual exit price (= sl_price for SL-hits, LTP for time-exit)
                    ep  = float(exit_p)
                    pnl = (entry - ep) * qty if side == "SHORT" else (ep - entry) * qty
                status = "Closed (SL)" if p.get("sl_hit") else "Closed"
            else:
                pnl  = (entry - ltp) * qty if side == "SHORT" else (ltp - entry) * qty
                status = "Open"
            rows.append({
                "Symbol": sym, "Side": side, "Qty": qty,
                "Entry ₹": entry, "SL ₹": sl, "LTP ₹": ltp,
                "MTM ₹": pnl, "Status": status,
            })

        df = pd.DataFrame(rows)
        total = df["MTM ₹"].sum()

        def _color_mtm(v):
            return ("color:#00e599;font-weight:700" if v > 0
                    else "color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

        styled = (
            df.style
            .map(_color_mtm, subset=["MTM ₹"])
            .format({
                "Entry ₹": "₹{:.2f}", "SL ₹": "₹{:.2f}", "LTP ₹": "₹{:.2f}",
                "MTM ₹":  lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
            })
        )
        st.dataframe(styled, width="stretch", hide_index=True)

        sign  = "+" if total > 0 else ""
        color = "green" if total > 0 else ("red" if total < 0 else "gray")
        st.markdown(
            f'**Gap Fade Total MTM: '
            f'<span style="color:{color};font-weight:bold">{sign}₹{total:,.0f}</span>**',
            unsafe_allow_html=True,
        )

        _render_today_trades_detail(
            _load_today_trades("preopen_gap_fade_bot"), compact=True
        )



# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 6b — GAP FADE EOD BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_gap_fade_eod_panel(ltps: dict):
    """RETIRED 2026-06-04 — Gap Fade EOD Bot. Function kept for historical reference only."""
    st.warning("⚠️ Gap Fade EOD Bot was retired on 2026-06-04.")
    return
    state = _load(STATE_FILES["GAP_FADE_EOD"])  # noqa: unreachable

    with st.container(border=True):
        st.subheader("📈 Gap Fade EOD Bot")
        st.markdown(
            '<div class="research-badge">'
            'Research: Nifty50 stock gaps down 2–5% → LONG at open, hold all day, sell at 15:25  |  '
            'No SL (full-day recovery mechanism)  |  IS Sharpe +2.624  |  OOS Sharpe +2.336  |  '
            'WR 59.7% OOS  |  10/10 stages pass  |  Skip NIFTY expiry days'
            '</div>',
            unsafe_allow_html=True,
        )

        if not state:
            st.error("Bot not running — state file absent. "
                     "Check `live_trading/logs/gap_fade_eod_state.json`.")
            return

        trade_date = state.get("trade_date", "—")
        n_signals  = state.get("n_signals", 0)
        positions  = state.get("positions", {})
        _, age_label = _staleness(state.get("last_update", ""))

        # Summary row
        _gfe_in_win = _entry_window_open("09:15–15:25")
        s1, s2, s3, s4, s5, s6 = st.columns(6)
        s1.metric("Trade Date",    trade_date)
        s2.metric("Gap Signals",   n_signals)
        s3.metric("Open Positions", sum(1 for p in positions.values() if not p.get("exit_price")))
        s4.metric("State Age",     age_label.split(" ", 1)[-1] if " " in age_label else age_label)
        s5.metric("Entry", "09:15 IST", help="Market open — first tick on gap-down signal")
        s6.metric("Exit", "15:25 IST",
                  delta="🟢 ACTIVE" if _gfe_in_win else "🔴 CLOSED",
                  delta_color="off",
                  help="Full-day hold — unconditional close at 15:25")

        with st.expander("📖 Strategy & Research Details"):
            gf_ch1, gf_ch2 = st.columns(2)
            with gf_ch1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    '<div class="condition-row">'
                    '📌 Nifty50 stock gaps DOWN 2%–5% at pre-open IEP vs previous close<br>'
                    '📈 Direction: LONG only (buy the gap-down, expect intraday recovery)<br>'
                    '⏰ Entry: 09:15 IST market open (first tick)<br>'
                    '⛔ Skip NIFTY expiry days (WR drops 62% → 46% on expiry)<br>'
                    '🚫 Gap cap at 5%: excludes circuit-breaker / extreme illiquid opens<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with gf_ch2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🚫 <b>No Stop-Loss</b> — full-day institutional absorption mechanism<br>'
                    '&nbsp;&nbsp;&nbsp;&nbsp;(tight SL would be stopped by normal intraday noise)<br>'
                    '⏰ <b>Time Exit</b>: 15:25 PM — all positions closed unconditionally<br>'
                    '🎯 <b>Profit Target</b>: Uncapped (rides full intraday gap fill)<br>'
                    '📊 <b>Expected WR</b>: ~59–62% (non-expiry days)<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not positions:
            st.info("No positions today — either no gap-down signals or expiry day filter triggered.")
            return

        rows = []
        for sym, p in positions.items():
            entry     = float(p.get("entry_price") or 0)
            state_ltp = float(p.get("current_price") or entry)
            ltp       = ltps.get(sym, state_ltp)   # live LTP first, bot-cached fallback
            qty       = int(p.get("quantity") or 0)
            gap_pct   = float(p.get("gap_pct") or 0)
            exit_p    = p.get("exit_price")
            net_pnl   = p.get("net_pnl")

            if exit_p:
                ep  = float(exit_p)
                pnl = float(net_pnl) if net_pnl is not None else (ep - entry) * qty
                display_ltp = ep
                status = "Closed (15:25)"
            else:
                pnl = (ltp - entry) * qty   # long: profit when price rises
                display_ltp = ltp
                status = "Open"

            rows.append({
                "Symbol":   sym,
                "Gap %":    gap_pct,
                "Side":     "LONG",
                "Qty":      qty,
                "Entry ₹":  entry,
                "LTP ₹":    display_ltp,
                "MTM ₹":    pnl,
                "Status":   status,
            })

        df = pd.DataFrame(rows)
        total = df["MTM ₹"].sum()

        def _color_mtm(v):
            return ("color:#00e599;font-weight:700" if v > 0
                    else "color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

        def _color_gap(v):
            return "color:#f87171;font-weight:bold"   # gap-down is always negative/red

        styled = (
            df.style
            .map(_color_mtm, subset=["MTM ₹"])
            .map(_color_gap, subset=["Gap %"])
            .format({
                "Gap %":   "{:+.2f}%",
                "Entry ₹": "₹{:.2f}",
                "LTP ₹":   "₹{:.2f}",
                "MTM ₹":   lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
            })
        )
        st.dataframe(styled, width="stretch", hide_index=True)

        sign  = "+" if total > 0 else ""
        color = "green" if total > 0 else ("red" if total < 0 else "gray")
        st.markdown(
            f'**Gap Fade EOD Total MTM: '
            f'<span style="color:{color};font-weight:bold">{sign}₹{total:,.0f}</span>**',
            unsafe_allow_html=True,
        )


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 7 — HTF PO3 BOT
# ══════════════════════════════════════════════════════════════════════════════

_PO3_PHASES = {
    "ACCUM":         ("⏳", "Accumulation",       "Waiting for 60-min bar open + accum window to complete"),
    "SKIPPED_RANGE": ("⛔", "Skipped — Range Filter", "Accumulation range exceeded accum_range_cap — no entries this HTF bar"),
    "WATCH":         ("👀", "Watch",               "Accum done — monitoring for manipulation (price below accum_low)"),
    "MANIP":         ("🎯", "Manipulation",        "Below accum_low — FVG detected, waiting for CISD confirmation"),
    "WAIT_CISD":     ("⚡", "Wait CISD",           "FVG mitigation zone — watching for 1-min close above FVG top"),
    "SIGNAL":        ("🔥", "SIGNAL FIRED",        "CISD confirmed — entry triggered"),
    "TRADED":        ("✅", "Traded",              "Session trade placed — monitoring position"),
}


def _render_active_position_lifecycle(
    *,
    symbol: str,
    order_id: str,
    entry_price: float,
    sl_price: float | None,
    target_price: float | None,
    qty: int,
    entry_time: str,
    ltp: float,
    eod_exit_time: str,
    decision_trail: list[dict] | None = None,
    trail_phase_key: str = "phase",
    direction: str = "short",
):
    """Standardized post-entry card: order id, live SL/target distance, EOD countdown,
    and the decision trail that led into the trade.

    direction="short" (default, sell-to-open): SL sits above entry, target below.
    direction="long" (buy-to-open / debit): SL sits below entry, target above.
    Pilot component for the dashboard redesign (concern #2); HTF PO3 is wired first,
    intended to be reused by the other bots once field-name mapping is added per bot.
    """
    since = entry_time[:19].replace("T", " ") if entry_time else "—"
    pnl = (ltp - entry_price) * qty if direction == "long" else (entry_price - ltp) * qty

    p1, p2, p3, p4, p5, p6 = st.columns(6)
    p1.metric("Symbol", symbol)
    p2.metric("Order ID", order_id or "—")
    p3.metric("Entry ₹", f"{entry_price:.2f}", help=f"Entered {since}")
    p4.metric("LTP ₹", f"{ltp:.2f}", delta=f"{ltp - entry_price:+.2f}")
    p5.metric(
        "MTM", f"{'+' if pnl > 0 else ''}₹{pnl:,.0f}",
        delta_color="normal" if pnl > 0 else "inverse",
        help=f"Qty: {qty}",
    )

    mins_to_eod = None
    if eod_exit_time:
        try:
            eh, em = map(int, eod_exit_time.split(":"))
            eod_dt = datetime.now().replace(hour=eh, minute=em, second=0, microsecond=0)
            mins_to_eod = (eod_dt - datetime.now()).total_seconds() / 60
        except Exception:
            mins_to_eod = None
    if mins_to_eod is None:
        p6.metric("EOD Exit", eod_exit_time or "—")
    elif mins_to_eod > 0:
        p6.metric("EOD Exit", eod_exit_time, delta=f"in {mins_to_eod:.0f} min", delta_color="off")
    else:
        p6.metric("EOD Exit", eod_exit_time, delta="⏰ DUE NOW", delta_color="off")

    # ── Live SL / Target distance ───────────────────────────────────────────
    g1, g2 = st.columns(2)
    with g1:
        if sl_price is None:
            st.caption("🛑 No stop-loss — held unconditionally to EOD")
            st.progress(0.0)
        else:
            if direction == "long":
                sl_span = entry_price - sl_price
                sl_prog = max(0.0, min(1.0, (entry_price - ltp) / sl_span)) if sl_span else 0.0
                sl_room = ltp - sl_price
            else:
                sl_span = sl_price - entry_price
                sl_prog = max(0.0, min(1.0, (ltp - entry_price) / sl_span)) if sl_span else 0.0
                sl_room = sl_price - ltp
            st.caption(f"🛑 SL ₹{sl_price:.2f}  —  ₹{sl_room:.2f} away ({(1 - sl_prog) * 100:.0f}% of room left)")
            st.progress(sl_prog)
    with g2:
        if target_price is None:
            st.caption("🎯 No profit target — exits via SL or EOD only (theta decay to close)")
            st.progress(0.0)
        elif direction == "long":
            tgt_span = target_price - entry_price
            tgt_prog = max(0.0, min(1.0, (ltp - entry_price) / tgt_span)) if tgt_span else 0.0
            tgt_room = target_price - ltp
            st.caption(f"🎯 Target ₹{target_price:.2f}  —  ₹{tgt_room:.2f} away ({tgt_prog * 100:.0f}% there)")
            st.progress(tgt_prog)
        else:
            tgt_span = entry_price - target_price
            tgt_prog = max(0.0, min(1.0, (entry_price - ltp) / tgt_span)) if tgt_span else 0.0
            tgt_room = ltp - target_price
            st.caption(f"🎯 Target ₹{target_price:.2f}  —  ₹{tgt_room:.2f} away ({tgt_prog * 100:.0f}% there)")
            st.progress(tgt_prog)

    # ── Entry decision trail ────────────────────────────────────────────────
    if decision_trail:
        with st.expander(f"🕵️ How we got here — entry decision trail ({len(decision_trail)} steps)"):
            for rec in decision_trail:
                ts_raw = rec.get("ts", "")
                ts = ts_raw[11:19] if len(ts_raw) >= 19 else (ts_raw or "—")
                phase = rec.get(trail_phase_key, "—")
                extra_bits = []
                lo, hi = rec.get("accum_low"), rec.get("accum_high")
                if lo is not None and hi is not None and abs(lo) < 1e9 and abs(hi) < 1e9:
                    extra_bits.append(f"accum {lo:.1f}–{hi:.1f}")
                flo, fhi = rec.get("fvg_bottom"), rec.get("fvg_top")
                if flo is not None and fhi is not None and abs(flo) < 1e9 and abs(fhi) < 1e9:
                    extra_bits.append(f"FVG {flo:.1f}–{fhi:.1f}")
                extra = ("  ·  " + "  ·  ".join(extra_bits)) if extra_bits else ""
                st.markdown(f"`{ts}` **{phase}**{extra}")


def _po3_entry_decision_trail(instrument_key: str, entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows for `instrument_key` at/before `entry_time` —
    the phase path (ACCUM → ... → TRADED) that led into the currently-open trade."""
    records = _read_jsonl_tail(LOGS_DIR / "htf_po3_decisions.jsonl", limit=3000)
    matched = [
        r for r in records
        if r.get("instrument") == instrument_key and (not entry_time or r.get("ts", "") <= entry_time)
    ]
    return matched[-n:]


def _render_po3_instrument(sym_key: str, cfg: dict, instrument: dict, ltps: dict):
    """Render a single instrument's PO3 state inside a bordered column."""
    phase_raw  = instrument.get("phase", "ACCUM")
    phase_icon, phase_name, phase_desc = _PO3_PHASES.get(
        phase_raw, ("❓", phase_raw, "")
    )
    traded     = instrument.get("session_traded", False)
    expiry     = instrument.get("expiry", "—")
    ltp        = instrument.get("ltp", 0)
    accum_high = instrument.get("accum_high")
    accum_low  = instrument.get("accum_low")
    fvg_top    = instrument.get("fvg_top")
    fvg_bot    = instrument.get("fvg_bot")
    active     = instrument.get("active")
    range_cap  = instrument.get("accum_range_cap", cfg.get("accum_range_cap"))
    ltp_fails  = instrument.get("ltp_fail_streak", 0)

    # ── Instrument header ─────────────────────────────────────────────────────
    lot_size = cfg.get("lot_size", "?")
    accum_m  = cfg.get("accum_minutes", "?")
    fvg_min  = cfg.get("fvg_min_size", 20)
    sl_mult  = cfg.get("sl_mult", "?")
    tgt_pct  = cfg.get("target_pct", "?")

    st.markdown(
        f'<div class="research-badge">'
        f'{sym_key} — accum {accum_m}m | range cap {range_cap if range_cap else "—"}pts | '
        f'FVG ≥{fvg_min}pts | SL {sl_mult}× | Tgt {tgt_pct}× | Lot {lot_size} | Expiry {expiry}'
        f'</div>',
        unsafe_allow_html=True,
    )

    # ── Phase banner ─────────────────────────────────────────────────────────
    banner_class = (
        "signal-banner-on"   if phase_raw in ("SIGNAL", "TRADED") else
        "signal-banner-wait" if phase_raw in ("MANIP", "WAIT_CISD") else
        "signal-banner-off"  # includes ACCUM, SKIPPED_RANGE, and unknown phases
    )
    st.markdown(
        f'<div class="{banner_class}">'
        f'{phase_icon} <b>{phase_name}</b>  —  {phase_desc}'
        f'{"  |  ⛔ Session trade complete" if traded and phase_raw != "TRADED" else ""}'
        f'</div>',
        unsafe_allow_html=True,
    )

    # ── LTP-polling reliability warning ─────────────────────────────────────────
    if ltp_fails >= 3:
        st.markdown(
            f'<div class="signal-banner-off">'
            f'⚠️ LTP polling has failed {ltp_fails}× in a row for this instrument — '
            f'SL/target monitoring may be stale. Check bot log / Telegram alerts.'
            f'</div>',
            unsafe_allow_html=True,
        )

    # ── Key metrics row ───────────────────────────────────────────────────────
    m1, m2, m3, m4 = st.columns(4)
    m1.metric(f"{sym_key} LTP", f"{ltp:,.1f}" if ltp else "—")
    m2.metric(
        "Accum High",
        f"{accum_high:,.1f}" if accum_high else "—",
        help="Top of accumulation range (first accum_minutes of 60-min HTF bar)",
    )
    m3.metric(
        "Accum Low",
        f"{accum_low:,.1f}" if accum_low else "—",
        help="Bottom of accumulation range — price must break below this for manipulation phase",
    )
    if fvg_top:
        m4.metric(
            "FVG Zone",
            f"{fvg_bot:,.1f} – {fvg_top:,.1f}",
            help="Detected bullish FVG (3-bar gap ≥ fvg_min_size). CISD = 1-min close above fvg_top",
        )
    else:
        m4.metric("FVG Zone", "Not yet detected", help="FVG forms just before manipulation dip")

    # ── Active position ───────────────────────────────────────────────────────
    st.markdown("**Active Position**")
    if not active:
        if traded:
            st.info("Session trade already executed — no new entries for the rest of this session.")
            _render_today_trades_detail(
                [t for t in _load_today_trades("htf_po3_bot")
                 if (t.get("symbol") or "").upper().startswith(sym_key.upper())]
            )
        else:
            st.success(f"No open position — monitoring PO3 phases.")
    else:
        sym        = active.get("symbol", "")
        entry      = float(active.get("entry_prem", 0))
        sl         = float(active.get("sl_prem", entry * 2))
        tgt        = float(active.get("tgt_prem", entry * 0.7))
        qty        = int(active.get("qty", 0))
        order_id   = active.get("order_id", "")
        entry_time = active.get("entry_time", "")
        ltp_op     = ltps.get(sym, entry)

        _render_active_position_lifecycle(
            symbol=sym,
            order_id=order_id,
            entry_price=entry,
            sl_price=sl,
            target_price=tgt,
            qty=qty,
            entry_time=entry_time,
            ltp=ltp_op,
            eod_exit_time="15:20",
            decision_trail=_po3_entry_decision_trail(sym_key, entry_time),
        )


def render_htf_po3_panel(ltps: dict):
    state = _load(STATE_FILES["HTF_PO3"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _htf_po3_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "HTF Power-of-3 Bot — Execution Logic",
                "Sell ATM PE on a bullish 60-min PO3 fractal: Accumulation → Manipulation FVG → CISD.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📊 Accumulation window of each 60-min bar",
                              "BANKNIFTY 15m → record accum high / low"),
                    fc_filter("Accumulation range ≤ cap? (300pt)",
                              "⛔ Range filter tripped — SKIPPED_RANGE, no entries this bar"),
                    fc_filter("Price dips below accum low? (Manipulation)", "No manipulation"),
                    fc_filter("Bullish FVG ≥ 20 pts in the dip?", "No valid FVG"),
                    fc_filter("CISD — 1-min close above FVG top?", "No displacement"),
                    fc_filter("Time in 09:45–14:30 IST?", "⏰ Outside window"),
                    fc_filter("Instrument not yet traded today?", "🔁 One trade / instrument"),
                    fc_entry("📈 SELL ATM PE", "BANKNIFTY monthly · 1 lot"),
                    fc_monitor("🔍 Monitor PE premium"),
                    fc_exit("🎯 Target — −70% from entry → EXIT"),
                    fc_exit("🛑 SL — 1.5× entry → EXIT"),
                    fc_exit("⏰ 15:20 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["HTF_PO3"])
                _bn      = state.get("BANKNIFTY", {}) if state else {}
                _win     = "09:45–14:30"
                _in_win  = _entry_window_open(_win)
                _bn_done = bool(_bn.get("session_traded"))
                _bn_skip = _bn.get("phase") == "SKIPPED_RANGE"

                if not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — signals only {_win} IST", "#94a3b8")
                elif _bn_done:
                    _ready = ("📌", "BANKNIFTY traded today — monitoring / awaiting EOD", "#7b61ff")
                else:
                    _ready = ("🔍", "SCANNING — building 60-min PO3 fractal (accum → manipulation → CISD)", "#60a5fa")

                render_decision_state(
                    state,
                    key="htf_po3",
                    updates_note="Updates on each 1-min / 60-min bar evaluation",
                    metrics=[
                        ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("BANKNIFTY", f"{_bn.get('ltp', 0):,.1f}" if _bn.get("ltp") else "—",
                         "traded ✓" if _bn_done else "scanning", "off"),
                        ("EOD Exit", "15:20 IST"),
                    ],
                    filters=[
                        ("⏰", "Entry window 09:45–14:30 IST", _in_win, _win),
                        ("🟧", "BANKNIFTY trade slot free today", not _bn_done,
                         "free" if not _bn_done else "already traded"),
                        ("⛔", "BANKNIFTY current bar not range-filtered", not _bn_skip,
                         "ok" if not _bn_skip else "SKIPPED_RANGE — cap tripped this bar"),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Per-Instrument State",
                    checklist_caption="PO3 fractal stages (accum/FVG/CISD) advance intrabar — see bot log [SIG] entries.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("htf_po3_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("htf_po3_bot")


def _htf_po3_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🔱 HTF Power of 3 Bot  (BANKNIFTY)")
        st.markdown(
            '<div class="research-badge">'
            'Research: 60-min PO3 fractal (Accum → Manipulation FVG → CISD) → Sell ATM PE  |  '
            'BANKNIFTY: accum=15m fvg≥20pts SL=1.5× tgt=0.3 monthly  |  '
            'Entry 09:45–14:30 IST  |  EOD 15:20  |  1 lot flat  |  ALL 10 pipeline stages ✅'
            '</div>',
            unsafe_allow_html=True,
        )
        st.caption("ℹ️ NIFTY disabled 2026-07-15 (per trading decision) — BANKNIFTY only. "
                   "Config preserved commented-out in htf_po3_bot.py for re-enable.")

        if not state:
            st.error(
                "🔌 Bot not running — state file absent. Start the bot to see live data. "
                "Check `live_trading/logs/htf_po3_state.json`."
            )
            return

        _, age_label = _staleness(state.get("last_update", ""))
        st.caption(f"State file: {age_label}")

        # ── Window summary row ─────────────────────────────────────────────────
        _po3_win = "09:45–14:30"
        _po3_in_win = _entry_window_open(_po3_win)
        pw1, pw2, pw3 = st.columns(3)
        pw1.metric("Entry Window", f"{_po3_win} IST",
                   delta="🟢 OPEN" if _po3_in_win else "🔴 CLOSED",
                   delta_color="off",
                   help="Signals only accepted inside this window")
        pw2.metric("EOD Exit", "15:20 IST", help="All positions closed unconditionally")
        pw3.metric("State Age", age_label.split(" ", 1)[-1] if " " in age_label else age_label)

        with st.expander("📖 Strategy & HTF PO3 Sequence Details"):
            po3_ch1, po3_ch2 = st.columns(2)
            with po3_ch1:
                st.markdown("**Entry Conditions — 6-Stage PO3 Sequence**")
                st.markdown(
                    '<div class="condition-row">'
                    '1️⃣ Accumulation window completes (15m BANKNIFTY)<br>'
                    '2️⃣ Accum range ≤ cap (300pt) — else SKIPPED_RANGE, no entry this bar<br>'
                    '3️⃣ Price breaks below accumulation low (Manipulation begins)<br>'
                    '4️⃣ Bullish FVG detected ≥ 20 pts in manipulation leg<br>'
                    '5️⃣ CISD: 1-min close above FVG top (displacement confirmation)<br>'
                    '6️⃣ Entry window: 09:45–14:30 IST'
                    '</div>',
                    unsafe_allow_html=True,
                )
                st.caption(
                    "Range-cap added 2026-07-10 after the 2026-07-08 BANKNIFTY loss day "
                    "(367.3pt accum range, >2× the max ever seen in 106 backtested trades)."
                )
            with po3_ch2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🎯 <b>E4 Target</b>: −70% from entry<br>'
                    '🛑 <b>Safety SL</b>: 1.5× entry<br>'
                    '⏰ <b>EOD exit</b>: 15:20 IST unconditional close<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── BANKNIFTY (NIFTY disabled 2026-07-15) ───────────────────────────────
        INSTRUMENT_CONFIGS = {
            "BANKNIFTY": {
                "lot_size": 30, "accum_minutes": 15, "fvg_min_size": 20,
                "sl_mult": "1.5", "target_pct": "0.3", "accum_range_cap": 300.0,
            },
        }

        instrument = state.get("BANKNIFTY", {})
        cfg        = INSTRUMENT_CONFIGS["BANKNIFTY"]
        with st.container(border=True):
            _render_po3_instrument("BANKNIFTY", cfg, instrument, ltps)



# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 8 — EMA SWING SCANNER (daily, paper)
# ══════════════════════════════════════════════════════════════════════════════

def render_ema_swing_panel(ltps: dict):
    """RETIRED 2026-06-04 — EMA Swing Scanner. Function kept for historical reference only."""
    st.warning("⚠️ EMA Swing Scanner was retired on 2026-06-04.")
    return
    state = _load(STATE_FILES["EMA_SWING"])  # noqa: unreachable

    with st.container(border=True):
        st.subheader("📊 EMA Swing Scanner — Daily Paper Trader")
        with st.expander("📖 Strategy & Regime Details"):
            st.markdown(
                '<div class="research-badge">'
                'Strategy: EMA Pullback + RSI Confirmation on 16 NIFTY50 stocks (Daily)  |  '
                'V3 Backtest Jan 2023–Mar 2026: 423 trades | WR 52.3% | PF 1.83 | '
                'Sharpe 2.48 | MaxDD −7.75% | CAGR 24.99% | ₹10L → ₹20.47L  |  '
                'Regime filter: NIFTY50-INDEX > 50 EMA  |  Fires daily at 15:30 IST  |  PAPER MODE'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    '<div class="condition-row">'
                    '📈 Regime: NIFTY50 > EMA(50) on daily chart<br>'
                    '🔍 Signal: Close crosses below EMA(20) but stays above EMA(50)<br>'
                    '✅ RSI(14) ≥ 50 for bullish momentum<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 Stop-loss: 2-ATR fixed stop from entry<br>'
                    '🎯 Exit on Daily Profit Target or Regime Flip<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Top metrics row ────────────────────────────────────────────────────
        portfolio_val   = state.get("portfolio_value", 1_000_000)
        starting_cap    = state.get("starting_capital", 1_000_000)
        total_ret_pct   = state.get("total_return_pct", 0.0)
        regime_active   = state.get("regime_active", False)
        last_scan       = state.get("last_scan", "")
        open_count      = state.get("open_count", 0)
        pending_count   = len(state.get("pending_signals", []))
        closed_today    = state.get("closed_today", [])
        index_info      = state.get("index", {})

        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("Portfolio Value", f"₹{portfolio_val:,.0f}",
                  delta=f"{total_ret_pct:+.2f}% from ₹{starting_cap/1e5:.0f}L",
                  delta_color="normal" if total_ret_pct >= 0 else "inverse")
        c2.metric("Open Positions", open_count, help="Max 5 concurrent")
        c3.metric("Pending (next open)", pending_count, help="Signals queued for tomorrow's open")
        c4.metric("Closed Today", len(closed_today))

        # Regime metric
        regime_emoji = "✅ ON" if regime_active else "❌ OFF"
        idx_close = index_info.get("close", 0)
        idx_ema   = index_info.get("ema50", 0)
        c5.metric("Regime (NIFTY50 > EMA50)", regime_emoji,
                  delta=f"{idx_close:,.0f} vs {idx_ema:,.0f}" if idx_close else "—",
                  delta_color="normal" if regime_active else "inverse")
        c6.metric("Last Scan", last_scan[:10] if last_scan else "never")

        # ── Today's signals ────────────────────────────────────────────────────
        signals_today = state.get("signals_today", [])
        st.markdown("---")
        if signals_today:
            st.markdown(f"**🎯 Today's Signals ({len(signals_today)}) — Entry Tomorrow Open**")
            sig_rows = []
            for s in signals_today:
                tier_label = {"tier1": "T1★ (1.5×)", "tier2": "T2 (1.0×)", "tier3": "T3 (0.75×)"}.get(
                    s.get("tier", ""), s.get("tier", ""))
                sig_rows.append({
                    "Symbol":        s.get("symbol", ""),
                    "Tier":          tier_label,
                    "Close ₹":       s.get("close", 0),
                    "RSI(14)":       round(s.get("rsi", 0), 1),
                    "ATR(14) ₹":     round(s.get("atr", 0), 2),
                    "Indicative Stop ₹": round(s.get("suggested_stop", 0), 2),
                    "Indicative Cap ₹":  round(s.get("suggested_hard_cap", 0), 2),
                })
            df_sig = pd.DataFrame(sig_rows)
            st.dataframe(df_sig, hide_index=True, width='stretch')
        elif regime_active:
            st.info("🔍 No signals found today.")
        else:
            st.warning("⏸ Regime OFF — NIFTY50 below 50 EMA. No new entries permitted.")

        # ── Open positions ─────────────────────────────────────────────────────
        open_positions = state.get("open_positions", [])
        st.markdown("---")
        if open_positions:
            st.markdown(f"**📂 Open Paper Positions ({len(open_positions)})**")
            pos_rows = []
            for pos in open_positions:
                sym        = pos.get("symbol", "")
                entry_px   = float(pos.get("entry_price") or 0)
                shares     = int(pos.get("shares") or 0)
                ltp        = ltps.get(sym, entry_px)   # live NSE equity LTP
                mtm        = (ltp - entry_px) * shares  # long equity
                be_label   = "✅ Active" if pos.get("breakeven_active") else "—"
                pos_rows.append({
                    "Symbol":      sym,
                    "Tier":        pos.get("tier", ""),
                    "Entry Date":  pos.get("entry_date", ""),
                    "Entry ₹":     entry_px,
                    "LTP ₹":       ltp,
                    "MTM ₹":       mtm,
                    "Shares":      shares,
                    "Stop ₹":      float(pos.get("stop_eod") or 0),
                    "Hard Cap ₹":  float(pos.get("hard_cap") or 0),
                    "Day #":       pos.get("days_held", 0),
                    "Breakeven":   be_label,
                })

            def _color_be(v):
                return "color:#00e599;font-weight:700" if v == "✅ Active" else "color:#86a3c6"

            def _color_mtm_str(v):
                try:
                    n = float(str(v).replace("₹", "").replace(",", "").replace("+", ""))
                    return "color:#00e599;font-weight:700" if n > 0 else ("color:#f87171;font-weight:700" if n < 0 else "color:#86a3c6")
                except Exception:
                    return ""

            df_pos = pd.DataFrame(pos_rows)
            st.dataframe(
                df_pos.style
                    .map(_color_be, subset=["Breakeven"])
                    .map(lambda v: "color:#00e599;font-weight:700" if v > 0 else ("color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6"), subset=["MTM ₹"])
                    .format({
                        "Entry ₹":    "₹{:.2f}",
                        "LTP ₹":      "₹{:.2f}",
                        "MTM ₹":      lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
                        "Stop ₹":     "₹{:.2f}",
                        "Hard Cap ₹": "₹{:.2f}",
                    }),
                hide_index=True,
                width='stretch',
            )

            # Total open MTM
            total_mtm = sum(r["MTM ₹"] for r in pos_rows)
            sign  = "+" if total_mtm > 0 else ""
            color = "green" if total_mtm > 0 else ("red" if total_mtm < 0 else "gray")
            st.markdown(
                f'**EMA Swing Open MTM: '
                f'<span style="color:{color};font-weight:bold">{sign}₹{total_mtm:,.0f}</span>**',
                unsafe_allow_html=True,
            )
        else:
            st.info("📂 No open paper positions.")

        # ── Pending signals ────────────────────────────────────────────────────
        pending = state.get("pending_signals", [])
        if pending:
            st.markdown("---")
            st.markdown(f"**⏳ Pending (open at tomorrow's open) — {len(pending)}**")
            pend_rows = [
                {
                    "Symbol":      p.get("symbol", ""),
                    "Tier":        p.get("tier", ""),
                    "Signal Date": p.get("signal_date", ""),
                    "Close ₹":     p.get("close", 0),
                    "ATR(14) ₹":   round(p.get("atr", 0), 2),
                    "RSI(14)":     round(p.get("rsi", 0), 1),
                }
                for p in pending
            ]
            st.dataframe(pd.DataFrame(pend_rows), hide_index=True, width='stretch')

        # ── Closed today ───────────────────────────────────────────────────────
        if closed_today:
            st.markdown("---")
            st.markdown(f"**🏁 Closed Today ({len(closed_today)})**")
            closed_rows = []
            for t in closed_today:
                pnl = t.get("pnl_inr", 0) or 0
                closed_rows.append({
                    "Symbol":      t.get("symbol", ""),
                    "Exit Reason": t.get("exit_reason", ""),
                    "Entry ₹":     t.get("entry_price", 0),
                    "Exit ₹":      t.get("exit_price", 0),
                    "Shares":      t.get("shares", 0),
                    "P&L ₹":       round(pnl, 0),
                    "P&L %":       round(t.get("pnl_pct", 0) or 0, 2),
                    "Days Held":   t.get("days_held", 0),
                    "W/L":         "🟢 Win" if t.get("win") else "🔴 Loss",
                })

            def _color_pnl(v):
                return "color:#00e599;font-weight:700" if v > 0 else ("color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

            df_closed = pd.DataFrame(closed_rows)
            st.dataframe(
                df_closed.style
                    .map(_color_pnl, subset=["P&L ₹", "P&L %"])
                    .format({"Entry ₹": "₹{:.2f}", "Exit ₹": "₹{:.2f}",
                             "P&L ₹": lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
                             "P&L %":  lambda v: f"{v:+.2f}%"}),
                hide_index=True,
                width='stretch',
            )


# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 7b — VP SWING REVERSION SCREENER (stocks, signal-only — no live orders)
# ══════════════════════════════════════════════════════════════════════════════

_VP_CAPITAL_PER_TRADE = 100_000  # mirrors vp_swing_screener.py CAPITAL_PER_TRADE


def _confirm_vp_candidate(candidate: dict) -> None:
    """Promote a detected candidate into open_positions in the screener's own
    state file. Called when the user clicks "Confirm" after manually
    executing the trade through their own broker terminal -- the screener
    never places orders itself (see render_vp_swing_screener_panel's
    docstring), so this manual action is the only way a candidate becomes a
    tracked position. The next scan cycle (vp_swing_screener.py) reads
    open_positions fresh from this same file, so it picks the position up
    and starts tracking its stop/target from the following scan onward."""
    path = STATE_FILES.get("VP_SWING_SCREENER")
    if not path:
        return
    touch_price = float(candidate.get("touch_price") or 0)
    if touch_price <= 0:
        return
    state = _load(path) or {}
    new_pos = {
        "symbol":      candidate.get("symbol", ""),
        "entry_price": touch_price,
        "stop":        float(candidate.get("stop") or 0),
        "target_poc":  float(candidate.get("poc") or 0),
        "qty":         int(_VP_CAPITAL_PER_TRADE // touch_price),
        "since":       datetime.now().strftime("%Y-%m-%d"),
    }
    positions = [p for p in state.get("open_positions", []) if p.get("symbol") != new_pos["symbol"]]
    positions.append(new_pos)
    state["open_positions"] = positions
    state["candidates"] = [c for c in state.get("candidates", []) if c.get("symbol") != new_pos["symbol"]]
    try:
        path.write_text(json.dumps(state, indent=2))
    except Exception as e:
        st.error(f"Failed to save confirmed position: {e}")


def render_vp_swing_screener_panel(ltps: dict):
    """Volume-Profile Swing Reversion screener — 60-min bars, touch of rolling
    10-day lower profile extreme -> long candidate, target = rolling POC.
    Research: options_data/research/vp_swing_reversion_study/ (10/10 stages,
    Stage 12 overnight-gap tail risk accepted 2026-08-09).

    This is a SCREENER, not an order-placing bot: it never calls placeorder().
    The "open position tracker" below reflects positions the state file has
    been told about (e.g. after you manually execute a candidate through your
    own broker terminal) — reconciled against live LTP the same way every
    other bot's positions are, via `ltps`/positionbook lookup by symbol.
    """
    state = _load(STATE_FILES.get("VP_SWING_SCREENER")) or {}

    with st.container(border=True):
        st.subheader("🔬 VP Swing Screener — Volume-Profile Reversion (60-min, long-only)")
        with st.expander("📖 Strategy Details"):
            st.markdown(
                '<div class="research-badge">'
                'Strategy: touch of the lower extreme of a rolling 10-trading-day '
                'volume profile (60-min bars) → long candidate, target = rolling POC, '
                'hard 3% stop-loss, no forced EOD close, no pyramiding  |  '
                'Full IS+OOS (2023-11-30→2026-08-07): 3,907 trades, WR ~69%, '
                'Sharpe 4.0(IS)/5.2(OOS)  |  '
                'Stage 12 overnight-gap tail risk (-5.44% worst 1%ile) accepted as a '
                'documented cost  |  Stage 13 capital deployment 79.5% peak on a '
                '₹46L book  |  Universe: 53 NIFTY50 stocks  |  '
                'SIGNAL-ONLY — no automatic order placement'
                '</div>',
                unsafe_allow_html=True,
            )

        # ── Top metrics row ────────────────────────────────────────────────────
        open_positions = state.get("open_positions", [])
        candidates     = state.get("candidates", [])
        book_value     = state.get("book_value", 4_600_000)
        last_scan      = state.get("last_scan", "")
        last_pos_check = state.get("last_position_check", "")

        deployed_value = sum(
            float(p.get("entry_price") or 0) * float(p.get("qty") or 0)
            for p in open_positions
        )
        deployed_pct = (deployed_value / book_value * 100) if book_value else 0.0

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Book Value", f"₹{book_value/1e5:.1f}L")
        c2.metric("Open Positions", len(open_positions))
        c3.metric("Capital Deployed", f"{deployed_pct:.1f}%",
                   delta=f"₹{deployed_value:,.0f}")
        c4.metric("Last Scan (hourly)", last_scan[11:16] if len(last_scan) >= 16 else (last_scan or "never"))
        c5.metric(
            "Last Position Check (5-min)",
            last_pos_check[11:16] if len(last_pos_check) >= 16 else ("—" if not open_positions else "pending"),
        )

        # ── New candidates this scan ────────────────────────────────────────────
        st.markdown("---")
        if candidates:
            st.markdown(f"**🎯 New Candidates This Hour ({len(candidates)})**")
            st.caption("Confirm assumes you've already executed the trade through your own "
                       "broker terminal — clicking it does not place an order, it only starts "
                       "tracking the position here.")
            hdr = st.columns([1.3, 1, 1, 1, 1, 0.9])
            for col, label in zip(hdr, ["Symbol", "Touch ₹", "Rolling POC ₹", "Stop ₹", "Detected", ""]):
                col.markdown(f"**{label}**")
            for idx, c in enumerate(candidates):
                row = st.columns([1.3, 1, 1, 1, 1, 0.9])
                row[0].write(c.get("symbol", ""))
                row[1].write(f"₹{float(c.get('touch_price') or 0):.2f}")
                row[2].write(f"₹{float(c.get('poc') or 0):.2f}")
                row[3].write(f"₹{float(c.get('stop') or 0):.2f}")
                detected = c.get("detected_at", "")
                row[4].write(detected[11:16] if len(detected) >= 16 else detected)
                if row[5].button("Confirm", key=f"vp_confirm_{c.get('symbol', '')}_{idx}"):
                    _confirm_vp_candidate(c)
                    st.rerun()
        else:
            st.info("🔍 No new candidates this scan.")

        # ── Open position tracker ───────────────────────────────────────────────
        st.markdown("---")
        if open_positions:
            st.markdown(f"**📂 Open Position Tracker ({len(open_positions)})**")
            pos_rows = []
            for pos in open_positions:
                sym      = pos.get("symbol", "")
                entry_px = float(pos.get("entry_price") or 0)
                qty      = int(pos.get("qty") or 0)
                stop     = float(pos.get("stop") or 0)
                target   = float(pos.get("target_poc") or 0)
                ltp      = ltps.get(sym, entry_px)
                mtm      = (ltp - entry_px) * qty
                since    = pos.get("since", "")
                try:
                    day_n = (pd.Timestamp.now().normalize() - pd.Timestamp(since).normalize()).days + 1 if since else 0
                except Exception:
                    day_n = 0
                pos_rows.append({
                    "Symbol":            sym,
                    "Entry ₹":           entry_px,
                    "LTP ₹":             ltp,
                    "Stop ₹":            stop,
                    "Target (POC) ₹":    target,
                    "Qty":               qty,
                    "MTM ₹":             mtm,
                    "Day":               day_n,
                })

            def _color_mtm(v):
                return "color:#00e599;font-weight:700" if v > 0 else ("color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

            df_pos = pd.DataFrame(pos_rows)
            st.dataframe(
                df_pos.style
                    .map(_color_mtm, subset=["MTM ₹"])
                    .format({
                        "Entry ₹":        "₹{:.2f}",
                        "LTP ₹":          "₹{:.2f}",
                        "Stop ₹":         "₹{:.2f}",
                        "Target (POC) ₹": "₹{:.2f}",
                        "MTM ₹":          lambda v: f"{'+' if v > 0 else ''}₹{v:,.0f}",
                    }),
                hide_index=True,
                width='stretch',
            )

            total_mtm = sum(r["MTM ₹"] for r in pos_rows)
            sign  = "+" if total_mtm > 0 else ""
            color = "green" if total_mtm > 0 else ("red" if total_mtm < 0 else "gray")
            st.markdown(
                f'**VP Swing Screener Open MTM: '
                f'<span style="color:{color};font-weight:bold">{sign}₹{total_mtm:,.0f}</span>**',
                unsafe_allow_html=True,
            )
        else:
            st.info("📂 No open positions tracked.")


# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 7d — NIFTY MICROCAP SCREENER — monthly rotation, signal-only
# ══════════════════════════════════════════════════════════════════════════════

_MICROCAP_CAPITAL = 10_00_000  # mirrors nifty_microcap_screener.py SCREEN_CAPITAL (one-time seed only — book_value is NAV-style now, see state["book_value"])
_MICROCAP_SWP_AMOUNT = 10_000  # mirrors nifty_microcap_screener.py SWP_MONTHLY_AMOUNT

# How many days after a month-end list is finalized the dashboard keeps
# showing it as an actionable "Confirm" table. Outside this window the panel
# collapses to a compact status line — the list itself lives forever in
# rebalance_db.monthly_target_lists regardless of what the dashboard shows.
_MICROCAP_VISIBILITY_WINDOW_DAYS = 3


def _microcap_db():
    import sys as _sys
    _sys.path.insert(0, str(Path(__file__).parent.parent))
    from live_trading.nifty_microcap_screener import rebalance_db
    return rebalance_db


@st.cache_data(ttl="10s")
def _microcap_target_history():
    return _microcap_db().list_target_list_history()


def _confirm_microcap_candidate(candidate: dict, entry_price: float, qty: int) -> None:
    """Open a new position in rebalance_db.positions (permanent) with a
    MANUALLY entered actual fill price/qty — clicking Confirm never places
    an order, it only starts tracking a position you've already executed
    through your own broker terminal. No-op if this symbol already has an
    open position: a name that stays in the top-15% across months is never
    re-entered, it just keeps showing as "Held"."""
    if entry_price <= 0 or qty <= 0:
        st.error("Entry price and qty must both be greater than zero.")
        return
    db = _microcap_db()
    finalized = (_load(STATE_FILES.get("NIFTY_MICROCAP_SCREENER")) or {}).get("finalized_target") or {}
    db.confirm_entry(
        symbol=candidate.get("symbol", ""),
        entry_month=finalized.get("rebalance_month", ""),
        entry_signal_date=finalized.get("signal_date", ""),
        entry_price=entry_price,
        qty=qty,
        momentum_at_entry_pct=candidate.get("momentum_12m1m_pct"),
    )


def _confirm_microcap_exit(pos: dict, exit_price: float) -> None:
    """Close the open position in rebalance_db.positions (permanent) with a
    MANUALLY entered actual exit fill price, and log the completed trade to
    performance.db (the shared P&L ledger). Called only when the user
    clicks "Confirm Exit" after actually selling — there is no automatic
    exit for this strategy (no price-based stop or target exists; "exit" is
    a ranking event, see the bot's module docstring), so this manual step is
    the only way a position is closed."""
    if exit_price <= 0:
        st.error("Exit price must be greater than zero.")
        return
    symbol = pos.get("symbol", "")
    db = _microcap_db()
    finalized = (_load(STATE_FILES.get("NIFTY_MICROCAP_SCREENER")) or {}).get("finalized_target") or {}
    closed = db.confirm_exit(
        symbol=symbol,
        exit_month=finalized.get("rebalance_month", ""),
        exit_signal_date=finalized.get("signal_date", ""),
        exit_price=exit_price,
        exit_reason="Dropped from top-15% (manual confirm)",
    )
    if not closed:
        return
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.shared.performance_db import log_trade
        entry_price = float(closed.get("entry_price") or 0)
        qty = int(closed.get("qty") or 0)
        if entry_price > 0 and qty > 0:
            log_trade(
                bot_name="nifty_microcap_screener",
                strategy_type="equity",
                instrument=symbol,
                symbol=symbol,
                entry_time=closed.get("entry_date"),
                exit_time=datetime.now(),
                entry_price=entry_price,
                exit_price=exit_price,
                exit_reason="Dropped from top-15% (manual confirm)",
                quantity=qty,
                gross_pnl=(exit_price - entry_price) * qty,
                direction="long",
                source="live",
                notes="NIFTY Microcap Screener — manual confirm, signal-only bot",
            )
    except Exception as e:
        logging.getLogger(__name__).warning(f"[performance_db] log_trade failed: {e}")


def _confirm_microcap_withdrawal(rebalance_month: str, amount: float) -> None:
    """Log a manually-confirmed SWP withdrawal against the NAV-style
    book_value ledger (rebalance_db.capital_ledger) — same manual-confirm
    philosophy as entries/exits, clicking this does not move any money
    itself, it only records that you actually withdrew it. At most one
    withdrawal per rebalance_month — a second click for the same month is a
    silent no-op (db.record_withdrawal() is idempotent)."""
    if amount <= 0:
        st.error("Withdrawal amount must be greater than zero.")
        return
    if not rebalance_month:
        st.error("No finalized rebalance month yet — nothing to record the SWP against.")
        return
    _microcap_db().record_withdrawal(rebalance_month, amount)


def _ledger_book_value(db, fallback: float) -> float:
    """Live NAV from the screener ledger (the state JSON only refreshes once a day, so an
    executor sync would not show until the next scan). Falls back to the cached value."""
    try:
        v = db.get_book_value()
        return v if v else fallback
    except Exception:
        return fallback


@st.cache_data(ttl="60s")
def _ledger_drift(broker: str):
    import sys as _sys
    _sys.path.insert(0, str(Path(__file__).parent.parent))
    from live_trading.shared import ledger_sync
    return ledger_sync.check_drift(broker)


def _split_prompt(broker: str, x: dict) -> None:
    """Offer to restate a holding whose share count changed but whose total cost did not."""
    st.info(f"🔀 Split or bonus detected: {x['symbol']} has {x['old_qty']} in the ledger at ₹{x['old_price']:,.2f}, "
            f"the {broker} account now holds {x['new_qty']} at the same total cost "
            f"(₹{x['new_price']:,.2f} each). Until applied, its MTM here is wrong.")
    if st.button(f"Apply to the ledger: {x['symbol']} {x['old_qty']} → {x['new_qty']}",
                 key=f"split_{broker}_{x['symbol']}"):
        import sqlite3

        from live_trading.shared import ledger_sync
        try:
            ledger_sync.apply_split(broker, x["symbol"])
        except (ValueError, sqlite3.Error) as e:
            st.error(f"Not applied: {e}")
            return
        _ledger_drift.clear()
        st.rerun()


def _ledger_drift_banner(broker: str) -> None:
    """Warn when the screener ledger's open quantities differ from the latest broker snapshot
    (portfolio_tracker/portfolio.db) -- i.e. a trade happened that the ledger never saw.
    Executor runs sync automatically; a manual trade or a failed sync shows up here."""
    try:
        r = _ledger_drift(broker)
    except Exception:
        return
    if r["ok"]:
        return
    splits = r.get("splits", [])
    for x in splits:
        _split_prompt(broker, x)
    split_names = {x["symbol"] for x in splits}
    diffs = [d for d in r["diffs"] if d[0] not in split_names]
    if not diffs:
        return
    rows = ", ".join(f"{s} ledger {lq} vs broker {bq}" for s, lq, bq in diffs[:8])
    more = f" (+{len(diffs) - 8} more)" if len(diffs) > 8 else ""
    st.warning(f"⚠️ Ledger differs from the {broker} holdings snapshot ({r['snapshot']}): {rows}{more}. "
               f"MTM here may be off — replay with `python3 live_trading/shared/ledger_sync.py --state "
               f"<portfolio_tracker/data/rebalance/DATE_{broker}.json>` or use Confirm for manual trades.")


def render_nifty_microcap_screener_panel(ltps: dict):
    """NIFTY Microcap 250 12-1 momentum rotation screener — MONTHLY
    cross-sectional rebalance, long top-15%, equal-weighted (the Stage-2
    sweep champion config, Sharpe 1.66). Research:
    options_data/research/nifty_microcap_momentum_study/ (completed
    2026-08-25). Capital basis Rs.10L — the user's stated deployment size,
    not the study's Rs.50L backtest basis.

    Structurally different from every other screener panel above: there is
    no price-based stop or target. A position "exits" purely by falling out
    of the next month's top-15% ranking, surfaced below as "Dropped from
    Top 15%" with a manual "Confirm Exit" action — symmetric with the
    "Confirm" entry action, since neither ever places an order or silently
    mutates what this screener believes you're holding. This is a SCREENER,
    not an order-placing bot: it never calls placeorder().
    """
    state = _load(STATE_FILES.get("NIFTY_MICROCAP_SCREENER")) or {}

    with st.container(border=True):
        st.subheader("🔬 NIFTY Microcap Screener — 12-1 Momentum Rotation (monthly, long-only)")
        with st.expander("📖 Strategy Details"):
            st.markdown(
                '<div class="research-badge">'
                'Strategy: trailing 252-trading-day return skipping the most recent 21 days '
                '(12-1 momentum), ranked cross-sectionally each calendar month among symbols '
                'with >=278 trading days trailing history, top-15% long, equal-weighted, '
                'rebalanced monthly (Stage-2 sweep champion, Sharpe 1.66)  |  '
                'Rebalance = last trading day of the month\'s close, executed at the next '
                'trading day\'s open (1st session of the following month)  |  '
                'No price-based stop/target — a position exits purely by falling out of the '
                'next month\'s top-15% ranking  |  '
                'Typical book ~11-12 names  |  '
                'Universe: 250 NIFTY Microcap 250 stocks (today\'s constituents, not '
                'point-in-time — survivorship-bias caveat applies)  |  '
                f'Target list only appears here for {_MICROCAP_VISIBILITY_WINDOW_DAYS} days '
                'around month-end, once finalized — not a daily-shifting number — but it is '
                'stored forever in rebalance_db.monthly_target_lists regardless  |  '
                'Fyers feed is already split/bonus-adjusted (verified 2026-08-25) — a '
                'flagged candidate in the Price Anomaly Watch below is a large move, '
                'not a known data defect, but still worth a glance before acting  |  '
                'SIGNAL-ONLY — no automatic order placement'
                '</div>',
                unsafe_allow_html=True,
            )

        _ledger_drift_banner("zerodha")

        # ── Top metrics row ────────────────────────────────────────────────────
        # open_positions/exit_candidates are read LIVE from rebalance_db, not
        # from the JSON cache -- the cache is only refreshed once/day by the
        # scan cycle, so a same-day "Confirm"/"Confirm Exit" click (which
        # writes straight to the DB) would otherwise not show up here until
        # tomorrow's scan. candidates (the target list itself) still comes
        # from the cache since it only changes once/month and is already
        # kept in sync with rebalance_db by the scan cycle's finalize step.
        candidates      = state.get("candidates", [])
        open_positions  = _microcap_db().list_open_positions()
        _target_symbols = {c.get("symbol") for c in candidates}
        exit_candidates = [p for p in open_positions if p.get("symbol") not in _target_symbols]
        book_value      = _ledger_book_value(_microcap_db(), state.get("book_value", _MICROCAP_CAPITAL))
        last_scan       = state.get("last_scan", "")
        finalized       = state.get("finalized_target") or {}
        signal_date     = finalized.get("signal_date", "")
        rebalance_month = finalized.get("rebalance_month", "")

        deployed_value = sum(
            float(p.get("entry_price") or 0) * float(p.get("qty") or 0)
            for p in open_positions
        )
        deployed_pct = (deployed_value / book_value * 100) if book_value else 0.0

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Book Value", f"₹{book_value/1e5:.1f}L")
        c2.metric("Open Positions", len(open_positions))
        c3.metric("Capital Deployed", f"{deployed_pct:.1f}%",
                   delta=f"₹{deployed_value:,.0f}")
        c4.metric("Rebalance Month", rebalance_month or "—")
        c5.metric("Last Scan", last_scan[11:16] if len(last_scan) >= 16 else (last_scan or "never"))

        held_symbols = {p.get("symbol") for p in open_positions if p.get("symbol")}

        # ── Is the finalized list within its display window? ────────────────
        show_target_list = False
        days_since_finalize = None
        finalized_at = finalized.get("finalized_at", "")
        if finalized_at:
            try:
                fdate = datetime.fromisoformat(finalized_at).date()
                days_since_finalize = (date.today() - fdate).days
                show_target_list = 0 <= days_since_finalize < _MICROCAP_VISIBILITY_WINDOW_DAYS
            except Exception:
                show_target_list = False

        # ── This month's top-15% target list — only near month-end ──────────
        st.markdown("---")
        tab_target, tab_positions = st.tabs([
            f"🎯 Top-15% Target List ({len(candidates)})",
            f"📂 Open Positions ({len(open_positions)})",
        ], on_change="rerun")

        if tab_target.open:
            with tab_target:
                if not candidates:
                    st.info(
                        "🔍 No month-end has been finalized yet. The list is computed once, "
                        "the first trading day after a calendar month ends, and stored forever "
                        "— nothing to show until then."
                    )
                elif not show_target_list:
                    st.info(
                        f"📅 Last finalized: **{rebalance_month}** (signal date {signal_date}, "
                        f"{len(candidates)} names). It was shown here for "
                        f"{_MICROCAP_VISIBILITY_WINDOW_DAYS} days after finalizing "
                        f"({finalized_at[:10] if finalized_at else '—'}) and is now collapsed — "
                        "still fully stored, see Rebalance History below. It will reappear "
                        "automatically once next month's list is finalized."
                    )
                else:
                    unheld = [c for c in candidates if c.get("symbol") not in held_symbols]
                    st.markdown(f"**🎯 Top-15% Target List — {rebalance_month} ({len(candidates)})**")
                    st.caption(
                        f"{len(candidates) - len(unheld)} of {len(candidates)} already confirmed — see "
                        "the Open Positions tab for those. Enter the price and qty you ACTUALLY got "
                        "filled at (defaults are the signal's reference price/computed shares) before "
                        "clicking Confirm — clicking it does not place an order, it only starts tracking "
                        "the position here with your real numbers."
                    )
                    if not unheld:
                        st.success(
                            f"All {len(candidates)} names are already confirmed — see the Open "
                            "Positions tab."
                        )
                    else:
                        hdr = st.columns([1.3, 1, 1, 1, 1, 0.7, 1])
                        for col, label in zip(hdr, ["Symbol", "12-1 Mom %", "Ref Price ₹", "Your Entry ₹",
                                                      "Investment ₹", "Your Qty", ""]):
                            col.markdown(f"**{label}**")
                        for idx, c in enumerate(unheld):
                            sym = c.get("symbol", "")
                            ref_price = float(c.get("ref_price") or 0)
                            calc_shares = int(c.get("shares") or 0)
                            row = st.columns([1.3, 1, 1, 1, 1, 0.7, 1])
                            row[0].write(sym)
                            mom = float(c.get("momentum_12m1m_pct") or 0)
                            row[1].markdown(f":green[+{mom:.1f}%]" if mom > 0 else f"{mom:.1f}%")
                            row[2].write(f"₹{ref_price:.2f}")
                            entry_px = row[3].number_input(
                                "entry", value=ref_price, min_value=0.0, step=0.05,
                                key=f"microcap_entry_px_{sym}_{idx}", label_visibility="collapsed")
                            row[4].write(f"₹{float(c.get('target_rupee') or 0):,.0f}")
                            qty = row[5].number_input(
                                "qty", value=calc_shares, min_value=0, step=1,
                                key=f"microcap_entry_qty_{sym}_{idx}", label_visibility="collapsed")
                            if row[6].button("Confirm", key=f"microcap_confirm_{sym}_{idx}"):
                                _confirm_microcap_candidate(c, float(entry_px), int(qty))
                                st.rerun()

                    price_anomalies = state.get("price_anomalies", [])
                    if price_anomalies:
                        with st.expander(
                            f"⚠️ Price Anomaly Watch — {len(price_anomalies)} flagged move(s) "
                            f"across the full 250-symbol universe this month", expanded=False,
                        ):
                            st.caption(
                                "A single-day close move >67% up or >40% down somewhere in this "
                                "month's 12-1 momentum window, scanned across all 250 universe "
                                "symbols (not just the names below). Fyers' feed already delivers "
                                "split/bonus-adjusted prices, so this is NOT evidence of a data "
                                "defect — it's usually a genuine large move (verified for CUPID, "
                                "STLTECH, MTARTECH, THANGAMAYL in 2026-08). Worth a glance before "
                                "confirming a fill on a flagged name."
                            )
                            anom_df = pd.DataFrame(price_anomalies)
                            anom_df = anom_df.rename(columns={
                                "symbol": "Symbol", "date": "Date", "prev_close": "Prev Close ₹",
                                "close": "Close ₹", "ratio_pct": "Move %",
                            })
                            st.dataframe(anom_df, hide_index=True, use_container_width=True)

        # ── Open positions — compact, at-a-glance, no scrolling through the ──
        # full target list needed. Independent of show_target_list: positions
        # stay visible here even when the target list itself has collapsed.
        if tab_positions.open:
            with tab_positions:
                if not open_positions:
                    st.info("No confirmed positions yet — confirm entries from the Target List tab.")
                else:
                    pos_rows = []
                    for p in open_positions:
                        sym = p.get("symbol", "")
                        entry_px = float(p.get("entry_price") or 0)
                        qty = int(p.get("qty") or 0)
                        ltp = ltps.get(sym, entry_px)
                        mtm_rs = (ltp - entry_px) * qty if entry_px > 0 and qty > 0 else 0.0
                        mtm_pct = (ltp / entry_px - 1) * 100 if entry_px > 0 else 0.0
                        pos_rows.append({
                            "Symbol": sym,
                            "Entry ₹": entry_px,
                            "Qty": qty,
                            "Investment ₹": entry_px * qty,
                            "LTP ₹": ltp,
                            "MTM ₹": mtm_rs,
                            "MTM %": mtm_pct,
                            "In Top 15%": "Yes" if sym in _target_symbols else "Dropped",
                            "Since": p.get("since", ""),
                        })
                    pos_df = pd.DataFrame(pos_rows).sort_values("Symbol").reset_index(drop=True)
                    total_mtm = pos_df["MTM ₹"].sum()
                    mtm_color = "green" if total_mtm >= 0 else "red"
                    st.markdown(
                        f"**📂 Open Positions ({len(pos_df)})** — total MTM "
                        f":{mtm_color}[₹{total_mtm:,.0f}]"
                    )
                    st.dataframe(
                        pos_df,
                        hide_index=True,
                        use_container_width=True,
                        column_config={
                            "Entry ₹": st.column_config.NumberColumn(format="₹%.2f"),
                            "Investment ₹": st.column_config.NumberColumn(format="₹%.0f"),
                            "LTP ₹": st.column_config.NumberColumn(format="₹%.2f"),
                            "MTM ₹": st.column_config.NumberColumn(format="₹%.0f"),
                            "MTM %": st.column_config.NumberColumn(format="%.1f%%"),
                        },
                    )

                # ── SWP — manual-confirm, same philosophy as entries/exits ──────────
                st.markdown("---")
                swp_amount = float(state.get("swp_amount") or _MICROCAP_SWP_AMOUNT)
                swp_due = bool(state.get("swp_due")) and bool(rebalance_month)
                swp_overdue_months = [
                    m for m in (state.get("swp_overdue_months") or []) if m != rebalance_month
                ]
                st.markdown(f"**💸 Systematic Withdrawal Plan — ₹{swp_amount:,.0f}/month**")
                if swp_overdue_months:
                    st.error(
                        f"SWP was never recorded for {', '.join(swp_overdue_months)} — "
                        "later month(s) have since finalized without it. Confirm the "
                        "current month's withdrawal below, or use the ledger to record "
                        "the missed one(s) if you actually withdrew that cash."
                    )
                is_first_cycle = len(_microcap_target_history()) <= 1
                if not rebalance_month:
                    st.caption("No finalized rebalance month yet — nothing to withdraw against.")
                elif is_first_cycle:
                    st.info(
                        f"No SWP for **{rebalance_month}** — this is the first-ever finalized "
                        "list (initial buy-in). No capital has been deployed yet to withdraw "
                        "from. SWP starts from the next finalized month onward."
                    )
                elif swp_due:
                    st.warning(f"SWP for **{rebalance_month}** not yet recorded.")
                    trim_symbol = state.get("suggested_trim_symbol")
                    if trim_symbol and not exit_candidates:
                        st.caption(
                            f"No positions dropped out of the top-15% this month, so there's no "
                            f"natural sell to fund this from. Suggested: trim **{trim_symbol}** "
                            f"(most liquid holding, weakest current momentum as tiebreaker) by "
                            f"~₹{swp_amount:,.0f} — your call, not automated."
                        )
                    swp_col1, swp_col2 = st.columns([1, 1])
                    confirm_amount = swp_col1.number_input(
                        "Amount ₹", value=swp_amount, min_value=0.0, step=500.0,
                        key="microcap_swp_amount", label_visibility="collapsed")
                    if swp_col2.button("Confirm Withdrawal", key="microcap_confirm_swp"):
                        _confirm_microcap_withdrawal(rebalance_month, float(confirm_amount))
                        st.rerun()
                else:
                    st.success(f"SWP for **{rebalance_month}** already recorded.")

                # ── Positions that fell out of the top-15% — always visible until acted on ──
                if exit_candidates:
                    st.markdown("---")
                    st.markdown(f"**⚠️ Dropped From Top 15% ({len(exit_candidates)})**")
                    st.caption(
                        "These held positions are no longer in the latest finalized top-15% ranking. "
                        "Enter the price you ACTUALLY sold at (default is current LTP) before clicking "
                        "Confirm Exit — it closes the position in the permanent ledger and logs it to "
                        "performance.db at the price you enter."
                    )
                    hdr = st.columns([1.2, 0.9, 0.9, 1, 0.9, 0.9])
                    for col, label in zip(hdr, ["Symbol", "Entry ₹", "LTP ₹", "Your Exit ₹", "Since", ""]):
                        col.markdown(f"**{label}**")
                    for idx, ec in enumerate(exit_candidates):
                        sym = ec.get("symbol", "")
                        entry_px = float(ec.get("entry_price") or 0)
                        ltp = ltps.get(sym, entry_px)
                        row = st.columns([1.2, 0.9, 0.9, 1, 0.9, 0.9])
                        row[0].write(sym)
                        row[1].write(f"₹{entry_px:.2f}")
                        row[2].write(f"₹{ltp:.2f}")
                        exit_px = row[3].number_input(
                            "exit", value=float(ltp), min_value=0.0, step=0.05,
                            key=f"microcap_exit_px_{sym}_{idx}", label_visibility="collapsed")
                        row[4].write(ec.get("since", ""))
                        if row[5].button("Confirm Exit", key=f"microcap_exit_{sym}_{idx}"):
                            _confirm_microcap_exit(ec, float(exit_px))
                            st.rerun()

        # ── Rebalance history — every finalized month-end list, forever ──────
        history = _microcap_target_history()
        if history:
            st.markdown("---")
            with st.expander(f"🗂️ Rebalance History ({len(history)} month(s) finalized)"):
                hist_df = pd.DataFrame(history)[
                    ["rebalance_month", "signal_date", "finalized_at", "n_names", "n_eligible", "n_top"]
                ]
                hist_df.columns = ["Rebalance Month", "Signal Date", "Finalized At", "Names", "Eligible", "Top-15% Cut"]
                st.dataframe(hist_df, hide_index=True, width='stretch')
                closed = [p for p in _microcap_db().list_position_history() if p.get("status") == "closed"]
                if closed:
                    st.markdown("**Closed positions**")
                    closed_df = pd.DataFrame(closed)[
                        ["symbol", "entry_month", "entry_date", "entry_price", "qty",
                         "exit_month", "exit_date", "exit_price"]
                    ]
                    st.dataframe(closed_df, hide_index=True, width='stretch')

                ledger = state.get("capital_ledger") or _microcap_db().list_capital_ledger()
                if ledger:
                    st.markdown(f"**NAV / Capital Ledger** — current book value ₹{book_value:,.0f}")
                    st.caption(
                        "seed (one-time ₹10L) + realized P&L on every confirmed exit "
                        "- SWP withdrawals = book_value, which sizes next month's new entries."
                    )
                    ledger_df = pd.DataFrame(ledger)[
                        ["created_at", "event_type", "amount", "symbol", "rebalance_month", "note"]
                    ]
                    ledger_df.columns = ["When", "Event", "Amount ₹", "Symbol", "Rebalance Month", "Note"]
                    st.dataframe(ledger_df, hide_index=True, width='stretch')


# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 7d-bis — NIFTY50 SCREENER — monthly rotation, signal-only
# ══════════════════════════════════════════════════════════════════════════════

_NIFTY50_CAPITAL = 10_00_000  # mirrors nifty50_screener.py SCREEN_CAPITAL (one-time seed only — book_value is NAV-style now, see state["book_value"])
_NIFTY50_SWP_AMOUNT = 9_000  # mirrors nifty50_screener.py SWP_MONTHLY_AMOUNT

# How many days after a month-end list is finalized the dashboard keeps
# showing it as an actionable "Confirm" table. Outside this window the panel
# collapses to a compact status line — the list itself lives forever in
# rebalance_db.monthly_target_lists regardless of what the dashboard shows.
_NIFTY50_VISIBILITY_WINDOW_DAYS = 3


def _nifty50_db():
    import sys as _sys
    _sys.path.insert(0, str(Path(__file__).parent.parent))
    from live_trading.nifty50_screener import rebalance_db
    return rebalance_db


@st.cache_data(ttl="10s")
def _nifty50_target_history():
    return _nifty50_db().list_target_list_history()


def _confirm_nifty50_candidate(candidate: dict, entry_price: float, qty: int) -> None:
    """Open a new position in rebalance_db.positions (permanent) with a
    MANUALLY entered actual fill price/qty — clicking Confirm never places
    an order, it only starts tracking a position you've already executed
    through your own broker terminal. No-op if this symbol already has an
    open position: a name that stays in the top-20% across months is never
    re-entered, it just keeps showing as "Held"."""
    if entry_price <= 0 or qty <= 0:
        st.error("Entry price and qty must both be greater than zero.")
        return
    db = _nifty50_db()
    finalized = (_load(STATE_FILES.get("NIFTY50_SCREENER")) or {}).get("finalized_target") or {}
    db.confirm_entry(
        symbol=candidate.get("symbol", ""),
        entry_month=finalized.get("rebalance_month", ""),
        entry_signal_date=finalized.get("signal_date", ""),
        entry_price=entry_price,
        qty=qty,
        momentum_at_entry_pct=candidate.get("momentum_12m1m_pct"),
    )


def _confirm_nifty50_exit(pos: dict, exit_price: float) -> None:
    """Close the open position in rebalance_db.positions (permanent) with a
    MANUALLY entered actual exit fill price, and log the completed trade to
    performance.db (the shared P&L ledger). Called only when the user
    clicks "Confirm Exit" after actually selling — there is no automatic
    exit for this strategy (no price-based stop or target exists; "exit" is
    a ranking event, see the bot's module docstring), so this manual step is
    the only way a position is closed."""
    if exit_price <= 0:
        st.error("Exit price must be greater than zero.")
        return
    symbol = pos.get("symbol", "")
    db = _nifty50_db()
    finalized = (_load(STATE_FILES.get("NIFTY50_SCREENER")) or {}).get("finalized_target") or {}
    closed = db.confirm_exit(
        symbol=symbol,
        exit_month=finalized.get("rebalance_month", ""),
        exit_signal_date=finalized.get("signal_date", ""),
        exit_price=exit_price,
        exit_reason="Dropped from top-20% (manual confirm)",
    )
    if not closed:
        return
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.shared.performance_db import log_trade
        entry_price = float(closed.get("entry_price") or 0)
        qty = int(closed.get("qty") or 0)
        if entry_price > 0 and qty > 0:
            log_trade(
                bot_name="nifty50_screener",
                strategy_type="equity",
                instrument=symbol,
                symbol=symbol,
                entry_time=closed.get("entry_date"),
                exit_time=datetime.now(),
                entry_price=entry_price,
                exit_price=exit_price,
                exit_reason="Dropped from top-20% (manual confirm)",
                quantity=qty,
                gross_pnl=(exit_price - entry_price) * qty,
                direction="long",
                source="live",
                notes="NIFTY50 Screener — manual confirm, signal-only bot",
            )
    except Exception as e:
        logging.getLogger(__name__).warning(f"[performance_db] log_trade failed: {e}")


def _confirm_nifty50_withdrawal(rebalance_month: str, amount: float) -> None:
    """Log a manually-confirmed SWP withdrawal against the NAV-style
    book_value ledger (rebalance_db.capital_ledger) — same manual-confirm
    philosophy as entries/exits, clicking this does not move any money
    itself, it only records that you actually withdrew it. At most one
    withdrawal per rebalance_month — a second click for the same month is a
    silent no-op (db.record_withdrawal() is idempotent)."""
    if amount <= 0:
        st.error("Withdrawal amount must be greater than zero.")
        return
    if not rebalance_month:
        st.error("No finalized rebalance month yet — nothing to record the SWP against.")
        return
    _nifty50_db().record_withdrawal(rebalance_month, amount)


def render_nifty50_screener_panel(ltps: dict):
    """NIFTY50 12-1 momentum rotation screener — MONTHLY cross-sectional
    rebalance, long top-20%, equal-weighted (the study's champion config,
    Sharpe ~1.05). Research: options_data/research/nifty50_momentum_study/
    (completed 2026-08-22). Capital basis Rs.10L — the user's stated
    deployment size, not the study's Rs.50L backtest basis.

    ⚠️ results_summary.md Section 12 found 5 of 6 hard gates FAIL and
    concluded this strategy is NOT recommended for immediate live capital
    deployment at full size given the currently-red monitoring trigger — see
    the Strategy Details expander below. This screener is signal-only /
    manual-confirm regardless (see the module docstring), but that verdict
    should stay visible here, not just in the research doc.

    Structurally different from every other screener panel above except its
    NIFTY Microcap sibling: there is no price-based stop or target. A
    position "exits" purely by falling out of the next month's top-20%
    ranking, surfaced below as "Dropped from Top 20%" with a manual "Confirm
    Exit" action — symmetric with the "Confirm" entry action, since neither
    ever places an order or silently mutates what this screener believes
    you're holding. This is a SCREENER, not an order-placing bot: it never
    calls placeorder().
    """
    state = _load(STATE_FILES.get("NIFTY50_SCREENER")) or {}

    with st.container(border=True):
        st.subheader("🔬 NIFTY50 Screener — 12-1 Momentum Rotation (monthly, long-only)")
        with st.expander("📖 Strategy Details"):
            st.markdown(
                '<div class="research-badge">'
                'Strategy: trailing 252-trading-day return skipping the most recent 21 days '
                '(12-1 momentum), ranked cross-sectionally each calendar month among symbols '
                'with >=278 trading days trailing history, top-20% long, equal-weighted, '
                'rebalanced monthly (champion config, Sharpe ~1.05)  |  '
                'Rebalance = last trading day of the month\'s close, executed at the next '
                'trading day\'s open (1st session of the following month)  |  '
                'No price-based stop/target — a position exits purely by falling out of the '
                'next month\'s top-20% ranking  |  '
                'Universe: 82 NIFTY50 stocks (today\'s constituents, not '
                'point-in-time — survivorship-bias caveat applies)  |  '
                f'Target list only appears here for {_NIFTY50_VISIBILITY_WINDOW_DAYS} days '
                'around month-end, once finalized — not a daily-shifting number — but it is '
                'stored forever in rebalance_db.monthly_target_lists regardless  |  '
                'Fyers feed is already split/bonus-adjusted (verified on this pipeline via the '
                'NIFTY Microcap Screener) — a flagged candidate in the Price Anomaly Watch '
                'below is a large move, not a known data defect, but still worth a glance '
                'before acting  |  '
                '⚠️ results_summary.md Section 12 verdict: 5 of 6 hard gates fail — NOT '
                'recommended for full-size live capital deployment; monitor before scaling up  |  '
                'SIGNAL-ONLY — no automatic order placement'
                '</div>',
                unsafe_allow_html=True,
            )

        _ledger_drift_banner("dhan")

        # ── Top metrics row ────────────────────────────────────────────────────
        # open_positions/exit_candidates are read LIVE from rebalance_db, not
        # from the JSON cache -- the cache is only refreshed once/day by the
        # scan cycle, so a same-day "Confirm"/"Confirm Exit" click (which
        # writes straight to the DB) would otherwise not show up here until
        # tomorrow's scan. candidates (the target list itself) still comes
        # from the cache since it only changes once/month and is already
        # kept in sync with rebalance_db by the scan cycle's finalize step.
        candidates      = state.get("candidates", [])
        open_positions  = _nifty50_db().list_open_positions()
        _target_symbols = {c.get("symbol") for c in candidates}
        exit_candidates = [p for p in open_positions if p.get("symbol") not in _target_symbols]
        book_value      = _ledger_book_value(_nifty50_db(), state.get("book_value", _NIFTY50_CAPITAL))
        last_scan       = state.get("last_scan", "")
        finalized       = state.get("finalized_target") or {}
        signal_date     = finalized.get("signal_date", "")
        rebalance_month = finalized.get("rebalance_month", "")

        deployed_value = sum(
            float(p.get("entry_price") or 0) * float(p.get("qty") or 0)
            for p in open_positions
        )
        deployed_pct = (deployed_value / book_value * 100) if book_value else 0.0

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Book Value", f"₹{book_value/1e5:.1f}L")
        c2.metric("Open Positions", len(open_positions))
        c3.metric("Capital Deployed", f"{deployed_pct:.1f}%",
                   delta=f"₹{deployed_value:,.0f}")
        c4.metric("Rebalance Month", rebalance_month or "—")
        c5.metric("Last Scan", last_scan[11:16] if len(last_scan) >= 16 else (last_scan or "never"))

        held_symbols = {p.get("symbol") for p in open_positions if p.get("symbol")}

        # ── Is the finalized list within its display window? ────────────────
        show_target_list = False
        days_since_finalize = None
        finalized_at = finalized.get("finalized_at", "")
        if finalized_at:
            try:
                fdate = datetime.fromisoformat(finalized_at).date()
                days_since_finalize = (date.today() - fdate).days
                show_target_list = 0 <= days_since_finalize < _NIFTY50_VISIBILITY_WINDOW_DAYS
            except Exception:
                show_target_list = False

        # ── This month's top-20% target list — only near month-end ──────────
        st.markdown("---")
        tab_target, tab_positions = st.tabs([
            f"🎯 Top-20% Target List ({len(candidates)})",
            f"📂 Open Positions ({len(open_positions)})",
        ], on_change="rerun")

        if tab_target.open:
            with tab_target:
                if not candidates:
                    st.info(
                        "🔍 No month-end has been finalized yet. The list is computed once, "
                        "the first trading day after a calendar month ends, and stored forever "
                        "— nothing to show until then."
                    )
                elif not show_target_list:
                    st.info(
                        f"📅 Last finalized: **{rebalance_month}** (signal date {signal_date}, "
                        f"{len(candidates)} names). It was shown here for "
                        f"{_NIFTY50_VISIBILITY_WINDOW_DAYS} days after finalizing "
                        f"({finalized_at[:10] if finalized_at else '—'}) and is now collapsed — "
                        "still fully stored, see Rebalance History below. It will reappear "
                        "automatically once next month's list is finalized."
                    )
                else:
                    unheld = [c for c in candidates if c.get("symbol") not in held_symbols]
                    st.markdown(f"**🎯 Top-20% Target List — {rebalance_month} ({len(candidates)})**")
                    st.caption(
                        f"{len(candidates) - len(unheld)} of {len(candidates)} already confirmed — see "
                        "the Open Positions tab for those. Enter the price and qty you ACTUALLY got "
                        "filled at (defaults are the signal's reference price/computed shares) before "
                        "clicking Confirm — clicking it does not place an order, it only starts tracking "
                        "the position here with your real numbers."
                    )
                    if not unheld:
                        st.success(
                            f"All {len(candidates)} names are already confirmed — see the Open "
                            "Positions tab."
                        )
                    else:
                        hdr = st.columns([1.3, 1, 1, 1, 1, 0.7, 1])
                        for col, label in zip(hdr, ["Symbol", "12-1 Mom %", "Ref Price ₹", "Your Entry ₹",
                                                      "Investment ₹", "Your Qty", ""]):
                            col.markdown(f"**{label}**")
                        for idx, c in enumerate(unheld):
                            sym = c.get("symbol", "")
                            ref_price = float(c.get("ref_price") or 0)
                            calc_shares = int(c.get("shares") or 0)
                            row = st.columns([1.3, 1, 1, 1, 1, 0.7, 1])
                            row[0].write(sym)
                            mom = float(c.get("momentum_12m1m_pct") or 0)
                            row[1].markdown(f":green[+{mom:.1f}%]" if mom > 0 else f"{mom:.1f}%")
                            row[2].write(f"₹{ref_price:.2f}")
                            entry_px = row[3].number_input(
                                "entry", value=ref_price, min_value=0.0, step=0.05,
                                key=f"nifty50_entry_px_{sym}_{idx}", label_visibility="collapsed")
                            row[4].write(f"₹{float(c.get('target_rupee') or 0):,.0f}")
                            qty = row[5].number_input(
                                "qty", value=calc_shares, min_value=0, step=1,
                                key=f"nifty50_entry_qty_{sym}_{idx}", label_visibility="collapsed")
                            if row[6].button("Confirm", key=f"nifty50_confirm_{sym}_{idx}"):
                                _confirm_nifty50_candidate(c, float(entry_px), int(qty))
                                st.rerun()

                    price_anomalies = state.get("price_anomalies", [])
                    if price_anomalies:
                        with st.expander(
                            f"⚠️ Price Anomaly Watch — {len(price_anomalies)} flagged move(s) "
                            f"across the full 82-symbol universe this month", expanded=False,
                        ):
                            st.caption(
                                "A single-day close move >67% up or >40% down somewhere in this "
                                "month's 12-1 momentum window, scanned across all 82 universe "
                                "symbols (not just the names below). Fyers' feed already delivers "
                                "split/bonus-adjusted prices, so this is NOT evidence of a data "
                                "defect — it's usually a genuine large move. Worth a glance before "
                                "confirming a fill on a flagged name."
                            )
                            anom_df = pd.DataFrame(price_anomalies)
                            anom_df = anom_df.rename(columns={
                                "symbol": "Symbol", "date": "Date", "prev_close": "Prev Close ₹",
                                "close": "Close ₹", "ratio_pct": "Move %",
                            })
                            st.dataframe(anom_df, hide_index=True, use_container_width=True)

        # ── Open positions — compact, at-a-glance, no scrolling through the ──
        # full target list needed. Independent of show_target_list: positions
        # stay visible here even when the target list itself has collapsed.
        if tab_positions.open:
            with tab_positions:
                if not open_positions:
                    st.info("No confirmed positions yet — confirm entries from the Target List tab.")
                else:
                    pos_rows = []
                    for p in open_positions:
                        sym = p.get("symbol", "")
                        entry_px = float(p.get("entry_price") or 0)
                        qty = int(p.get("qty") or 0)
                        ltp = ltps.get(sym, entry_px)
                        mtm_rs = (ltp - entry_px) * qty if entry_px > 0 and qty > 0 else 0.0
                        mtm_pct = (ltp / entry_px - 1) * 100 if entry_px > 0 else 0.0
                        pos_rows.append({
                            "Symbol": sym,
                            "Entry ₹": entry_px,
                            "Qty": qty,
                            "Investment ₹": entry_px * qty,
                            "LTP ₹": ltp,
                            "MTM ₹": mtm_rs,
                            "MTM %": mtm_pct,
                            "In Top 20%": "Yes" if sym in _target_symbols else "Dropped",
                            "Since": p.get("since", ""),
                        })
                    pos_df = pd.DataFrame(pos_rows).sort_values("Symbol").reset_index(drop=True)
                    total_mtm = pos_df["MTM ₹"].sum()
                    mtm_color = "green" if total_mtm >= 0 else "red"
                    st.markdown(
                        f"**📂 Open Positions ({len(pos_df)})** — total MTM "
                        f":{mtm_color}[₹{total_mtm:,.0f}]"
                    )
                    st.dataframe(
                        pos_df,
                        hide_index=True,
                        use_container_width=True,
                        column_config={
                            "Entry ₹": st.column_config.NumberColumn(format="₹%.2f"),
                            "Investment ₹": st.column_config.NumberColumn(format="₹%.0f"),
                            "LTP ₹": st.column_config.NumberColumn(format="₹%.2f"),
                            "MTM ₹": st.column_config.NumberColumn(format="₹%.0f"),
                            "MTM %": st.column_config.NumberColumn(format="%.1f%%"),
                        },
                    )

                # ── SWP — manual-confirm, same philosophy as entries/exits ──────────
                st.markdown("---")
                swp_amount = float(state.get("swp_amount") or _NIFTY50_SWP_AMOUNT)
                swp_due = bool(state.get("swp_due")) and bool(rebalance_month)
                swp_overdue_months = [
                    m for m in (state.get("swp_overdue_months") or []) if m != rebalance_month
                ]
                st.markdown(f"**💸 Systematic Withdrawal Plan — ₹{swp_amount:,.0f}/month**")
                if swp_overdue_months:
                    st.error(
                        f"SWP was never recorded for {', '.join(swp_overdue_months)} — "
                        "later month(s) have since finalized without it. Confirm the "
                        "current month's withdrawal below, or use the ledger to record "
                        "the missed one(s) if you actually withdrew that cash."
                    )
                is_first_cycle = len(_nifty50_target_history()) <= 1
                if not rebalance_month:
                    st.caption("No finalized rebalance month yet — nothing to withdraw against.")
                elif is_first_cycle:
                    st.info(
                        f"No SWP for **{rebalance_month}** — this is the first-ever finalized "
                        "list (initial buy-in). No capital has been deployed yet to withdraw "
                        "from. SWP starts from the next finalized month onward."
                    )
                elif swp_due:
                    st.warning(f"SWP for **{rebalance_month}** not yet recorded.")
                    trim_symbol = state.get("suggested_trim_symbol")
                    if trim_symbol and not exit_candidates:
                        st.caption(
                            f"No positions dropped out of the top-20% this month, so there's no "
                            f"natural sell to fund this from. Suggested: trim **{trim_symbol}** "
                            f"(most liquid holding, weakest current momentum as tiebreaker) by "
                            f"~₹{swp_amount:,.0f} — your call, not automated."
                        )
                    swp_col1, swp_col2 = st.columns([1, 1])
                    confirm_amount = swp_col1.number_input(
                        "Amount ₹", value=swp_amount, min_value=0.0, step=500.0,
                        key="nifty50_swp_amount", label_visibility="collapsed")
                    if swp_col2.button("Confirm Withdrawal", key="nifty50_confirm_swp"):
                        _confirm_nifty50_withdrawal(rebalance_month, float(confirm_amount))
                        st.rerun()
                else:
                    st.success(f"SWP for **{rebalance_month}** already recorded.")

                # ── Positions that fell out of the top-20% — always visible until acted on ──
                if exit_candidates:
                    st.markdown("---")
                    st.markdown(f"**⚠️ Dropped From Top 20% ({len(exit_candidates)})**")
                    st.caption(
                        "These held positions are no longer in the latest finalized top-20% ranking. "
                        "Enter the price you ACTUALLY sold at (default is current LTP) before clicking "
                        "Confirm Exit — it closes the position in the permanent ledger and logs it to "
                        "performance.db at the price you enter."
                    )
                    hdr = st.columns([1.2, 0.9, 0.9, 1, 0.9, 0.9])
                    for col, label in zip(hdr, ["Symbol", "Entry ₹", "LTP ₹", "Your Exit ₹", "Since", ""]):
                        col.markdown(f"**{label}**")
                    for idx, ec in enumerate(exit_candidates):
                        sym = ec.get("symbol", "")
                        entry_px = float(ec.get("entry_price") or 0)
                        ltp = ltps.get(sym, entry_px)
                        row = st.columns([1.2, 0.9, 0.9, 1, 0.9, 0.9])
                        row[0].write(sym)
                        row[1].write(f"₹{entry_px:.2f}")
                        row[2].write(f"₹{ltp:.2f}")
                        exit_px = row[3].number_input(
                            "exit", value=float(ltp), min_value=0.0, step=0.05,
                            key=f"nifty50_exit_px_{sym}_{idx}", label_visibility="collapsed")
                        row[4].write(ec.get("since", ""))
                        if row[5].button("Confirm Exit", key=f"nifty50_exit_{sym}_{idx}"):
                            _confirm_nifty50_exit(ec, float(exit_px))
                            st.rerun()

        # ── Rebalance history — every finalized month-end list, forever ──────
        history = _nifty50_target_history()
        if history:
            st.markdown("---")
            with st.expander(f"🗂️ Rebalance History ({len(history)} month(s) finalized)"):
                hist_df = pd.DataFrame(history)[
                    ["rebalance_month", "signal_date", "finalized_at", "n_names", "n_eligible", "n_top"]
                ]
                hist_df.columns = ["Rebalance Month", "Signal Date", "Finalized At", "Names", "Eligible", "Top-20% Cut"]
                st.dataframe(hist_df, hide_index=True, width='stretch')
                closed = [p for p in _nifty50_db().list_position_history() if p.get("status") == "closed"]
                if closed:
                    st.markdown("**Closed positions**")
                    closed_df = pd.DataFrame(closed)[
                        ["symbol", "entry_month", "entry_date", "entry_price", "qty",
                         "exit_month", "exit_date", "exit_price"]
                    ]
                    st.dataframe(closed_df, hide_index=True, width='stretch')

                ledger = state.get("capital_ledger") or _nifty50_db().list_capital_ledger()
                if ledger:
                    st.markdown(f"**NAV / Capital Ledger** — current book value ₹{book_value:,.0f}")
                    st.caption(
                        "seed (one-time ₹10L) + realized P&L on every confirmed exit "
                        "- SWP withdrawals = book_value, which sizes next month's new entries."
                    )
                    ledger_df = pd.DataFrame(ledger)[
                        ["created_at", "event_type", "amount", "symbol", "rebalance_month", "note"]
                    ]
                    ledger_df.columns = ["When", "Event", "Amount ₹", "Symbol", "Rebalance Month", "Note"]
                    st.dataframe(ledger_df, hide_index=True, width='stretch')


_VP_DAILY_CAPITAL_PER_TRADE = 100_000  # mirrors vp_swing_screener_daily.py CAPITAL_PER_TRADE


def _confirm_vp_daily_candidate(candidate: dict) -> None:
    """Promote a detected candidate into open_positions in the daily
    screener's own state file. Same manual-confirm workflow as
    _confirm_vp_candidate() for the 60-min screener — the daily screener
    never places orders itself, so this is the only way a candidate becomes
    a tracked position.

    Intraday heads-up candidates (~15:30, has an "ltp" field) confirm at that
    LTP -- clicking Confirm there means "I just executed this near today's
    close", so the recorded entry has to be the price you'd have actually
    gotten, not today's still-forming day low. Final-scan candidates (15:45,
    no "ltp" field) keep using touch_price -- that's the completed bar's low,
    matching the backtest's entry-at-touch assumption for a signal actionable
    tomorrow."""
    path = STATE_FILES.get("VP_SWING_SCREENER_DAILY")
    if not path:
        return
    is_intraday = "ltp" in candidate
    entry_price = float(candidate.get("ltp") or candidate.get("touch_price") or 0)
    if entry_price <= 0:
        return
    detected_at = candidate.get("detected_at") or datetime.now().isoformat(timespec="seconds")
    state = _load(path) or {}
    new_pos = {
        "symbol":      candidate.get("symbol", ""),
        "entry_price": entry_price,
        "stop":        float(candidate.get("stop") or 0),
        "target_poc":  float(candidate.get("poc") or 0),
        "qty":         int(_VP_DAILY_CAPITAL_PER_TRADE // entry_price),
        "since":       datetime.now().strftime("%Y-%m-%d"),
        "entry_time":  detected_at,
    }
    positions = [p for p in state.get("open_positions", []) if p.get("symbol") != new_pos["symbol"]]
    positions.append(new_pos)
    state["open_positions"] = positions
    state["candidates"] = [c for c in state.get("candidates", []) if c.get("symbol") != new_pos["symbol"]]
    try:
        path.write_text(json.dumps(state, indent=2))
    except Exception as e:
        st.error(f"Failed to save confirmed position: {e}")
        return
    try:
        import sys as _sys
        _sys.path.insert(0, str(Path(__file__).parent.parent))
        from live_trading.vp_swing_screener_daily.signal_tracker import mark_confirmed
        mark_confirmed(
            bot_name="vp_swing_screener_daily",
            symbol=new_pos["symbol"],
            source="intraday_headsup" if is_intraday else "final_scan",
            detected_at=detected_at,
        )
    except Exception as e:
        logging.getLogger(__name__).warning(f"[signal_tracker] mark_confirmed failed: {e}")


def render_vp_swing_daily_screener_panel(ltps: dict):
    """Volume-Profile Swing Reversion screener — DAILY bars, touch of rolling
    10-day lower profile extreme -> long candidate, target = rolling POC.
    Research: options_data/research/vp_swing_reversion_daily_study/ (10/10
    stages, Stage 12 overnight-gap tail risk and Stage 13 G-13-C stress
    both accepted as documented costs, 2026-08-12; final capital basis
    Rs.50,00,000, DECISIONS.md #6).

    Because a daily bar only completes at session close, this screener's
    authoritative scan runs ONCE per trading day (~15:45 IST) — a signal
    confirmed there is only actionable tomorrow at the earliest. A separate,
    optional heads-up pass at ~15:30 IST evaluates the same touch condition
    against today's still-forming bar and surfaces it as a "provisional"
    candidate (day low so far, LTP, % off low), letting you choose to enter
    near today's close instead of waiting for tomorrow's open — see that
    section's caption for what is/isn't final about it. This is a SCREENER,
    not an order-placing bot: it never calls placeorder(). The "open
    position tracker" below reflects positions the state file has been told
    about (e.g. after you manually execute a candidate through your own
    broker terminal) — reconciled against live LTP the same way every other
    bot's positions are.
    """
    state = _load(STATE_FILES.get("VP_SWING_SCREENER_DAILY")) or {}

    with st.container(border=True):
        st.subheader("🔬 VP Swing Screener (Daily) — Volume-Profile Reversion (daily bars, long-only)")
        with st.expander("📖 Strategy Details"):
            st.markdown(
                '<div class="research-badge">'
                'Strategy: touch of the lower extreme of a rolling 10-trading-day '
                'volume profile (daily bars) → long candidate, target = rolling POC, '
                'hard 3% stop-loss, no forced EOD close, no pyramiding  |  '
                'Full IS+OOS (2023-11-17→2026-08-07): 2,937 trades, WR 74.0%, '
                'Sharpe 6.27(IS)/6.65(OOS)  |  '
                'Stage 12 overnight-gap tail risk (-5.63% worst 1%ile) accepted as a '
                'documented cost  |  Stage 13 capital deployment 87.1% peak / 130.6% '
                'stressed on a ₹50L book (stressed-scenario gate accepted as a '
                'documented cost)  |  Universe: 53 NIFTY50 stocks  |  '
                'Scans once/day (~15:35 IST, after close) — a signal today is only '
                'actionable tomorrow at the earliest  |  '
                'SIGNAL-ONLY — no automatic order placement'
                '</div>',
                unsafe_allow_html=True,
            )

        # ── Top metrics row ────────────────────────────────────────────────────
        open_positions = state.get("open_positions", [])
        candidates     = state.get("candidates", [])
        book_value     = state.get("book_value", 5_000_000)
        last_scan      = state.get("last_scan", "")
        last_pos_check = state.get("last_position_check", "")

        deployed_value = sum(
            float(p.get("entry_price") or 0) * float(p.get("qty") or 0)
            for p in open_positions
        )
        deployed_pct = (deployed_value / book_value * 100) if book_value else 0.0

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Book Value", f"₹{book_value/1e5:.1f}L")
        c2.metric("Open Positions", len(open_positions))
        c3.metric("Capital Deployed", f"{deployed_pct:.1f}%",
                   delta=f"₹{deployed_value:,.0f}")
        c4.metric("Last Scan (daily)", last_scan[11:16] if len(last_scan) >= 16 else (last_scan or "never"))
        c5.metric(
            "Last Position Check (5-min)",
            last_pos_check[11:16] if len(last_pos_check) >= 16 else ("—" if not open_positions else "pending"),
        )

        # ── Intraday heads-up (provisional, ~15:30, pre-close) ──────────────────
        intraday_candidates = state.get("intraday_candidates", [])
        last_intraday_check = state.get("last_intraday_check", "")
        if intraday_candidates:
            st.markdown("---")
            st.markdown(f"**⏱️ Same-Day Provisional Touches ({len(intraday_candidates)})**")
            st.caption(
                "Heads-up check (~15:30 IST, ~10 min before close) — the touch itself is "
                "locked in (today's low can only fall further by close), but the exact low "
                "and whether this recovery holds through the final minutes are NOT final. "
                "Confirming here enters near today's close instead of waiting for tomorrow's "
                "open — same 'you already executed it yourself' semantics as Confirm below."
            )
            hdr = st.columns([1.2, 1, 1, 1, 1, 1, 0.8])
            for col, label in zip(hdr, ["Symbol", "Day Low ₹", "LTP ₹", "Off Low", "Prov. POC ₹", "Prov. Stop ₹", ""]):
                col.markdown(f"**{label}**")
            for idx, c in enumerate(intraday_candidates):
                row = st.columns([1.2, 1, 1, 1, 1, 1, 0.8])
                row[0].write(c.get("symbol", ""))
                row[1].write(f"₹{float(c.get('day_low_so_far') or 0):.2f}")
                row[2].write(f"₹{float(c.get('ltp') or 0):.2f}")
                off_low = float(c.get("pct_off_low") or 0)
                row[3].markdown(f":green[+{off_low:.2f}%]" if off_low > 0 else f"{off_low:.2f}%")
                row[4].write(f"₹{float(c.get('poc') or 0):.2f}")
                row[5].write(f"₹{float(c.get('stop') or 0):.2f}")
                if row[6].button("Confirm", key=f"vp_daily_intraday_confirm_{c.get('symbol', '')}_{idx}"):
                    _confirm_vp_daily_candidate(c)
                    st.rerun()
            if last_intraday_check:
                st.caption(f"Last intraday check: {last_intraday_check[11:16] if len(last_intraday_check) >= 16 else last_intraday_check}")

        # ── Pre-open equilibrium poll (NSE IEP feed, 09:07-09:15) ──────────────
        equilibrium_candidates = state.get("equilibrium_candidates", [])
        last_equilibrium_check = state.get("last_equilibrium_check", "")
        if equilibrium_candidates:
            st.markdown("---")
            st.markdown(f"**🌅 Pre-Open Equilibrium ({len(equilibrium_candidates)})**")
            st.caption(
                "Polled directly from NSE's own pre-open market feed (Indicative Equilibrium "
                "Price) every ~30s from 09:07 to 09:15 IST — shows where each pending candidate "
                "below is set to open relative to yesterday's touch price. The IEP is still "
                "settling through this window and stops being meaningful once continuous "
                "trading opens at 09:15, so the figure below is only refreshed inside that "
                "window — check the timestamp. Informational only — confirm the candidate "
                "itself in the section below."
            )
            hdr = st.columns([1.3, 1, 1, 1])
            for col, label in zip(hdr, ["Symbol", "Touch ₹", "Equilibrium (IEP) ₹", "Gap"]):
                col.markdown(f"**{label}**")
            for c in equilibrium_candidates:
                row = st.columns([1.3, 1, 1, 1])
                row[0].write(c.get("symbol", ""))
                row[1].write(f"₹{float(c.get('touch_price') or 0):.2f}")
                row[2].write(f"₹{float(c.get('equilibrium_price') or 0):.2f}")
                gap = float(c.get("gap_vs_touch_pct") or 0)
                row[3].markdown(f":green[+{gap:.2f}%]" if gap > 0 else f"{gap:.2f}%")
            if last_equilibrium_check:
                st.caption(f"Last equilibrium poll: {last_equilibrium_check[11:19] if len(last_equilibrium_check) >= 19 else last_equilibrium_check}")

        # ── New candidates this scan ────────────────────────────────────────────
        st.markdown("---")
        if candidates:
            scan_date_src = state.get("last_scan") or candidates[0].get("detected_at", "")
            try:
                scan_date_label = datetime.fromisoformat(scan_date_src).strftime("%d %b %Y")
            except ValueError:
                scan_date_label = "Today's Scan"
            st.markdown(f"**🎯 New Candidates ({scan_date_label}) ({len(candidates)})**")
            st.caption("Confirm assumes you've already executed the trade through your own "
                       "broker terminal — clicking it does not place an order, it only starts "
                       "tracking the position here.")
            hdr = st.columns([1.3, 1, 1, 1, 1, 1, 1, 0.9])
            for col, label in zip(hdr, ["Symbol", "Touch ₹", "Rolling POC ₹", "Stop ₹", "Close ₹", "Off Touch", "Detected", ""]):
                col.markdown(f"**{label}**")
            for idx, c in enumerate(candidates):
                row = st.columns([1.3, 1, 1, 1, 1, 1, 1, 0.9])
                row[0].write(c.get("symbol", ""))
                row[1].write(f"₹{float(c.get('touch_price') or 0):.2f}")
                row[2].write(f"₹{float(c.get('poc') or 0):.2f}")
                row[3].write(f"₹{float(c.get('stop') or 0):.2f}")
                close_val = c.get("close")
                row[4].write(f"₹{float(close_val):.2f}" if close_val is not None else "—")
                pct_off_touch = c.get("pct_off_touch")
                if pct_off_touch is not None:
                    pct_off_touch = float(pct_off_touch)
                    row[5].markdown(f":green[+{pct_off_touch:.2f}%]" if pct_off_touch > 0 else f"{pct_off_touch:.2f}%")
                else:
                    row[5].write("—")
                detected = c.get("detected_at", "")
                row[6].write(detected[11:16] if len(detected) >= 16 else detected)
                if row[7].button("Confirm", key=f"vp_daily_confirm_{c.get('symbol', '')}_{idx}"):
                    _confirm_vp_daily_candidate(c)
                    st.rerun()
        else:
            st.info("🔍 No new candidates from today's scan.")

        # ── Open position tracker ───────────────────────────────────────────────
        st.markdown("---")
        if open_positions:
            st.markdown(f"**📂 Open Position Tracker ({len(open_positions)})**")
            pos_rows = []
            for pos in open_positions:
                sym      = pos.get("symbol", "")
                entry_px = float(pos.get("entry_price") or 0)
                qty      = int(pos.get("qty") or 0)
                stop     = float(pos.get("stop") or 0)
                target   = float(pos.get("target_poc") or 0)
                ltp      = ltps.get(sym, entry_px)
                mtm      = (ltp - entry_px) * qty
                since    = pos.get("since", "")
                try:
                    day_n = (pd.Timestamp.now().normalize() - pd.Timestamp(since).normalize()).days + 1 if since else 0
                except Exception:
                    day_n = 0
                pos_rows.append({
                    "Symbol":            sym,
                    "Entry ₹":           entry_px,
                    "LTP ₹":             ltp,
                    "Stop ₹":            stop,
                    "Target (POC) ₹":    target,
                    "Qty":               qty,
                    "MTM ₹":             mtm,
                    "Day":               day_n,
                })

            def _color_mtm(v):
                return "color:#00e599;font-weight:700" if v > 0 else ("color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")

            df_pos = pd.DataFrame(pos_rows)
            st.dataframe(
                df_pos.style
                    .map(_color_mtm, subset=["MTM ₹"])
                    .format({
                        "Entry ₹":        "₹{:.2f}",
                        "LTP ₹":          "₹{:.2f}",
                        "Stop ₹":         "₹{:.2f}",
                        "Target (POC) ₹": "₹{:.2f}",
                        "MTM ₹":          lambda v: f"{'+' if v > 0 else ''}₹{v:,.0f}",
                    }),
                hide_index=True,
                width='stretch',
            )

            total_mtm = sum(r["MTM ₹"] for r in pos_rows)
            sign  = "+" if total_mtm > 0 else ""
            color = "green" if total_mtm > 0 else ("red" if total_mtm < 0 else "gray")
            st.markdown(
                f'**VP Swing Screener (Daily) Open MTM: '
                f'<span style="color:{color};font-weight:bold">{sign}₹{total_mtm:,.0f}</span>**',
                unsafe_allow_html=True,
            )
        else:
            st.info("📂 No open positions tracked.")


# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 8a — BNF BB OPENING CANDLE BOT
# ══════════════════════════════════════════════════════════════════════════════

def _bnf_oc_entry_decision_trail(leg_key: str, entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows for `leg_key` at/before entry_time — the
    per-bar status path (WARMUP → ... → ACTIVE) leading into the currently-open leg."""
    records = _read_jsonl_tail(LOGS_DIR / "banknifty_bb_opening_candle_decisions.jsonl", limit=3000)
    matched = [
        r for r in records
        if r.get("leg") == leg_key and (not entry_time or r.get("ts", "") <= entry_time)
    ]
    return matched[-n:]


def render_bnf_bb_opening_candle_panel(ltps: dict):
    state = _load(STATE_FILES["BNF_BB_OC"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State",
        "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    legs_raw = (state or {}).get("legs", {})

    if tab_overview.open:
        with tab_overview:
            st.subheader("📉 BNF BB Opening Candle Bot")
            st.caption(
                "09:15 ATM option High > BB(20,2σ) → SELL LIMIT at (Close+High)/2 @ 09:16. "
                "Three legs: **BANKNIFTY CE · BANKNIFTY PE · SENSEX PE**. SL=10 pts, target=evolving SMA."
            )

            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data. "
                         "Check `live_trading/logs/banknifty_bb_opening_candle_state.json`.")

            if state:
                skip_day    = (state or {}).get("skip_day", False)
                skip_reason = (state or {}).get("skip_reason", "")
                daily_adx   = (state or {}).get("daily_adx")
                vix_ltp     = (state or {}).get("vix_ltp", 0)
                bnf_ltp     = (state or {}).get("bnf_ltp", 0)
                sensex_ltp  = (state or {}).get("sensex_ltp", 0)

                if skip_day:
                    st.warning(f"⛔ **Day skipped — {skip_reason}**")

                # Market snapshot row
                c1, c2, c3, c4 = st.columns(4)
                c1.metric("BANKNIFTY", f"{bnf_ltp:,.1f}" if bnf_ltp else "—")
                c2.metric("SENSEX", f"{sensex_ltp:,.1f}" if sensex_ltp else "—")
                c3.metric("VIX", f"{vix_ltp:.2f}" if vix_ltp else "—",
                          "≥18 SKIP" if vix_ltp >= 18 else "OK",
                          delta_color="inverse" if vix_ltp >= 18 else "off")
                c4.metric("Daily ADX(14)", f"{daily_adx:.1f}" if daily_adx else "—",
                          ">35 SKIP" if (daily_adx and daily_adx > 35) else "OK",
                          delta_color="inverse" if (daily_adx and daily_adx > 35) else "off")

                st.markdown("---")

                # Per-leg cards
                leg_keys = ["BNF_CE", "BNF_PE", "SENSEX_PE"]
                leg_labels = {"BNF_CE": "BANKNIFTY CE", "BNF_PE": "BANKNIFTY PE", "SENSEX_PE": "SENSEX PE"}
                cols = st.columns(3)
                for col, key in zip(cols, leg_keys):
                    leg = legs_raw.get(key, {})
                    status = leg.get("status", "WARMUP")
                    sym    = leg.get("symbol", "—")
                    exp    = leg.get("expiry", "—")
                    ltp    = leg.get("ltp", 0)
                    bb     = leg.get("bb_now", {})
                    fill_p = leg.get("fill_price", 0)
                    sl_p   = leg.get("sl_price", 0)
                    mid    = leg.get("midpoint", 0)
                    pnl    = leg.get("gross_pnl", 0)

                    STATUS_COLOR = {
                        "WARMUP": "#86a3c6", "READY": "#60a5fa", "SKIP_DAY": "#94a3b8",
                        "CHECKED": "#94a3b8", "LIMIT_PLACED": "#f59e0b", "ACTIVE": "#7b61ff",
                        "CLOSED": "#00c875",
                    }
                    color = STATUS_COLOR.get(status, "#86a3c6")
                    with col:
                        with st.container(border=True):
                            st.markdown(f"**{leg_labels[key]}**")
                            st.markdown(
                                f'<span style="color:{color};font-weight:700;">{status}</span>',
                                unsafe_allow_html=True,
                            )
                            st.caption(f"{sym}  ·  Expiry: {exp}")
                            if ltp:
                                st.metric("LTP", f"₹{ltp:.2f}")
                            if bb:
                                st.metric("BB Upper", f"₹{bb.get('upper', 0):.2f}",
                                          "SIGNAL ✅" if bb.get("signal") else "below band")
                                st.metric("BB SMA", f"₹{bb.get('sma', 0):.2f}")
                            if mid:
                                st.metric("Midpoint", f"₹{mid:.2f}")
                            if status == "CLOSED" and pnl:
                                emoji = "🟢" if pnl > 0 else "🔴"
                                st.metric("Gross P&L", f"{emoji} ₹{pnl:,.0f}")

                # ── Active position detail (full-width — 3-col snapshot above is
                #    too narrow for the standard lifecycle card's 6-up metrics row) ──
                active_leg_items = [
                    (k, legs_raw.get(k, {})) for k in leg_keys
                    if legs_raw.get(k, {}).get("status") == "ACTIVE"
                ]
                if active_leg_items:
                    st.markdown("---")
                    st.markdown("**Active Position Detail**")
                    for key, leg in active_leg_items:
                        sym        = leg.get("symbol", "")
                        fill_p     = leg.get("fill_price", 0)
                        sl_p       = leg.get("sl_price", 0)
                        bb_now     = leg.get("bb_now", {}) or {}
                        target     = bb_now.get("sma") or (fill_p * 0.99 if fill_p else 0)
                        qty        = leg.get("qty", 0)
                        order_id   = leg.get("order_id", "")
                        entry_time = leg.get("entry_time", "") or ""
                        leg_ltp    = leg.get("ltp", 0) or ltps.get(sym, fill_p)
                        with st.container(border=True):
                            st.markdown(f"**{leg_labels[key]}**")
                            _render_active_position_lifecycle(
                                symbol=sym,
                                order_id=order_id,
                                entry_price=fill_p,
                                sl_price=sl_p,
                                target_price=target,
                                qty=qty,
                                entry_time=entry_time,
                                ltp=leg_ltp,
                                eod_exit_time="15:14",
                                decision_trail=_bnf_oc_entry_decision_trail(key, entry_time),
                                trail_phase_key="status",
                            )

                # Today's trades
                st.markdown("---")
                st.subheader("📋 Today's Trades")
                trades = _load_today_trades("banknifty_bb_opening_candle_bot")
                if trades:
                    _render_today_trades_detail(trades)
                else:
                    st.info("No trades logged yet today.")

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "BNF BB Opening Candle Bot — Execution Logic",
                "09:15 ATM option 1-min candle High > BB(20,2σ) → sell at midpoint via limit order at 09:16.",
                [
                    fc_start("☀️ Session Start (09:15)"),
                    fc_action("📡 Seed BB(20,2σ) from last 20 bars of prior day",
                              "BANKNIFTY CE · BANKNIFTY PE · SENSEX PE"),
                    fc_filter("Daily ADX(14) ≤ 35?", "⚠️ Strong trend — skip all legs today"),
                    fc_filter("India VIX at 09:15 < 18?", "⚠️ VIX elevated — skip (advisory)"),
                    fc_check("09:15 candle HIGH > BB(20,2σ) upper band?", "for each of the 3 legs independently"),
                    fc_action("📋 Place SELL LIMIT at (Close + High)/2", "at 09:16 open — simultaneously for each leg with signal"),
                    fc_check("09:16 bar closes — limit order filled?", "check orderbook at 09:17"),
                    fc_split(
                        "Filled",
                        fc_node_entry("🎯 Activate: SL = fill + 10 pts", "monitor SMA exit"),
                        "Not filled",
                        fc_node_exit("🚫 Cancel order", "no trade for this leg today"),
                    ),
                    fc_monitor("🔍 Monitor sold option: SL at tick level + SMA at bar level"),
                    fc_exit("🎯 Close ≤ evolving 20-bar SMA → EXIT (reversion)"),
                    fc_exit("🛑 LTP ≥ fill + 10 pts → EXIT (stop loss)"),
                    fc_exit("⏰ 15:14 IST → EOD EXIT (unconditional for all active legs)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["BNF_BB_OC"])
                skip_day   = (state or {}).get("skip_day", False)
                daily_adx  = (state or {}).get("daily_adx")
                vix_ltp    = (state or {}).get("vix_ltp", 0)
                adx_ok     = (daily_adx is None) or (daily_adx <= 35)
                vix_ok     = (vix_ltp == 0) or (vix_ltp < 18)

                if skip_day:
                    skip_reason = (state or {}).get("skip_reason", "")
                    readiness = ("⛔", f"DAY SKIPPED — {skip_reason}", "#f87171")
                else:
                    active_legs  = [k for k, v in legs_raw.items() if v.get("status") == "ACTIVE"]
                    pending_legs = [k for k, v in legs_raw.items() if v.get("status") == "LIMIT_PLACED"]
                    closed_legs  = [k for k, v in legs_raw.items() if v.get("status") == "CLOSED"]
                    if active_legs:
                        readiness = ("📌", f"IN POSITION — {', '.join(active_legs)}", "#7b61ff")
                    elif pending_legs:
                        readiness = ("⏳", f"AWAITING FILL — {', '.join(pending_legs)}", "#f59e0b")
                    elif len(closed_legs) == 3:
                        readiness = ("✅", "All legs done for today", "#00c875")
                    else:
                        readiness = ("🔍", "SCANNING — watching 09:15 bar for signal", "#60a5fa")

                render_decision_state(
                    state,
                    key="bnf_bb_oc",
                    updates_note="Updates at each 1-min bar close (9:15 signal check · 9:16 fill check · ongoing SMA exit)",
                    metrics=[
                        ("BANKNIFTY", f"{(state or {}).get('bnf_ltp', 0):,.1f}" if state else "—"),
                        ("SENSEX", f"{(state or {}).get('sensex_ltp', 0):,.1f}" if state else "—"),
                        ("VIX", f"{vix_ltp:.2f}" if vix_ltp else "—"),
                        ("Daily ADX(14)", f"{daily_adx:.1f}" if daily_adx else "—",
                         ">35 SKIP" if (daily_adx and daily_adx > 35) else "OK", "inverse" if (daily_adx and daily_adx > 35) else "off"),
                    ],
                    filters=[
                        ("📊", "Daily ADX(14) ≤ 35", adx_ok,
                         f"{daily_adx:.1f}" if daily_adx else "not computed"),
                        ("📈", "India VIX < 18 (advisory)", vix_ok,
                         f"{vix_ltp:.2f}" if vix_ltp else "no data"),
                        ("🤖", "3 legs initialized", all(leg.get("symbol") for leg in legs_raw.values()),
                         "BNF CE · BNF PE · SENSEX PE"),
                    ],
                    readiness=readiness,
                )

                # Per-leg status table
                st.markdown("---")
                st.markdown("**Leg Status**")
                for key in ["BNF_CE", "BNF_PE", "SENSEX_PE"]:
                    leg = legs_raw.get(key, {})
                    st.markdown(
                        f"**{key}** — `{leg.get('status','?')}`  "
                        f"symbol=`{leg.get('symbol','—')}`  "
                        f"fill=₹{leg.get('fill_price',0):.2f}  "
                        f"sl=₹{leg.get('sl_price',0):.2f}"
                    )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("bb_opening_candle_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("banknifty_bb_opening_candle_bot")


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 9b — BB MEAN REVERSION BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_bb_mean_reversion_panel(ltps: dict):
    state = _load(STATE_FILES["BB_MEAN_REV"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _bb_mean_reversion_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "BB Mean Reversion Bot — Execution Logic",
                "BUY ATM monthly PE when a red 1-min BANKNIFTY candle is rejected at the 2σ upper band (5 gates).",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📡 1-min BANKNIFTY index bars",
                              "warm BB(20,2σ) · daily 20-SMA trend · monthly DTE"),
                    fc_filter("Trend: prev close ≤ 20-day SMA?", "📈 Bull regime — skip"),
                    fc_filter("Monthly DTE outside 8–14 day band?", "DTE in dead band"),
                    fc_filter("Time in 09:30–14:45 IST?", "⏰ Outside window"),
                    fc_filter("1-min bar RED and high &gt; upper BB?", "No spike rejection"),
                    fc_filter("HTF: trigger close &lt; current 5-min open?", "HTF not aligned"),
                    fc_filter("Natural R:R ≥ 1.25?", "R:R too low"),
                    fc_filter("No signal taken yet today?", "🔁 First signal only"),
                    fc_entry("🟢 BUY ATM monthly PE (DEBIT)", "1 lot · no margin"),
                    fc_monitor("🔍 Monitor spot + PE LTP"),
                    fc_exit("🎯 Target — PE ≥ entry + 4× risk → EXIT"),
                    fc_exit("🛑 SL — spot ≥ trigger_high (or PE ≤ sl_opt) → EXIT"),
                    fc_exit("⏰ 15:15 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["BB_MEAN_REV"])
                _win      = "09:30–14:45"
                _in_win   = _entry_window_open(_win)
                _trend_ok = state.get("trend_ok", False) if state else False
                _dte_ok   = state.get("dte_ok", False) if state else False
                _fired    = state.get("signal_fired", False) if state else False
                _active   = state.get("active_trade") if state else None
                _bars     = state.get("bars_loaded", 0) if state else 0
                _phase    = (state.get("phase", "unknown") if state else "unknown").replace("_", " ").title()
                _slot_free = not _fired and not _active

                if _active:
                    _ready = ("📌", "IN POSITION — long PE · monitoring target / spot-SL / EOD", "#7b61ff")
                elif not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — signals only {_win} IST", "#94a3b8")
                elif not _trend_ok:
                    _ready = ("🔴", "BLOCKED — bull regime (prev close > 20-day SMA)", "#f87171")
                elif not _dte_ok:
                    _ready = ("🔴", "BLOCKED — monthly DTE inside 8–14 day dead band", "#f87171")
                elif _fired:
                    _ready = ("✅", "First signal already taken today — done scanning", "#00c875")
                else:
                    _ready = ("🔍", "SCANNING — watching for red candle rejected at 2σ upper band", "#60a5fa")

                render_decision_state(
                    state,
                    key="bb_mean_rev",
                    updates_note="Updates on each 1-min bar close",
                    metrics=[
                        ("BANKNIFTY", f"{state.get('bnf_ltp', 0):,.0f}" if state and state.get("bnf_ltp") else "—"),
                        ("PE LTP", f"₹{state.get('pe_ltp', 0):.2f}" if state and state.get("pe_ltp") else "—"),
                        ("Expiry", (state.get("expiry") if state else "") or "—"),
                        ("Phase", _phase),
                        ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("Bars", f"{_bars}"),
                    ],
                    filters=[
                        ("📉", "Trend gate — Bear/Sideways (prev close ≤ 20d SMA)", _trend_ok,
                         "ok" if _trend_ok else "bull regime"),
                        ("📅", "DTE gate — monthly expiry outside 8–14 days", _dte_ok,
                         "ok" if _dte_ok else "dead band"),
                        ("⏰", "Entry window 09:30–14:45 IST", _in_win, _win),
                        ("🔁", "First signal slot free today", _slot_free,
                         "free" if _slot_free else "used / in position"),
                    ],
                    readiness=_ready,
                    checklist_caption="Gates 1/2/5 shown live; trigger/HTF/R:R evaluate intrabar (see bot log).",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("bb_mean_reversion_candle_study/results_summary.md")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "bb_mean_reversion_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("bb_mean_reversion_bot")


def _bb_mean_reversion_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open PE leg."""
    records = _read_jsonl_tail(LOGS_DIR / "bb_mean_reversion_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _bb_mean_reversion_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📉 BB Mean Reversion Bot")
        st.markdown(
            '<div class="research-badge">'
            'Research: BB(20,2σ) on 1-min BANKNIFTY INDEX — red candle + high > upper BB → BUY ATM monthly PE  |  '
            'IS Sharpe +1.008  |  OOS Sharpe +2.425  |  MC 97.3%  |  10/10 stages PASS  |  '
            'Trend filter (Bear/Sideways only)  |  NatRR ≥ 1.25 gate  |  DTE exclusion 8–14  |  DEBIT trade'
            '</div>',
            unsafe_allow_html=True,
        )

        if not state:
            st.error(
                "🔌 Bot not running — state file absent. Start the bot to see live data. "
                "Check `live_trading/logs/bb_mean_reversion_state.json`."
            )
            return

        bnf_ltp      = state.get("bnf_ltp", 0)
        pe_ltp       = state.get("pe_ltp", 0)
        pe_symbol    = state.get("pe_symbol", "—")
        expiry       = state.get("expiry", "—")
        phase        = state.get("phase", "unknown")
        trend_ok     = state.get("trend_ok", False)
        dte_ok       = state.get("dte_ok", False)
        signal_fired = state.get("signal_fired", False)
        paper_mode   = state.get("paper_mode", True)
        n_lots       = state.get("n_lots", 1)
        lot_size     = state.get("lot_size", 30)
        bars_loaded  = state.get("bars_loaded", 0)
        bb           = state.get("bb", {})
        htf_open     = state.get("htf_open", 0)
        active       = state.get("active_trade")
        entry_win    = "09:30–14:45"

        with st.expander("📖 Strategy & Gate Details"):
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("**5-Gate Signal Check**")
                st.markdown(
                    '<div class="condition-row">'
                    '1️⃣ <b>Trend</b>: prev-day close ≤ 20-day SMA (Bear/Sideways)<br>'
                    '2️⃣ <b>Trigger</b>: 1-min bar RED AND high > upper BB(20,2σ)<br>'
                    '3️⃣ <b>HTF</b>: trigger_close < current 5-min candle open<br>'
                    '4️⃣ <b>Nat R:R</b>: (trigger_close−SMA) / (trigger_high−trigger_close) ≥ 1.25<br>'
                    '5️⃣ <b>DTE</b>: monthly expiry NOT in 8–14 day band'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with c2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 <b>SL (primary)</b>: BANKNIFTY spot ≥ trigger_high (index tick-level)<br>'
                    '🛑 <b>SL (secondary)</b>: PE LTP ≤ sl_opt (belt-and-suspenders)<br>'
                    '🎯 <b>Target</b>: PE LTP ≥ entry + 4× risk_opt<br>'
                    '⏰ <b>EOD</b>: 15:15 IST unconditional close<br>'
                    '📦 <b>Position</b>: BUY PE (DEBIT, no margin) | 1 lot (30 units)'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Row 1: key metrics ─────────────────────────────────────────────────
        _win_open = _entry_window_open(entry_win)
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("BANKNIFTY", f"{bnf_ltp:,.0f}" if bnf_ltp else "—")
        c2.metric("PE LTP", f"₹{pe_ltp:.2f}" if pe_ltp else "—")
        c3.metric("Expiry", expiry if expiry != "—" else "—")
        c4.metric("Phase", phase.replace("_", " ").title())
        c5.metric("Window", entry_win,
                  delta="🟢 OPEN" if _win_open else "🔴 CLOSED",
                  delta_color="off")

        # ── Gate status row ────────────────────────────────────────────────────
        g1, g2, g3 = st.columns(3)
        with g1:
            if not trend_ok:
                st.markdown(
                    '<div class="signal-banner-off">⛔ Gate 1 (Trend): Bull day — bot INACTIVE</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(
                    '<div class="signal-banner-wait">✅ Gate 1 (Trend): Bear/Sideways — entries enabled</div>',
                    unsafe_allow_html=True,
                )
        with g2:
            if not dte_ok:
                st.markdown(
                    '<div class="signal-banner-off">⛔ Gate 5 (DTE): 8–14 day band — entries disabled</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(
                    '<div class="signal-banner-wait">✅ Gate 5 (DTE): DTE outside exclusion band</div>',
                    unsafe_allow_html=True,
                )
        with g3:
            mode_label = "PAPER" if paper_mode else "⚠️ LIVE"
            st.markdown(
                f'<div class="signal-banner-wait">'
                f'Mode: {mode_label} | {n_lots} lot × {lot_size} units | Bars: {bars_loaded}'
                f'</div>',
                unsafe_allow_html=True,
            )

        # ── BB Snapshot ────────────────────────────────────────────────────────
        if bb:
            st.markdown("---")
            st.markdown("**BB(20, 2σ) Index Snapshot — 1-min BANKNIFTY bars**")
            b1, b2, b3, b4, b5 = st.columns(5)
            b1.metric("Close", f"{bb.get('close', 0):.0f}")
            b2.metric("Open", f"{bb.get('open', 0):.0f}")
            b3.metric("High", f"{bb.get('high', 0):.0f}")
            b4.metric("SMA (mid)", f"{bb.get('sma', 0):.0f}")
            b5.metric(
                "Upper BB", f"{bb.get('upper', 0):.0f}",
                delta=f"{bb.get('close',0) - bb.get('upper',0):+.0f}",
                delta_color="inverse" if bb.get('close', 0) > bb.get('upper', 0) else "normal",
            )
            prog, zone = _bb_progress(bb.get('close', 0), bb.get('lower', 0), bb.get('upper', 0))
            st.caption(f"HTF 5-min open: {htf_open:.0f}  |  {zone}")
            st.progress(prog)

            is_red         = bb.get('close', 1) < bb.get('open', 0)
            above_upper    = bb.get('close', 0) > bb.get('upper', float('inf'))
            trigger_active = is_red and above_upper and trend_ok and dte_ok and _win_open
            if trigger_active:
                risk_index = bb.get('high', 0) - bb.get('close', 0)
                dist_sma   = bb.get('close', 0) - bb.get('sma', 0)
                nat_rr     = (dist_sma / risk_index) if risk_index > 0 else 0
                rr_ok      = nat_rr >= 1.25
                htf_ok     = bb.get('close', 0) < htf_open if htf_open > 0 else False
                st.markdown(
                    '<div class="signal-banner-wait">'
                    f'🔔 TRIGGER ACTIVE — Red candle + high > upper BB  |  '
                    f'HTF: {"✅" if htf_ok else "❌"} ({bb.get("close",0):.0f} vs 5-min {htf_open:.0f})  |  '
                    f'NatRR: {"✅" if rr_ok else "❌"} {nat_rr:.2f} (need ≥ 1.25)'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Active trade / position banner ─────────────────────────────────────
        st.markdown("---")
        if active:
            entry_opt      = float(active.get("entry_opt", 0))
            sl_opt         = float(active.get("sl_opt", 0))
            tp_opt         = float(active.get("tp_opt", 0))
            sl_index       = float(active.get("sl_index", 0))
            risk_opt       = float(active.get("risk_opt", 0))
            nat_rr_v       = float(active.get("nat_rr", 0))
            qty            = int(active.get("qty", 0))
            order_id       = active.get("order_id", "")
            entry_time_raw = active.get("entry_time", "")
            sym            = active.get("symbol", "")
            ltp            = pe_ltp if pe_ltp > 0 else entry_opt

            st.caption(f"Index SL: {sl_index:.0f}  |  NatRR at entry: {nat_rr_v:.2f}  |  Risk: {risk_opt:.2f} pts")
            _render_active_position_lifecycle(
                symbol=sym,
                order_id=order_id,
                entry_price=entry_opt,
                sl_price=sl_opt,
                target_price=tp_opt,
                qty=qty,
                entry_time=entry_time_raw,
                ltp=ltp,
                eod_exit_time="15:14",
                decision_trail=_bb_mean_reversion_entry_decision_trail(entry_time_raw),
                direction="long",
            )

        elif not trend_ok:
            st.markdown(
                '<div class="signal-banner-off">'
                '⛔ Inactive today — BANKNIFTY is in a Bull trend (Gate 1)'
                '</div>',
                unsafe_allow_html=True,
            )
        elif not dte_ok:
            st.markdown(
                '<div class="signal-banner-off">'
                '⛔ Inactive today — Monthly expiry in 8–14 DTE exclusion band (Gate 5)'
                '</div>',
                unsafe_allow_html=True,
            )
        elif signal_fired:
            st.markdown(
                '<div class="signal-banner-wait">'
                '🟡 Signal taken today — one trade per session (monitoring only)'
                '</div>',
                unsafe_allow_html=True,
            )
            _render_today_trades_detail(_load_today_trades("bb_mean_reversion_bot"))
        elif not _win_open:
            st.markdown(
                '<div class="signal-banner-off">'
                f'⏸ Entry window closed ({entry_win} IST) — monitoring paused'
                '</div>',
                unsafe_allow_html=True,
            )
        else:
            st.markdown(
                '<div class="signal-banner-off">'
                f'⚪ Monitoring — no signal yet | ATM PE: {pe_symbol}'
                '</div>',
                unsafe_allow_html=True,
            )




# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 10 — HA OPTIONS BOT — RETIRED 2026-07-10
#  Dead code — call site removed. Kept for archive reference only.
# ══════════════════════════════════════════════════════════════════════════════

def render_ha_options_panel(ltps: dict):  # RETIRED — do not call
    state = _load(STATE_FILES["HA_OPTIONS"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _ha_options_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "HA Options Bot — Execution Logic (NIFTY · BANKNIFTY · SENSEX)",
                "Sell the ATM option on a Heiken-Ashi candle flip; HA candles reset fresh each day.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📊 Compute Heiken-Ashi candles (reset daily)",
                              "NIFTY 5m · BANKNIFTY 15m · SENSEX 5m"),
                    fc_filter("Time in 09:30–14:30 IST?", "⏰ Outside window"),
                    fc_filter("Stage-8 vol filter pass? (prior-day range ≥ thr)", "📉 Too quiet"),
                    fc_filter("Instrument not yet traded today?", "🔁 One trade / instrument"),
                    fc_check("HA candle flips this bar?"),
                    fc_split(
                        "BULLISH HA flip",
                        fc_node_exit("📉 SELL ATM CE", "MIS · 1 lot"),
                        "BEARISH HA flip",
                        fc_node_entry("📉 SELL ATM PE", "MIS · 1 lot"),
                    ),
                    fc_monitor("🔍 Monitor HA direction + swing stop"),
                    fc_exit("🔄 HA reversal against position → EXIT"),
                    fc_exit("📌 Swing stop — 5-bar protective index level → EXIT"),
                    fc_exit("⏰ 15:20 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["HA_OPTIONS"])
                _insts   = state.get("instruments", {}) if state else {}
                _win     = state.get("entry_window", "09:30–14:30") if state else "09:30–14:30"
                _in_win  = _entry_window_open(_win)
                _vix     = state.get("vix_ltp", 0) if state else 0
                _any_act = any(i.get("active_trade") for i in _insts.values())

                def _ha_label(sig):
                    return "📈 Bull" if sig == 1 else ("📉 Bear" if sig == -1 else "⚪ Neut")

                _inst_metrics = []
                _inst_filters = []
                for _sym, _emoji in (("NIFTY", "🟦"), ("BANKNIFTY", "🟧"), ("SENSEX", "🟥")):
                    _d = _insts.get(_sym, {})
                    _ltp = _d.get("ltp", 0)
                    _sig = _d.get("ha_signal", 0)
                    _done = _d.get("trade_done_today", False)
                    _vol = _d.get("vol_filter_pass", True)
                    _act = bool(_d.get("active_trade"))
                    _ready_scan = _vol and not _done and not _act
                    _inst_metrics.append(
                        (_sym, f"{_ltp:,.1f}" if _ltp else "—",
                         f"{_ha_label(_sig)} · {_d.get('tf','?')}m", "off")
                    )
                    _note = ("in position" if _act else
                             ("traded today" if _done else
                              ("vol filter fail" if not _vol else f"scanning · HA {_ha_label(_sig)}")))
                    _inst_filters.append((_emoji, f"{_sym} ready to scan", _ready_scan, _note))

                if _any_act:
                    _ready = ("📌", "IN POSITION — monitoring HA reversal / swing stop / EOD", "#7b61ff")
                elif not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — signals only {_win} IST", "#94a3b8")
                else:
                    _ready = ("🔍", "SCANNING — awaiting Heiken-Ashi flip on a ready instrument", "#60a5fa")

                render_decision_state(
                    state,
                    key="ha_options",
                    updates_note="Updates on each instrument's HA bar close",
                    metrics=[("VIX", f"{_vix:.2f}" if _vix else "—"),
                             ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off")]
                            + _inst_metrics,
                    filters=[("⏰", "Entry window 09:30–14:30 IST", _in_win, _win)] + _inst_filters,
                    readiness=_ready,
                    checklist_title="🔍 Per-Instrument Readiness",
                    checklist_caption="Each instrument trades once/day; the HA flip itself fires on the bar close.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("ha_options_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("ha_options_bot")


def _ha_options_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🕯 HA Options Bot")

        if not state:
            st.error("Bot not running — state file absent.")
            return

        vix_ltp         = state.get("vix_ltp", 0)
        entry_win       = state.get("entry_window", "09:30–14:30")
        in_window       = _entry_window_open(entry_win)
        instruments     = state.get("instruments", {})
        stage11_start   = state.get("stage_11_start", "—")
        vol_thresh_pct  = state.get("vol_threshold_pct", 0.83)

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: HA candle flip (per-day reset) → sell ATM CE/PE  |  '
                'OOS combined Sharpe +12.37  |  ALL 10/10 stages PASS  |  '
                'Entry 09:30–14:30 IST  |  Exit: HA reversal OR swing SL (5-bar lookback)  |  '
                f'Stage 8 vol filter: NIFTY prior-day range ≥ {vol_thresh_pct:.2f}%  |  '
                f'Stage 11 Run 2: reset {stage11_start}'
                '</div>',
                unsafe_allow_html=True,
            )
            
            hc1, hc2 = st.columns(2)
            with hc1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    f'<div class="condition-row">'
                    f'Entry window open ({entry_win} IST)<br>'
                    f'&bull; NIFTY: HA flip (5m) &nbsp;&bull; BANKNIFTY: HA flip (15m) &nbsp;&bull; SENSEX: HA flip (5m)<br>'
                    f'Bullish flip &rarr; Sell CE &nbsp;|&nbsp; Bearish flip &rarr; Sell PE'
                    f'</div>',
                    unsafe_allow_html=True,
                )
            with hc2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 <b>HA Reversal</b>: exit if HA direction flips against position<br>'
                    '📌 <b>Swing Stop</b>: 5-bar protective stop on index level<br>'
                    '⏰ <b>EOD exit</b>: 15:20 IST close<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Row 1: VIX + per-instrument LTPs + Window ─────────────────────────
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("VIX", f"{vix_ltp:.2f}" if vix_ltp else "—")

        for col, sym in zip([c2, c3, c4], ["NIFTY", "BANKNIFTY", "SENSEX"]):
            inst_d = instruments.get(sym, {})
            ltp_v  = inst_d.get("ltp", 0)
            tf     = inst_d.get("tf", "?")
            expiry = inst_d.get("expiry") or "—"
            ha_sig = inst_d.get("ha_signal", 0)
            ha_label = "📈 Bull" if ha_sig == 1 else ("📉 Bear" if ha_sig == -1 else "⚪ Neut")
            col.metric(
                f"{sym}",
                f"{ltp_v:,.2f}" if ltp_v else "—",
                delta=f"{ha_label} | {tf}m | exp {expiry}",
                delta_color="off",
            )

        c5.metric("Window", entry_win,
                  delta="🟢 OPEN" if in_window else "🔴 CLOSED",
                  delta_color="off",
                  help="IST — signals only accepted inside this window")

        st.markdown("---")
        # Render active positions for HA Options (logic remains same but more compact)
        for sym_key, inst_dict in instruments.items():
            active = inst_dict.get("active_trade")
            if active:
                sym       = active.get("symbol", "")
                side      = active.get("side", "")
                entry_p   = float(active.get("entry_prem", 0))
                sl_p      = float(active.get("sl_prem", 0))
                qty       = int(active.get("qty", 0))
                since     = active.get("entry_time", "")[:19].replace("T", " ")
                ltp       = ltps.get(sym, entry_p)
                pnl       = (entry_p - ltp) * qty
                
                t1, t2, t3, t4, t5 = st.columns(5)
                t1.metric(f"Active {sym_key}", sym)
                t2.metric("Entry", f"{entry_p:.2f}")
                t3.metric("SL", f"{sl_p:.2f}")
                t4.metric("LTP", f"{ltp:.2f}", delta=f"{ltp-entry_p:+.2f}")
                t5.metric("PnL", f"₹{pnl:,.0f}", delta_color="normal" if pnl>0 else "inverse")

        st.markdown("---")

        # ── Per-instrument panels ──────────────────────────────────────────────
        inst_cols = st.columns(3)

        for col, sym in zip(inst_cols, ["NIFTY", "BANKNIFTY", "SENSEX"]):
            inst_d = instruments.get(sym, {})
            if not inst_d:
                col.info(f"**{sym}** — not initialised")
                continue

            tf           = inst_d.get("tf", "?")
            bars         = inst_d.get("bars_loaded", 0)
            ha_sig       = inst_d.get("ha_signal", 0)
            expiry       = inst_d.get("expiry") or "—"
            is_exp_day   = inst_d.get("is_expiry_day", False)
            lot_size     = inst_d.get("lot_size", "—")
            trade_done   = inst_d.get("trade_done_today", False)
            active       = inst_d.get("active_trade")
            vol_pass     = inst_d.get("vol_filter_pass", True)

            with col:
                st.markdown(f"**{sym} — {tf}-min HA**")

                ha_arrow = "📈 Bullish" if ha_sig == 1 else ("📉 Bearish" if ha_sig == -1 else "⚪ Neutral")
                m1, m2, m3 = col.columns(3)
                m1.metric("HA Dir", ha_arrow.split()[1] if ha_sig != 0 else "—")
                m2.metric("Bars", bars)
                m3.metric("Expiry", expiry)

                if is_exp_day:
                    st.markdown(
                        '<div class="signal-banner-wait">'
                        f'⚠️ {sym} EXPIRY DAY — caution: shorter theta, faster moves'
                        '</div>',
                        unsafe_allow_html=True,
                    )

                if not vol_pass:
                    st.markdown(
                        '<div class="signal-banner-off">'
                        f'⛔ VOL FILTER BLOCKED — low-vol day (NIFTY prior-day range &lt; {vol_thresh_pct:.2f}%), no entries for {sym}'
                        '</div>',
                        unsafe_allow_html=True,
                    )

                if active:
                    sym_opt  = active.get("symbol", "")
                    side     = active.get("side", "?")
                    entry_p  = float(active.get("entry_prem", 0))
                    sl_idx   = float(active.get("sl_index", 0))
                    qty      = int(active.get("qty", 0))
                    since    = active.get("entry_time", "")[:16].replace("T", " ")
                    ltp_opt  = ltps.get(sym_opt, entry_p)
                    pnl      = (entry_p - ltp_opt) * qty

                    st.markdown(
                        '<div class="signal-banner-on">'
                        f'🟢 ACTIVE — SELL {side} {sym_opt}'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                    a1, a2 = st.columns(2)
                    a1.metric("Entry ₹", f"{entry_p:.2f}")
                    a2.metric("LTP ₹", f"{ltp_opt:.2f}", delta=f"{ltp_opt - entry_p:+.2f}")
                    b1, b2 = st.columns(2)
                    b1.metric("SL Index", f"{sl_idx:.0f}", help="Index level; SL fires on tick cross")
                    pnl_dir = "normal" if pnl > 0 else "inverse"
                    b2.metric(
                        "MTM",
                        f"{'+'if pnl>0 else ''}₹{pnl:,.0f}",
                        delta_color=pnl_dir,
                        help=f"Qty: {qty} | Entered: {since}",
                    )
                    st.caption(f"Exit: HA reversal or SL  |  1 lot ({lot_size} units)")

                elif trade_done:
                    st.markdown(
                        '<div class="signal-banner-wait">'
                        f'🟡 TRADE DONE TODAY — waiting for next session'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                    _render_today_trades_detail(
                        [t for t in _load_today_trades("ha_options_bot")
                         if (t.get("symbol") or "").upper().startswith(sym.upper())]
                    )
                elif not in_window:
                    st.markdown(
                        '<div class="signal-banner-off">'
                        f'⏸ Entry window CLOSED ({entry_win} IST)'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                elif ha_sig == 0:
                    st.markdown(
                        '<div class="signal-banner-off">'
                        '⚪ Warming up — no HA signal yet'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                else:
                    ha_label_full = "BULLISH → watching for PE sell" if ha_sig == 1 else "BEARISH → watching for CE sell"
                    st.markdown(
                        '<div class="signal-banner-off">'
                        f'⚪ HA {ha_label_full} | awaiting next HA flip for entry'
                        '</div>',
                        unsafe_allow_html=True,
                    )

        # ── Conditions summary ─────────────────────────────────────────────────
        st.markdown("---")
        ch1, ch2 = st.columns(2)

        all_vol_pass = all(
            instruments.get(s, {}).get("vol_filter_pass", True)
            for s in ["NIFTY", "BANKNIFTY", "SENSEX"]
        )

        with ch1:
            st.markdown("**Entry Conditions (per instrument)**")
            st.markdown(
                '<div class="condition-row">'
                '✅ HA candle flips direction (daily restart — each day independent)<br>'
                f'{_tick(in_window)} Entry window open ({entry_win} IST)<br>'
                f'{_tick(all_vol_pass)} Stage 8 vol filter: NIFTY prior-day range ≥ {vol_thresh_pct:.2f}% (SENSEX blocked on low-vol days)<br>'
                '✅ ATM premium ≥ ₹15 at entry<br>'
                '✅ SL risk ≥ 20 index points (swing high/low of previous 5 bars)<br>'
                '✅ No trade already taken today for that instrument (one trade per day)'
                '</div>',
                unsafe_allow_html=True,
            )

        with ch2:
            st.markdown("**Exit Rules**")
            st.markdown(
                '<div class="condition-row">'
                '🔄 <b>HA reversal</b>: index bar closes in opposite HA direction → BUY to close<br>'
                '🛑 <b>Swing SL</b>: index tick crosses swing HA high/low → BUY to close<br>'
                '⏰ <b>EOD exit</b>: 15:20 IST unconditional close<br>'
                '📦 <b>Sizing</b>: 1 lot flat per instrument (NIFTY 75 / BANKNIFTY 35 / SENSEX 20)<br>'
                '📊 <b>Instruments</b>: NIFTY 5min + BANKNIFTY 15min + SENSEX 5min  (max 3 concurrent)'
                '</div>',
                unsafe_allow_html=True,
            )



# ══════════════════════════════════════════════════════════════════════════════
#  SECTION — EQUITY OBI BOT — RETIRED 2026-06-19
#  Dead code — call site removed. Kept for archive reference only.
# ══════════════════════════════════════════════════════════════════════════════

def render_equity_obi_panel(ltps: dict):  # RETIRED — do not call
    state = _load(STATE_FILES["EQUITY_OBI"])

    with st.container(border=True):
        st.subheader("🔬 Equity OBI Bot  *(15-session forward experiment)*")

        with st.expander("📖 Strategy & Experiment Details"):
            st.markdown(
                '<div class="research-badge">'
                'Symbols: RELIANCE + HDFCBANK (NSE MIS equity, long AND short)<br>'
                'LONG: rolling w_OBI &gt; +20 (3 ticks) + VWMP &lt; LTP + close &gt; EMA(20) → BUY<br>'
                'SHORT: rolling w_OBI &lt; -20 (3 ticks) + VWMP &gt; LTP + close &lt; EMA(20) → SELL<br>'
                'Capital: ₹1L/trade | SL: 0.4% | Target: 0.6% | EOD: 15:20 IST<br>'
                'Dual logs: trades.csv (OBI-approved) vs ghosts.csv (OBI-blocked counterfactual)'
                '</div>',
                unsafe_allow_html=True,
            )

        if not state:
            st.warning("Bot not running — state file absent. "
                       "Check `live_trading/equity_obi/logs/equity_obi_state.json`.")
            return

        session_active = state.get("session_active", False)
        paper_mode     = state.get("paper_mode", True)
        obi_ticks      = state.get("obi_ticks", 0)
        timestamp      = state.get("timestamp", "—")

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Session", "🟢 Active" if session_active else "🔴 Inactive")
        col2.metric("Mode", "📝 Paper" if paper_mode else "🔴 LIVE")
        col3.metric("OBI Ticks", f"{obi_ticks:,}")

        # ── Load Trades for Summary ───────────────────────────────────────────
        trades_df = pd.DataFrame()
        realized_pnl = 0.0
        trades_csv = EQUITY_OBI_LOGS_DIR / "trades.csv"
        if trades_csv.exists():
            try:
                trades_df = pd.read_csv(trades_csv)
                today = datetime.now().strftime("%Y-%m-%d")
                trades_df = trades_df[trades_df["date"] == today]
                if not trades_df.empty:
                    realized_pnl = trades_df["pnl_gross"].sum()
            except Exception as e:
                logger.exception("Error loading trades.csv")
                st.error(f"Error loading trades.csv: {e}")

        col4.metric("Today's Realized PnL", f"₹{realized_pnl:+,.2f}")
        st.caption(f"State updated: {timestamp}")

        symbols_state = state.get("symbols", {})

        # ── Table 1: Active Positions ─────────────────────────────────────────
        st.markdown("### 📥 Active Positions")
        active_rows = []
        for sym, sym_data in symbols_state.items():
            # The bot now stores positions in a list
            positions = sym_data.get("positions", [])
            for pos in positions:
                # Fuzzy LTP lookup: try base, NSE equity, and NSE index
                ltp_now = ltps.get(sym)
                if ltp_now is None:
                    ltp_now = ltps.get(f"NSE:{sym}-EQ")
                if ltp_now is None:
                    ltp_now = ltps.get(f"NSE:{sym}-INDEX")
                
                ltp_now = ltp_now or 0.0
                pnl = 0.0
                if ltp_now > 0:
                    entry = pos.get("entry_price", 0)
                    shares = pos.get("shares", 0)
                    direction = pos.get("direction", "LONG")
                    pnl = (ltp_now - entry) * shares if direction == "LONG" else (entry - ltp_now) * shares

                active_rows.append({
                    "Symbol": sym,
                    "Dir": "🟢 LONG" if pos.get("direction") == "LONG" else "🔴 SHORT",
                    "Qty": pos.get("shares"),
                    "Entry Time": pos.get("signal_time"),
                    "Entry Price": f"₹{pos.get('entry_price', 0):.2f}",
                    "SL": f"₹{pos.get('sl_price', 0):.2f}",
                    "Target": f"₹{pos.get('target_price', 0):.2f}",
                    "LTP": f"₹{ltp_now:.2f}",
                    "Unrealized PnL": pnl
                })

        if active_rows:
            adf = pd.DataFrame(active_rows)
            st.dataframe(
                adf.style.format({"Unrealized PnL": "₹{:+,.2f}"})
                .map(lambda x: "color: #00ff00" if x > 0 else ("color: #ff4b4b" if x < 0 else ""), subset=["Unrealized PnL"]),
                hide_index=True,
                width="stretch"
            )
        else:
            st.info("No active positions.")

        # ── Table 2: Closed Trades ────────────────────────────────────────────
        st.markdown("### 🏁 Today's Closed Trades")
        if not trades_df.empty:
            display_cols = ["signal_time", "symbol", "direction", "entry_price", "exit_price", "exit_reason", "pnl_gross"]
            tdf = trades_df[display_cols].copy()
            tdf.columns = ["Time", "Symbol", "Dir", "Entry", "Exit", "Reason", "PnL"]
            tdf["Dir"] = tdf["Dir"].apply(lambda x: "🟢 LONG" if x == "LONG" else "🔴 SHORT")
            
            st.dataframe(
                tdf.style.format({"Entry": "₹{:.2f}", "Exit": "₹{:.2f}", "PnL": "₹{:+,.2f}"})
                .map(lambda x: "color: #00ff00" if x > 0 else ("color: #ff4b4b" if x < 0 else ""), subset=["PnL"]),
                hide_index=True,
                width="stretch"
            )
        else:
            st.info("No trades closed yet today.")

        # ── Table 3: Ghost Tracking ───────────────────────────────────────────
        st.markdown("### 👻 Ghost Tracking (OBI-Blocked)")
        ghost_rows = []
        for sym, sym_data in symbols_state.items():
            ghost = sym_data.get("ghost")
            if ghost:
                # Fuzzy LTP lookup: try base, NSE equity, and NSE index
                ltp_now = ltps.get(sym)
                if ltp_now is None:
                    ltp_now = ltps.get(f"NSE:{sym}-EQ")
                if ltp_now is None:
                    ltp_now = ltps.get(f"NSE:{sym}-INDEX")
                
                ltp_now = ltp_now or 0.0
                pnl = 0.0
                if ltp_now > 0:
                    entry = ghost.get("entry_price", 0)
                    shares = ghost.get("shares", 0)
                    direction = ghost.get("direction", "LONG")
                    pnl = (ltp_now - entry) * shares if direction == "LONG" else (entry - ltp_now) * shares

                ghost_rows.append({
                    "Symbol": sym,
                    "Dir": "👻🟢 LONG" if ghost.get("direction") == "LONG" else "👻🔴 SHORT",
                    "Entry Time": ghost.get("signal_time"),
                    "Entry Price": f"₹{ghost.get('entry_price', 0):.2f}",
                    "SL": f"₹{ghost.get('sl_price', 0):.2f}",
                    "Target": f"₹{ghost.get('target_price', 0):.2f}",
                    "LTP": f"₹{ltp_now:.2f}",
                    "Ghost PnL": pnl
                })
        
        if ghost_rows:
            gdf = pd.DataFrame(ghost_rows)
            st.dataframe(
                gdf.style.format({"Ghost PnL": "₹{:+,.2f}"})
                .map(lambda x: "color: #aaaaaa"), # Ghosts stay greyed out style-wise
                hide_index=True,
                width="stretch"
            )
        else:
            st.caption("No ghost tracking active.")


# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 10 — NTS + OBI GATE BOT
# ══════════════════════════════════════════════════════════════════════════════

def render_nts_obi_panel(ltps: dict):
    state = _load(STATE_FILES["NTS_OBI"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _nts_obi_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NTS + OBI Gate Bot — Execution Logic (SHORT-ONLY experiment)",
                "On a bearish NTS signal, gate the sell-CE entry by the ATM CE order-book imbalance.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📚 1-min NIFTY: warm EMA/ADX/RSI/MACD",
                              "+ subscribe ATM CE depth-50 over WebSocket"),
                    fc_filter("VIX ≤ threshold at 09:40?", "🌡️ Day skipped"),
                    fc_filter("Time inside entry window?", "⏰ Outside window"),
                    fc_filter("NTS bearish signal (5 conditions)?", "No signal"),
                    fc_filter("OBI warmup complete (≥ 50 ticks)?", "⏳ OBI warming"),
                    fc_check("Weighted OBI of ATM CE < 0?",
                             "net sellers on the CE we want to short"),
                    fc_split(
                        "OBI ≥ 0 (bid pressure)",
                        '<div class="fc-node fc-block">👻 Ghost-track (counterfactual)</div>',
                        "OBI < 0 (net sellers)",
                        fc_node_entry("📉 SELL ATM CE (paper)", "MIS · SL 2× entry"),
                    ),
                    fc_monitor("🔍 Monitor CE premium — SL 2× entry"),
                    fc_exit("⏰ 15:20 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["NTS_OBI"])
                _win      = state.get("entry_window", "10:00–13:00") if state else "10:00–13:00"
                _in_win   = _entry_window_open(_win)
                _vix_ok   = state.get("vix_ok", True) if state else True
                _obi      = state.get("obi_current") if state else None
                _obi_thr  = state.get("obi_threshold", 0.0) if state else 0.0
                _obi_ticks = state.get("obi_ticks_today", 0) if state else 0
                _warm_ok  = _obi_ticks >= 50
                _gate_open = (_obi is not None) and (_obi < _obi_thr)
                _taken    = state.get("trade_taken_today", False) if state else False
                _active   = state.get("active_trade") if state else None
                _ghost    = state.get("ghost_trade") if state else None
                _sigs     = state.get("signals_today", 0) if state else 0
                _blocked  = state.get("signals_blocked", 0) if state else 0

                if _active:
                    _ready = ("📌", "IN POSITION — short ATM CE (OBI gate opened) · monitoring SL / EOD", "#7b61ff")
                elif _ghost:
                    _ready = ("👻", "GHOST-TRACKING — signal fired but OBI gate blocked the real entry", "#a78bfa")
                elif not _vix_ok:
                    _ready = ("🔴", "DAY SKIPPED — VIX above threshold at 09:40", "#f87171")
                elif not _in_win:
                    _ready = ("⏸", f"OUT OF WINDOW — signals only {_win} IST", "#94a3b8")
                elif not _warm_ok:
                    _ready = ("⏳", f"OBI WARMING — {_obi_ticks}/50 depth ticks received", "#fbbf24")
                else:
                    _ready = ("🔍", "SCANNING — waiting for bearish NTS signal, then OBI gate", "#60a5fa")

                render_decision_state(
                    state,
                    key="nts_obi",
                    updates_note="Updates on each 1-min bar / depth tick",
                    metrics=[
                        ("NIFTY spot", f"{state.get('nifty_spot', 0):,.1f}" if state and state.get("nifty_spot") else "—"),
                        ("ATM CE", (state.get("atm_symbol") if state else "") or "—"),
                        ("OBI now", f"{_obi:+.3f}" if _obi is not None else "—",
                         "gate open" if _gate_open else "gate shut", "off"),
                        ("OBI ticks", f"{_obi_ticks}", "✅ warm" if _warm_ok else "⏳ warming", "off"),
                        ("Signals today", f"{_sigs}", f"{_blocked} blocked", "off"),
                        ("Window", _win, "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                    ],
                    filters=[
                        ("🌡️", "VIX filter OK (≤ threshold at 09:40)", _vix_ok, "ok" if _vix_ok else "skipped"),
                        ("⏰", "Entry window open", _in_win, _win),
                        ("📊", "OBI warmup complete (≥ 50 ticks)", _warm_ok, f"{_obi_ticks} ticks"),
                        ("✅", "OBI gate open (OBI < threshold)", _gate_open,
                         f"OBI {_obi:+.3f} vs {_obi_thr:+.1f}" if _obi is not None else "no OBI yet"),
                        ("🔁", "No trade taken today", not _taken, "free" if not _taken else "done"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            st.info("No dedicated research study for NTS + OBI Gate — this is a live experiment combining two existing signals.")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nts_+_obi_gate_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("NTS_OBI")


def _nts_obi_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🔬 NTS + OBI Gate Bot  *(15-session forward experiment)*")

        with st.expander("📖 Strategy & Experiment Details"):
            st.markdown(
                '<div class="research-badge">'
                'Base: NTS champion (ADX>25, RSI<50, ADX-D 7b, SL 2×, SHORT-ONLY) — OOS Sharpe +1.735, WR 66%, MC 99.2%<br>'
                'OBI Gate: weighted depth-50 imbalance of ATM CE &lt; 0 → TRADE | ≥ 0 → ghost-track (counterfactual)<br>'
                'Cannot backtest (no historical L2 data). Two parallel CSV streams compared after 15 sessions.'
                '</div>',
                unsafe_allow_html=True,
            )
            dc1, dc2 = st.columns(2)
            with dc1:
                st.markdown("**NTS Signal (5 conditions)**")
                st.markdown(
                    '<div class="condition-row">'
                    '1️⃣ Close &lt; EMA(20) — bearish trend<br>'
                    '2️⃣ ADX(14) &gt; 25 — strong momentum<br>'
                    '3️⃣ ADX accelerating (7-bar window)<br>'
                    '4️⃣ RSI(14) &lt; 50 — downward pressure<br>'
                    '5️⃣ MACD(5,13,3) line crosses below signal<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with dc2:
                st.markdown("**OBI Gate + Exit**")
                st.markdown(
                    '<div class="condition-row">'
                    '📊 Subscribe depth-50 for ATM CE via WebSocket<br>'
                    '✅ OBI &lt; 0 → net sellers on CE → TRADE<br>'
                    '🚫 OBI ≥ 0 → bid pressure → ghost-track only<br>'
                    '🛑 SL: premium rises to 2× entry<br>'
                    '⏰ EOD: 15:20 IST force-exit<br>'
                    '</div>',
                    unsafe_allow_html=True,
                )

            st.markdown("---")
            # ── Session parameters row (live from state where available) ─────
            _win  = (state or {}).get("entry_window", "10:00–13:00")
            _vix  = (state or {}).get("vix_threshold", 22.0)
            _thr  = (state or {}).get("obi_threshold", 0.0)
            _drift = 100   # ATM re-roll trigger (hardcoded in bot)
            _warm  = 50    # OBI warmup ticks (hardcoded in bot)
            pw1, pw2, pw3, pw4, pw5 = st.columns(5)
            pw1.metric("Entry Window", _win, help="IST — signals only checked inside this window")
            pw2.metric("VIX Filter", f"≤{_vix:.0f}", help="Day skipped if INDIAVIX > threshold at 09:40")
            pw3.metric("OBI Gate", f"< {_thr:+.1f}", help="Weighted OBI of ATM CE must be below this to enter")
            pw4.metric("ATM Re-roll", f"±{_drift} pts", help="ATM CE re-resolved when spot drifts this far from morning ATM")
            pw5.metric("OBI Warmup", f"{_warm} ticks", help="OBI gate inactive until this many depth ticks received")

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data. Check `nifty_trend_seller_obi/logs/nts_obi_state.json`.")
            return

        session_active = state.get("session_active", False)
        vix_ok         = state.get("vix_ok", True)
        atm_sym        = state.get("atm_symbol") or "—"
        atm_strike     = state.get("atm_strike") or "—"
        obi_now        = state.get("obi_current")
        obi_levels     = state.get("obi_n_levels", 0)
        obi_ticks      = state.get("obi_ticks_today", 0)
        obi_thresh     = state.get("obi_threshold", 0.0)
        sigs_today     = state.get("signals_today", 0)
        sigs_blocked   = state.get("signals_blocked", 0)
        sigs_taken     = sigs_today - sigs_blocked
        trade_taken    = state.get("trade_taken_today", False)
        nifty_spot     = state.get("nifty_spot", 0)
        window         = state.get("entry_window", "10:00–13:00")
        active         = state.get("active_trade")
        ghost          = state.get("ghost_trade")
        params         = state.get("params", {})

        # ── Row 1: session health ─────────────────────────────────────────────
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("Session", "🟢 ACTIVE" if session_active else "⚫ IDLE")
        c2.metric("NIFTY Spot", f"{nifty_spot:,.0f}" if nifty_spot else "—")
        c3.metric("ATM Strike", str(atm_strike))
        c4.metric(
            "VIX Filter",
            "✅ OK" if vix_ok else "❌ SKIP",
            delta="≤22" if vix_ok else ">22 — day skipped",
            delta_color="normal" if vix_ok else "inverse",
        )
        c5.metric("Window", window,
                  delta="🟢 OPEN" if _entry_window_open(window) else "🔴 CLOSED",
                  delta_color="off",
                  help="IST — signals only accepted inside this window")
        c6.metric("Trade Taken", "✅ Yes" if trade_taken else "⬜ No")

        # ── Row 2: OBI live readout ───────────────────────────────────────────
        st.markdown("---")
        o1, o2, o3, o4, o5 = st.columns(5)

        if obi_now is not None:
            obi_color = "green" if obi_now < 0 else "red"
            obi_label = "🟢 BEARISH (gate passes)" if obi_now < obi_thresh else "🔴 BULLISH (gate blocks)"
            o1.metric(
                "Live OBI (weighted)",
                f"{obi_now:+.1f}",
                delta=obi_label,
                delta_color="normal" if obi_now < 0 else "inverse",
                help="Negative = net selling pressure on CE → confirms short"
            )
        else:
            o1.metric("Live OBI", "Warming up…")

        o2.metric("OBI Threshold", f"{obi_thresh:+.1f}", help="OBI must be below this to trade")
        o3.metric("Depth Levels", f"{obi_levels}/50", help="50-level depth = maximum resolution")
        o4.metric("OBI Ticks Today", f"{obi_ticks:,}", help="WebSocket depth updates received")
        o5.metric("ATM CE Symbol", atm_sym[:22] if atm_sym != "—" else "—")

        # ── Row 2b: NTS Signal Conditions ─────────────────────────────────────
        st.markdown("---")
        st.markdown("**📊 NTS Signal Conditions**")

        # Get current indicator values from state
        indicators = state.get("indicators", {})

        # Compute pass/fail for each condition
        ind_close = indicators.get("close", 0)
        ind_ema = indicators.get("ema20", 0)
        ind_adx = indicators.get("adx", 0)
        ind_rsi = indicators.get("rsi", 0)
        ind_macd = indicators.get("macd", 0)
        ind_macds = indicators.get("macds", 0)

        # Conditions check (same logic as bot)
        cond_ema = ind_close < ind_ema if ind_close and ind_ema else None  # Close < EMA
        cond_adx = ind_adx > 25 if ind_adx else None  # ADX > 25
        cond_rsi = ind_rsi < 50 if ind_rsi else None  # RSI < 50
        # MACD cross - this is computed from prev bar, so we can't show current state easily
        # Just show values

        sc1, sc2, sc3, sc4, sc5 = st.columns(5)
        sc1.metric(
            "1️⃣ Close < EMA(20)",
            f"{ind_close:.0f} < {ind_ema:.0f}" if ind_close and ind_ema else "—",
            delta="✅ PASS" if cond_ema else "❌ FAIL" if cond_ema is not None else "—",
            delta_color="normal" if cond_ema else "inverse" if cond_ema is False else "off",
        )
        sc2.metric(
            "2️⃣ ADX > 25",
            f"{ind_adx:.1f}" if ind_adx else "—",
            delta="✅ PASS" if cond_adx else "❌ FAIL" if cond_adx is not None else "—",
            delta_color="normal" if cond_adx else "inverse" if cond_adx is False else "off",
        )
        sc3.metric(
            "3️⃣ RSI < 50",
            f"{ind_rsi:.1f}" if ind_rsi else "—",
            delta="✅ PASS" if cond_rsi else "❌ FAIL" if cond_rsi is not None else "—",
            delta_color="normal" if cond_rsi else "inverse" if cond_rsi is False else "off",
        )
        sc4.metric(
            "4️⃣ ADX Rising",
            f"{ind_adx:.1f}" if ind_adx else "—",
            help="Compare with 7 bars ago - check log for status",
        )
        sc5.metric(
            "5️⃣ MACD Cross",
            f"{ind_macd:.4f}/{ind_macds:.4f}" if ind_macd and ind_macds else "—",
            help="Check log for cross detection",
        )

        st.caption("ℹ️ Conditions 1-3 shown live. For ADX rising & MACD cross, check bot log `[SIG]` entries.")

        # ── Row 3: signal scorecard ───────────────────────────────────────────
        st.markdown("---")
        s1, s2, s3 = st.columns(3)
        s1.metric("Signals Today", sigs_today)
        s2.metric("OBI Approved", sigs_taken, help="Trades actually taken")
        s3.metric("OBI Blocked (ghosts)", sigs_blocked, help="Counterfactual stream — tracked to EOD")

        # ── Active trade ──────────────────────────────────────────────────────
        st.markdown("---")
        st.markdown("**Active Position (paper)**")

        if active:
            sym     = active.get("symbol", "—")
            entry   = active.get("entry_premium", 0)
            sl      = active.get("sl_price", 0)
            obi_ent = active.get("obi_at_signal")
            ltp     = ltps.get(sym, 0)
            qty     = active.get("qty", NIFTY_LOT_SIZE * active.get("lots", LOTS))

            if obi_ent is not None:
                st.caption(f"OBI at entry: {obi_ent:+.1f}")

            _render_active_position_lifecycle(
                symbol=sym,
                order_id="",
                entry_price=entry,
                sl_price=sl,
                target_price=None,
                qty=qty,
                entry_time=active.get("entry_time", ""),
                ltp=ltp or entry,
                eod_exit_time="15:14",
                decision_trail=None,
            )
        else:
            st.success("No open position.")

        # ── Ghost trade (counterfactual) ──────────────────────────────────────
        if ghost:
            st.markdown("---")
            st.markdown("**Ghost Trade (OBI blocked — counterfactual tracking)**")
            g1, g2, g3, g4 = st.columns(4)
            g_sym   = ghost.get("symbol", "—")
            g_entry = ghost.get("entry_premium", 0)
            g_sl    = ghost.get("sl_price", 0)
            g_ltp   = ltps.get(g_sym, 0)
            g_pnl   = (g_entry - g_ltp) * NIFTY_LOT_SIZE * ghost.get("lots", LOTS) if g_ltp else 0

            g1.metric("Ghost Symbol", g_sym[:22])
            g2.metric("Ghost Entry ₹", f"{g_entry:.2f}")
            g3.metric("Ghost SL ₹", f"{g_sl:.2f}")
            if g_ltp:
                color = "green" if g_pnl >= 0 else "red"
                sign  = "+" if g_pnl >= 0 else ""
                g4.metric("Ghost LTP ₹", f"{g_ltp:.2f}", delta=f"{g_ltp - g_entry:+.2f}")
                st.markdown(
                    f"*Ghost gross MTM: "
                    f"<span style='color:{color}'>{sign}₹{g_pnl:,.0f}</span> "
                    f"(this is what OBI blocked — positive = gate saved a winner, "
                    f"negative = gate correctly avoided a loser)*",
                    unsafe_allow_html=True,
                )

        _render_today_trades_detail(_load_today_trades("nts_obi_bot"))

# ══════════════════════════════════════════════════════════════════════════════
#  SECTION 11 — NIFTY MACD MAP BOT
# ══════════════════════════════════════════════════════════════════════════════

def _nifty_macd_map_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open leg."""
    records = _read_jsonl_tail(LOGS_DIR / "nifty_macd_map_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _nifty_macd_map_status(state: dict, now: datetime) -> tuple[bool, str, str, str]:
    """(in_window, icon, message, colour) for the MACD Map status banner.

    Judged from the IST clock: the bot's `indicators.in_window` only exists once
    a bar has been evaluated, so it reads False on a day the session never starts.
    """
    hhmm = now.strftime("%H:%M")
    in_window = now.weekday() < 5 and "09:30" <= hhmm <= "14:00"
    if state.get("active_pe") or state.get("active_ce"):
        return in_window, "📌", "IN POSITION", "#7b61ff"
    try:
        age = (now - datetime.fromisoformat(state.get("updated_at", ""))).total_seconds()
    except (ValueError, TypeError):
        age = float("inf")
    if age > 60:
        return in_window, "🔌", "BOT NOT UPDATING — state file is stale", "#ff4b4b"
    if now.weekday() < 5 and "09:16" <= hhmm <= "15:30" and not state.get("expiry"):
        return (in_window, "⏸", "NOT TRADING — no expiry with 2–7 DTE available (see Logs)",
                "#ffab00")
    if in_window:
        return in_window, "🟢", "IN WINDOW — scanning for signal", "#00c875"
    return in_window, "⏸", "OUT OF WINDOW (09:30–14:00 only)", "#94a3b8"


def render_nifty_macd_map_panel(ltps: dict):
    """
    Three-tab panel for the NIFTY MACD Map Bot:
      Tab 1 — Overview (position cards + key metrics)
      Tab 2 — Strategy Flowchart (rich colour SVG)
      Tab 3 — Live Decision State (indicator snapshot + filter checklist)
    """
    state = _load(STATE_FILES["NIFTY_MACD_MAP"])

    st.markdown("## 📊 Nifty MACD Map Bot")
    st.caption(
        "MACD(5,13,3) 15-min histogram zero-cross · dist ≥ 1.5σ · delay 1 bar · "
        "1 lot MIS · SL 2× · EOD 15:15 · ALL 10 stages pass"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                updated_at  = state.get("updated_at", "")
                expiry      = state.get("expiry") or "—"
                bars_loaded = state.get("bars_loaded", 0)
                hist_std    = state.get("hist_std", 0.0)
                indicators  = state.get("indicators", {})
                active_pe   = state.get("active_pe")
                active_ce   = state.get("active_ce")

                # Index LTP arrives already paise-converted from the WS layer
                # (broker/fyers/streaming/fyers_mapping.hsm_price_to_rupees).
                nifty_ltp  = indicators.get("nifty_ltp", 0)
                bar_time   = indicators.get("bar_time", "—")
                in_window  = indicators.get("in_window", False)
                dist_ratio = indicators.get("dist_ratio", 0.0)
                ml_cur     = indicators.get("ml_cur", 0.0)
                hist_cur   = indicators.get("hist_cur", 0.0)
                hist_prev  = indicators.get("hist_prev", 0.0)
                cross_up   = indicators.get("prev_cross_up", False)
                cross_dn   = indicators.get("prev_cross_dn", False)

                # Status banner
                in_window, banner_icon, banner_msg, banner_col = _nifty_macd_map_status(
                    state, datetime.now())

                updated_fmt = updated_at[:19].replace("T", " ")
                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated_fmt}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                # Top metrics row
                c1, c2, c3, c4, c5, c6 = st.columns(6)
                c1.metric("NIFTY", f"{nifty_ltp:,.1f}" if nifty_ltp else "—")
                c2.metric("Expiry", expiry)
                c3.metric("Bars Loaded", bars_loaded)
                c4.metric("Hist σ", f"{hist_std:,.0f}" if hist_std else "—")
                c5.metric("Last Bar", bar_time,
                          delta="✅ In Window" if in_window else "⏸ Out of Window",
                          delta_color="off")
                c6.metric("Window", "09:30–14:00 IST",
                          delta="🟢 OPEN" if in_window else "🔴 CLOSED",
                          delta_color="off",
                          help="Signals only accepted inside this window")

                st.markdown("---")

                # MACD indicator row
                mi1, mi2, mi3, mi4, mi5 = st.columns(5)
                mi1.metric("Histogram (cur)", f"{hist_cur:,.1f}" if hist_cur else "—",
                           delta=f"{hist_cur - hist_prev:+,.1f}" if hist_prev else None)
                mi2.metric("MACD Line", f"{ml_cur:,.1f}" if ml_cur else "—",
                           delta="Bullish" if ml_cur > 0 else ("Bearish" if ml_cur < 0 else "Flat"),
                           delta_color="off")
                mi3.metric("Dist Ratio (×σ)", f"{dist_ratio:.2f}×",
                           delta="✅ ≥ 1.5 threshold" if dist_ratio >= 1.5 else "❌ < threshold",
                           delta_color="off")
                mi4.metric("Prior Cross Up", "🟢 YES" if cross_up else "—",
                           help="Histogram crossed 0 upward on previous bar → next bar may SELL PE")
                mi5.metric("Prior Cross Dn", "🔴 YES" if cross_dn else "—",
                           help="Histogram crossed 0 downward on previous bar → next bar may SELL CE")

                st.markdown("---")

                # Active positions
                legs_with_position = [(k, v) for k, v in (
                    ("PE leg (SELL PE)", active_pe),
                    ("CE leg (SELL CE)", active_ce),
                ) if v]

                if legs_with_position:
                    st.markdown("### 📌 Open Positions")
                    for leg_label, trade in legs_with_position:
                        sym        = trade.get("symbol", "")
                        entry_p    = float(trade.get("entry_prem", 0))
                        sl_p       = float(trade.get("sl_prem", 0))
                        qty        = int(trade.get("qty", 0))
                        order_id   = trade.get("order_id", "")
                        entry_time = trade.get("entry_time", "")
                        ltp        = ltps.get(sym, entry_p)

                        st.caption(leg_label)
                        _render_active_position_lifecycle(
                            symbol=sym,
                            order_id=order_id,
                            entry_price=entry_p,
                            sl_price=sl_p,
                            target_price=None,
                            qty=qty,
                            entry_time=entry_time,
                            ltp=ltp,
                            eod_exit_time="15:14",
                            decision_trail=_nifty_macd_map_entry_decision_trail(entry_time),
                        )
                else:
                    st.info("No active positions — waiting for next MACD zero-cross signal.")

                _render_today_trades_detail(_load_today_trades("nifty_macd_map_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

            if state and state.get("updated_at"):
                age_sec, age_label = _staleness(state["updated_at"])
                st.caption(f"State file: {age_label} · updated_at {state['updated_at'][11:19]}")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            st.markdown("#### NIFTY MACD Map Bot — Execution Logic")
            st.caption(
                "How the bot decides on every completed 15-minute bar. "
                "Follow the path from Session Start to ORDER PLACED."
            )

            flowchart_html = """
<style>
  .fc-wrap { font-family: 'Inter', 'Segoe UI', sans-serif; padding: 8px 0; }
  .fc-node {
    display: inline-flex; align-items: center; justify-content: center;
    text-align: center; border-radius: 10px; font-weight: 600;
    font-size: 13px; line-height: 1.35; padding: 10px 16px;
    box-shadow: 0 2px 8px rgba(0,0,0,.25);
  }
  .fc-start  { background: #6a4fe0; color: #fff; border-radius: 24px; padding: 10px 24px; }
  .fc-action { background: #1e40af; color: #dbeafe; }
  .fc-check  { background: #064e3b; color: #6ee7b7; border-radius: 50px; }
  .fc-block  { background: #7f1d1d; color: #fca5a5; }
  .fc-entry  { background: #14532d; color: #86efac; }
  .fc-exit   { background: #78350f; color: #fde68a; }
  .fc-monitor{ background: #1e3a5f; color: #93c5fd; }
  .fc-arrow  { color: #8b9bb4; font-size: 20px; line-height: 1; user-select: none; }
  .fc-label  { font-size: 11px; color: #94a3b8; font-weight: 500; }
  .fc-row    { display: flex; align-items: center; gap: 6px; margin: 4px 0; }
  .fc-col    { display: flex; flex-direction: column; align-items: center; gap: 0; }
  .fc-split  { display: flex; gap: 16px; align-items: flex-start; justify-content: center; }
  .fc-branch { display: flex; flex-direction: column; align-items: center; gap: 4px; }
  .fc-yes    { color: #4ade80; font-size: 11px; font-weight: 700; }
  .fc-no     { color: #f87171; font-size: 11px; font-weight: 700; }
</style>

<div class="fc-wrap">

<!-- ── SESSION START ─────────────────────────────────────────────────────── -->
<div class="fc-col">

  <div class="fc-row">
    <div class="fc-node fc-start">☀️ Session Start (09:15)</div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-action">📚 Load 5 days of 1m history<br>
      <span style="font-weight:400;font-size:11px">Resample → 15m bars · Warm MACD(5,13,3)</span>
    </div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-action">🔌 Subscribe WebSocket<br>
      <span style="font-weight:400;font-size:11px">NIFTY index ticks (NSE_INDEX)</span>
    </div>
  </div>

  <div class="fc-arrow">↓</div>

<!-- ── TICK LOOP ──────────────────────────────────────────────────────────── -->

  <div class="fc-row">
    <div class="fc-node fc-action" style="background:#1e293b;color:#94a3b8">⚡ On every NIFTY tick<br>
      <span style="font-weight:400;font-size:11px">Track last known LTP · Detect 15m boundary</span>
    </div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-check">New 15-min bar boundary crossed?</div>
  </div>

  <div class="fc-split">
    <div class="fc-branch">
      <div class="fc-no">NO</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-block" style="font-size:11px">Wait for more ticks</div>
    </div>
    <div class="fc-branch">
      <div class="fc-yes">YES — bar closed</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-action">📊 Fetch 1m history · Resample to 15m<br>
        <span style="font-weight:400;font-size:11px">Recompute MACD(5,13,3) · Update hist σ (rolling)</span>
      </div>
    </div>
  </div>

  <div style="height:12px"></div>
  <div class="fc-arrow">↓ (YES path continues)</div>
  <div style="height:4px"></div>

<!-- ── POSITION MONITORING ─────────────────────────────────────────────────── -->

  <div class="fc-row">
    <div class="fc-node fc-check">Any active leg (PE or CE)?</div>
  </div>

  <div class="fc-split">

    <div class="fc-branch">
      <div class="fc-yes">YES → MONITOR</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-monitor">🔍 Poll LTP for each active leg</div>
      <div class="fc-arrow">↓</div>

      <div style="display:flex;flex-direction:column;gap:6px;align-items:center">

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">Premium ≥ 2× entry?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">🛑 EXIT<br><span style="font-size:10px">SL_2X</span></div>
        </div>

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">15:15 IST?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">⏰ EXIT<br><span style="font-size:10px">EOD</span></div>
        </div>

        <div class="fc-no" style="margin-top:4px">ALL NO → Hold position 🕐</div>
      </div>
    </div>

    <div style="width:2px;background:#334155;min-height:200px;margin:0 8px"></div>

    <div class="fc-branch">
      <div class="fc-no">NO → SCAN FOR ENTRY</div>
      <div class="fc-arrow">↓</div>

<!-- ── ENTRY FILTERS ─────────────────────────────────────────────────────── -->

      <div style="display:flex;flex-direction:column;gap:5px;align-items:center">

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">Time in 09:30–14:00?</div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">⏰ Outside window</div>
        </div>

        <div class="fc-arrow">↓ YES</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">MACD histogram crossed zero<br>on the <em>previous</em> bar?</div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">No cross detected</div>
        </div>

        <div class="fc-arrow">↓ YES (delay = 1 bar)</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">|hist_cur| ≥ 1.5 × rolling σ?<br>
            <span style="font-size:10px">(strength filter — avoids weak crosses)</span>
          </div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">📉 Weak signal<br>dist &lt; 1.5σ</div>
        </div>

        <div class="fc-arrow">↓ YES</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">MACD line confirms direction?<br>
            <span style="font-size:10px">Bull cross → ml &gt; 0 | Bear cross → ml &lt; 0</span>
          </div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">❌ MACD line mismatch</div>
        </div>

        <div class="fc-arrow">↓ YES</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">That leg already open today?</div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px">🔁 Max 1 per leg<br>per session</div>
        </div>

        <div class="fc-arrow">↓ NO (all filters clear)</div>

<!-- ── CROSS DIRECTION → ORDER ─────────────────────────────────────────────── -->

        <div class="fc-node fc-check" style="font-size:12px">Cross direction?</div>

        <div class="fc-split" style="gap:24px;margin-top:8px">
          <div class="fc-branch">
            <div style="color:#f87171;font-size:11px;font-weight:700">BEARISH<br>(hist ↓ through zero)</div>
            <div class="fc-arrow">↓</div>
            <div class="fc-node fc-exit" style="background:#1a3a2a;color:#86efac">
              📉 SELL ATM CE<br>
              <span style="font-size:10px;font-weight:400">MIS · 1 lot · SL 2×</span>
            </div>
          </div>
          <div class="fc-branch">
            <div style="color:#4ade80;font-size:11px;font-weight:700">BULLISH<br>(hist ↑ through zero)</div>
            <div class="fc-arrow">↓</div>
            <div class="fc-node fc-entry">
              📈 SELL ATM PE<br>
              <span style="font-size:10px;font-weight:400">MIS · 1 lot · SL 2×</span>
            </div>
          </div>
        </div>

        <div style="height:10px"></div>
        <div class="fc-node" style="background:#7b61ff22;border:1px solid #7b61ff;color:#c4b5fd;font-size:12px">
          ⚡ Exit monitor polls every 30s until SL or EOD
        </div>

      </div>
    </div>

  </div>

</div>

<!-- ── LEGEND ─────────────────────────────────────────────────────────────── -->
<div style="margin-top:24px;padding:12px 16px;background:#0f172a;border-radius:8px;
            display:flex;gap:20px;flex-wrap:wrap;font-size:11px;">
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#064e3b;margin-right:6px"></span><span style="color:#94a3b8">Decision check</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e40af;margin-right:6px"></span><span style="color:#94a3b8">Action / process</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#7f1d1d;margin-right:6px"></span><span style="color:#94a3b8">Blocked / skip</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#14532d;margin-right:6px"></span><span style="color:#94a3b8">Entry order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#78350f;margin-right:6px"></span><span style="color:#94a3b8">Exit order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e3a5f;margin-right:6px"></span><span style="color:#94a3b8">Monitor loop</span></div>
</div>

</div>
"""
            # st.iframe auto-detects a raw HTML string and sandboxes it in an iframe
            # (replaces the deprecated st.components.v1.html); height="content"
            # auto-sizes to the flowchart instead of a fixed-height scroll box.
            st.iframe(flowchart_html, height="content")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["NIFTY_MACD_MAP"])
                if not state:
                    st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")
                else:
                    indicators  = state.get("indicators", {})
                    updated_at  = state.get("updated_at", "")
                    updated_fmt = updated_at[:19].replace("T", " ")
                    st.caption(f"State file last written: **{updated_fmt}** · Updates on each 15-min bar close")

                    col_refresh = st.columns([1, 4])[0]
                    with col_refresh:
                        if st.button("🔄 Refresh Now"):
                            st.rerun()

                    st.markdown("---")

                    # ── MACD Signal Engine ──────────────────────────────────────────
                    st.markdown("### 📡 MACD Signal Engine")

                    nifty_disp = indicators.get("nifty_ltp", 0)
                    hist_cur   = indicators.get("hist_cur", 0.0)
                    hist_prev  = indicators.get("hist_prev", 0.0)
                    hist_std   = indicators.get("hist_std", state.get("hist_std", 0.0))
                    ml_cur     = indicators.get("ml_cur", 0.0)
                    dist_ratio = indicators.get("dist_ratio", 0.0)
                    bars_total = indicators.get("bars_total", state.get("bars_loaded", 0))
                    cross_up   = indicators.get("prev_cross_up", False)
                    cross_dn   = indicators.get("prev_cross_dn", False)
                    in_window  = indicators.get("in_window", False)
                    bar_time   = indicators.get("bar_time", "—")

                    se1, se2, se3 = st.columns(3)
                    se1.metric("NIFTY (index)", f"{nifty_disp:,.1f}" if nifty_disp else "—")
                    se2.metric("15m Bars Loaded", f"{bars_total}",
                               delta="✅ MACD warmed" if bars_total >= 30 else "⏳ Warming…",
                               delta_color="off")
                    se3.metric("Last Bar Time", bar_time)

                    se4, se5, se6 = st.columns(3)
                    se4.metric("Histogram (cur)", f"{hist_cur:,.1f}" if hist_cur else "—",
                               delta=f"{hist_cur - hist_prev:+,.1f}" if hist_prev else None)
                    se5.metric("MACD Line", f"{ml_cur:,.1f}" if ml_cur else "—",
                               delta="▲ Bullish" if ml_cur > 0 else "▼ Bearish",
                               delta_color="normal" if ml_cur > 0 else "inverse")
                    se6.metric("Rolling σ (hist)", f"{hist_std:,.1f}" if hist_std else "—")

                    # Dist ratio bar
                    threshold = 1.5
                    pct_done  = min(dist_ratio / threshold * 100, 100) if threshold else 100
                    bar_color = "#4ade80" if dist_ratio >= threshold else "#fb923c"
                    st.markdown(
                        f'<div style="margin:8px 0 2px;font-size:.82em;color:#8b9bb4">'
                        f'Signal strength: dist ratio {dist_ratio:.2f}× σ &nbsp;(threshold = {threshold}×)</div>'
                        f'<div style="background:#1e293b;border-radius:4px;height:10px;overflow:hidden">'
                        f'<div style="background:{bar_color};width:{pct_done:.0f}%;height:100%;'
                        f'transition:width .4s"></div></div>'
                        f'<div style="font-size:.75em;color:#8b9bb4;margin-top:2px">'
                        f'{"✅ STRONG — exceeds 1.5σ threshold" if dist_ratio >= threshold else f"⚠️ WEAK — {dist_ratio:.2f}σ is below 1.5σ threshold; signal will be skipped"}'
                        f'</div>',
                        unsafe_allow_html=True,
                    )

                    st.markdown("---")

                    # ── Entry Filter Checklist ──────────────────────────────────────
                    st.markdown("### 🔍 Entry Filter Checklist")
                    st.caption("All filters must be GREEN for a signal to fire")

                    def _frow(icon, name, ok, note=""):
                        colour = "#00c875" if ok else "#f87171"
                        badge  = "✅ PASS" if ok else "❌ BLOCK"
                        st.markdown(
                            f'<div style="display:flex;align-items:center;padding:7px 12px;'
                            f'margin:3px 0;background:#0f172a;border-radius:7px;gap:10px;">'
                            f'<span style="font-size:1.2em">{icon}</span>'
                            f'<span style="flex:1;color:#e2e8f0;font-size:.9em">{name}</span>'
                            f'<span style="font-size:.8em;color:#8b9bb4">{note}</span>'
                            f'<span style="background:{colour}22;color:{colour};font-size:.75em;'
                            f'font-weight:700;padding:2px 8px;border-radius:4px">{badge}</span>'
                            f'</div>',
                            unsafe_allow_html=True,
                        )

                    _frow("⏰", "Entry window (09:30–14:00 IST)", in_window,
                          f"Last bar: {bar_time}")
                    _frow("📊", "MACD histogram zero-cross on previous bar",
                          cross_up or cross_dn,
                          "🟢 Bull cross (→sell PE)" if cross_up else ("🔴 Bear cross (→sell CE)" if cross_dn else "No cross yet"))
                    _frow("📏", f"Signal strength ≥ 1.5σ (dist = {dist_ratio:.2f}×)",
                          dist_ratio >= threshold,
                          f"hist={hist_cur:,.0f} vs σ={hist_std:,.0f}")
                    _frow("🧭", "MACD line confirms direction",
                          (cross_up and ml_cur > 0) or (cross_dn and ml_cur < 0) or (not cross_up and not cross_dn),
                          f"ml={ml_cur:,.0f} · {'OK' if ml_cur != 0 else 'Flat'}")
                    _frow("📅", "Expiry resolved (DTE ≥ 2)",
                          bool(state.get("expiry")),
                          state.get("expiry") or "Not resolved")
                    _frow("🔁", "PE leg slot free",
                          not bool(state.get("active_pe")),
                          "Open" if not state.get("active_pe") else "Already has position today")
                    _frow("🔁", "CE leg slot free",
                          not bool(state.get("active_ce")),
                          "Open" if not state.get("active_ce") else "Already has position today")

                    st.markdown("---")

                    # ── Overall Verdict ─────────────────────────────────────────────
                    st.markdown("### 🎯 Signal Readiness")
                    has_pos = bool(state.get("active_pe") or state.get("active_ce"))
                    if has_pos:
                        icon_, msg_, col_ = "📌", "IN POSITION — monitoring open leg(s) for SL or EOD exit", "#7b61ff"
                    elif not in_window:
                        icon_, msg_, col_ = "⏸", f"OUT OF WINDOW — last bar {bar_time} · signals resume at 09:30", "#94a3b8"
                    elif (cross_up or cross_dn) and dist_ratio >= threshold:
                        icon_, msg_, col_ = "🟢", "SIGNAL PENDING — cross detected + strength confirmed · order will fire next bar", "#00c875"
                    elif cross_up or cross_dn:
                        icon_, msg_, col_ = "⚠️", f"CROSS DETECTED but strength too low ({dist_ratio:.2f}σ < 1.5σ) — waiting", "#fbbf24"
                    else:
                        icon_, msg_, col_ = "🔍", "SCANNING — in window, no cross yet", "#60a5fa"

                    st.markdown(
                        f'<div style="background:{col_}22;border:1.5px solid {col_};'
                        f'border-radius:10px;padding:16px 20px;font-size:1em;">'
                        f'<span style="font-size:1.5em">{icon_}</span> '
                        f'<strong style="color:{col_}">{msg_}</strong>'
                        f'</div>',
                        unsafe_allow_html=True,
                    )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("macd_money_map_study/results_summary.md")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_macd_map_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_macd_map_bot")


# (Tick Stasher page removed 2026-04-27 — tick_stasher.py retired; no active bot
#  reads live_ticks.duckdb. Only retired candle_breaker_bot consumed it.)


def render_macd_m2_sell_panel(ltps: dict):
    """
    Panel for the MACD M2 Sell Options Bot (NIFTY + BANKNIFTY):
      Tab 1 — Overview (position cards + key metrics)
      Tab 2 — Strategy Flowchart
      Tab 3 — Research Findings
      Tab 4 — Performance
    """
    state = _load(STATE_FILES["MACD_M2_SELL"])

    st.markdown("## 📉 MACD M2 Sell Options Bot")
    st.caption(
        "MACD(12,26,9) zero-line crossover (M2) + SR3 pivot ±0.2% · 15-min bars · "
        "Bull → SELL ATM PE · Bear → SELL ATM CE · NIFTY + BANKNIFTY, 5 lots each · "
        "SL 1.5× credit · Target keep 50% · EOD 15:14 · Status: Paper trading"
    )

    tab_overview, tab_flow, tab_research, tab_perf = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "📖 Research Findings",
        "📒 Journal & stats",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                positions  = state.get("positions", {}) or {}
                state_ltp  = state.get("ltp", {}) or {}
                indicators = state.get("indicators", {}) or {}
                last_update = state.get("last_update", "")

                has_pos = any(positions.get(sym) for sym in ("NIFTY", "BANKNIFTY"))
                if has_pos:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION", "#7b61ff"
                else:
                    banner_icon, banner_msg, banner_col = "🔍", "SCANNING — awaiting M2 + SR3 signal", "#60a5fa"

                updated_fmt = last_update[:19].replace("T", " ") if last_update else "—"
                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated_fmt}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                with st.expander("📖 Strategy & Research Details"):
                    st.markdown(
                        '<div style="background:#1e293b;border-radius:6px;padding:10px 14px;'
                        'font-size:.85em;color:#cbd5e1;margin-bottom:10px">'
                        'MACD(12,26,9) zero-line cross (M2) + SR3 pivot ±0.2% → sell ATM CE/PE &nbsp;|&nbsp; '
                        'IS Sharpe 9.42, OOS Sharpe 6.16 &nbsp;|&nbsp; Walk-forward 10/10 windows positive &nbsp;|&nbsp; '
                        'Entry 09:15–14:30 IST &nbsp;|&nbsp; SL 1.5× credit, target keep 50%'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                    ec1, ec2 = st.columns(2)
                    with ec1:
                        st.markdown("**Entry Conditions**")
                        st.markdown(
                            '<div style="font-size:.85em;color:#94a3b8;line-height:1.7">'
                            'Entry window open (09:15–14:30 IST)<br>'
                            'NIFTY + BANKNIFTY, 15-min bars<br>'
                            'Bull M2 + SR3 → Sell ATM PE &nbsp;|&nbsp; Bear M2 + SR3 → Sell ATM CE<br>'
                            'DTE ≥ 2 &nbsp;·&nbsp; Credit ≥ ₹10'
                            '</div>',
                            unsafe_allow_html=True,
                        )
                    with ec2:
                        st.markdown("**Exit Rules**")
                        st.markdown(
                            '<div style="font-size:.85em;color:#94a3b8;line-height:1.7">'
                            'Stop loss: premium ≥ 1.5× credit<br>'
                            'Target: premium ≤ 50% of credit<br>'
                            'EOD exit: 15:14 IST, unconditional<br>'
                            'Lots: NIFTY 125 qty &nbsp;·&nbsp; BANKNIFTY 75 qty'
                            '</div>',
                            unsafe_allow_html=True,
                        )

                st.markdown("### 📌 NIFTY / BANKNIFTY")
                col_nifty, col_bnf = st.columns(2)
                for col, sym in ((col_nifty, "NIFTY"), (col_bnf, "BANKNIFTY")):
                    ind        = indicators.get(sym, {}) or {}
                    pos        = positions.get(sym)
                    ltp_val    = state_ltp.get(sym, 0)
                    macd_line  = ind.get("macd_line")
                    cross      = ind.get("cross", "none")
                    pivot      = ind.get("pivot")
                    dist_pct   = ind.get("pivot_dist_pct")
                    sr3_ok     = ind.get("sr3_ok")
                    bar_ts     = ind.get("bar_ts", "")[11:16] if ind.get("bar_ts") else "—"

                    if cross == "bull":
                        badge_txt, badge_bg, badge_fg = "BULL M2", "#00c87533", "#00c875"
                    elif cross == "bear":
                        badge_txt, badge_bg, badge_fg = "BEAR M2", "#f8717133", "#f87171"
                    else:
                        badge_txt, badge_bg, badge_fg = "NO CROSS", "#94a3b833", "#94a3b8"

                    macd_color = "#94a3b8"
                    macd_txt   = "—"
                    if macd_line is not None:
                        macd_color = "#00c875" if macd_line >= 0 else "#f87171"
                        macd_txt   = f"{macd_line:+.2f}"

                    if sr3_ok is None:
                        sr3_icon, sr3_color, sr3_txt = "—", "#94a3b8", "no data yet"
                    elif sr3_ok:
                        sr3_icon, sr3_color, sr3_txt = "✅", "#00c875", f"Yes, {dist_pct:.2f}%"
                    else:
                        sr3_icon, sr3_color, sr3_txt = "❌", "#f87171", f"No, {dist_pct:.2f}%" if dist_pct is not None else "No"

                    cross_icon = {"bull": "✅", "bear": "✅"}.get(cross, "➖")

                    def _row(label, value, color="#e2e8f0"):
                        return (
                            f'<div style="display:flex;justify-content:space-between;padding:6px 0;'
                            f'border-bottom:1px solid #1e293b;font-size:.86em">'
                            f'<span style="color:#94a3b8">{label}</span>'
                            f'<span style="color:{color}">{value}</span></div>'
                        )

                    card = (
                        f'<div style="border:1px solid #1e293b;border-radius:10px;padding:14px;margin-bottom:8px">'
                        f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:10px">'
                        f'<span style="font-weight:600;font-size:1.02em">{sym}</span>'
                        f'<span style="background:{badge_bg};color:{badge_fg};font-size:.72em;'
                        f'padding:2px 8px;border-radius:8px">{badge_txt}</span></div>'
                        + _row("LTP", f"{ltp_val:,.2f}" if ltp_val else "—")
                        + _row("MACD (15m)", macd_txt, macd_color)
                        + _row("Zero-line cross", f"{cross_icon} {cross.upper()} · bar {bar_ts}" if cross != "none" else f"{cross_icon} none")
                        + _row("Within ±0.2% of pivot", f"{sr3_icon} {sr3_txt}" + (f" (PP {pivot:,.1f})" if pivot else ""), sr3_color)
                        + '</div>'
                    )
                    col.markdown(card, unsafe_allow_html=True)

                    with col:
                        if pos:
                            opt_sym    = pos.get("opt_symbol", "")
                            entry_prem = float(pos.get("credit", 0))
                            sl_prem    = float(pos.get("sl_level", 0))
                            tgt_prem   = float(pos.get("tgt_level", 0))
                            qty        = int(pos.get("quantity", 0))
                            entry_time = pos.get("entry_time", "")
                            opt_ltp    = ltps.get(opt_sym, entry_prem)

                            st.caption(f"SOLD {pos.get('opt_type','')} ({pos.get('direction','').upper()})")
                            _render_active_position_lifecycle(
                                symbol=opt_sym,
                                order_id="",
                                entry_price=entry_prem,
                                sl_price=sl_prem,
                                target_price=tgt_prem,
                                qty=qty,
                                entry_time=entry_time,
                                ltp=opt_ltp,
                                eod_exit_time="15:14",
                                decision_trail=None,
                            )
                        else:
                            st.caption("No open position — scanning.")

                if last_update:
                    age_sec, age_label = _staleness(last_update)
                    st.caption(f"State freshness: {age_label}")

                _render_today_trades_detail(_load_today_trades("macd_m2_sell_options_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "MACD M2 Sell Options Bot — Execution Logic (NIFTY · BANKNIFTY)",
                "How the bot decides on every completed 15-minute bar.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📊 Compute MACD(12,26,9) on 15-min bars", "NIFTY + BANKNIFTY independently"),
                    fc_filter("Time in 09:15–14:30 IST?", "⏰ Outside window"),
                    fc_check("MACD line crosses zero this bar? (M2)"),
                    fc_filter("Index within ±0.2% of prior-day pivot? (SR3)", "📍 No S/R confluence"),
                    fc_split(
                        "BULL M2 + SR3",
                        fc_node_exit("📉 SELL ATM PE", "MIS · 5 lots"),
                        "BEAR M2 + SR3",
                        fc_node_entry("📉 SELL ATM CE", "MIS · 5 lots"),
                    ),
                    fc_filter("DTE ≥ 2 and option LTP ≥ ₹10?", "🚫 Skip entry"),
                    fc_monitor("🔍 Monitor premium vs SL (1.5× credit) / Target (keep 50%)"),
                    fc_exit("🛑 SL — premium ≥ 1.5× credit → BUY BACK"),
                    fc_exit("🎯 Target — premium ≤ 50% of credit → BUY BACK"),
                    fc_exit("⏰ 15:14 IST → EOD EXIT (unconditional)"),
                ],
            )

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — RESEARCH FINDINGS
    # ══════════════════════════════════════════════════════════════════════════
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("macd_price_action_sr_study/sell_strategy_spec.txt")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 4 — PERFORMANCE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("macd_m2_sell_options_bot")


def _bnf_tpp_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open position."""
    records = _read_jsonl_tail(LOGS_DIR / "banknifty_trend_pullback_positional_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def render_bnf_trend_pullback_panel(ltps: dict):
    """
    Panel for the BANKNIFTY Trend Pullback Positional Bot:
      Tab 1 — Overview (regime/pierce/confirmation state + position card)
      Tab 2 — Strategy Flowchart
      Tab 3 — Live Decision State
      Tab 4 — Research Findings
      Tab 5 — Performance
    """
    state = _load(STATE_FILES["BANKNIFTY_TREND_PULLBACK_POSITIONAL"])

    st.markdown("## 📉 BANKNIFTY Trend Pullback Positional Bot")
    st.caption(
        "EMA(9,26) 15-min regime vs SMA(50) basis + BB(20,2σ) pullback pierce + 1-min candle "
        "confirmation · Bullish regime → SELL ATM PE · Bearish regime → SELL ATM CE · "
        "BANKNIFTY only, 10 lots, NRML (positional) · SL 2.5× credit · Target keep 50% · "
        "Exit priority: regime_end → expiry_force_exit(15:14) → target → SL · Status: Paper trading"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                position   = state.get("position")
                regime     = state.get("regime") or {}
                pierce     = state.get("pierce_info") or {}
                awaiting   = bool(state.get("awaiting_confirm", False))
                no_trade   = bool(state.get("no_trade_this_regime", False))
                ltp_val    = state.get("ltp", 0)
                last_update = state.get("last_update", "")

                if position:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION", "#7b61ff"
                elif awaiting:
                    banner_icon, banner_msg, banner_col = "⏳", "AWAITING 1-MIN CANDLE CONFIRMATION", "#f59e0b"
                elif no_trade and regime:
                    banner_icon, banner_msg, banner_col = "🚫", "NO TRADE THIS REGIME — pierce missed/stale", "#94a3b8"
                elif regime:
                    banner_icon, banner_msg, banner_col = "🔍", f"SCANNING — {regime.get('direction','?').upper()} regime, awaiting pullback pierce", "#60a5fa"
                else:
                    banner_icon, banner_msg, banner_col = "⏸", "WAITING — no aligned regime established yet", "#94a3b8"

                updated_fmt = last_update[:19].replace("T", " ") if last_update else "—"
                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated_fmt}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                with st.expander("📖 Strategy & Research Details"):
                    st.markdown(
                        '<div style="background:#1e293b;border-radius:6px;padding:10px 14px;'
                        'font-size:.85em;color:#cbd5e1;margin-bottom:10px">'
                        'EMA(9,26) regime cross vs SMA(50) basis + BB(20,2σ) pullback pierce → '
                        '1-min candle confirmation → sell ATM option &nbsp;|&nbsp; '
                        'IS+OOS Sharpe 1.850, WR 60.0%, Net P&amp;L +₹1,013,689 &nbsp;|&nbsp; '
                        'Entry cutoff 15:10 IST &nbsp;|&nbsp; SL 2.5× credit, target keep 50%'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                    ec1, ec2 = st.columns(2)
                    with ec1:
                        st.markdown("**Entry Conditions**")
                        st.markdown(
                            '<div style="font-size:.85em;color:#94a3b8;line-height:1.7">'
                            'Aligned EMA(9,26) cross vs SMA(50) basis (15-min)<br>'
                            'First BB(20,2σ) close-pierce opposite regime direction<br>'
                            '1-min reversal candle confirms within 30 min of pierce<br>'
                            'Confirmation before 15:10 IST &nbsp;·&nbsp; DTE ≥ 2'
                            '</div>',
                            unsafe_allow_html=True,
                        )
                    with ec2:
                        st.markdown("**Exit Rules (priority order)**")
                        st.markdown(
                            '<div style="font-size:.85em;color:#94a3b8;line-height:1.7">'
                            '1. Regime end (new aligned cross fires)<br>'
                            '2. Expiry force-exit: ≥ expiry date and ≥ 15:14 IST<br>'
                            '3. Target: premium ≤ 50% of credit<br>'
                            '4. Stop loss: premium ≥ 2.5× credit'
                            '</div>',
                            unsafe_allow_html=True,
                        )

                st.markdown("### 📌 BANKNIFTY")
                regime_dir  = regime.get("direction", "none")
                since_ts    = (regime.get("since_ts") or "")[:16].replace("T", " ") or "—"
                pierce_ts   = (pierce.get("pierce_ts") or "")[:16].replace("T", " ") if pierce else "—"
                trade_dir   = pierce.get("trade_direction", "—") if pierce else "—"

                if regime_dir == "bullish":
                    badge_txt, badge_bg, badge_fg = "BULLISH REGIME", "#00c87533", "#00c875"
                elif regime_dir == "bearish":
                    badge_txt, badge_bg, badge_fg = "BEARISH REGIME", "#f8717133", "#f87171"
                else:
                    badge_txt, badge_bg, badge_fg = "NO REGIME", "#94a3b833", "#94a3b8"

                if position:
                    pos_txt   = f"SOLD {position.get('opt_type','')} — {position.get('opt_symbol','')}"
                    pos_color = "#e2e8f0"
                else:
                    pos_txt    = "none — scanning"
                    pos_color  = "#94a3b8"

                def _row(label, value, color="#e2e8f0"):
                    return (
                        f'<div style="display:flex;justify-content:space-between;padding:6px 0;'
                        f'border-bottom:1px solid #1e293b;font-size:.86em">'
                        f'<span style="color:#94a3b8">{label}</span>'
                        f'<span style="color:{color}">{value}</span></div>'
                    )

                card = (
                    f'<div style="border:1px solid #1e293b;border-radius:10px;padding:14px;margin-bottom:8px">'
                    f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:10px">'
                    f'<span style="font-weight:600;font-size:1.02em">BANKNIFTY</span>'
                    f'<span style="background:{badge_bg};color:{badge_fg};font-size:.72em;'
                    f'padding:2px 8px;border-radius:8px">{badge_txt}</span></div>'
                    + _row(f"Price at {last_update[11:16]}", f"{ltp_val:,.2f}" if ltp_val else "—")
                    + _row("Regime since", since_ts)
                    + _row("Pullback pierce", f"{pierce_ts} → {trade_dir}" if pierce else "—")
                    + _row("Awaiting confirmation", "✅ Yes" if awaiting else "➖ No")
                    + _row("Position", pos_txt, pos_color)
                    + '</div>'
                )
                st.markdown(card, unsafe_allow_html=True)

                if last_update:
                    age_sec, age_label = _staleness(last_update)
                    # the bot saves this card every 15 minutes; the live price is in the top line
                    note = age_label if age_sec > 1200 else "saved every 15 minutes"
                    st.caption(f"Saved at {last_update[11:16]} · {note}")

                if position:
                    st.markdown("### 📌 Open Position")
                    st.caption(
                        f"SELL {position.get('opt_type','')} · NRML positional hold — exits on regime_end, "
                        "target (keep 50%), 2.5× SL, or expiry-day 15:14 IST cutoff (not a daily EOD exit)"
                    )
                    opt_sym = position.get("opt_symbol", "—")
                    entry_credit = float(position.get("credit", 0))
                    _render_active_position_lifecycle(
                        symbol=opt_sym,
                        order_id=position.get("order_id", ""),
                        entry_price=entry_credit,
                        sl_price=position.get("sl_level"),
                        target_price=position.get("tgt_level"),
                        qty=position.get("quantity", 0),
                        entry_time=position.get("entry_time", ""),
                        ltp=ltps.get(opt_sym, entry_credit),
                        eod_exit_time="",
                        decision_trail=_bnf_tpp_entry_decision_trail(position.get("entry_time", "")),
                    )

                _render_today_trades_detail(_load_today_trades("banknifty_trend_pullback_positional_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "BANKNIFTY Trend Pullback Positional Bot — Execution Logic",
                "How the bot decides on every completed 15-minute bar, then confirms on 1-min bars.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📊 Compute EMA(9)/EMA(26) + SMA(50) basis + BB(20,2σ) on 15-min bars", "BANKNIFTY"),
                    fc_check("EMA(9)/EMA(26) cross this bar, aligned with SMA(50) basis?"),
                    fc_action("🔀 New regime starts (bullish or bearish)", "prior open position exits on regime_end"),
                    fc_filter("First close-beyond-BB(20,2σ) pierce opposite regime direction?", "🔍 Still scanning regime"),
                    fc_action("⏳ Drop to 1-min bars, watch for reversal candle", "window = 30 min from pierce bar close"),
                    fc_filter("Reversal candle confirms (engulfing/hammer/shooting star) before 15:10 IST?", "🚫 No trade this regime"),
                    fc_split(
                        "BULLISH regime confirmed",
                        fc_node_exit("📈 SELL ATM PE", "NRML · 10 lots"),
                        "BEARISH regime confirmed",
                        fc_node_entry("📉 SELL ATM CE", "NRML · 10 lots"),
                    ),
                    fc_monitor("🔍 Monitor: regime_end → expiry_force_exit(15:14) → target(keep 50%) → SL(2.5×)"),
                    fc_exit("🔀 Regime end — new aligned cross fires → EXIT"),
                    fc_exit("⏰ Expiry force-exit — ≥ expiry date and ≥ 15:14 IST → EXIT"),
                    fc_exit("🎯 Target — premium ≤ 50% of credit → BUY BACK"),
                    fc_exit("🛑 SL — premium ≥ 2.5× credit → BUY BACK"),
                ],
            )

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["BANKNIFTY_TREND_PULLBACK_POSITIONAL"])
                _regime      = state.get("regime") or {} if state else {}
                _regime_dir  = _regime.get("direction")
                _has_regime  = bool(_regime_dir)
                _pierce      = state.get("pierce_info") or {} if state else {}
                _pierce_found = bool(state.get("pierce_found", False)) if state else False
                _awaiting    = bool(state.get("awaiting_confirm", False)) if state else False
                _no_trade    = bool(state.get("no_trade_this_regime", False)) if state else False
                _position    = state.get("position") if state else None
                _deadline    = (state.get("confirm_deadline") or "")[:16].replace("T", " ") if state else ""
                _ltp_val     = state.get("ltp", 0) if state else 0

                if _position:
                    _ready = ("📌", "IN POSITION — monitoring for regime_end / expiry_force_exit / target / SL", "#7b61ff")
                elif _awaiting:
                    _ready = ("⏳", "AWAITING 1-MIN CANDLE CONFIRMATION", "#f59e0b")
                elif _no_trade and _has_regime:
                    _ready = ("🚫", "NO TRADE THIS REGIME — pierce missed/stale", "#94a3b8")
                elif _has_regime:
                    _ready = ("🔍", f"SCANNING — {_regime_dir.upper()} regime, awaiting pullback pierce", "#60a5fa")
                else:
                    _ready = ("⏸", "WAITING — no aligned regime established yet", "#94a3b8")

                render_decision_state(
                    state,
                    key="bnf_trend_pullback",
                    updates_note="Updates on each completed 15-min bar, then 1-min bars during confirmation window",
                    metrics=[
                        ("BANKNIFTY", f"{_ltp_val:,.2f}" if _ltp_val else "—"),
                        ("Regime", _regime_dir.upper() if _has_regime else "—",
                         "✅ established" if _has_regime else None, "off"),
                        ("Regime since", (_regime.get("since_ts") or "")[:16].replace("T", " ") or "—"),
                        ("Pullback pierce", (_pierce.get("trade_direction") or "—") if _pierce_found else "—",
                         "✅ found" if _pierce_found else "⏳ none yet", "off"),
                        ("Confirm deadline", _deadline or "—", "⏳ pending" if _awaiting else None, "off"),
                        ("Position", "SOLD " + _position.get("opt_type", "") if _position else "none",
                         "📌 open" if _position else None, "off"),
                    ],
                    filters=[
                        ("📊", "Aligned EMA(9,26) cross vs SMA(50) basis (15-min)", _has_regime,
                         f"{_regime_dir} regime" if _has_regime else "no regime yet"),
                        ("🔻", "First BB(20,2σ) close-pierce opposite regime direction", _pierce_found,
                         (_pierce.get("pierce_ts") or "")[:16].replace("T", " ") if _pierce_found else "waiting for pierce"),
                        ("🕯️", "1-min reversal candle confirms within 30 min of pierce", bool(_position) or (not _awaiting and _pierce_found and not _no_trade),
                         "confirmed" if _position else ("awaiting confirmation" if _awaiting else ("missed/stale" if _no_trade else "n/a"))),
                        ("⏰", "Confirmation before 15:10 IST cutoff", not _no_trade,
                         "within cutoff" if not _no_trade else "window expired"),
                        ("🔁", "No position already open this regime", not bool(_position),
                         "free" if not _position else "in position"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    # ══════════════════════════════════════════════════════════════════════════
    # TAB 4 — RESEARCH FINDINGS
    # ══════════════════════════════════════════════════════════════════════════
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("trend_pullback_positional_study/results_summary.md")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 5 — PERFORMANCE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "banknifty_trend_pullback_positional_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("banknifty_trend_pullback_positional_bot")


def render_nifty_eod_hold_panel(ltps: dict):
    state = _load(STATE_FILES["NIFTY_EOD_HOLD"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _nifty_eod_hold_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY EOD Hold Bot — Execution Logic",
                "Sell an ATM option on an early candle-reversal signal, then hold to EOD with no stop-loss.",
                [
                    fc_start("☀️ Session Start"),
                    fc_action("📚 Load 1-min NIFTY history",
                              "warm ADX(14) · MACD(5,13,3) · EMA(20)"),
                    fc_filter("INDIAVIX < 17 at open?", "🌡️ Session skipped"),
                    fc_action("⚡ On each 1-min bar in 09:15–09:44"),
                    fc_filter("Signal window 09:15–09:44 IST?", "⏰ Window closed"),
                    fc_filter("ADX(14) ≥ 25?", "Trend too weak"),
                    fc_filter("Hammer / shooting-star candle?", "No reversal candle"),
                    fc_filter("No signal taken yet today?", "🔁 One signal / session"),
                    fc_check("Direction — candle + MACD + EMA-20?"),
                    fc_split(
                        "BEARISH<br>shooting-star · close&gt;EMA",
                        fc_node_exit("📉 SELL ATM CE", "entry = next bar open"),
                        "BULLISH<br>hammer · close&lt;EMA",
                        fc_node_entry("📈 SELL ATM PE", "entry = next bar open"),
                    ),
                    fc_monitor("🤝 Hold unconditionally — NO stop-loss"),
                    fc_exit("⏰ 15:29 IST → EOD EXIT (unconditional)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["NIFTY_EOD_HOLD"])
                _ind     = state.get("indicators", {}) if state else {}
                _in_win  = _entry_window_open("09:15–09:44")
                _vix     = state.get("vix_ltp", 0.0) if state else 0.0
                _vix_skip = state.get("vix_skip", False) if state else False
                _adx     = _ind.get("adx", 0)
                _adx_ok  = _adx >= 25
                _taken   = state.get("signal_taken", False) if state else False
                _active  = state.get("active_trade") if state else None
                _bars    = state.get("bars_loaded", 0) if state else 0
                _bar_t   = _ind.get("bar_time", "—")

                if _active:
                    _ready = ("📌", "IN POSITION — holding to 15:29 EOD (no stop-loss)", "#7b61ff")
                elif _vix_skip:
                    _ready = ("🔴", f"SESSION SKIPPED — INDIAVIX {_vix:.1f} ≥ 17 at open", "#f87171")
                elif _taken:
                    _ready = ("✅", "Signal already taken today — one per session", "#00c875")
                elif not _in_win:
                    _ready = ("⏸", "OUT OF WINDOW — signal window is 09:15–09:44 IST only", "#94a3b8")
                else:
                    _ready = ("🔍", "SCANNING — watching for ADX≥25 + reversal candle", "#60a5fa")

                render_decision_state(
                    state,
                    key="eod_hold",
                    updates_note="Updates on each 1-min bar close (signal window only)",
                    metrics=[
                        ("NIFTY", f"{_ind.get('nifty_ltp', 0):,.1f}" if _ind.get("nifty_ltp") else "—"),
                        ("INDIAVIX", f"{_vix:.2f}" if _vix else "—",
                         "⚠️ SKIP" if _vix_skip else "✅ OK", "inverse" if _vix_skip else "off"),
                        ("ADX(14)", f"{_adx:.1f}" if _adx else "—",
                         "✅ ≥ 25" if _adx_ok else "❌ < 25", "normal" if _adx_ok else "inverse"),
                        ("Expiry", (state.get("expiry") if state else "") or "—"),
                        ("Last Bar", _bar_t),
                        ("Window", "09:15–09:44", "🟢 OPEN" if _in_win else "🔴 CLOSED", "off"),
                        ("Bars", f"{_bars}"),
                    ],
                    filters=[
                        ("🌡️", "INDIAVIX < 17 (session not skipped)", not _vix_skip,
                         f"VIX = {_vix:.1f}"),
                        ("⏰", "Signal window 09:15–09:44 IST", _in_win, _bar_t),
                        ("💪", "ADX(14) ≥ 25", _adx_ok, f"ADX = {_adx:.1f}"),
                        ("🔁", "No signal taken yet today", not _taken,
                         "free" if not _taken else "already fired"),
                    ],
                    readiness=_ready,
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("atm_options_eod_hold_1min_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_eod_hold_bot")


def _nifty_eod_hold_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open trade."""
    records = _read_jsonl_tail(LOGS_DIR / "nifty_eod_hold_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _nifty_eod_hold_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("📊 NIFTY EOD Hold Bot")

        if not state:
            st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            return

        updated_at   = state.get("updated_at", "")
        expiry       = state.get("expiry") or "—"
        bars_loaded  = state.get("bars_loaded", 0)
        indicators   = state.get("indicators", {})
        active_trade = state.get("active_trade")
        signal_taken = state.get("signal_taken", False)
        vix_skip     = state.get("vix_skip", False)
        vix_ltp      = state.get("vix_ltp", 0.0)
        pending      = state.get("pending_entries", [])

        # ── Strategy & Research expander ──────────────────────────────────────
        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'ADX≥25 + MACD/hist slope + hammer/shooting-star + EMA-20 — 1-min NIFTY bars  |  '
                'Signal window: 09:15–09:44  |  DELAY=1 bar entry  |  '
                'macd_slope OOS Sharpe +2.867 (WR 73.3%, 30 trades)  |  '
                'hist_slope OOS Sharpe +2.353 (WR 75.0%, 24 trades)  |  '
                'No SL — hold unconditionally to 15:29 EOD  |  VIX soft filter ≥17  |  '
                '10 lots × lot_size=65  |  10/10 stages PASS'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry Conditions**")
                st.markdown(
                    '<div class="condition-row">'
                    'ADX(14) ≥ 25<br>'
                    'Combo 1 (macd_slope): MACD-line direction bullish/bearish<br>'
                    'Combo 2 (hist_slope): histogram direction bullish/bearish<br>'
                    'Bearish + shooting-star + close > EMA-20 → <b>SELL ATM CE</b><br>'
                    'Bullish + hammer + close &lt; EMA-20 → <b>SELL ATM PE</b>'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '⏰ <b>EOD exit</b>: 15:29 IST — unconditional close<br>'
                    '🚫 <b>No stop-loss</b> — full session hold<br>'
                    '🌡️ <b>VIX filter</b>: skip session if INDIAVIX ≥ 17 at open<br>'
                    '✅ One signal per session (first wins, both combos evaluated)'
                    '</div>',
                    unsafe_allow_html=True,
                )

        # ── Top metrics row ───────────────────────────────────────────────────
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        nifty_ltp  = indicators.get("nifty_ltp", 0)
        bar_time   = indicators.get("bar_time", "—")
        in_window  = indicators.get("in_window", False)

        c1.metric("NIFTY", f"{nifty_ltp:,.2f}" if nifty_ltp else "—")
        c2.metric("INDIAVIX", f"{vix_ltp:.2f}" if vix_ltp else "—",
                  delta="⚠️ SKIP SESSION" if vix_skip else "✅ OK",
                  delta_color="off")
        c3.metric("Expiry", expiry)
        c4.metric("Bars Loaded", bars_loaded)
        c5.metric("Last Bar", bar_time,
                  delta="✅ In Window" if in_window else "⏸ Out of Window",
                  delta_color="off")
        c6.metric("Window", "09:15–09:44 IST",
                  delta="🟢 OPEN" if in_window else "🔴 CLOSED",
                  delta_color="off",
                  help="IST — signal window for 1-min opening range reversal")

        st.markdown("---")

        # ── Indicator row ─────────────────────────────────────────────────────
        i1, i2, i3, i4, i5 = st.columns(5)
        adx_v      = indicators.get("adx", 0.0)
        ema20_v    = indicators.get("ema20", 0.0)
        macd_v     = indicators.get("macd", 0.0)
        hist_v     = indicators.get("hist", 0.0)
        prev_macd  = indicators.get("prev_macd", 0.0)
        prev_hist  = indicators.get("prev_hist", 0.0)

        i1.metric("ADX(14)", f"{adx_v:.1f}" if adx_v else "—",
                  delta="✅ ≥ 25" if adx_v >= 25 else "❌ < 25",
                  delta_color="off")
        i2.metric("EMA(20)", f"{ema20_v:,.2f}" if ema20_v else "—")
        i3.metric("MACD Line", f"{macd_v:.4f}" if macd_v else "—",
                  delta=f"{macd_v - prev_macd:+.4f}" if prev_macd else None)
        i4.metric("Histogram", f"{hist_v:.4f}" if hist_v else "—",
                  delta=f"{hist_v - prev_hist:+.4f}" if prev_hist else None)
        i5.metric("Signal Taken", "🟢 YES" if signal_taken else "⬜ NO",
                  delta=f"Pending: {pending}" if pending else None,
                  delta_color="off")

        st.markdown("---")

        # ── Active position ────────────────────────────────────────────────────
        if active_trade:
            sym        = active_trade.get("symbol", "")
            opt_type   = active_trade.get("opt_type", "")
            entry_p    = float(active_trade.get("entry_prem", 0))
            qty        = int(active_trade.get("qty", 0))
            entry_time = active_trade.get("entry_time", "")
            ltp        = ltps.get(sym, entry_p)

            st.caption(f"SOLD {opt_type}")
            _render_active_position_lifecycle(
                symbol=sym,
                order_id="",
                entry_price=entry_p,
                sl_price=None,
                target_price=None,
                qty=qty,
                entry_time=entry_time,
                ltp=ltp,
                eod_exit_time="15:14",
                decision_trail=_nifty_eod_hold_entry_decision_trail(entry_time),
            )
        else:
            if vix_skip:
                st.warning("⚠️ Session skipped — INDIAVIX ≥ 17 at open.")
            elif signal_taken:
                st.success("✅ Position closed (EOD exit completed).")
                _render_today_trades_detail(_load_today_trades("nifty_eod_hold_bot"))
            else:
                st.info("No active position — waiting for 09:15–09:44 reversal signal.")

        # ── Staleness footer ───────────────────────────────────────────────────
        if updated_at:
            age_sec, age_label = _staleness(updated_at)
            st.caption(f"State file: {age_label} · updated_at {updated_at[11:19]}")









# ══════════════════════════════════════════════════════════════════════════════
#  NIFTY IRON FLY WEEKLY BOT PANEL
# ══════════════════════════════════════════════════════════════════════════════

def render_iron_fly_panel(ltps: dict):
    """Dashboard panel for the NIFTY Weekly Short Iron Fly bot."""
    state = _load(STATE_FILES["IRON_FLY_WEEKLY"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _iron_fly_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY Iron Fly Weekly Bot — Execution Logic",
                "Short iron fly (ATM straddle + OTM hedges), entered Wed 10:00, held NRML to Mon exit.",
                [
                    fc_start("📅 Entry day — Wednesday 10:00 IST"),
                    fc_filter("INDIAVIX ≥ 12 at entry?", "🌡️ Vol too low — skip"),
                    fc_filter("NIFTY spot ≥ 20-day MA?", "📉 Below trend — skip"),
                    fc_action("🦋 Build short iron fly",
                              "BUY OTM CE → BUY OTM PE → SELL ATM CE → SELL ATM PE (Δ≈0.10 hedges)"),
                    fc_entry("📌 4 legs NRML — held 3–4 days overnight", "10 lots"),
                    fc_monitor("🔍 Poll combined MTM every 30s"),
                    fc_exit("🛑 SL — combined MTM ≤ −₹20,000 (₹2k/lot) → close all"),
                    fc_exit("⏰ Monday 15:15 IST → scheduled exit (theta harvested)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["IRON_FLY_WEEKLY"])
                _legs    = state.get("legs", {}) if state else {}
                _closed  = state.get("closed", False) if state else False
                _sl_hit  = state.get("sl_hit", False) if state else False
                _open    = bool(_legs) and not _closed
                _vix_e   = state.get("vix_at_entry", 0) if state else 0
                _ma20_e  = state.get("ma20_at_entry", 0) if state else 0
                _mtm     = float(state.get("current_mtm", 0)) if state else 0
                _sl_tot  = float(state.get("stop_loss_total", 20000)) if state else 20000
                _sl_ok   = _mtm > -_sl_tot
                _net_cr  = state.get("net_credit_per_unit", 0) if state else 0

                if _closed and _sl_hit:
                    _ready = ("🛑", f"CLOSED — SL hit ({state.get('exit_reason') or 'stop'})", "#f87171")
                elif _closed:
                    _ready = ("✅", f"CLOSED — {state.get('exit_reason') or 'scheduled exit'} (theta harvested)", "#00c875")
                elif _open:
                    _col = "#00c875" if _mtm >= 0 else ("#fbbf24" if _sl_ok else "#f87171")
                    _ready = ("📌", f"IN POSITION — combined MTM ₹{_mtm:,.0f} · SL at −₹{_sl_tot:,.0f}", _col)
                else:
                    _ready = ("🔍", "FLAT — awaiting Wednesday 10:00 entry (VIX≥12 + NIFTY≥MA20)", "#60a5fa")

                render_decision_state(
                    state,
                    key="iron_fly_wk",
                    updates_note="Updates every 30s while a position is open",
                    metrics=[
                        ("Status", "OPEN" if _open else ("CLOSED" if _closed else "FLAT")),
                        ("Trade Date", state.get("trade_date", "—") if state else "—"),
                        ("Expiry", state.get("expiry_str", "—") if state else "—"),
                        ("ATM Strike", f"{state.get('atm_strike', 0):,.0f}" if state and state.get("atm_strike") else "—"),
                        ("VIX @ entry", f"{_vix_e:.2f}" if _vix_e else "—"),
                        ("Net Credit/unit", f"₹{_net_cr:.2f}" if _net_cr else "—"),
                        ("Combined MTM", f"₹{_mtm:,.0f}", "🟢" if _mtm >= 0 else "🔴", "off"),
                        ("SL threshold", f"−₹{_sl_tot:,.0f}"),
                    ],
                    filters=[
                        ("🦋", "Iron fly position open this cycle", _open,
                         "open" if _open else ("closed" if _closed else "flat")),
                        ("🌡️", "VIX ≥ 12 at entry", _vix_e >= 12 if _vix_e else False,
                         f"VIX = {_vix_e:.1f}" if _vix_e else "no entry yet"),
                        ("📈", "NIFTY ≥ 20-day MA at entry", bool(_legs),
                         f"MA20 = {_ma20_e:,.0f}" if _ma20_e else "no entry yet"),
                        ("🛑", "Combined MTM above SL (−₹20,000)", _sl_ok if _open else True,
                         f"MTM ₹{_mtm:,.0f}" if _open else "n/a"),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Position & Entry Gates",
                    checklist_caption="Iron fly is positional — entry gates are evaluated once at Wed 10:00 and recorded.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("iron_fly_weekly_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_iron_fly_weekly_bot")


def _iron_fly_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🦋 NIFTY Iron Fly Weekly Bot")

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: Short Iron Fly — sell ATM CE+PE straddle, buy OTM CE+PE hedges (Δ≈0.10) &nbsp;|&nbsp; '
                'Champion C3: entry Wed 10:00 IST, VIX≥12 + NIFTY≥MA20 &nbsp;|&nbsp; '
                'IS Sharpe +2.34 · OOS +1.87 &nbsp;|&nbsp; WR 65.2% OOS &nbsp;|&nbsp; '
                'SL ₹20,000 combined · Exit Mon 15:15 &nbsp;|&nbsp; 10 lots NRML &nbsp;|&nbsp; 10/10 stages ✅'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry Conditions (Wed 10:00 IST)**")
                st.markdown(
                    '<div class="condition-row">'
                    '📅 Entry day: Wednesday (Tue expiry − 6 days)<br>'
                    '✅ INDIAVIX ≥ 12 at entry time<br>'
                    '✅ NIFTY spot ≥ 20-day MA (trend filter)<br>'
                    '📌 Sell ATM CE + ATM PE (straddle)<br>'
                    '📌 Buy OTM CE + OTM PE (hedge, delta≈0.10)<br>'
                    '📌 Product: NRML — held 3–4 days overnight'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🛑 SL: Combined MTM ≤ −₹20,000 (₹2,000/lot × 10 lots)<br>'
                    '⏰ Scheduled exit: Monday 15:15 IST (day before Tuesday expiry)<br>'
                    '📋 Order sequence (close): BUY sell_ce → BUY sell_pe → SELL buy_ce → SELL buy_pe<br>'
                    '📋 Order sequence (entry): BUY buy_ce → BUY buy_pe → SELL sell_ce → SELL sell_pe'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not state:
            st.warning(
                "🔌 State file absent — bot is either not running or has not entered a position yet this week. "
                "Check `live_trading/logs/nifty_iron_fly_weekly_state.json`."
            )
            return

        closed      = state.get("closed", False)
        paper_mode  = state.get("paper_mode", True)
        trade_date  = state.get("trade_date", "—")
        entry_time  = (state.get("entry_time") or "")[:16].replace("T", " ")
        expiry_str  = state.get("expiry_str", "—")
        exit_date   = state.get("exit_date", "—")
        atm_strike  = state.get("atm_strike", 0)
        vix_entry   = state.get("vix_at_entry", 0)
        ma20_entry  = state.get("ma20_at_entry", 0)
        net_cr_unit = state.get("net_credit_per_unit", 0)
        qty         = int(state.get("qty", 0))
        lot_size    = int(state.get("lot_size", 65))
        n_lots      = int(state.get("n_lots", 10))
        sl_total    = float(state.get("stop_loss_total", 20000))
        current_mtm = float(state.get("current_mtm", 0))
        sl_hit      = state.get("sl_hit", False)
        exit_reason = state.get("exit_reason")
        last_update = state.get("last_update", "")
        legs        = state.get("legs", {})

        # ── Header: status banner ──────────────────────────────────────────────
        if closed:
            rsn = exit_reason or "exited"
            if sl_hit:
                st.error(f"🛑 Position CLOSED — SL hit ({rsn})")
            else:
                st.success(f"✅ Position CLOSED — {rsn}")
        elif legs:
            mode_tag = "📝 PAPER" if paper_mode else "🔴 LIVE"
            st.info(f"{mode_tag} · Active 4-leg iron fly · ATM {atm_strike} · Expiry {expiry_str}")
        else:
            st.info(f"💤 Waiting for entry signal (next Wed 10:00 IST) · Expiry {expiry_str or '—'}")

        # ── State freshness ────────────────────────────────────────────────────
        if last_update:
            age_sec, age_label = _staleness(last_update)
            st.caption(f"State: {age_label}  ·  trade_date {trade_date}  ·  qty {qty} ({n_lots} lots × {lot_size})")

        if not legs:
            return   # no position yet — nothing more to show

        # ── Entry context metrics ──────────────────────────────────────────────
        st.markdown("---")
        m1, m2, m3, m4, m5, m6 = st.columns(6)
        m1.metric("ATM Strike",       f"{atm_strike}")
        m2.metric("Expiry",           expiry_str)
        m3.metric("VIX at Entry",     f"{vix_entry:.2f}")
        m4.metric("MA20 at Entry",    f"₹{ma20_entry:,.0f}")
        m5.metric("Net Credit/unit",  f"₹{net_cr_unit:.1f}")
        m6.metric("Combined SL",      f"₹{sl_total:,.0f}")

        # ── Live MTM card ──────────────────────────────────────────────────────
        st.markdown("---")
        mtm_color = "#00e599" if current_mtm >= 0 else "#f87171"
        mtm_bg    = "#031a0c"  if current_mtm >= 0 else "#1a0505"
        mtm_sign  = "+" if current_mtm >= 0 else ""
        sl_pct    = abs(current_mtm) / sl_total * 100 if sl_total else 0
        st.markdown(
            f'<div style="padding:14px 20px;border-radius:10px;'
            f'background:{mtm_bg};border:1px solid {mtm_color};border-left:4px solid {mtm_color};">'
            f'<span style="font-size:0.8em;font-weight:700;text-transform:uppercase;letter-spacing:0.07em;color:#7290b8;">Combined MTM (all 4 legs)</span>'
            f'<br><span style="font-size:1.55em;font-weight:700;color:{mtm_color};">'
            f'{mtm_sign}₹{current_mtm:,.0f}</span>'
            f'&nbsp;&nbsp;<span style="font-size:0.85em;color:#7290b8;">'
            f'({sl_pct:.0f}% of SL ₹{sl_total:,.0f})</span>'
            f'</div>',
            unsafe_allow_html=True,
        )

        if not closed:
            sl_remaining = sl_total + current_mtm   # how much room left before SL fires
            st.progress(
                min(1.0, max(0.0, sl_pct / 100)),
                text=f"SL usage {sl_pct:.0f}%  ·  Room remaining: ₹{sl_remaining:,.0f}"
            )

        # ── 4-leg table ────────────────────────────────────────────────────────
        st.markdown("#### 📋 Position Legs")
        leg_rows = []
        for leg_key, display_action, display_type in (
            ("sell_ce", "SELL", "CE 🔴"),
            ("sell_pe", "SELL", "PE 🔴"),
            ("buy_ce",  "BUY",  "CE 🟢"),
            ("buy_pe",  "BUY",  "PE 🟢"),
        ):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym         = leg.get("symbol", "—")
            strike      = int(leg.get("strike", 0))
            entry_prem  = float(leg.get("entry_prem", 0))
            ltp         = ltps.get(sym, 0.0) or entry_prem
            if "sell" in leg_key:
                leg_mtm = (entry_prem - ltp) * qty
            else:
                leg_mtm = (ltp - entry_prem) * qty
            leg_rows.append({
                "Leg":     display_type,
                "Action":  display_action,
                "Strike":  strike,
                "Symbol":  sym,
                "Entry ₹": entry_prem,
                "LTP ₹":   ltp,
                "Leg MTM ₹": leg_mtm,
            })

        if leg_rows:
            df_legs = pd.DataFrame(leg_rows)
            def _color_leg_pnl(v):
                return "color:#00e599;font-weight:700" if v > 0 else (
                       "color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")
            styled = (
                df_legs.style
                .map(_color_leg_pnl, subset=["Leg MTM ₹"])
                .format({
                    "Entry ₹":   lambda v: f"₹{v:.2f}",
                    "LTP ₹":     lambda v: f"₹{v:.2f}",
                    "Leg MTM ₹": lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
                })
            )
            st.dataframe(styled, width="stretch", hide_index=True)

        # ── Exit schedule ──────────────────────────────────────────────────────
        if not closed:
            st.markdown("---")
            st.caption(
                f"📅 Scheduled exit: **{exit_date} 15:15 IST** (Monday before {expiry_str} expiry)  ·  "
                f"Entry: {entry_time or '—'}"
            )

        _render_today_trades_detail(
            _load_today_trades("nifty_iron_fly_bot"), compact=True
        )


# ══════════════════════════════════════════════════════════════════════════════
#  SENSEX IRON FLY WEEKLY BOT PANEL
# ══════════════════════════════════════════════════════════════════════════════

def render_sensex_iron_fly_panel(ltps: dict):
    """Dashboard panel for the SENSEX Weekly Short Iron Fly bot."""
    state = _load(STATE_FILES["SENSEX_IRON_FLY_WEEKLY"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _sensex_iron_fly_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "SENSEX Iron Fly Weekly Bot — Execution Logic",
                "Short iron fly entered Fri 10:00 (SENSEX≥MA20, no VIX), 50% profit target, delta-based adjustments.",
                [
                    fc_start("📅 Entry day — Friday 10:00 IST"),
                    fc_filter("SENSEX spot ≥ 20-day MA?", "📉 Below trend — skip"),
                    fc_action("🦋 Build short iron fly (strike step 100)",
                              "BUY OTM CE → BUY OTM PE → SELL ATM CE → SELL ATM PE (Δ≈0.10)"),
                    fc_entry("📌 4 legs NRML BFO — held 5–6 days", "1 lot (20 units)"),
                    fc_monitor("🔍 Poll MTM + short-leg deltas every 30s"),
                    fc_monitor("⚙️ Adjust — re-center short leg if |Δ| ∉ [0.20–0.70] for 2 polls"),
                    fc_exit("🎯 Profit target — MTM ≥ 50% of net credit → close all"),
                    fc_exit("⏰ Wednesday 15:15 IST → scheduled exit (no stop-loss)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["SENSEX_IRON_FLY_WEEKLY"])
                _legs    = state.get("legs", {}) if state else {}
                _closed  = state.get("closed", False) if state else False
                _open    = bool(_legs) and not _closed
                _spot_e  = state.get("spot_at_entry", 0) if state else 0
                _ma20_e  = state.get("ma20_at_entry", 0) if state else 0
                _mtm     = float(state.get("current_mtm", 0)) if state else 0
                _prem    = float(state.get("premium_collected", 0)) if state else 0
                _pt      = 0.5 * _prem
                _pt_hit  = _prem > 0 and _mtm >= _pt
                _n_adj   = int(state.get("n_adjustments", 0)) if state else 0
                _gate_ok = bool(_spot_e) and bool(_ma20_e) and _spot_e >= _ma20_e

                if _closed:
                    _ready = ("✅", f"CLOSED — {state.get('exit_reason') or 'scheduled exit'}", "#00c875")
                elif _open and _pt_hit:
                    _ready = ("🎯", f"PROFIT TARGET HIT — MTM ₹{_mtm:,.0f} ≥ 50% credit · exiting", "#00c875")
                elif _open:
                    _col = "#00c875" if _mtm >= 0 else "#fbbf24"
                    _ready = ("📌", f"IN POSITION — MTM ₹{_mtm:,.0f} · PT ₹{_pt:,.0f} · {_n_adj} adj", _col)
                else:
                    _ready = ("🔍", "FLAT — awaiting Friday 10:00 entry (SENSEX ≥ MA20)", "#60a5fa")

                _pt_pct = (_mtm / _pt * 100) if _pt else 0
                render_decision_state(
                    state,
                    key="sensex_iron_fly",
                    updates_note="Updates every 30s while a position is open",
                    metrics=[
                        ("Status", "OPEN" if _open else ("CLOSED" if _closed else "FLAT")),
                        ("Trade Date", state.get("trade_date", "—") if state else "—"),
                        ("Expiry", state.get("expiry_str", "—") if state else "—"),
                        ("ATM Strike", f"{state.get('atm_strike', 0):,.0f}" if state and state.get("atm_strike") else "—"),
                        ("Spot @ entry", f"{_spot_e:,.0f}" if _spot_e else "—"),
                        ("Net Credit/unit", f"₹{state.get('net_credit_per_unit', 0):.2f}" if state and state.get("net_credit_per_unit") else "—"),
                        ("Combined MTM", f"₹{_mtm:,.0f}", f"{_pt_pct:+.0f}% of PT" if _pt else None, "off"),
                        ("Adjustments", f"{_n_adj}"),
                    ],
                    filters=[
                        ("🦋", "Iron fly position open this cycle", _open,
                         "open" if _open else ("closed" if _closed else "flat")),
                        ("📈", "SENSEX ≥ 20-day MA at entry", _gate_ok,
                         f"{_spot_e:,.0f} vs {_ma20_e:,.0f}" if _ma20_e else "no entry yet"),
                        ("🎯", "Profit target (50% credit) reached", _pt_hit,
                         f"MTM ₹{_mtm:,.0f} / PT ₹{_pt:,.0f}" if _pt else "no entry yet"),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Position & Entry Gates",
                    checklist_caption="Positional iron fly — sole entry gate is SENSEX ≥ MA20; risk managed by PT + adjustments.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("sensex_iron_fly_weekly_study/results_summary.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("sensex_iron_fly_weekly_bot")


def _sensex_iron_fly_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🦋 SENSEX Iron Fly Weekly Bot")

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: Short Iron Fly — sell ATM CE+PE straddle, buy OTM CE+PE hedges (Δ≈0.10) &nbsp;|&nbsp; '
                'Champion C4: entry Fri 10:00 IST, SENSEX≥MA20 (no VIX filter) &nbsp;|&nbsp; '
                'IS Sharpe +4.95 · OOS +4.227 &nbsp;|&nbsp; WR 81.0% OOS &nbsp;|&nbsp; '
                'PT 50% of net credit · Exit Wed 15:15 (day-before-expiry) &nbsp;|&nbsp; '
                '1 lot (20 units) NRML BFO &nbsp;|&nbsp; 10/10 stages ✅'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry Conditions (Fri 10:00 IST)**")
                st.markdown(
                    '<div class="condition-row">'
                    '📅 Entry day: Friday (Thursday expiry − 6 days)<br>'
                    '✅ SENSEX spot ≥ 20-day MA (sole regime filter)<br>'
                    '🚫 No VIX filter (Stage 8: VIX≤14 was overfitting)<br>'
                    '📌 Sell ATM CE + ATM PE (straddle) · strike step 100<br>'
                    '📌 Buy OTM CE + OTM PE (hedge, delta≈0.10 via Black-76)<br>'
                    '📌 Product: NRML BFO — held 5–6 days overnight'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules & Adjustments**")
                st.markdown(
                    '<div class="condition-row">'
                    '🎯 Profit target: 50% of net credit collected → exit all legs<br>'
                    '⏰ Scheduled exit: Wednesday 15:15 IST (day before Thursday expiry)<br>'
                    '⚙️ Adjustment: if short leg |delta| exits [0.20–0.70] for 2 polls → '
                    'close that leg + re-open at current ATM (buy hedges unchanged)<br>'
                    '🛑 No stop-loss — PT and adjustments manage risk'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not state:
            st.warning(
                "🔌 State file absent — bot is either not running or has not entered a position yet this week. "
                "Check `live_trading/logs/sensex_iron_fly_weekly_state.json`."
            )
            return

        closed      = state.get("closed", False)
        paper_mode  = state.get("paper_mode", True)
        trade_date  = state.get("trade_date", "—")
        entry_time  = (state.get("entry_time") or "")[:16].replace("T", " ")
        expiry_str  = state.get("expiry_str", "—")
        exit_day    = state.get("exit_day", "—")
        atm_strike  = state.get("atm_strike", 0)
        vix_entry   = state.get("vix_at_entry", 0)
        ma20_entry  = state.get("ma20_at_entry", 0)
        spot_entry  = state.get("spot_at_entry", 0)
        net_cr_unit = float(state.get("net_credit_per_unit", 0))
        premium     = float(state.get("premium_collected", 0))
        qty         = int(state.get("qty", 0))
        lot_size    = int(state.get("lot_size", 20))
        n_lots      = int(state.get("n_lots", 1))
        current_mtm = float(state.get("current_mtm", 0))
        exit_reason = state.get("exit_reason")
        n_adj       = int(state.get("n_adjustments", 0))
        last_update = state.get("last_update", "")
        legs        = state.get("legs", {})

        # ── Header: status banner ──────────────────────────────────────────────
        if closed:
            rsn = exit_reason or "exited"
            emoji = "🎯" if rsn == "profit_target" else "✅"
            st.success(f"{emoji} Position CLOSED — {rsn}")
        elif legs:
            mode_tag = "📝 PAPER" if paper_mode else "🔴 LIVE"
            st.info(
                f"{mode_tag} · Active 4-leg iron fly · ATM {atm_strike} · "
                f"Expiry {expiry_str} · Spot {spot_entry:.0f}"
            )
        else:
            st.info(f"💤 Waiting for entry signal (next Fri 10:00 IST) · Expiry {expiry_str or '—'}")

        # ── State freshness ────────────────────────────────────────────────────
        if last_update:
            age_sec, age_label = _staleness(last_update)
            st.caption(
                f"State: {age_label}  ·  trade_date {trade_date}  ·  "
                f"qty {qty} ({n_lots} lot × {lot_size} units)"
            )

        if not legs:
            return   # no position yet — nothing more to show

        # ── Entry context metrics ──────────────────────────────────────────────
        st.markdown("---")
        m1, m2, m3, m4, m5, m6 = st.columns(6)
        m1.metric("ATM Strike",      f"{atm_strike}")
        m2.metric("Expiry",          expiry_str)
        m3.metric("VIX at Entry",    f"{vix_entry:.2f}")
        m4.metric("MA20 at Entry",   f"₹{ma20_entry:,.0f}" if ma20_entry else "—")
        m5.metric("Net Credit/unit", f"₹{net_cr_unit:.1f}")
        m6.metric("Adjustments",     n_adj)

        # ── Live MTM + PT progress ─────────────────────────────────────────────
        st.markdown("---")
        pt_target   = premium * 0.5
        mtm_color   = "#00e599" if current_mtm >= 0 else "#f87171"
        mtm_bg      = "#031a0c"  if current_mtm >= 0 else "#1a0505"
        mtm_sign    = "+" if current_mtm >= 0 else ""
        st.markdown(
            f'<div style="padding:14px 20px;border-radius:10px;'
            f'background:{mtm_bg};border:1px solid {mtm_color};border-left:4px solid {mtm_color};">'
            f'<span style="font-size:0.8em;font-weight:700;text-transform:uppercase;letter-spacing:0.07em;color:#7290b8;">Combined MTM (all 4 legs)</span>'
            f'<br><span style="font-size:1.55em;font-weight:700;color:{mtm_color};">'
            f'{mtm_sign}₹{current_mtm:,.0f}</span>'
            f'&nbsp;&nbsp;<span style="font-size:0.85em;color:#7290b8;">'
            f'PT target: ₹{pt_target:,.0f} (50% of ₹{premium:,.0f})</span>'
            f'</div>',
            unsafe_allow_html=True,
        )

        if not closed and premium > 0:
            pt_pct = min(max(current_mtm / pt_target, 0.0), 1.0) if pt_target > 0 else 0.0
            st.progress(
                pt_pct,
                text=f"PT progress {pt_pct*100:.0f}%  ·  MTM ₹{current_mtm:+,.0f} / PT ₹{pt_target:,.0f}"
            )

        # ── 4-leg table ────────────────────────────────────────────────────────
        st.markdown("#### 📋 Position Legs")
        leg_rows = []
        for leg_key, display_action, display_type in (
            ("sell_ce", "SELL", "CE 🔴"),
            ("sell_pe", "SELL", "PE 🔴"),
            ("buy_ce",  "BUY",  "CE 🟢"),
            ("buy_pe",  "BUY",  "PE 🟢"),
        ):
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym        = leg.get("symbol", "—")
            strike     = int(leg.get("strike", 0))
            entry_prem = float(leg.get("entry_prem", 0))
            ltp        = ltps.get(sym, 0.0) or entry_prem
            if "sell" in leg_key:
                leg_mtm = (entry_prem - ltp) * qty
            else:
                leg_mtm = (ltp - entry_prem) * qty
            leg_rows.append({
                "Leg":       display_type,
                "Action":    display_action,
                "Strike":    strike,
                "Symbol":    sym,
                "Entry ₹":  entry_prem,
                "LTP ₹":    ltp,
                "Leg MTM ₹": leg_mtm,
            })

        if leg_rows:
            df_legs = pd.DataFrame(leg_rows)
            def _color_leg_pnl(v):
                return "color:#00e599;font-weight:700" if v > 0 else (
                       "color:#f87171;font-weight:700" if v < 0 else "color:#86a3c6")
            styled = (
                df_legs.style
                .map(_color_leg_pnl, subset=["Leg MTM ₹"])
                .format({
                    "Entry ₹":   lambda v: f"₹{v:.2f}",
                    "LTP ₹":     lambda v: f"₹{v:.2f}",
                    "Leg MTM ₹": lambda v: f"{'+'if v>0 else ''}₹{v:,.0f}",
                })
            )
            st.dataframe(styled, width="stretch", hide_index=True)

        # ── Closed trade summary ───────────────────────────────────────────────
        if closed:
            total_pnl = float(state.get("total_pnl", current_mtm))
            color = "green" if total_pnl >= 0 else "red"
            st.markdown(
                f"**Final P&L: <span style='color:{color}'>₹{total_pnl:+,.2f}</span>**"
                f"  (exit reason: {exit_reason or '—'})",
                unsafe_allow_html=True,
            )

        # ── Exit schedule ──────────────────────────────────────────────────────
        if not closed:
            st.markdown("---")
            st.caption(
                f"📅 Scheduled exit: **{exit_day} 15:15 IST** (Wed before {expiry_str} expiry)  ·  "
                f"Entry: {entry_time or '—'}"
            )

        _render_today_trades_detail(
            _load_today_trades("sensex_iron_fly_bot"), compact=True
        )

        # ── Raw state ─────────────────────────────────────────────────────────
        with st.expander("📋 Raw state"):
            st.json(state)


# ══════════════════════════════════════════════════════════════════════════════
#  FLAT BLUE LINE MONTHLY BOT PANEL
# ══════════════════════════════════════════════════════════════════════════════

def render_flat_blue_line_monthly_panel(ltps: dict):
    """Dashboard panel for the Flat Blue Line Monthly (Double Fly) bot."""
    full_state = _load(STATE_FILES["FLAT_BLUE_LINE_MONTHLY"])
    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📒 Journal & stats",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _flat_blue_line_overview(ltps, full_state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "Flat Blue Line Monthly Bot — Execution Logic (NIFTY + BANKNIFTY)",
                "6-leg Double Fly entered the first day after monthly expiry; enter-and-monitor, no adjustments.",
                [
                    fc_start("📅 Entry — 10:00 IST, first day after prior monthly expiry"),
                    fc_filter("ATM Call Black-76 IV ≥ 14%?", "📉 Low vol — skip month"),
                    fc_action("🔵 Build 6-leg Double Fly",
                              "BUY ATM straddle → BUY OTM wings (Δ0.10) → SELL 2× OTM strangle at ATM±D"),
                    fc_entry("📌 6 legs NRML — held into the month",
                             "NIFTY N_C=3/N_P=2 · BANKNIFTY N_C=1/N_P=3"),
                    fc_monitor("🔍 Poll MTM + spot vs breakevens"),
                    fc_exit("🎯 Profit target — MTM ≥ ₹22,500 (NIFTY) / dynamic (BN) → close all"),
                    fc_exit("🛑 Breakeven stop — spot crosses BE_L / BE_U → close all"),
                    fc_exit("⏰ 3 trading days before expiry @ 15:15 → close all"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                full_state = _load(STATE_FILES["FLAT_BLUE_LINE_MONTHLY"])
                def _inst_status(inst):
                    s = (full_state or {}).get(inst, {})
                    return {
                        "open": not s.get("closed", True),
                        "pnl": s.get("total_pnl", 0),
                        "reason": s.get("exit_reason", ""),
                        "month": s.get("month_key", "—"),
                    }

                _ni = _inst_status("NIFTY")
                _bn = _inst_status("BANKNIFTY")
                _any_open = _ni["open"] or _bn["open"]

                def _inst_metric(label, d):
                    if d["open"]:
                        return (label, f"₹{d['pnl']:,.0f}", "OPEN", "off")
                    if d["reason"] in ("target", "be_stop", "pre_expiry", "forced_expiry"):
                        return (label, f"₹{d['pnl']:,.0f}", f"closed ({d['reason']})", "off")
                    if d["reason"] == "low_vol":
                        return (label, "skipped", "IV < 14%", "off")
                    return (label, "flat", "awaiting entry", "off")

                if _any_open:
                    _tot = (_ni["pnl"] if _ni["open"] else 0) + (_bn["pnl"] if _bn["open"] else 0)
                    _ready = ("📌", f"IN POSITION — combined open MTM ₹{_tot:,.0f} · monitoring PT / BE / pre-expiry", "#7b61ff")
                else:
                    _ready = ("🔍", "FLAT — awaiting first trading day after monthly expiry (IV ≥ 14%)", "#60a5fa")

                render_decision_state(
                    full_state,
                    key="flat_blue_line",
                    updates_note="Updates every 30s while a position is open",
                    metrics=[
                        _inst_metric("NIFTY Double Fly", _ni),
                        _inst_metric("BANKNIFTY Double Fly", _bn),
                        ("Month", _ni["month"] if _ni["month"] != "—" else _bn["month"]),
                    ],
                    filters=[
                        ("🟦", "NIFTY position open this cycle", _ni["open"],
                         "open" if _ni["open"] else (_ni["reason"] or "flat")),
                        ("🟧", "BANKNIFTY position open this cycle", _bn["open"],
                         "open" if _bn["open"] else (_bn["reason"] or "flat")),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Per-Instrument Position State",
                    checklist_caption="Monthly positional double-fly — entry IV gate is evaluated once per cycle.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("flat_blue_line_monthly/FINAL_REPORT.md")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("flat_blue_line_monthly_bot")


def _flat_blue_line_overview(ltps: dict, full_state: dict):
    with st.container(border=True):
        st.subheader("🔵 Flat Blue Line Monthly Bot")

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: 6-leg Double Fly (long ATM straddle + short strangle ×2 + long wings Δ≈0.10) &nbsp;|&nbsp; '
                'NIFTY N_C=3/N_P=2: OOS Sharpe +1.77, WR 71% &nbsp;|&nbsp; '
                'BN N_C=1/N_P=3: OOS Sharpe +2.86, WR 85% &nbsp;|&nbsp; '
                'ALL 10 stages ✅'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry (10:00 IST, first tday after prior monthly expiry)**")
                st.markdown(
                    '<div class="condition-row">'
                    '📅 Entry: 10:00 IST · first trading day after prior monthly expiry<br>'
                    '📌 IV filter: ATM Call Black-76 IV ≥ 14% required<br>'
                    '📌 Leg 1+2: BUY 5× ATM Call + 5× ATM Put (long straddle)<br>'
                    '📌 Leg 3+4: BUY N_C×5 OTM Call hedge + N_P×5 OTM Put hedge (Δ≈0.10)<br>'
                    '📌 Leg 5+6: SELL 10× OTM Call (ATM+D) + 10× OTM Put (ATM−D)<br>'
                    '📌 D = round((ATM_C + ATM_P) / 2, strike_step) &nbsp;|&nbsp; Product: NRML'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules**")
                st.markdown(
                    '<div class="condition-row">'
                    '🎯 Exit 1 — Profit target: MTM ≥ ₹22,500 (NIFTY) / dynamic (BN)<br>'
                    '🛑 Exit 2 — Breakeven stop: spot crosses BE_L or BE_U (expiry payoff)<br>'
                    '⏰ Exit 3 — Pre-expiry: 3 trading days before expiry at 15:15 IST<br>'
                    '📌 No mid-trade adjustments — enter and monitor only'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not full_state:
            st.warning(
                "🔌 State file absent — bot is either not running or has not entered a position yet this month. "
                "Check `live_trading/logs/flat_blue_line_monthly_state.json`."
            )
            return

        # ── Per-instrument display ─────────────────────────────────────────────
        for inst in ("NIFTY", "BANKNIFTY"):
            state = full_state.get(inst, {})
            closed = state.get("closed", True)

            st.markdown(f"#### {inst}")

            if closed:
                reason = state.get("exit_reason", "")
                month  = state.get("month_key", "—")
                if reason == "low_vol":
                    st.info(f"📵 {month}: Skipped — IV < 14% at entry.")
                elif reason == "entry_window_expired":
                    st.info(f"⏩ {month}: Entry window expired — waiting for next cycle.")
                elif reason in ("target", "be_stop", "pre_expiry", "forced_expiry"):
                    pnl = state.get("total_pnl", 0)
                    emoji = "🎯" if reason == "target" else ("🛑" if reason == "be_stop" else "⏰")
                    msg = f"{emoji} {month}: Exited ({reason}) · P&L ₹{pnl:,.0f}"
                    if pnl >= 0:
                        st.success(msg)
                    else:
                        st.error(msg)
                else:
                    st.info(f"⏳ {inst}: No open position — awaiting next entry day.")
                continue

            # ── Active position ────────────────────────────────────────────────
            entry_time  = (state.get("entry_time") or "")[:16].replace("T", " ")
            expiry_str  = state.get("expiry_str", "—")
            pre_exit    = state.get("pre_exit_date", "—")
            atm         = int(state.get("atm_strike", 0))
            sc_k        = int(state.get("sc_strike", 0))
            sp_k        = int(state.get("sp_strike", 0))
            hc_k        = int(state.get("hc_strike", 0))
            hp_k        = int(state.get("hp_strike", 0))
            n_c         = int(state.get("n_c", 0))
            n_p         = int(state.get("n_p", 0))
            be_lo       = float(state.get("be_lower", 0))
            be_hi       = float(state.get("be_upper", 0))
            tgt         = float(state.get("profit_target", 0))
            straddle    = float(state.get("straddle_pts", 0))
            lot_size    = int(state.get("lot_size", 0))
            current_mtm = float(state.get("current_mtm", 0))
            current_spot = float(state.get("current_spot", 0))
            legs        = state.get("legs", {})

            # Live MTM from ltps if available
            def _leg_ltp(key):
                sym = legs.get(key, {}).get("symbol", "")
                return ltps.get(sym, legs.get(key, {}).get("entry_prem", 0))

            if ltps and legs:
                unit = lot_size * 5
                live_mtm = unit * (
                    (_leg_ltp("atm_c") - legs["atm_c"]["entry_prem"])
                    + (_leg_ltp("atm_p") - legs["atm_p"]["entry_prem"])
                    + 2 * (legs["sc"]["entry_prem"] - _leg_ltp("sc"))
                    + 2 * (legs["sp"]["entry_prem"] - _leg_ltp("sp"))
                    + n_c * (_leg_ltp("hc") - legs["hc"]["entry_prem"])
                    + n_p * (_leg_ltp("hp") - legs["hp"]["entry_prem"])
                ) if all(k in legs for k in ("atm_c","atm_p","sc","sp","hc","hp")) else current_mtm
            else:
                live_mtm = current_mtm

            mtm_color = "#00e599" if live_mtm >= 0 else "#f87171"

            m1, m2, m3, m4 = st.columns(4)
            m1.metric("MTM (gross)", f"₹{live_mtm:+,.0f}", delta=None)
            m2.metric("Target", f"₹{tgt:,.0f}")
            m3.metric("Spot", f"{current_spot:.0f}" if current_spot else "—")
            m4.metric("Expiry", expiry_str)

            st.markdown(
                f'<div class="condition-row">'
                f'📅 Entry: {entry_time} &nbsp;|&nbsp; Pre-exit: {pre_exit} 15:15<br>'
                f'ATM={atm} &nbsp;·&nbsp; SC={sc_k}/SP={sp_k} &nbsp;·&nbsp; HC={hc_k}/HP={hp_k}<br>'
                f'N_C={n_c}  N_P={n_p} &nbsp;|&nbsp; Straddle={straddle:.1f} &nbsp;|&nbsp; LS={lot_size}<br>'
                f'BE=[{be_lo:.0f}, {be_hi:.0f}]'
                f'</div>',
                unsafe_allow_html=True,
            )

            # Leg table
            if legs:
                import pandas as pd
                rows = []
                label_map = {
                    "atm_c": f"Long ATM Call ({atm})",
                    "atm_p": f"Long ATM Put  ({atm})",
                    "sc":    f"Short Call    ({sc_k})",
                    "sp":    f"Short Put     ({sp_k})",
                    "hc":    f"Long HC       ({hc_k})",
                    "hp":    f"Long HP       ({hp_k})",
                }
                for key, label in label_map.items():
                    leg = legs.get(key, {})
                    ep  = leg.get("entry_prem", 0)
                    ltp = _leg_ltp(key)
                    rows.append({
                        "Leg": label,
                        "Symbol": leg.get("symbol", ""),
                        "Entry ₹": f"{ep:.1f}",
                        "LTP ₹":   f"{ltp:.1f}" if ltp else "—",
                        "Qty":     leg.get("qty", 0),
                    })
                st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)

            with st.expander("📋 Raw state"):
                st.json(state)

            _render_today_trades_detail(
                _load_today_trades("flat_blue_line_bot"), compact=True
            )

            st.markdown("---")


# ══════════════════════════════════════════════════════════════════════════════
#  BANKNIFTY IRON FLY MONTHLY BOT PANEL
# ══════════════════════════════════════════════════════════════════════════════

def render_bnf_iron_fly_monthly_panel(ltps: dict):
    """Dashboard panel for the BANKNIFTY Monthly Short Iron Fly bot."""
    state = _load(STATE_FILES["BNF_IRON_FLY_MONTHLY"])
    tab_overview, tab_flow, tab_state, tab_research, tab_tearsheet, tab_perf, tab_logs = st.tabs([
        "📊 Overview", "🗺️ Strategy Flowchart", "🧠 Live Decision State", "📖 Research Findings", "📑 Tearsheet", "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    if tab_overview.open:
        with tab_overview:
            _bnf_iron_fly_monthly_overview(ltps, state)

    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "BANKNIFTY Iron Fly Monthly Bot — Execution Logic",
                "Short ATM straddle + OTM wings (Δ≈0.15), 50% profit target, delta-range adjustments.",
                [
                    fc_start("📅 Entry — 10:00 IST, first day after prior monthly expiry"),
                    fc_filter("DTE ≥ 2 at entry?", "Too close to expiry"),
                    fc_action("🦋 Build 4-leg iron fly",
                              "SELL ATM CE → SELL ATM PE → BUY OTM CE → BUY OTM PE (Δ≈0.15)"),
                    fc_entry("📌 4 legs NRML — held ~20 days", "10 lots"),
                    fc_monitor("🔍 Poll MTM + short-leg deltas every 2 bars"),
                    fc_monitor("⚙️ Adjust — re-centre short leg if |Δ| ∉ [0.20–0.70] for 2 bars"),
                    fc_exit("🎯 Profit target — MTM ≥ 50% of net premium → close all"),
                    fc_exit("⏰ Day-before-expiry 15:15 IST → scheduled exit (no stop-loss)"),
                ],
            )

    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES["BNF_IRON_FLY_MONTHLY"])
                _legs     = state.get("legs", {}) if state else {}
                _closed   = state.get("closed", False) if state else False
                _open     = bool(_legs) and not _closed
                _mtm      = float(state.get("current_mtm", 0)) if state else 0
                _prem     = float(state.get("premium_collected", 0)) if state else 0
                _pt       = 0.5 * _prem
                _pt_hit   = _prem > 0 and _mtm >= _pt
                _n_adj    = int(state.get("n_adjustments", 0)) if state else 0
                _exit_day = state.get("exit_day", "—") if state else "—"

                if _closed:
                    _ready = ("✅", f"CLOSED — {state.get('exit_reason') or 'scheduled exit'}", "#00c875")
                elif _open and _pt_hit:
                    _ready = ("🎯", f"PROFIT TARGET HIT — MTM ₹{_mtm:,.0f} ≥ 50% · exiting", "#00c875")
                elif _open:
                    _col = "#00c875" if _mtm >= 0 else "#fbbf24"
                    _ready = ("📌", f"IN POSITION — MTM ₹{_mtm:,.0f} · PT ₹{_pt:,.0f} · {_n_adj} adj", _col)
                else:
                    _ready = ("🔍", "FLAT — awaiting first day after monthly expiry (DTE ≥ 2)", "#60a5fa")

                render_decision_state(
                    state,
                    key="bnf_iron_fly_monthly",
                    updates_note="Updates every poll while a position is open",
                    metrics=[
                        ("Status", "OPEN" if _open else ("CLOSED" if _closed else "FLAT")),
                        ("Trade Date", state.get("trade_date", "—") if state else "—"),
                        ("Expiry", state.get("expiry_str", "—") if state else "—"),
                        ("ATM Strike", f"{state.get('atm_strike', 0):,.0f}" if state and state.get("atm_strike") else "—"),
                        ("Net Credit/unit", f"₹{state.get('net_credit_per_unit', 0):.2f}" if state and state.get("net_credit_per_unit") else "—"),
                        ("Combined MTM", f"₹{_mtm:,.0f}", f"PT ₹{_pt:,.0f}" if _pt else None, "off"),
                        ("Adjustments", f"{_n_adj}"),
                        ("Sched. Exit", _exit_day),
                    ],
                    filters=[
                        ("🦋", "Iron fly position open this cycle", _open,
                         "open" if _open else ("closed" if _closed else "flat")),
                        ("🎯", "Profit target (50% premium) reached", _pt_hit,
                         f"MTM ₹{_mtm:,.0f} / PT ₹{_pt:,.0f}" if _pt else "no entry yet"),
                    ],
                    readiness=_ready,
                    checklist_title="🔍 Position State",
                    checklist_caption="Monthly positional — entry is conditional only on DTE; risk managed by PT + delta adjustments.",
                )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("banknifty_iron_fly_monthly_study_v2/results_summary.md")

    if tab_tearsheet.open:
        with tab_tearsheet:
            render_research_tearsheet("banknifty_iron_fly_monthly_study_v2")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "banknifty_iron_fly_monthly_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("banknifty_iron_fly_monthly_bot")


def _bnf_iron_fly_monthly_overview(ltps: dict, state: dict):
    with st.container(border=True):
        st.subheader("🦋 BANKNIFTY Iron Fly Monthly Bot")

        with st.expander("📖 Strategy & Research Details"):
            st.markdown(
                '<div class="research-badge">'
                'Research: Short ATM straddle + long OTM wings (Δ≈0.15) &nbsp;|&nbsp; '
                'Champion (OOS): adj [0.20–0.70], PT 50% &nbsp;|&nbsp; '
                'IS Sharpe +2.355 · OOS +1.555 &nbsp;|&nbsp; WR 85.7% OOS &nbsp;|&nbsp; '
                'Delta adj every 2 bars · 10 lots NRML · ALL 10 stages ✅'
                '</div>',
                unsafe_allow_html=True,
            )
            ec1, ec2 = st.columns(2)
            with ec1:
                st.markdown("**Entry Conditions (10:00 IST)**")
                st.markdown(
                    '<div class="condition-row">'
                    '📅 Entry: first trading day after prior monthly expiry at 10:00 IST<br>'
                    '📌 Sell ATM CE + ATM PE (short straddle)<br>'
                    '📌 Buy OTM CE + OTM PE (hedge, delta≈0.15 via Black-76)<br>'
                    '📌 Product: NRML — held ~20 days to day-before-expiry<br>'
                    '📌 DTE ≥ 2 at entry'
                    '</div>',
                    unsafe_allow_html=True,
                )
            with ec2:
                st.markdown("**Exit Rules & Adjustments**")
                st.markdown(
                    '<div class="condition-row">'
                    '🎯 Profit target: 50% of net premium collected → buy to close all legs<br>'
                    '⏰ Scheduled exit: day-before-expiry 15:15 IST<br>'
                    '⚙️ Adjustment: if short leg delta exits [0.20–0.70] for 2 bars → '
                    'close that leg + re-open at current ATM (same expiry, same lot size)<br>'
                    '🛑 No stop-loss — adjustments handle adverse moves'
                    '</div>',
                    unsafe_allow_html=True,
                )

        if not state:
            st.warning(
                "🔌 State file absent — bot is either not running or has not entered a position yet this month. "
                f"Check `live_trading/logs/banknifty_iron_fly_monthly_state.json`."
            )
            return

        closed      = state.get("closed", False)
        paper_mode  = state.get("paper_mode", True)
        trade_date  = state.get("trade_date", "—")
        entry_time  = (state.get("entry_time") or "")[:16].replace("T", " ")
        expiry_str = state.get("expiry_str", "—")
        exit_day   = state.get("exit_day", "—")
        atm_strike = state.get("atm_strike", 0)
        vix_entry  = state.get("vix_at_entry", 0)
        spot_entry = state.get("spot_at_entry", 0)
        net_cr_unit = float(state.get("net_credit_per_unit", 0))
        premium    = float(state.get("premium_collected", 0))
        qty        = int(state.get("qty", 0))
        lot_size   = int(state.get("lot_size", 30))
        n_lots     = int(state.get("n_lots", 10))
        current_mtm = float(state.get("current_mtm", 0))
        exit_reason = state.get("exit_reason")
        n_adj      = int(state.get("n_adjustments", 0))
        last_update = state.get("last_update", "")
        legs        = state.get("legs", {})

        # ── Header: status banner ──────────────────────────────────────────────
        if closed:
            rsn = exit_reason or "exited"
            st.success(f"✅ Position CLOSED — {rsn}")
        elif legs:
            mode_tag = "📝 PAPER" if paper_mode else "🔴 LIVE"
            st.info(
                f"{mode_tag} · Active 4-leg iron fly · ATM {atm_strike} · "
                f"Expiry {expiry_str} · Spot {spot_entry:.0f} · VIX {vix_entry:.1f}"
            )
        else:
            st.info("Bot is running — waiting for next entry day.")
            return

        # ── MTM + stats ──────────────────────────────────────────────────────
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Entry", entry_time[:10] if entry_time else "—", trade_date)
        c2.metric("Expiry", expiry_str, f"Exit: {exit_day} 15:15")
        c3.metric("MTM (₹)", f"{current_mtm:+,.0f}")
        c4.metric("Adjustments", n_adj, f"PT: ₹{premium * 0.5:,.0f}")

        # ── 4 legs ─────────────────────────────────────────────────────────────
        st.markdown("**Legs**")
        headers = ["Leg", "Symbol", "Entry (₹)", "LTP (₹)", "MTM (₹)", "Strike",
                   "Δ entry", "Δ now (trigger)", "Δ now (broker)", "Δ gap", "IV broker %"]
        _fmt = lambda v: "—" if v is None else f"{float(v):.3f}"
        row_data, gaps = [], []
        for leg_key, leg_label in [
            ("sell_ce", "SELL CE ATM"),
            ("sell_pe", "SELL PE ATM"),
            ("buy_ce",  "BUY CE OTM"),
            ("buy_pe",  "BUY PE OTM"),
        ]:
            leg = legs.get(leg_key, {})
            if not leg:
                continue
            sym   = leg.get("symbol", "—")
            entry = float(leg.get("entry_prem", 0))
            ltp   = ltps.get(sym, entry)
            if "sell" in leg_key:
                pnl = (entry - ltp) * qty
            else:
                pnl = (ltp - entry) * qty
            strike = leg.get("strike", 0)
            d_bot, d_brk = leg.get("trigger_delta", leg.get("delta")), leg.get("broker_delta")
            gap = abs(d_bot - d_brk) if d_bot is not None and d_brk is not None else None
            if gap is not None:
                gaps.append((leg_label, gap))
            flag = "" if gap is None else (" 🔴" if gap >= 0.10 else " 🟡" if gap >= 0.05 else " 🟢")
            ent_d = _fmt(leg.get("entry_delta")) + (" *" if leg.get("entry_delta_derived") else "")
            biv = leg.get("broker_iv")
            row_data.append([leg_label, sym, f"{entry:.2f}", f"{ltp:.2f}",
                             f"{pnl:+,.0f}", f"{strike:,}", ent_d, _fmt(d_bot),
                             _fmt(d_brk), ("—" if gap is None else f"{gap:.3f}{flag}"),
                             "—" if biv is None else f"{float(biv):.1f}"])

        if row_data:
            st.dataframe(
                pd.DataFrame(row_data, columns=headers),
                width="stretch", hide_index=True,
            )
            band = state.get("adj_band") or [0.20, 0.75]
            lo, hi = band[0], band[1]
            st.caption(
                f"Δ = absolute delta. Trigger Δ is what drives adjustments (short legs adjust when "
                f"outside [{lo:.2f}, {hi:.2f}] for 2 polls): OpenAlgo broker Greeks each poll, falling "
                f"back to a local per-leg implied-IV delta, then to flat entry-VIX "
                f"({float(state.get('model_sigma', vix_entry / 100 if vix_entry else 0)) * 100:.1f}%) "
                f"(source shown below). Shorts show the trigger value; hedge legs show the flat-VIX "
                f"model. Broker Δ = OpenAlgo Greeks (refreshed ~every 60s). "
                f"Gap: 🟢 <0.05, 🟡 0.05-0.10, 🔴 ≥0.10. "
                f"* = entry Δ derived from stored entry spot/VIX, broker entry Δ not captured."
            )
            short_gaps = [g for n_, g in gaps if n_.startswith("SELL")]
            if short_gaps and max(short_gaps) >= 0.10:
                st.error(
                    "Trigger delta and broker delta disagree by 0.10+ on a short leg (the trigger is "
                    "probably on a fallback source, or the broker value is stale). Check the "
                    "source shown below the table."
                )
            elif short_gaps and max(short_gaps) >= 0.05:
                st.warning("Trigger and broker delta differ by 0.05-0.10 on a short leg — worth watching.")

            # distance of each short leg to the adjustment band, in Nifty-style spot points
            for leg_key, nm in (("sell_ce", "CE"), ("sell_pe", "PE")):
                leg = legs.get(leg_key, {})
                d = leg.get("trigger_delta", leg.get("delta"))
                if d is None:
                    continue
                src = leg.get("trigger_src", "model")
                streak = state.get(f"streak_{nm.lower()}", 0)
                room_hi, room_lo = hi - d, d - lo
                st.markdown(
                    f"Short {nm}: Δ {d:.3f} · room to {hi:.2f} upper = {room_hi:+.3f} · "
                    f"room to {lo:.2f} lower = {room_lo:+.3f} · polls outside band: {streak} of 2 · source: {src}"
                )
            ts = state.get("delta_ts")
            if ts:
                st.caption(f"Deltas last updated {str(ts)[:19].replace('T', ' ')} · spot "
                           f"{float(state.get('spot_now', 0)):,.0f}")

        adj_hist = state.get("adjustments") or []
        st.markdown(f"**Adjustment log** ({len(adj_hist)})")
        if adj_hist:
            adj_rows = []
            for a in adj_hist:
                adj_rows.append([
                    str(a.get("ts", ""))[:16].replace("T", " "),
                    a.get("leg", "").replace("sell_", "short ").upper(),
                    "Δ too high (ITM)" if a.get("side") == "high" else "Δ too low (OTM)",
                    f"{a.get('old_strike')} → {a.get('new_strike')}",
                    _fmt(a.get("old_entry_delta")),
                    _fmt(a.get("trigger_delta")),
                    _fmt(a.get("trigger_broker_delta")),
                    _fmt(a.get("new_entry_delta")),
                    _fmt(a.get("new_entry_broker_delta")),
                    f"{float(a.get('spot', 0)):,.0f}",
                    f"{float(a.get('old_fill', 0)):.2f} / {float(a.get('new_fill', 0)):.2f}",
                    f"{float(a.get('realized_pnl', 0)):+,.0f}",
                ])
            st.dataframe(
                pd.DataFrame(adj_rows, columns=[
                    "When", "Leg", "Trigger", "Strike", "Δ at entry (old)",
                    "Δ at trigger (bot)", "Δ at trigger (broker)", "Δ new (bot)",
                    "Δ new (broker)", "Spot", "Close / reopen ₹", "Realized ₹"]),
                width="stretch", hide_index=True,
            )
        else:
            st.caption("No adjustments yet this cycle. Short legs are within the band.")

        # ── Closed trade summary ───────────────────────────────────────────────
        if closed:
            total_pnl = float(state.get("total_pnl", 0))
            color = "green" if total_pnl >= 0 else "red"
            st.markdown(
                f"**Final P&L: <span style='color:{color}'>₹{total_pnl:+,.2f}</span>**"
                f"  (exit reason: {exit_reason or '—'})",
                unsafe_allow_html=True,
            )
        else:
            # ── Profit target indicator ────────────────────────────────────────
            if premium > 0:
                pt_target = premium * 0.5
                pct = min(current_mtm / pt_target * 100, 100)
                st.progress(
                    min(max(current_mtm / pt_target, 0), 1.0),
                    text=f"MTM ₹{current_mtm:+,.0f} / PT ₹{pt_target:,.0f} "
                         f"(50% of ₹{premium:,.0f} premium)"
                )

        _render_today_trades_detail(
            _load_today_trades("bnf_iron_fly_monthly_bot"), compact=True
        )

        # ── Raw state ─────────────────────────────────────────────────────────
        with st.expander("📋 Raw state"):
            st.json(state)


# ══════════════════════════════════════════════════════════════════════════════
#  NIFTY MA CROSS SELLER BOT PANEL
# ══════════════════════════════════════════════════════════════════════════════

def _nifty_ma_cross_entry_decision_trail(entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open trade."""
    records = _read_jsonl_tail(LOGS_DIR / "nifty_ma_cross_seller_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def render_nifty_ma_cross_panel(ltps: dict):
    """
    Three-tab panel for the NIFTY MA Cross Seller Bot:
      Tab 1 — Overview (position card + key metrics)
      Tab 2 — Strategy Flowchart (rich colour SVG)
      Tab 3 — Live Decision State (auto-refreshing indicator snapshot)
    """
    state = _load(STATE_FILES.get("NIFTY_MA_CROSS_SELLER"))

    st.markdown("## 🤖 NIFTY MA Cross Seller")
    st.caption(
        "SMA(15) / SMA(225) on 3m NIFTY bars · Trend variant · NRML overnight · "
        "10 lots · SL 3× · Week-2 blocked · ALL 10 stages pass"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                active = state.get("active_trade")
                nifty  = state.get("nifty_ltp", 0.0)
                vix    = state.get("vix_ltp", 0.0)
                expiry = state.get("expiry_str", "—")
                dte    = state.get("dte")
                updated = state.get("last_update", "")[:19].replace("T", " ")
                readiness = state.get("readiness", "UNKNOWN")
                bars   = state.get("bars_3m_count", 0)
                warmed = state.get("sma_warmed", False)

                # Readiness banner
                _banner = {
                    "READY":        ("🟢", "READY TO TRADE", "#00c875"),
                    "IN_POSITION":  ("📉", "IN POSITION",    "#7b61ff"),
                    "WEEK2_BLOCKED":("🚫", "WEEK-2 BLOCKED", "#f87171"),
                    "CUTOFF_PASSED":("⏰", "ENTRY CUTOFF PASSED", "#fbbf24"),
                    "LOCKOUT":      ("🔒", "LOCKED OUT",     "#fb923c"),
                    "WARMING_UP":   ("⏳", "WARMING UP",     "#60a5fa"),
                    "DANGER_ZONE":  ("⚠️", "DANGER ZONE (VIX<13+ADX≥25)", "#f87171"),
                    "UNKNOWN":      ("❓", "UNKNOWN",        "#94a3b8"),
                }
                icon, label, colour = _banner.get(readiness, _banner["UNKNOWN"])
                st.markdown(
                    f'<div style="background:{colour}22;border-left:4px solid {colour};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{icon}</span> '
                    f'<strong style="color:{colour};font-size:1.05em">{label}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                # Top metrics
                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric("NIFTY", f"{nifty:,.1f}" if nifty else "—")
                c2.metric("INDIAVIX", f"{vix:.2f}" if vix else "—")
                c3.metric("Expiry", expiry or "—")
                c4.metric("DTE", str(dte) if dte is not None else "—")
                c5.metric("3m Bars", f"{bars}" + ("" if warmed else " ⏳"))

                st.markdown("---")

                # Active position card
                if active:
                    sym        = active.get("symbol", "")
                    opt_type   = active.get("opt_type", "")
                    entry_p    = float(active.get("entry_prem", 0))
                    sl_p       = float(active.get("sl_prem", 0))
                    qty        = int(active.get("qty", 0))
                    entry_time = active.get("entry_ts", "")
                    ltp_now    = ltps.get(sym, entry_p)

                    st.markdown("### 📌 Open Position")
                    st.caption(
                        f"SELL {opt_type} · NRML overnight hold — exits on reversal cross, "
                        f"3× SL, or expiry-day 15:14 IST cutoff (not a daily EOD exit)"
                    )
                    _render_active_position_lifecycle(
                        symbol=sym,
                        order_id="",
                        entry_price=entry_p,
                        sl_price=sl_p,
                        target_price=None,
                        qty=qty,
                        entry_time=entry_time,
                        ltp=ltp_now,
                        eod_exit_time="",
                        decision_trail=_nifty_ma_cross_entry_decision_trail(entry_time),
                    )
                else:
                    st.info("No open position. Bot is flat and scanning for signals.")

                # Today's closed trades from perf DB
                today_trades = _load_today_trades("nifty_ma_cross_seller_bot")
                if today_trades:
                    st.markdown("### 📋 Today's Closed Trades")
                    _render_today_trades_detail(today_trades)

            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            st.markdown("#### NIFTY MA Cross Seller — Execution Logic")
            st.caption(
                "How the bot decides on every completed 3-minute bar. "
                "Follow the path from Session Start to ORDER PLACED."
            )

            flowchart_html = """
<style>
  .fc-wrap { font-family: 'Inter', 'Segoe UI', sans-serif; padding: 8px 0; }
  .fc-node {
    display: inline-flex; align-items: center; justify-content: center;
    text-align: center; border-radius: 10px; font-weight: 600;
    font-size: 13px; line-height: 1.35; padding: 10px 16px;
    box-shadow: 0 2px 8px rgba(0,0,0,.25);
  }
  .fc-start  { background: #6a4fe0; color: #fff; border-radius: 24px; padding: 10px 24px; }
  .fc-action { background: #1e40af; color: #dbeafe; }
  .fc-check  { background: #064e3b; color: #6ee7b7; border-radius: 50px; }
  .fc-block  { background: #7f1d1d; color: #fca5a5; }
  .fc-entry  { background: #14532d; color: #86efac; }
  .fc-exit   { background: #78350f; color: #fde68a; }
  .fc-monitor{ background: #1e3a5f; color: #93c5fd; }
  .fc-arrow  { color: #8b9bb4; font-size: 20px; line-height: 1; user-select: none; }
  .fc-label  { font-size: 11px; color: #94a3b8; font-weight: 500; }
  .fc-row    { display: flex; align-items: center; gap: 6px; margin: 4px 0; }
  .fc-col    { display: flex; flex-direction: column; align-items: center; gap: 0; }
  .fc-split  { display: flex; gap: 16px; align-items: flex-start; justify-content: center; }
  .fc-branch { display: flex; flex-direction: column; align-items: center; gap: 4px; }
  .fc-yes    { color: #4ade80; font-size: 11px; font-weight: 700; }
  .fc-no     { color: #f87171; font-size: 11px; font-weight: 700; }
</style>

<div class="fc-wrap">

<!-- ── SESSION START ─────────────────────────────────────────────────────── -->
<div class="fc-col">

  <div class="fc-row">
    <div class="fc-node fc-start">☀️ Session Start (09:15)</div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-action">📚 Load 15 days of 1m history<br><span style="font-weight:400;font-size:11px">Convert → 3m bars · Warm SMA(15) & SMA(225)</span></div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-action">🔌 Subscribe WebSocket<br><span style="font-weight:400;font-size:11px">NIFTY index ticks + INDIA VIX</span></div>
  </div>

  <div class="fc-arrow">↓</div>

<!-- ── TICK LOOP ──────────────────────────────────────────────────────────── -->

  <div class="fc-row">
    <div class="fc-node fc-action" style="background:#1e293b;color:#94a3b8">⚡ Every 1-min bar close<br><span style="font-weight:400;font-size:11px">Accumulate ticks → OHLC</span></div>
  </div>

  <div class="fc-arrow">↓</div>

  <div class="fc-row">
    <div class="fc-node fc-check">3 × 1m bars accumulated?</div>
  </div>

  <div class="fc-split">
    <div class="fc-branch">
      <div class="fc-no">NO</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-block" style="font-size:11px">Wait for more ticks</div>
    </div>
    <div class="fc-branch">
      <div class="fc-yes">YES</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-action">🕒 3m bar complete<br><span style="font-weight:400;font-size:11px">Append to bars deque · Compute SMA(15)/SMA(225)</span></div>
    </div>
  </div>

  <div style="height:12px"></div>
  <div class="fc-arrow">↓ (YES path continues)</div>
  <div style="height:4px"></div>

<!-- ── POSITION CHECK ─────────────────────────────────────────────────────── -->

  <div class="fc-row">
    <div class="fc-node fc-check">Active NRML position open?</div>
  </div>

  <div class="fc-split">

    <div class="fc-branch">
      <div class="fc-yes">YES → MONITOR</div>
      <div class="fc-arrow">↓</div>
      <div class="fc-node fc-monitor">🔍 Monitor Position</div>
      <div class="fc-arrow">↓</div>

      <div style="display:flex;flex-direction:column;gap:6px;align-items:center">

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">Premium ≥ 3× entry?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">🛑 EXIT<br><span style="font-size:10px">SL_3X</span></div>
        </div>

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">14:30 on expiry day?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">🛑 EXIT<br><span style="font-size:10px">EXPIRY_GATE</span></div>
        </div>

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">15:15 on expiry day?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">🛑 EXIT<br><span style="font-size:10px">EOD_EXPIRY</span></div>
        </div>

        <div class="fc-row">
          <div class="fc-node fc-check" style="font-size:11px">Opposite SMA cross?</div>
          <div style="width:6px"></div>
          <div class="fc-yes">YES</div>
          <div class="fc-arrow">→</div>
          <div class="fc-node fc-exit">🛑 EXIT<br><span style="font-size:10px">REVERSAL</span></div>
        </div>

        <div class="fc-no" style="margin-top:4px">ALL NO → Hold overnight (NRML) 🌙</div>
      </div>
    </div>

    <div style="width:2px;background:#334155;min-height:200px;margin:0 8px"></div>

    <div class="fc-branch">
      <div class="fc-no">NO → SCAN FOR ENTRY</div>
      <div class="fc-arrow">↓</div>

<!-- ── ENTRY FILTERS (SEQUENTIAL) ─────────────────────────────────────────── -->

      <div style="display:flex;flex-direction:column;gap:5px;align-items:center">

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">≥ 230 bars warmed?</div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">⏳ Warming up</div>
        </div>

        <div class="fc-arrow">↓ YES</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">SMA cross detected?</div>
          <div class="fc-no">NO →</div>
          <div class="fc-node fc-block" style="font-size:11px">No signal</div>
        </div>

        <div class="fc-arrow">↓ YES</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px;background:#7c3aed;color:#ede9fe">Calendar day 8–14?<br><span style="font-size:10px">(Week-2 filter)</span></div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px;background:#4c1d95;color:#c4b5fd">🚫 WEEK-2<br>BLOCKED</div>
        </div>

        <div class="fc-arrow">↓ NO</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">Time ≥ 14:00?</div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px">⏰ Entry cutoff</div>
        </div>

        <div class="fc-arrow">↓ NO</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">Lockout &lt; 450 bars?</div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px">🔒 Too soon<br>after last cross</div>
        </div>

        <div class="fc-arrow">↓ NO (≥ 450 bars)</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">DTE &lt; 2?</div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px">📅 Too close<br>to expiry</div>
        </div>

        <div class="fc-arrow">↓ NO</div>

        <div class="fc-row" style="gap:4px">
          <div class="fc-node fc-check" style="font-size:11px">VIX&lt;13 AND ADX≥25?</div>
          <div class="fc-yes">YES →</div>
          <div class="fc-node fc-block" style="font-size:11px">⚠️ Danger zone<br>(skip)</div>
        </div>

        <div class="fc-arrow">↓ NO (all filters clear)</div>

<!-- ── CROSS DIRECTION → ORDER ─────────────────────────────────────────────── -->

        <div class="fc-node fc-check" style="font-size:12px">Cross direction?</div>

        <div class="fc-split" style="gap:24px;margin-top:8px">
          <div class="fc-branch">
            <div style="color:#f87171;font-size:11px;font-weight:700">BEARISH<br>(fast ↓ below slow)</div>
            <div class="fc-arrow">↓</div>
            <div class="fc-node fc-entry" style="background:#1a3a2a">
              📉 SELL ATM CE<br>
              <span style="font-size:10px;font-weight:400">NRML · 10 lots · SL 3×</span>
            </div>
          </div>
          <div class="fc-branch">
            <div style="color:#4ade80;font-size:11px;font-weight:700">BULLISH<br>(fast ↑ above slow)</div>
            <div class="fc-arrow">↓</div>
            <div class="fc-node fc-entry">
              📈 SELL ATM PE<br>
              <span style="font-size:10px;font-weight:400">NRML · 10 lots · SL 3×</span>
            </div>
          </div>
        </div>

        <div style="height:10px"></div>
        <div class="fc-node" style="background:#7b61ff22;border:1px solid #7b61ff;color:#c4b5fd;font-size:12px">
          🌙 Hold overnight until exit trigger
        </div>

      </div>
    </div>

  </div>

</div>

<!-- ── LEGEND ─────────────────────────────────────────────────────────────── -->
<div style="margin-top:24px;padding:12px 16px;background:#0f172a;border-radius:8px;
            display:flex;gap:20px;flex-wrap:wrap;font-size:11px;">
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#064e3b;margin-right:6px"></span><span style="color:#94a3b8">Decision check</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e40af;margin-right:6px"></span><span style="color:#94a3b8">Action / process</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#7f1d1d;margin-right:6px"></span><span style="color:#94a3b8">Blocked / skip</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#14532d;margin-right:6px"></span><span style="color:#94a3b8">Entry order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#78350f;margin-right:6px"></span><span style="color:#94a3b8">Exit order</span></div>
  <div><span style="display:inline-block;width:12px;height:12px;border-radius:3px;
       background:#1e3a5f;margin-right:6px"></span><span style="color:#94a3b8">Monitor loop</span></div>
</div>

</div>
"""
            # st.iframe auto-detects a raw HTML string and sandboxes it in an iframe
            # (replaces the deprecated st.components.v1.html); height="content"
            # auto-sizes to the flowchart instead of a fixed-height scroll box.
            st.iframe(flowchart_html, height="content")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES.get("NIFTY_MA_CROSS_SELLER"))
                if not state:
                    st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")
                else:
                    updated = state.get("last_update", "")[:19].replace("T", " ")
                    st.caption(f"State file last written: **{updated}** · Updates every 3 minutes (on bar close)")

                    col_refresh = st.columns([1, 4])[0]
                    with col_refresh:
                        if st.button("🔄 Refresh Now"):
                            st.rerun()

                    st.markdown("---")

                    # ── Signal Engine ─────────────────────────────────────────────────
                    st.markdown("### 📡 Signal Engine")

                    sma_fast   = state.get("sma_fast")
                    sma_slow   = state.get("sma_slow")
                    sma_gap    = state.get("sma_gap")
                    bars_count = state.get("bars_3m_count", 0)
                    warmed     = state.get("sma_warmed", False)
                    last_cross = state.get("last_cross_dir", "—")
                    cross_ago  = state.get("last_cross_bars_ago", "—")
                    filters    = state.get("filters", {})
                    bars_since = filters.get("bars_since_cross", 0)
                    lockout_total   = filters.get("lockout_total", 450)
                    lockout_remaining = filters.get("lockout_remaining", 0)
                    locked     = filters.get("locked", False)

                    sc1, sc2, sc3 = st.columns(3)
                    with sc1:
                        if sma_fast is not None:
                            st.metric("SMA Fast (15)", f"{sma_fast:,.2f}")
                        else:
                            st.metric("SMA Fast (15)", "warming…")
                    with sc2:
                        if sma_slow is not None:
                            st.metric("SMA Slow (225)", f"{sma_slow:,.2f}")
                        else:
                            st.metric("SMA Slow (225)", "warming…")
                    with sc3:
                        if sma_gap is not None:
                            gap_dir = "▲ Bullish" if sma_gap > 0 else "▼ Bearish"
                            st.metric("Fast − Slow", f"{sma_gap:+.2f}", delta=gap_dir,
                                      delta_color="normal" if sma_gap > 0 else "inverse")
                        else:
                            st.metric("Fast − Slow", "—")

                    sc4, sc5, sc6 = st.columns(3)
                    sc4.metric("3m Bars Loaded", f"{bars_count} / 230 min",
                               delta="✅ Warmed" if warmed else "⏳ Warming up",
                               delta_color="off")

                    # Lockout progress
                    pct_done = (bars_since / lockout_total * 100) if lockout_total else 100
                    sc5.metric(
                        "Lockout Progress",
                        f"{bars_since} / {lockout_total} bars",
                        delta=f"🔒 {lockout_remaining} to go" if locked else "✅ Unlocked",
                        delta_color="off",
                    )
                    sc6.metric("Last Cross", str(last_cross) if last_cross else "—",
                               delta=f"{cross_ago} bars ago" if cross_ago and cross_ago != "—" else None,
                               delta_color="off")

                    # Lockout bar
                    bar_color = "#4ade80" if not locked else "#fb923c"
                    st.markdown(
                        f'<div style="margin:6px 0 2px;font-size:.8em;color:#8b9bb4">'
                        f'Anti-whipsaw lockout ({bars_since}/{lockout_total} bars completed)</div>'
                        f'<div style="background:#1e293b;border-radius:4px;height:10px;overflow:hidden">'
                        f'<div style="background:{bar_color};width:{min(pct_done,100):.0f}%;height:100%;'
                        f'transition:width .4s"></div></div>'
                        f'<div style="font-size:.75em;color:#8b9bb4;margin-top:2px">'
                        f'{"🔒 LOCKED — " + str(lockout_remaining) + " bars remaining before next entry allowed" if locked else "✅ UNLOCKED — cross accepted if all other filters clear"}'
                        f'</div>',
                        unsafe_allow_html=True,
                    )

                    st.markdown("---")

                    # ── Today's Filters ───────────────────────────────────────────────
                    st.markdown("### 🔍 Today's Entry Filters")

                    cal_day   = filters.get("calendar_day", "?")
                    w2        = filters.get("week2_blocked", False)
                    cutoff    = filters.get("after_entry_cutoff", False)
                    dz        = filters.get("danger_zone_vix", False)
                    dte_ok    = filters.get("dte_ok", False)
                    min_dte   = filters.get("min_dte", 2)
                    dte_val   = state.get("dte")
                    vix_thr   = filters.get("vix_threshold", 13.0)
                    vix_val   = state.get("vix_ltp", 0.0)

                    def _frow(icon, name, ok, note=""):
                        colour = "#00c875" if ok else "#f87171"
                        badge  = "✅ PASS" if ok else "❌ BLOCK"
                        st.markdown(
                            f'<div style="display:flex;align-items:center;padding:7px 12px;'
                            f'margin:3px 0;background:#0f172a;border-radius:7px;gap:10px;">'
                            f'<span style="font-size:1.2em">{icon}</span>'
                            f'<span style="flex:1;color:#e2e8f0;font-size:.9em">{name}</span>'
                            f'<span style="font-size:.8em;color:#8b9bb4">{note}</span>'
                            f'<span style="background:{colour}22;color:{colour};font-size:.75em;'
                            f'font-weight:700;padding:2px 8px;border-radius:4px">{badge}</span>'
                            f'</div>',
                            unsafe_allow_html=True,
                        )

                    _frow("📅", f"Week-2 block (day {cal_day})",
                          not w2,
                          f"Days 8–14 blocked · Today is day {cal_day}")
                    _frow("⏰", "Entry cutoff < 14:00 IST",
                          not cutoff,
                          "No new entries after 14:00")
                    _frow("🔒", "Anti-whipsaw lockout",
                          not locked,
                          f"{bars_since}/{lockout_total} bars elapsed")
                    _frow("📆", f"DTE ≥ {min_dte}",
                          dte_ok,
                          f"DTE = {dte_val}" if dte_val is not None else "No expiry resolved")
                    _frow("⏳", "SMA warm-up complete",
                          warmed,
                          f"{bars_count}/230 bars loaded")
                    _frow("⚠️", f"Danger zone clear (VIX < {vix_thr} AND ADX ≥ 25)",
                          not dz,
                          f"VIX = {vix_val:.2f}" if vix_val else "VIX unknown")

                    st.markdown("---")

                    # ── Overall Verdict ───────────────────────────────────────────────
                    st.markdown("### 🎯 Signal Readiness")
                    readiness = state.get("readiness", "UNKNOWN")
                    _banner = {
                        "READY":        ("🟢", "READY — next valid SMA cross will trigger an order", "#00c875"),
                        "IN_POSITION":  ("📉", "IN POSITION — monitoring for exit trigger, no new entries", "#7b61ff"),
                        "WEEK2_BLOCKED":("🚫", "WEEK-2 BLOCKED — no entries on calendar days 8–14", "#f87171"),
                        "CUTOFF_PASSED":("⏰", "ENTRY CUTOFF PASSED — 14:00 IST has elapsed", "#fbbf24"),
                        "LOCKOUT":      ("🔒", f"LOCKED OUT — {lockout_remaining} bars until next entry allowed", "#fb923c"),
                        "WARMING_UP":   ("⏳", f"WARMING UP — {bars_count}/230 3m bars loaded, need {230-bars_count} more", "#60a5fa"),
                        "DANGER_ZONE":  ("⚠️", f"DANGER ZONE — VIX={vix_val:.1f} < {vix_thr} (ADX check at entry time)", "#f87171"),
                        "UNKNOWN":      ("❓", "State unknown", "#94a3b8"),
                    }
                    icon, msg, colour = _banner.get(readiness, _banner["UNKNOWN"])
                    st.markdown(
                        f'<div style="background:{colour}22;border:1.5px solid {colour};'
                        f'border-radius:10px;padding:16px 20px;font-size:1em;">'
                        f'<span style="font-size:1.5em">{icon}</span> '
                        f'<strong style="color:{colour}">{msg}</strong>'
                        f'</div>',
                        unsafe_allow_html=True,
                    )

            _refresh_tab_state()
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("ma_cross_options_seller_study/results_summary.md")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_ma_cross_seller_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_ma_cross_seller_bot")


# ══════════════════════════════════════════════════════════════════════════════
#  EMA SPREAD PANELS  (NIFTY · BANKNIFTY · SENSEX)
# ══════════════════════════════════════════════════════════════════════════════

def _ema_spread_entry_decision_trail(bot_name: str, entry_time: str, n: int = 6) -> list[dict]:
    """Last n decision-log rows at/before entry_time — the per-bar phase path
    leading into the currently-open spread. bot_name e.g. "nifty_ema_spread_bot"."""
    log_stem = bot_name[:-len("_bot")] if bot_name.endswith("_bot") else bot_name
    records = _read_jsonl_tail(LOGS_DIR / f"{log_stem}_decisions.jsonl", limit=3000)
    matched = [r for r in records if not entry_time or r.get("ts", "") <= entry_time]
    return matched[-n:]


def _render_ema_spread_panel(
    ltps: dict,
    state_key: str,
    title: str,
    caption: str,
    underlying: str,
    spread_width: int,
    exchange: str,
    research_path: str,
    bot_name: str,
):
    """Generic 5-tab panel for all three EMA spread bots."""
    state = _load(STATE_FILES[state_key])

    st.markdown(f"## 📅 {title}")
    st.caption(caption)

    tab_overview, tab_flow, tab_state, tab_research, tab_perf = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
    ], on_change="rerun")

    # ── TAB 1 — OVERVIEW ─────────────────────────────────────────────────────
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                pos    = state.get("position")
                signal = state.get("signal", 0)
                emas   = state.get("ema_state", {})
                ema5   = emas.get("ema5")
                ema13  = emas.get("ema13")
                spot   = emas.get("spot", 0)
                last_bar_time = emas.get("last_bar_time", "—")
                bars_loaded   = emas.get("bars_loaded", 0)

                sig_label = {1: "🟢 BULL (sell bear put spread)", -1: "🔴 BEAR (sell bull call spread)", 0: "⚪ FLAT"}.get(signal, "⚪ FLAT")

                # Status banner
                if pos:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION", "#7b61ff"
                elif ema5 is not None and ema13 is not None:
                    banner_icon, banner_msg, banner_col = "🟢", "SCANNING — waiting for EMA crossover", "#00c875"
                else:
                    banner_icon, banner_msg, banner_col = "⏳", "WARMING UP — loading EMA history", "#94a3b8"

                updated_fmt = (state.get("updated", "") or "")[:19].replace("T", " ")
                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated_fmt}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                # Top metrics row
                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric(underlying, f"{spot:,.1f}" if spot else "—")
                c2.metric("EMA(5)", f"{ema5:,.1f}" if ema5 is not None else "—")
                c3.metric("EMA(13)", f"{ema13:,.1f}" if ema13 is not None else "—")
                c4.metric("Bars Loaded", bars_loaded)
                c5.metric("Last Bar", last_bar_time)

                st.markdown("---")

                # Signal / cross row
                s1, s2, s3 = st.columns(3)
                s1.metric("Current EMA Signal", sig_label)
                if ema5 is not None and ema13 is not None:
                    s2.metric("EMA Cross", "EMA5 > EMA13" if ema5 > ema13 else "EMA5 < EMA13",
                              delta="Bullish" if ema5 > ema13 else "Bearish", delta_color="off")
                else:
                    s2.metric("EMA Cross", "—")
                s3.metric("Spread Width", f"{spread_width} pts")

                st.markdown("---")

                if not pos:
                    st.info("No open position — flat.")
                else:
                    long_sym  = pos.get("long_sym", "—")
                    short_sym = pos.get("short_sym", "—")
                    direction = pos.get("direction", "—")
                    entry_deb = float(pos.get("entry_debit", 0))
                    qty       = int(pos.get("qty", 0))
                    entry_t   = (pos.get("entry_time") or "")[:16].replace("T", " ")
                    expiry    = pos.get("expiry", "—")

                    long_ltp  = ltps.get(long_sym,  entry_deb)
                    short_ltp = ltps.get(short_sym, 0.0)
                    spread_val = long_ltp - short_ltp
                    pnl        = (spread_val - entry_deb) * qty
                    tp_val     = round(entry_deb * 1.5, 2)
                    sl_val     = round(entry_deb * 0.05, 2)

                    st.markdown("### 📌 Open Position")
                    col1, col2, col3 = st.columns(3)
                    col1.metric("Direction", direction)
                    col2.metric("Entry Debit (R)", f"₹{entry_deb:.2f}")
                    col3.metric("Spread Value Now", f"₹{spread_val:.2f}",
                                delta=f"₹{spread_val - entry_deb:+.2f}")

                    col4, col5, col6 = st.columns(3)
                    col4.metric("Net P&L", f"₹{pnl:,.0f}",
                                delta_color="normal")
                    col5.metric("TP @ +0.5R", f"₹{tp_val:.2f}")
                    col6.metric("SL @ −0.95R", f"₹{sl_val:.2f}")

                    st.markdown("---")
                    st.markdown("**Leg symbols**")
                    lc1, lc2 = st.columns(2)
                    lc1.markdown(f"🟢 **Long (BUY):** `{long_sym}`  \nLTP: ₹{long_ltp:.2f}")
                    lc2.markdown(f"🔴 **Short (SELL):** `{short_sym}`  \nLTP: ₹{short_ltp:.2f}")
                    st.caption(f"Entry: {entry_t}  ·  Expiry: {expiry}  ·  Qty: {qty}")

                    # ── Live TP / SL distance (spread value vs entry debit R) ──────
                    pg1, pg2 = st.columns(2)
                    with pg1:
                        sl_span = entry_deb - sl_val
                        sl_prog = max(0.0, min(1.0, (entry_deb - spread_val) / sl_span)) if sl_span else 0.0
                        st.caption(f"🛑 SL ₹{sl_val:.2f}  —  ₹{(spread_val - sl_val):.2f} away ({(1 - sl_prog) * 100:.0f}% of room left)")
                        st.progress(sl_prog)
                    with pg2:
                        tgt_span = tp_val - entry_deb
                        tgt_prog = max(0.0, min(1.0, (spread_val - entry_deb) / tgt_span)) if tgt_span else 0.0
                        st.caption(f"🎯 TP ₹{tp_val:.2f}  —  ₹{(tp_val - spread_val):.2f} away ({tgt_prog * 100:.0f}% there)")
                        st.progress(tgt_prog)

                    entry_time_raw = pos.get("entry_time") or ""
                    trail = _ema_spread_entry_decision_trail(bot_name, entry_time_raw)
                    if trail:
                        with st.expander(f"🕵️ How we got here — entry decision trail ({len(trail)} steps)"):
                            for rec in trail:
                                ts_raw = rec.get("ts", "")
                                ts = ts_raw[11:19] if len(ts_raw) >= 19 else (ts_raw or "—")
                                st.markdown(f"`{ts}` **{rec.get('phase', '—')}**")

                _render_today_trades_detail(_load_today_trades(bot_name))

            with st.expander("📋 Raw state"):
                st.json(state or {})

            if state and state.get("updated"):
                age_sec, age_label = _staleness(state["updated"])
                st.caption(f"State file: {age_label} · updated {state['updated'][11:19]}")

    # ── TAB 2 — STRATEGY FLOWCHART ───────────────────────────────────────────
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                f"{title} — Execution Logic",
                f"EMA(5,13) crossover on 15-min {underlying} index bars → {spread_width}pt ATM debit spread (NRML).",
                [
                    fc_start("☀️ Market Open"),
                    fc_action("📚 Pre-load 2 days of 1-min history",
                              "resample → 15-min closes → seed EMA(5,13)"),
                    fc_action("⚡ WebSocket tick stream — 15-min bar builder"),
                    fc_filter("Bar closed (15-min boundary)?", "⏳ Accumulate ticks"),
                    fc_action("Recompute EMA(5,13) on new close"),
                    fc_filter("EMA crossover detected?", "🔍 Continue scanning"),
                    fc_check("Direction: BULL (EMA5 > EMA13) or BEAR?"),
                    fc_split(
                        "🟢 BULL crossover",
                        fc_node_entry(f"Buy ATM CE + Sell OTM +{spread_width}pt CE", "bull call spread"),
                        "🔴 BEAR crossover",
                        fc_node_entry(f"Buy ATM PE + Sell OTM −{spread_width}pt PE", "bear put spread"),
                    ),
                    fc_action("Record entry debit = R  ·  TP = 1.5R  ·  SL = 0.05R"),
                    fc_filter("On each bar: spread_val ≥ TP?", "⬇️ Continue"),
                    fc_exit("✅ PROFIT EXIT — spread reached TP (1.5R)"),
                    fc_filter("spread_val ≤ SL?", "⬇️ Continue"),
                    fc_exit("🛑 STOP-LOSS EXIT — spread below 0.05R"),
                    fc_filter("Opposite crossover (signal flip)?", "⬇️ Continue scanning"),
                    fc_action("🔄 REVERSAL — close current spread, open opposite"),
                    fc_exit("🔚 End of session"),
                ],
            )

    # ── TAB 3 — LIVE DECISION STATE ──────────────────────────────────────────
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES[state_key])
                if not state:
                    st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")
                else:
                    pos    = state.get("position")
                    signal = state.get("signal", 0)
                    emas   = state.get("ema_state", {})
                    ema5   = emas.get("ema5")
                    ema13  = emas.get("ema13")
                    last_bar = emas.get("last_bar_time", "—")

                    st.markdown("### 📡 EMA Signal State")

                    def _frow(icon, name, ok, note=""):
                        colour = "#00c875" if ok else "#f87171"
                        badge  = "✅ PASS" if ok else "❌ BLOCK"
                        st.markdown(
                            f'<div style="display:flex;align-items:center;padding:7px 12px;'
                            f'margin:3px 0;background:#0f172a;border-radius:7px;gap:10px;">'
                            f'<span style="font-size:1.2em">{icon}</span>'
                            f'<span style="flex:1;color:#e2e8f0;font-size:.9em">{name}</span>'
                            f'<span style="font-size:.8em;color:#8b9bb4">{note}</span>'
                            f'<span style="background:{colour}22;color:{colour};font-size:.75em;'
                            f'font-weight:700;padding:2px 8px;border-radius:4px">{badge}</span>'
                            f'</div>',
                            unsafe_allow_html=True,
                        )

                    bull = signal == 1
                    bear = signal == -1
                    has_pos = pos is not None

                    if ema5 is not None and ema13 is not None:
                        _frow("📈", f"EMA(5) = {ema5:.2f}", True, "")
                        _frow("📉", f"EMA(13) = {ema13:.2f}", True, "")
                        _frow("📊", f"EMA(5) > EMA(13)", ema5 > ema13,
                              "BULL signal" if ema5 > ema13 else "BEAR signal")
                    else:
                        st.info("EMA values not yet available — warming up history.")

                    _frow("🕐", f"Last 15-min bar", True, last_bar)
                    _frow("📌", "In position", has_pos,
                          pos.get("direction", "—") if has_pos else "Flat")
                    _frow("🔄", "Signal active", bull or bear,
                          {1: "BULL", -1: "BEAR", 0: "FLAT"}.get(signal, "FLAT"))

                    if has_pos:
                        st.markdown("---")
                        st.markdown("### 📋 Open Position")
                        st.json({
                            "direction":   pos.get("direction"),
                            "long_sym":    pos.get("long_sym"),
                            "short_sym":   pos.get("short_sym"),
                            "entry_debit": pos.get("entry_debit"),
                            "expiry":      pos.get("expiry"),
                            "qty":         pos.get("qty"),
                            "entry_time":  pos.get("entry_time", "")[:16],
                        })

            _refresh_tab_state()
    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab(research_path)

    # ── TAB 5 — PERFORMANCE ──────────────────────────────────────────────────
    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab(bot_name)


def render_nifty_gex_ict_v2_panel(ltps: dict):
    """
    Five-tab panel for the NIFTY GEX ICT V2 Bot:
      Tab 1 — Overview (position card + key metrics)
      Tab 2 — Strategy Flowchart
      Tab 3 — Live Decision State (VA break / GEX level reach / regime / ICT confirm pipeline)
      Tab 4 — Research Findings
      Tab 5 — Performance
    """
    state = _load(STATE_FILES.get("NIFTY_GEX_ICT_V2"))

    st.markdown("## 🤖 NIFTY GEX ICT V2 Bot")
    st.caption(
        "Prior-day futures VA break → GEX level reach (09:20 snapshot) → 5-min regime refresh → "
        "breakout-only, any-of MSS/IFVG confirm · SELL ATM PE/CE · buffer 1.5% · EOD 15:14 · "
        "10 lots · NIFTY-only · IS+OOS Sharpe 2.48"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state:
                st.error("🔌 Bot not running — state file absent. Start the bot to see live data.")
            else:
                active   = state.get("active_trade")
                nifty    = state.get("nifty_ltp", 0.0)
                expiry   = state.get("expiry") or "—"
                lot_size = state.get("lot_size", "—")
                vah      = state.get("vah")
                val      = state.get("val")
                regime   = state.get("current_regime") or "—"
                break_dir = state.get("break_dir")
                module   = state.get("module")
                signal_done = state.get("signal_done_today", False)
                updated  = state.get("last_update", "")[:19].replace("T", " ")
                trades_today = state.get("trades_today", 0)
                wins_today   = state.get("wins_today", 0)
                pnl_today    = state.get("pnl_today", 0.0)

                if active:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION", "#7b61ff"
                elif signal_done:
                    banner_icon, banner_msg, banner_col = "⏸", "SIGNAL DONE FOR TODAY", "#94a3b8"
                elif break_dir:
                    banner_icon, banner_msg, banner_col = "🟡", f"VA BROKEN {break_dir.upper()} — watching for confirm", "#fbbf24"
                else:
                    banner_icon, banner_msg, banner_col = "🟢", "SCANNING — waiting for VA break", "#00c875"

                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric("NIFTY", f"{nifty:,.1f}" if nifty else "—")
                c2.metric("Expiry", expiry)
                c3.metric("Lot Size", lot_size)
                c4.metric("VAH / VAL", f"{vah:.0f} / {val:.0f}" if vah and val else "—")
                c5.metric("Regime", "🔴 Negative Γ" if regime == "negative_gamma"
                           else ("🟢 Positive Γ" if regime == "positive_gamma" else "—"))

                d1, d2, d3, d4 = st.columns(4)
                d1.metric("Trades Today", trades_today)
                d2.metric("Wins Today", f"{wins_today}/{trades_today}" if trades_today else "—")
                closed_today = _load_today_trades("nifty_gex_ict_v2_bot")
                if closed_today:  # the state file keeps P&L before costs; the trade record has it after
                    pnl_today = sum(t["net_pnl"] if t["net_pnl"] is not None else t["gross_pnl"] for t in closed_today)
                d3.metric("P&L Today (net)", f"₹{pnl_today:+,.0f}")
                d4.metric("Module", (module or "—").upper())

                st.markdown("---")

                if active:
                    sym       = active.get("symbol", "")
                    opt_type  = active.get("opt_type", "")
                    entry_p   = float(active.get("entry_prem", 0))
                    stop_lvl  = active.get("spot_stop")
                    tgt_lvl   = active.get("spot_target1")
                    qty       = int(active.get("qty", 0))
                    since     = active.get("entry_time", "")[:16].replace("T", " ")
                    confirm_kind = active.get("confirm_kind", "—")
                    ltp_now   = ltps.get(sym, entry_p)
                    pnl       = (entry_p - ltp_now) * qty

                    st.markdown("### 📌 Open Position")
                    t1, t2, t3, t4, t5 = st.columns(5)
                    t1.metric(f"🟠 SELL {opt_type}", sym)
                    t2.metric("Entry ₹", f"{entry_p:.2f}")
                    t3.metric("LTP ₹", f"{ltp_now:.2f}", delta=f"{ltp_now - entry_p:+.2f}")
                    t4.metric("MTM ₹", f"₹{pnl:+,.0f}", delta_color="normal" if pnl > 0 else "inverse")
                    t5.metric("Confirm", confirm_kind)

                    s1, s2, s3 = st.columns(3)
                    s1.metric("Spot Stop", f"{stop_lvl:.1f}" if stop_lvl else "—")
                    s2.metric("Spot Target1", f"{tgt_lvl:.1f}" if tgt_lvl else "—")
                    s3.metric("Qty / Since", f"{qty} · {since}")
                else:
                    st.info("No active position — waiting for next VA break + GEX reach + ICT confirm.")

                _render_today_trades_detail(_load_today_trades("nifty_gex_ict_v2_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

            if state and state.get("last_update"):
                age_sec, age_label = _staleness(state["last_update"])
                st.caption(f"State file: {age_label} · last_update {state['last_update'][11:19]}")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY GEX ICT V2 Bot — Execution Logic",
                "How the bot decides on every completed 1-minute bar (09:15–15:14 IST).",
                [
                    fc_start("📅 09:15 — Session Open"),
                    fc_action("📚 Resolve weekly expiry · lot size",
                              "Prior-day futures value area (VAH/VAL) from 10pt-bin volume profile"),
                    fc_action("📊 09:20 — GEX Snapshot",
                              "call_resistance / put_support / top-3 |GEX| levels (frozen for the day)"),
                    fc_check("🔍 First VA Break?",
                             "Spot high &gt; VAH (up) or low &lt; VAL (down) — sticky, first break only"),
                    fc_action("🎯 Candidate GEX Levels",
                              "Priority order by distance from first candidate; cumulative touch-tracking"),
                    fc_check("📍 GEX Level Reached?",
                             "First level in priority order whose touch condition fires"),
                    fc_action("🔄 5-min Regime Refresh",
                              "Recompute GEX regime at the 5-min boundary ≤ reach time"),
                    fc_filter("⚖️ Regime = Negative Gamma? (breakout)",
                              no_label='Positive Γ → "fade" module — EXCLUDED, no trade'),
                    fc_check("✅ ICT Confirm (MSS or IFVG)",
                             "Continuation direction, within 375-min confirmation window (5-min bars)"),
                    fc_entry("💰 ORDER PLACED",
                             "Bullish → SELL ATM PE · Bearish → SELL ATM CE · 10 lots"),
                    fc_exit("🏁 Exit",
                            "Spot target1 / spot stop (buffer 1.5%) / EOD 15:14 IST — first to fire"),
                ],
            )

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES.get("NIFTY_GEX_ICT_V2"))
                if state:
                    vah = state.get("vah")
                    val = state.get("val")
                    gex = state.get("gex_0920") or {}
                    metrics = [
                        ("NIFTY", f"{state.get('nifty_ltp', 0):,.1f}" if state.get("nifty_ltp") else "—"),
                        ("VAH", f"{vah:.1f}" if vah else "—"),
                        ("VAL", f"{val:.1f}" if val else "—"),
                        ("HVL", f"{gex.get('hvl'):.1f}" if gex.get("hvl") else "—"),
                        ("Call Resistance", gex.get("call_resistance") or "—"),
                        ("Put Support", gex.get("put_support") or "—"),
                        ("GEX Levels", ", ".join(str(x) for x in gex.get("gex_levels", [])) or "—"),
                        ("Current Regime", state.get("current_regime") or "—"),
                    ]
                    reach_ts = state.get("reach_ts")
                    window_end = state.get("window_end")
                    filters = [
                        ("🔍", "First VA break detected", bool(state.get("break_dir")),
                         f"dir={state.get('break_dir') or '—'} @ {str(state.get('break_ts') or '—')[:16]}"),
                        ("📍", "GEX level reached", state.get("reached_level") is not None,
                         f"level={state.get('reached_level') or '—'} @ {str(reach_ts or '—')[:16]}"),
                        ("⚖️", "Module = breakout (not fade)", state.get("module") == "breakout",
                         f"module={state.get('module') or '—'}"),
                        ("⏱️", "Within confirmation window", bool(window_end) and not state.get("signal_done_today", False),
                         f"window_end={str(window_end or '—')[:16]}"),
                        ("✅", "ICT confirm fired (entry taken)", state.get("active_trade") is not None,
                         "MSS or IFVG" if state.get("active_trade") else "—"),
                    ]
                    has_pos = state.get("active_trade") is not None
                    if has_pos:
                        readiness = ("📌", "IN POSITION — monitoring stop/target/EOD", "#7b61ff")
                    elif state.get("signal_done_today"):
                        readiness = ("⏸", "SIGNAL DONE FOR TODAY — no further entries", "#94a3b8")
                    elif state.get("break_dir"):
                        readiness = ("🟡", "VA BROKEN — awaiting GEX level reach + ICT confirm", "#fbbf24")
                    else:
                        readiness = ("🟢", "SCANNING — waiting for first value-area break", "#00c875")

                    render_decision_state(
                        state, key="gex_ict_v2",
                        updates_note="written every ~2s while the bot is running",
                        metrics=metrics,
                        filters=filters,
                        readiness=readiness,
                    )
                else:
                    st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")

            _refresh_tab_state()
    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("gex_ict_v2_study/results_summary.md")

    # ── TAB 5 — PERFORMANCE ──────────────────────────────────────────────────
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_gex_ict_v2_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_gex_ict_v2_bot")


def render_nifty_ict_fvg_sweep_panel(ltps: dict):
    """
    Five-tab panel for the NIFTY ICT FVG + Liquidity Sweep Confluence Bot:
      Tab 1 — Overview (position card + key metrics)
      Tab 2 — Strategy Flowchart
      Tab 3 — Live Decision State
      Tab 4 — Research Findings
      Tab 5 — Logs & Performance
    """
    state = _load(STATE_FILES.get("NIFTY_ICT_FVG_SWEEP"))

    tab_over, tab_flow, tab_state, tab_research, tab_logs, tab_perf = st.tabs([
        "📊 Overview",
        "🔀 Flowchart",
        "🎯 Live Decision State",
        "📚 Research Findings",
        "📋 Logs",
        "📒 Journal & stats",
    ])

    # ── TAB 1 — OVERVIEW ─────────────────────────────────────────────────────
    if tab_over.open:
        with tab_over:
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Status", "PAPER TRADING", delta="Stage 11 Gate")
            c2.metric("Universe", "NIFTY Spot 1m")
            c3.metric("Execution", "10 Lots BUY ATM CE/PE")
            c4.metric("EOD Exit", "15:15 IST")

            if state and state.get("active_trade"):
                tr = state["active_trade"]
                st.subheader(f"Active Position: {tr.get('symbol', '—')}")
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Direction", tr.get("dir", "").upper())
                m2.metric("Entry Premium", f"₹{tr.get('entry_opt_price', 0):.2f}")
                m3.metric("Spot Entry", f"{tr.get('entry_spot', 0):.2f}")
                m4.metric("Spot SL / Target", f"{tr.get('stop_loss_spot', 0):.1f} / {tr.get('target_spot', 0):.1f}")
            else:
                st.info("No active position — scanning 1-minute bars for ICT FVG sweep setups.")

            _render_today_trades_detail(_load_today_trades("nifty_ict_fvg_sweep_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ── TAB 2 — STRATEGY FLOWCHART ───────────────────────────────────────────
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY ICT FVG + Liquidity Sweep Confluence Bot — Execution Logic",
                "How the bot decides on every completed 1-minute bar.",
                [
                    fc_start("📅 09:15 — Session Open"),
                    fc_action("📊 1-Min Spot Bar Buffer", "Track high/low/close and calculate 14-period ATR"),
                    fc_check("🔍 Equal Lows / Highs?", "Identify liquidity pools within 5.0 pts (k_swing=1)"),
                    fc_check("🎯 Adjacent Old FVG?", "Intraday FVG sitting just beneath EQL or above EQH"),
                    fc_check("⚡ Sweep & Rejection?", "Wick taps old FVG, candle closes back inside equal levels"),
                    fc_check("🚀 1.2xATR Displacement BOS?", "Aggressive move breaks structure beyond prior swing"),
                    fc_action("📐 New FVG Formation", "Calculate 50% Consequent Encroachment (CE) midpoint"),
                    fc_entry("💰 BUY ATM OPTION", "Pullback touches CE → BUY 10 Lots ATM CE (bullish) / PE (bearish)"),
                    fc_exit("🏁 Exit", "Spot SL at sweep extreme / Spot Target at prior BOS / EOD 15:15 IST"),
                ],
            )

    # ── TAB 3 — LIVE DECISION STATE ──────────────────────────────────────────
    if tab_state.open:
        with tab_state:
            if state:
                metrics = [
                    ("NIFTY Spot", f"{state.get('nifty_ltp', 0):,.1f}" if state.get("nifty_ltp") else "—"),
                    ("Bars Collected", str(state.get("bar_count", 0))),
                    ("Signal Done Today", "YES" if state.get("signal_done_today") else "NO"),
                ]
                filters = [
                    ("📊", "1-Min Bar Buffer >= 30", state.get("bar_count", 0) >= 30, f"count={state.get('bar_count', 0)}"),
                    ("🔍", "Scanning for ICT Sweep Setup", not state.get("signal_done_today"), "Active scanning"),
                    ("✅", "Position Active", state.get("active_trade") is not None, "In Position" if state.get("active_trade") else "No Position"),
                ]
                has_pos = state.get("active_trade") is not None
                if has_pos:
                    readiness = ("📌", "IN POSITION — monitoring SL/Target/EOD", "#7b61ff")
                elif state.get("signal_done_today"):
                    readiness = ("⏸", "SIGNAL DONE TODAY", "#94a3b8")
                else:
                    readiness = ("🟢", "SCANNING 1m BARS — waiting for ICT setup", "#00c875")

                render_decision_state(
                    state, key="ict_fvg_sweep",
                    updates_note="written on every 1-min bar completion",
                    metrics=metrics, filters=filters, readiness=readiness,
                )
            else:
                st.error("🔌 Bot not running — state file absent.")

    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("ict_fvg_liquidity_sweep_study/results_summary.md")

    # ── TAB 5 — PERFORMANCE & LOGS ───────────────────────────────────────────
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_ict_fvg_sweep_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_ict_fvg_sweep_bot")



def render_nifty_atm_straddle_scalp_panel(ltps: dict):
    """
    Five-tab panel for the NIFTY ATM Straddle Scalp Bot:
      Tab 1 — Overview (position card + key metrics)
      Tab 2 — Strategy Flowchart
      Tab 3 — Live Decision State (entry window / SL / breakeven trail / target pipeline)
      Tab 4 — Research Findings
      Tab 5 — Performance
    """
    state = _load(STATE_FILES.get("NIFTY_ATM_STRADDLE"))
    today_iso = datetime.now().date().isoformat()
    is_today  = bool(state) and state.get("trade_date") == today_iso

    st.markdown("## 🤖 NIFTY ATM Straddle Scalp Bot")
    st.caption(
        "Single fixed entry 10:30 IST → SELL ATM CE+PE (short straddle) · per-leg SL 20% "
        "(broker SL-M) · survivor trailed to breakeven on sibling stop · target 0.75% of "
        "margin · EOD 15:14 · 10 lots/leg · no DTE floor · champion 10:30_sl20_tgt0.75, "
        "ALL 0-11 stages pass"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_tearsheet, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "🧾 Tearsheet",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state or not is_today:
                st.info("🟢 SCANNING — no position today yet. Waiting for the 10:30-10:35 IST entry window.")
            else:
                legs      = state.get("legs", {})
                closed    = state.get("closed", False)
                qty       = int(state.get("qty", 0))
                margin    = float(state.get("margin", 0))
                target_rs = float(state.get("target_rs", 0))
                strike    = state.get("atm_strike", "—")
                expiry    = state.get("expiry_str") or "—"
                spot0     = state.get("spot_at_entry")
                breakeven = state.get("breakeven_active", False)
                entry_t   = (state.get("entry_time") or "")[:16].replace("T", " ")
                updated   = state.get("last_update", "")[:19].replace("T", " ")

                if closed:
                    total = state.get("total_pnl")
                    banner_icon, banner_msg, banner_col = (
                        ("✅", f"CLOSED — {state.get('exit_reason', '?')} — P&L ₹{total:+,.0f}", "#00c875")
                        if total is not None and total >= 0 else
                        ("❌", f"CLOSED — {state.get('exit_reason', '?')} — P&L ₹{total:+,.0f}" if total is not None
                         else f"CLOSED — {state.get('exit_reason', '?')}", "#f87171")
                    )
                elif breakeven:
                    banner_icon, banner_msg, banner_col = "🛡️", "IN POSITION — one leg stopped, survivor at breakeven", "#fbbf24"
                else:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION — both legs live", "#7b61ff"

                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric("NIFTY @ Entry", f"{spot0:,.1f}" if spot0 else "—")
                c2.metric("ATM Strike", strike)
                c3.metric("Expiry", expiry)
                c4.metric("Qty / Leg", qty or "—")
                c5.metric("Margin", f"₹{margin:,.0f}" if margin else "—")

                d1, d2, d3 = st.columns(3)
                d1.metric("Target", f"₹{target_rs:,.0f}" if target_rs else "—")
                mtm = state.get("total_pnl") if closed else state.get("current_mtm", 0.0)
                d2.metric("P&L" if closed else "MTM", f"₹{mtm:+,.0f}" if mtm is not None else "—")
                d3.metric("Breakeven Trail", "🛡️ Active" if breakeven else "— Not triggered")

                st.markdown("---")
                st.markdown("### 📌 Legs")
                for leg_key, side in (("sell_ce", "SELL CE"), ("sell_pe", "SELL PE")):
                    leg = legs.get(leg_key, {})
                    if not leg:
                        continue
                    sym       = leg.get("symbol", "")
                    entry     = float(leg.get("entry_prem", 0))
                    leg_closed = leg.get("closed", False)
                    sl_lvl    = leg.get("sl_level")
                    t1, t2, t3, t4, t5 = st.columns(5)
                    t1.metric(side, sym)
                    t2.metric("Entry ₹", f"{entry:.2f}")
                    if leg_closed:
                        exit_p = float(leg.get("exit_prem") or 0)
                        t3.metric("Exit ₹", f"{exit_p:.2f}", delta=f"{exit_p - entry:+.2f}", delta_color="inverse")
                        t4.metric("Leg P&L", f"₹{(entry - exit_p) * qty:+,.0f}")
                        t5.metric("Reason", leg.get("exit_reason") or "—")
                    else:
                        ltp = ltps.get(sym, entry)
                        t3.metric("LTP ₹", f"{ltp:.2f}", delta=f"{ltp - entry:+.2f}", delta_color="inverse")
                        t4.metric("Leg MTM", f"₹{(entry - ltp) * qty:+,.0f}")
                        t5.metric("SL Level", f"₹{sl_lvl:.2f}" if sl_lvl else "—")

                _render_today_trades_detail(_load_today_trades("nifty_atm_straddle_scalp_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

            if state and state.get("last_update"):
                age_sec, age_label = _staleness(state["last_update"])
                st.caption(f"State file: {age_label} · last_update {state['last_update'][11:19]}")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "NIFTY ATM Straddle Scalp Bot — Execution Logic",
                "Single fixed daily entry — no indicator/signal gate. Exit rules evaluated every 30s.",
                [
                    fc_start("📅 09:15 — Session Open"),
                    fc_check("⏱️ 10:30-10:35 IST window reached, no position taken today?",
                             "Single fixed entry time — no other signal"),
                    fc_action("📚 Resolve NIFTY spot → ATM strike → nearest weekly expiry",
                              "No DTE floor (min_dte=0) — expiry day included, Stage 10 validated"),
                    fc_check("✅ Both ATM CE/PE quotes resolve (non-zero premium)?"),
                    fc_entry("💰 SELL ATM CE + SELL ATM PE",
                             "10 lots/leg · broker-side SL-M placed immediately at entry×1.20"),
                    fc_check("🛑 Either leg's SL-M fills (120% of its own entry)?"),
                    fc_action("🛡️ Trail survivor's SL-M to its own entry price (breakeven)",
                              "Cancel resting SL-M, replace at trigger = survivor's entry premium"),
                    fc_check("🎯 Combined straddle P&L ≥ 0.75% of margin utilized?"),
                    fc_exit("🏁 Target — close remaining leg(s) at market"),
                    fc_exit("🏁 EOD 15:14 IST — close remaining leg(s) at market, no exceptions"),
                ],
            )

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES.get("NIFTY_ATM_STRADDLE"))
                if state and is_today:
                    legs = state.get("legs", {})
                    ce, pe = legs.get("sell_ce", {}), legs.get("sell_pe", {})
                    metrics = [
                        ("NIFTY @ Entry", f"{state.get('spot_at_entry', 0):,.1f}" if state.get("spot_at_entry") else "—"),
                        ("ATM Strike", state.get("atm_strike") or "—"),
                        ("Expiry", state.get("expiry_str") or "—"),
                        ("Qty / Leg", state.get("qty") or "—"),
                        ("Margin", f"₹{state.get('margin', 0):,.0f}"),
                        ("Target ₹", f"₹{state.get('target_rs', 0):,.0f}"),
                        ("Combined MTM", f"₹{state.get('current_mtm', 0):+,.0f}"),
                        ("Breakeven Trail", "🛡️ Active" if state.get("breakeven_active") else "— Not triggered"),
                    ]
                    closed = state.get("closed", False)
                    entry_taken = bool(ce) and bool(pe)
                    any_leg_stopped = ce.get("closed") or pe.get("closed")
                    filters = [
                        ("⏱️", "10:30-10:35 entry window reached", entry_taken or closed,
                         (state.get("entry_time") or "—")[:16].replace("T", " ")),
                        ("📚", "NIFTY spot + ATM CE/PE resolved", entry_taken,
                         f"strike={state.get('atm_strike') or '—'}"),
                        ("💰", "Position entered (SELL CE + SELL PE)", entry_taken,
                         f"qty/leg={state.get('qty') or '—'}"),
                        ("🛑", "Per-leg SL-M armed on both legs", bool(ce.get("sl_order_id")) and bool(pe.get("sl_order_id")) if entry_taken and not closed else entry_taken,
                         f"CE sl={ce.get('sl_level') or '—'}  PE sl={pe.get('sl_level') or '—'}"),
                        ("🛡️", "Breakeven trail triggered (one leg stopped)", bool(state.get("breakeven_active")),
                         f"any_leg_stopped={any_leg_stopped}" if entry_taken else "—"),
                        ("🎯", "Target or EOD close fired", closed,
                         state.get("exit_reason") or "—"),
                    ]
                    if closed:
                        total = state.get("total_pnl")
                        readiness = ("✅" if (total or 0) >= 0 else "❌",
                                     f"CLOSED — {state.get('exit_reason', '?')} — P&L ₹{total:+,.0f}" if total is not None
                                     else f"CLOSED — {state.get('exit_reason', '?')}",
                                     "#00c875" if (total or 0) >= 0 else "#f87171")
                    elif state.get("breakeven_active"):
                        readiness = ("🛡️", "IN POSITION — survivor trailed to breakeven, monitoring target/EOD", "#fbbf24")
                    elif entry_taken:
                        readiness = ("📌", "IN POSITION — both legs live, monitoring SL/target/EOD", "#7b61ff")
                    else:
                        readiness = ("🟢", "SCANNING — waiting for 10:30 IST entry window", "#00c875")

                    render_decision_state(
                        state, key="atm_straddle_scalp",
                        updates_note="written every ~5s while the bot is running",
                        metrics=metrics,
                        filters=filters,
                        readiness=readiness,
                    )
                else:
                    st.info("🟢 SCANNING — no position today yet. Waiting for the 10:30-10:35 IST entry window.")

            _refresh_tab_state()
    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("atm_short_straddle_scalp_study/results_summary.md")

    # ── TAB 5 — PERFORMANCE ──────────────────────────────────────────────────
    if tab_tearsheet.open:
        with tab_tearsheet:
            render_research_tearsheet("atm_short_straddle_scalp_study")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "nifty_atm_straddle_scalp_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("nifty_atm_straddle_scalp_bot")


# ── Straddle Spike-Fade (paper) ──────────────────────────────────────────────
# Journal + state live in the cs_fyers tree (not this workspace's logs dir).
SPIKE_FADE_LOGS = Path(os.environ.get("SPIKE_FADE_LOGS", Path.home() / "Developer" / "cs_fyers" / "logs"))


def _spike_fade_db(sql: str, params: tuple = ()) -> list[dict]:
    import sqlite3 as _sq
    db = SPIKE_FADE_LOGS / "straddle_spike_fade_paper.db"
    if not db.exists():
        return []
    try:
        con = _sq.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        con.row_factory = _sq.Row
        try:
            return [dict(r) for r in con.execute(sql, params).fetchall()]
        finally:
            con.close()
    except _sq.Error:
        return []


def render_straddle_spike_fade_panel(ltps: dict):
    """Paper-only BB-spike fade on the ATM short straddle (NIFTY/BANKNIFTY/SENSEX)."""
    import pandas as _pd
    state = _load(SPIKE_FADE_LOGS / "straddle_spike_fade_paper_state.json")
    st.markdown("## 🤖 Straddle Spike-Fade (paper)")
    st.caption(
        "Sell the ATM straddle after a Bollinger-band spike in straddle premium · NIFTY / BANKNIFTY / SENSEX · "
        "10 lots per leg from 2026-10-05 (1 lot before) · PAPER ONLY, no order layer · live since 2026-09-28 · "
        "go-live needs ≥20 paper trades, a decision entry, an order layer and your call · "
        "study OOS Sharpe 1.41 (~0.2 trades per index-day) · edge holds only pooled — the per-index gate (S9) failed"
    )
    tab_today, tab_strat, tab_log, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet", "📜 Logs"],
        on_change="rerun")

    if tab_today.open:
        with tab_today:
            if not state:
                st.warning("No state file found — the bot has not started in the cs_fyers launcher.")
            else:
                hb = state.get("heartbeat_at", "")
                age = None
                try:
                    age = (datetime.now() - datetime.fromisoformat(hb)).total_seconds()
                except Exception:
                    pass
                fresh = age is not None and age < 300
                c1, c2, c3 = st.columns(3)
                c1.metric("Process phase", state.get("phase", "?"))
                c2.metric("Trade date", state.get("trade_date") or state.get("date", "?"))
                c3.metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—", "alive" if fresh else "STALE",
                          delta_color="normal" if fresh else "inverse")
                st.markdown("**Per-index phase**")
                st.dataframe(_pd.DataFrame([{"Index": k, **{kk: vv for kk, vv in v.items()}}
                                            for k, v in (state.get("inst") or {}).items()]),
                             hide_index=True, width="stretch")
            today = datetime.now().date().isoformat()
            rows = _spike_fade_db("SELECT * FROM days WHERE date=? ORDER BY inst", (today,))
            if rows:
                st.markdown("**Today's journal**")
                st.dataframe(_pd.DataFrame(rows)[["inst", "status", "reason", "strike", "entry_ts", "exit_kind",
                                                  "exit_ts", "pnl_quote_rs", "pnl_ref_rs"]],
                             hide_index=True, width="stretch")
            ev = _spike_fade_db("SELECT ts, inst, kind, msg FROM events WHERE ts >= ? ORDER BY ts DESC LIMIT 15", (today,))
            st.markdown("**Recent events**")
            if ev:
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
            else:
                st.caption("No events yet.")

    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**What is watched.** For each index, the straddle at the strike nearest the 09:15 spot open (nearest expiry, 0DTE allowed)
on completed 1m bars. S = CE close + PE close; a missing leg close is carried for at most 2 minutes.

| Step | Rule |
|---|---|
| Spike | first bar with S > Bollinger(20, 2) upper **and** S ÷ min(prior 5 closes) − 1 ≥ 20%, at or before 14:45 |
| E1 (entry trigger) | first later bar with S back at or below the upper band, at or before 14:59 |
| Entry | at the open of the next bar: SELL 10 lots CE + 10 lots PE of the parity-ATM strike (min \\|CE − PE\\| within ±8 steps) |
| Stop | a 1m close of the **sold** straddle ≥ fill-bar open × 1.15 → buy back at the next bar open |
| Time exit | close of the 15:14 bar |
| Target / adds | none (scale-ins tested, optimal N = 0) |

**Two P&L tracks per trade.** *ref* re-prices the trade from 1m history exactly as the study did; *quote* uses the bid when
selling and the ask when buying back, which is what a live bot would get. Net-of-cost columns exist from 2026-09-29.

**Safety.** No broker order is ever sent. State is rebuilt from full-day history every minute, so a restart is safe; a
restart that misses the E1 minute skips the trade rather than entering late. A `logs/straddle_spike_fade_paper.KILL`
file paper-closes open trades and blocks entries.

**Status of the evidence.** Study OOS Sharpe 1.41. Gates S5–S7 and S10 passed; S9 (each index on its own) failed, so the
edge exists only pooled across the three indices. The current-ATM variant (D18) also failed.
""")

    if tab_log.open:
        with tab_log:
            days = _spike_fade_db("SELECT * FROM days ORDER BY date DESC, inst")
            if not days:
                st.info("No journal rows yet.")
            else:
                df = _pd.DataFrame(days)
                traded = df[df["entry_ts"].notna() & (df["entry_ts"] != "")].copy()
                # Prefer net-of-cost (recorded from 2026-09-29); fall back to gross for earlier trades.
                traded["quote"] = traded["pnl_quote_net_rs"].fillna(traded["pnl_quote_rs"])
                traded["ref"] = traded["pnl_ref_net_rs"].fillna(traded["pnl_ref_rs"])
                closed = traded[traded["exit_ts"].notna() & (traded["exit_ts"] != "")]
                k = st.columns(4)
                k[0].metric("Paper trades", f"{len(closed)} / 20 needed")
                k[1].metric("Index-days observed", len(df))
                k[2].metric("Quote-track P&L ₹", f"{closed['quote'].sum():+,.0f}" if len(closed) else "—")
                k[3].metric("Ref-track P&L ₹", f"{closed['ref'].sum():+,.0f}" if len(closed) else "—")
                if len(closed):
                    gap = (closed["quote"] - closed["ref"]).mean()
                    st.caption(f"Mean quote − ref gap per trade: ₹{gap:+,.0f} (measures real slippage vs study prices). "
                               "Trades before 2026-09-29 are gross of costs.")
                    st.markdown("**By index**")
                    st.dataframe(closed.groupby("inst").agg(trades=("quote", "size"), quote=("quote", "sum"),
                                                            ref=("ref", "sum"),
                                                            win=("quote", lambda x: (x > 0).mean())).round(2).reset_index(),
                                 hide_index=True, width="stretch")
                    st.markdown("**By exit kind**")
                    st.dataframe(closed.groupby("exit_kind").agg(trades=("quote", "size"), quote=("quote", "sum"),
                                                                 ref=("ref", "sum")).round(0).reset_index(),
                                 hide_index=True, width="stretch")
                    st.markdown("**Cumulative P&L ₹ by day — quote vs ref**")
                    st.line_chart(closed.groupby("date")[["quote", "ref"]].sum().sort_index().cumsum())
                st.markdown("**Journal**")
                st.dataframe(df[["date", "inst", "status", "reason", "strike", "entry_ts", "exit_kind", "exit_ts",
                                 "pnl_quote_rs", "pnl_ref_rs", "pnl_quote_net_rs", "pnl_ref_net_rs"]],
                             hide_index=True, width="stretch")

    if tab_research.open:
        with tab_research:
            render_research_findings_tab("straddle_spike_fade_study/results_summary.md")
            st.markdown("---")
            render_research_findings_tab("straddle_spike_fade_study/FINDINGS.md")

    if tab_sheet.open:
        with tab_sheet:
            render_research_tearsheet("straddle_spike_fade_study")

    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "straddle_spike_fade_paper.log")


def _paper_db(name: str, sql: str, params: tuple = ()) -> list[dict]:
    import sqlite3 as _sq
    db = SPIKE_FADE_LOGS / f"{_CSF_ALIAS.get(name, name)}.db"
    if not db.exists():
        return []
    try:
        con = _sq.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        con.row_factory = _sq.Row
        try:
            return [dict(r) for r in con.execute(sql, params).fetchall()]
        finally:
            con.close()
    except _sq.Error:
        return []


def _paper_state_strip(bot: str) -> None:
    state = _load(SPIKE_FADE_LOGS / f"{bot}_state.json")
    if not state:
        st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
        return
    age = None
    try:
        age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
    except Exception:
        pass
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Process phase", state.get("phase", "?"))
    c2.metric("Trade date", state.get("trade_date") or state.get("date", "?"))
    c3.metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
    c4.metric("Signals today", " · ".join(f"{k} {v}" for k, v in (state.get("signals") or {}).items() if v) or "none")
    if age is not None and age > 300 and state.get("phase") == "RUNNING":
        st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")


def _paper_tracks_view(bot: str, group_cols: list[str], key_label: str) -> None:
    """Shared journal: open/closed tracks, per-group net-of-cost stats, full table."""
    import pandas as _pd
    rows = _paper_db(bot, "SELECT * FROM tracks ORDER BY date DESC, fill_ts DESC")
    if not rows:
        st.info("No fills journalled yet.")
        return
    df = _pd.DataFrame(rows)
    done = df[df["net_rs"].notna()].copy()
    opn = df[df["status"] == "OPEN"]
    k = st.columns(4)
    k[0].metric("Fills (signals)", df.drop_duplicates(df.columns[1]).shape[0])
    k[1].metric("Open tracks", len(opn))
    k[2].metric("Closed tracks", len(done))
    k[3].metric("Net P&L ₹ (all closed tracks)", f"{done['net_rs'].sum():+,.0f}" if len(done) else "—")
    if len(done):
        g = done.groupby(group_cols).agg(trades=("net_rs", "size"), net=("net_rs", "sum"),
                                         mean=("net_rs", "mean"), win=("net_rs", lambda x: (x > 0).mean())).round(2)
        st.markdown(f"**Net-of-cost by {key_label}**")
        st.dataframe(g.reset_index(), hide_index=True, width="stretch")
        d = done.assign(day=done["date"]).groupby("day").net_rs.sum().cumsum()
        st.markdown("**Cumulative net ₹ (all tracks, by day)**")
        st.line_chart(d)
    st.markdown("**Journal**")
    st.dataframe(df.drop(columns=[c for c in ("updated",) if c in df.columns]), hide_index=True, width="stretch")


def render_structure_sell_panel(ltps: dict):
    """Paper-only: price-action structure breakout → SELL ATM option (NIFTY/BANKNIFTY/SENSEX)."""
    import pandas as _pd
    st.markdown("## 🤖 Structure Sell (paper)")
    st.caption(
        "Index HH+HL / LH+LL structure break → SELL the ATM option: up-break sells PE, down-break sells CE · "
        "NIFTY / BANKNIFTY / SENSEX · 10 lots · 4 variants per index (3m/5m × k2/k3) · sold at bid, bought back at ask · "
        "tracks: RR 1.5 / RR 3 / no target · PAPER ONLY · evidence month from 2026-10-05 · "
        "backtest caveat: NIFTY profit matched a random-entry sold-option control (premium decay, not price action)"
    )
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            _paper_state_strip("structure_sell_paper")
            today = datetime.now().date().isoformat()
            rows = _paper_db("structure_sell_paper", "SELECT * FROM tracks WHERE date=? ORDER BY fill_ts DESC, rr", (today,))
            st.markdown("**Today's trades (entries & exits)**")
            if rows:
                df = _pd.DataFrame(rows)
                cols = ["inst", "tf", "k", "sold", "strike", "sig_ts", "fill_ts", "entry_bid", "rr", "status", "exit_ts",
                        "exit_kind", "exit_ask", "max_ask", "spot_entry", "sl", "tgt", "spot_exit", "net_rs"]
                st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, width="stretch")
                tdone = df[df["net_rs"].notna()]
                if len(tdone):
                    st.metric("Today's closed-track net ₹", f"{tdone['net_rs'].sum():+,.0f}")
            else:
                st.caption("No fills today.")
            ev = _paper_db("structure_sell_paper", "SELECT ts, kind, msg FROM events WHERE ts >= ? ORDER BY ts DESC LIMIT 15", (today,))
            if ev:
                st.markdown("**Recent events**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
            sk = _paper_db("structure_sell_paper", "SELECT key, status, updated FROM signals WHERE date=? AND status='SKIPPED'", (today,))
            if sk:
                st.caption(f"{len(sk)} signal(s) skipped today (late / position already open / no quote) — see the signals table.")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Structure.** On index candles of 3m and 5m, swing highs and lows are confirmed with k = 2 or k = 3 bars on each side,
giving 4 variants per index (3m·k2, 3m·k3, 5m·k2, 5m·k3), each run independently on NIFTY, BANKNIFTY and SENSEX.

| Event | Condition | Action |
|---|---|---|
| Up-break | higher high + higher low, and a candle **closes above** the last swing high | SELL ATM **PE** at the bid |
| Down-break | lower high + lower low, and a candle **closes below** the last swing low | SELL ATM **CE** at the bid |
| Stop | index trades through the opposite swing (the HL for an up-break, the LH for a down-break) | buy back at the ask |
| Target | index move = 1.5 × or 3 × the stop distance (two tracks), or none (third track) | buy back at the ask |
| Time | 90 bars after entry, or the 15:14 bar | buy back at the ask |

Entries only 09:45–14:45, 10 lots, one position per variant. A signal seen more than 90 s after the bar close is skipped.
Each fill opens three virtual tracks (RR 1.5, RR 3, no target) so the exit rule can be compared on identical entries.

**Caveat from the study.** On NIFTY, selling an ATM option at random times earned about the same as the structure signal,
so the profit looks like premium decay rather than price action. The only lead was on the short side, found after the fact.
""")
    if tab_stats.open:
        with tab_stats:
            _paper_tracks_view("structure_sell_paper", ["inst", "tf", "k", "rr"], "index · timeframe · k · target track")
            rows = _paper_db("structure_sell_paper", "SELECT * FROM tracks WHERE net_rs IS NOT NULL")
            if rows:
                d = _pd.DataFrame(rows)
                st.markdown("**By sold side (CE vs PE) — no-target track**")
                nt = d[d["rr"] == 0.0]
                if len(nt):
                    st.dataframe(nt.groupby(["sold"]).agg(trades=("net_rs", "size"), net=("net_rs", "sum"),
                                                          mean=("net_rs", "mean")).round(0).reset_index(),
                                 hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("structure_breakout_study/FINDINGS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "structure_sell_paper.log")


def render_fvg_reversal_panel(ltps: dict):
    """Paper-only: NIFTY first-30-min reversal FVG, buying ATM CE/PE."""
    import pandas as _pd
    st.markdown("## 🤖 FVG Reversal (paper)")
    st.caption(
        "NIFTY 1m · first 30 min · reversal Fair Value Gap after a strong leg · limit at the c2 close for 5 min · "
        "bullish → buy ATM CE, bearish → buy ATM PE · 10 lots · SL at the c3 / c1 edge × RR 2–5 (8 virtual tracks per fill) · "
        "PAPER ONLY · first run 2026-10-05 · 12-month backtests were net negative — this gathers forward evidence"
    )
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            _paper_state_strip("fvg_reversal_paper")
            today = datetime.now().date().isoformat()
            rows = _paper_db("fvg_reversal_paper", "SELECT * FROM tracks WHERE date=? ORDER BY c3_ts DESC, sl_kind, rr", (today,))
            st.markdown("**Today's signals / tracks**")
            if rows:
                df = _pd.DataFrame(rows)
                cols = ["c3_ts", "dir", "opt_sym", "ref", "fill_ts", "entry_ask", "sl_kind", "rr", "sl", "tgt", "status",
                        "exit_ts", "exit_kind", "exit_bid", "spot_exit", "net_rs"]
                st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, width="stretch")
            else:
                st.caption("No signals today.")
            sg = _paper_db("fvg_reversal_paper", "SELECT key, status, updated FROM signals WHERE date=? ORDER BY key", (today,))
            if sg:
                st.markdown("**Signals (incl. expired limits)**")
                st.dataframe(_pd.DataFrame(sg), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Setup (NIFTY spot, 1m, first 30 minutes).** A strong one-way leg within the last 20 bars whose extreme sits within
5 bars of candle c1, followed by a three-candle Fair Value Gap that points the other way:

| Pattern | Condition | Trade |
|---|---|---|
| Bullish FVG | high(c1) < low(c3), after a down-leg | BUY ATM **CE** |
| Bearish FVG | low(c1) > high(c3), after an up-leg | BUY ATM **PE** |

**Entry.** A limit at the c2 close, valid for 5 minutes; no entries after 09:45. Unfilled limits are journalled as expired.
Options are bought at the ask and sold at the bid, 10 lots.

**Exits — 8 virtual tracks per fill.** Stop on the index at the c3 edge or the far (c1) edge, each with a target of
RR 2, 3, 4 or 5 × the stop distance. Anything still open closes at the 15:14 bar.

**Evidence so far.** Every variant in the 12-month backtest was net negative after costs. The paper bot exists to collect
forward evidence, not because the backtest passed.
""")
    if tab_stats.open:
        with tab_stats:
            _paper_tracks_view("fvg_reversal_paper", ["sl_kind", "rr"], "stop kind · RR")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("fvg_reversal_first30_study/FINDINGS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "fvg_reversal_paper.log")


def _live_copy_section(bot: str):
    """Rows of the live copy (cs_fyers shared/live_book.py): journal and events. Silent until there are any."""
    import pandas as _pd
    rows = _paper_db(bot, "SELECT * FROM live_trades ORDER BY date DESC, trade_no DESC, leg")
    events = _paper_db(bot, "SELECT ts, kind, msg FROM live_events ORDER BY ts DESC LIMIT 20")
    if not rows and not events:
        return
    st.markdown("---")
    st.markdown("### 🔴 Live copy")
    if rows:
        df = _pd.DataFrame(rows)
        c = st.columns(4)
        c[0].metric("Live trades", len(df[["date", "trade_no"]].drop_duplicates()))
        c[1].metric("Live net ₹", f"{df['net_pnl'].sum():+,.0f}")
        c[2].metric("Costs ₹", f"{df['costs'].sum():,.0f}")
        c[3].metric("Slippage vs signal ₹", f"{df['slippage_rs'].sum():,.0f}")
        st.dataframe(df, hide_index=True, width="stretch")
    if events:
        st.markdown("**Live events (entries, exits, skips, halts)**")
        st.dataframe(_pd.DataFrame(events), hide_index=True, width="stretch")


def render_ema_cross_sell_panel(ltps: dict):
    """Paper-only: NIFTY 1m EMA34/89 cross (SMA50 filter) → SELL ATM option."""
    import pandas as _pd
    BOT = "ema_cross_sell_paper"
    st.markdown("## 🤖 EMA Cross Sell (paper)")
    st.caption(
        "NIFTY 1m · EMA34 × EMA89 cross on the continuous series + SMA50 filter · bullish → SELL ATM PE, bearish → SELL ATM CE · "
        "10 lots · sold at bid, bought back at ask · exit on opposite cross / 15:14 (never overnight) / +50% premium stop · "
        "live copy only if switched above · first run 2026-10-05 · backtest net +₹101L (IS +77 / OOS +24), 6 of 7 years, random-side control negative · "
        "BANKNIFTY and SENSEX were tested and FAILED — NIFTY only"
    )
    tab_today, tab_strat, tab_stats, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet", "📜 Logs"],
        on_change="rerun")
    if tab_today.open:
        with tab_today:
            _paper_state_strip_ema(BOT)
            today = datetime.now().date().isoformat()
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE date=? ORDER BY n DESC", (today,))
            st.markdown("**Today's trades (entries & exits)**")
            if rows:
                df = _pd.DataFrame(rows)
                cols = ["n", "sold", "opt_sym", "strike", "sig_ts", "fill_ts", "entry_bid", "exit_ts", "exit_kind",
                        "exit_ask", "max_ask", "net_rs", "ref_net_rs"]
                st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, width="stretch")
                done = df[df["net_rs"].notna()]
                c1, c2 = st.columns(2)
                c1.metric("Today's closed net ₹ (live quotes)", f"{done['net_rs'].sum():+,.0f}" if len(done) else "—")
                rr = done["ref_net_rs"].dropna() if "ref_net_rs" in done else []
                c2.metric("Same trades, backtest fill model ₹", f"{rr.sum():+,.0f}" if len(rr) else "after close")
                openp = df[df["net_rs"].isna()]
                if len(openp):
                    st.info(f"Open: {openp.iloc[0]['opt_sym']} sold @ {openp.iloc[0]['entry_bid']} · stop at ask ≥ {openp.iloc[0]['entry_bid'] * 1.5:.2f}")
            else:
                st.caption("No trades today.")
            ev = _paper_db(BOT, "SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events (skips / errors)**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Signal.** Every minute the bot reads NIFTY spot 1m bars (14 days of warm-up + today), computes EMA34 and EMA89 of the close
(never reset between days) and a 50-bar SMA, and looks at the bar that just closed.

| Event | Condition | Action |
|---|---|---|
| Bullish cross | EMA34 crosses above EMA89 **and** close > SMA50 | SELL ATM **PE** at the bid |
| Bearish cross | EMA34 crosses below EMA89 **and** close < SMA50 | SELL ATM **CE** at the bid |
| Opposite cross while in a trade | any cross against the position (filter not applied) | buy back at the ask, then flip if the other side passes the filter |
| 15:14 bar | always | buy back at the ask (~15:15) — never held overnight |
| Stop | option ask ≥ 1.5 × entry bid | buy back at the ask |

Entries only on signal bars 09:30–15:00, one position at a time, 10 lots (650 qty), strike = signal-bar close rounded to 50,
nearest expiry after today. An entry seen more than 90 s after the bar close, or a bid under ₹3, is skipped.

**Why it is only NIFTY.** The same rule on BANKNIFTY (+₹15L, 4/7 years, bootstrap p 0.076) and SENSEX (+₹2L, control as good as signal) failed the pre-registered gates.

**Paper vs backtest.** Fills use real bid/ask; each closed trade also gets a *backtest-model* P&L (option 1m bar open ± slippage) so the live-quote vs backtest gap is measured trade by trade.
""")
    if tab_stats.open:
        with tab_stats:
            _live_copy_section(BOT)
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE net_rs IS NOT NULL ORDER BY date DESC, n DESC")
            if not rows:
                st.info("No closed trades journalled yet.")
            else:
                df = _pd.DataFrame(rows)
                k = st.columns(5)
                k[0].metric("Closed trades", len(df))
                k[1].metric("Net ₹ (live quotes)", f"{df['net_rs'].sum():+,.0f}")
                k[2].metric("Win rate", f"{(df['net_rs'] > 0).mean():.0%}")
                ref = df["ref_net_rs"].dropna()
                k[3].metric("Net ₹ (backtest model)", f"{ref.sum():+,.0f}" if len(ref) else "—")
                k[4].metric("Live − model ₹", f"{df.loc[ref.index, 'net_rs'].sum() - ref.sum():+,.0f}" if len(ref) else "—")
                st.markdown("**By exit reason**")
                st.dataframe(df.groupby("exit_kind").agg(trades=("net_rs", "size"), net=("net_rs", "sum"), mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**By sold side**")
                st.dataframe(df.groupby("sold").agg(trades=("net_rs", "size"), net=("net_rs", "sum"), mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**Cumulative net ₹ by day — live quotes vs backtest model**")
                d = df.groupby("date").agg(live=("net_rs", "sum"), model=("ref_net_rs", "sum")).sort_index().cumsum()
                st.line_chart(d)
                st.markdown("**Journal**")
                st.dataframe(df, hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("ema_cross_sell_1m_study/FINDINGS.md")
            st.markdown("---")
            st.markdown("### Multi-instrument check (BANKNIFTY / SENSEX)")
            render_research_findings_tab("ema_cross_sell_multi_study/FINDINGS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "ema_cross_sell_paper.log")
    if tab_sheet.open:
        with tab_sheet:
            ts_path = Path("/Users/ramakrishna/Developer/options_data/research/ema_cross_sell_1m_study/tearsheet/index.html")
            if ts_path.exists():
                import streamlit.components.v1 as _components
                _components.html(_dark_tearsheet(ts_path.read_text(encoding="utf-8")), height=1400, scrolling=True)
            else:
                st.warning("Tearsheet not found.")


def render_straddle_scalp_live_panel(ltps: dict):
    """cs_fyers NIFTY ATM straddle scalp (paper at 10 lots; live cap 1 lot)."""
    import pandas as _pd
    BOT = "straddle_scalp_live"
    st.markdown("## 🤖 Straddle Scalp (cs_fyers)")
    st.caption("NIFTY ATM straddle sold at 10:30 · per-leg SL-M at fill × 1.20, survivor trailed to breakeven · "
               "target 0.75% of margin · EOD 15:14 · mode comes from the state file (PAPER at 10 lots; live is capped "
               "at 1 lot) · successor of the fyers_cs NIFTY ATM Straddle Scalp bot")
    state = _load(SPIKE_FADE_LOGS / "nifty_straddle_scalp_live_state.json") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet", "📜 Logs"],
        on_change="rerun")
    if tab_today.open:
        with tab_today:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Mode", state.get("mode", "?"))
            c[1].metric("Phase", state.get("phase", "?"))
            c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[3].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            today = datetime.now().date().isoformat()
            tr = _paper_db(BOT, "SELECT * FROM trades WHERE trade_date=? ORDER BY id", (today,))
            st.markdown("**Today's trade**")
            if tr:
                st.dataframe(_pd.DataFrame(tr)[["id", "mode", "status", "strike", "expiry", "spot", "qty", "entry_time",
                                                "exit_time", "exit_reason", "current_mtm", "pnl", "target_rs"]],
                             hide_index=True, width="stretch")
                ids = tuple(r["id"] for r in tr)
                legs = _paper_db(BOT, f"SELECT leg, symbol, qty, entry_price, sl_level, ltp, exit_reason, exit_price, closed "
                                      f"FROM legs WHERE trade_id IN ({','.join('?' * len(ids))}) ORDER BY id", ids)
                if legs:
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
            else:
                st.caption("No trade yet today (entry at 10:30).")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule |
|---|---|
| Entry | 10:30 IST (window closes 10:35): SELL ATM CE + SELL ATM PE, same strike, nearest weekly (0–10 DTE, 0DTE allowed) |
| Stop | per leg, a broker-side SL-M BUY at fill × 1.20 (tick-rounded up) |
| Trail | when the first leg stops, the survivor's SL-M moves to its entry (breakeven); a survivor already at or above entry is closed at market |
| Target | combined P&L ≥ 0.75% of margin (margin = 13.26% × spot × qty) → close both at market |
| EOD | 15:14 hard close |

**Size.** Paper runs the study's 10 lots; live refuses to start above 1 lot. It mirrors the fyers_cs sandbox
`nifty_atm_straddle_scalp_bot`, which differs only in size.

**Safety.** Every order goes through guards that refuse a symbol the bot did not open today, a quantity above the open leg,
or an order id the bot did not create. Closing always cancels and confirms the SL-M before buying, so it never double-buys.
`logs/nifty_straddle_scalp_live.KILL` flattens the bot's own legs and blocks entry.

**Evidence.** Study champion 10:30 · SL 20% · target 0.75%. Tick-replay fills passed (Sharpe 1.92); with brokerage at
1 lot the Sharpe falls to about 0.5, which is why paper runs 10 lots.
""")
    if tab_stats.open:
        with tab_stats:
            allt = _paper_db(BOT, "SELECT * FROM trades WHERE status='CLOSED' ORDER BY id DESC")
            if not allt:
                st.info("No closed trades yet.")
            else:
                d = _pd.DataFrame(allt)
                k = st.columns(4)
                k[0].metric("Closed trades", len(d))
                k[1].metric("Total P&L ₹", f"{d['pnl'].sum():+,.0f}")
                k[2].metric("Win rate", f"{(d['pnl'] > 0).mean():.0%}")
                k[3].metric("Mean / trade ₹", f"{d['pnl'].mean():+,.0f}")
                st.markdown("**By exit reason**")
                st.dataframe(d.groupby("exit_reason").agg(trades=("pnl", "size"), pnl=("pnl", "sum"),
                                                          mean=("pnl", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**Cumulative P&L ₹ by day**")
                st.line_chart(d.groupby("trade_date")["pnl"].sum().sort_index().cumsum())
                st.markdown("**Journal**")
                st.dataframe(d[["trade_date", "mode", "strike", "qty", "entry_time", "exit_time", "exit_reason", "pnl"]],
                             hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("atm_short_straddle_scalp_study/results_summary.md")
    if tab_sheet.open:
        with tab_sheet:
            render_research_tearsheet("atm_short_straddle_scalp_study")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "nifty_straddle_scalp_live.log")


def _journal_view(df, key: str, net: str, gross: str | None = None, date_col: str = "date",
                  groups: list | None = None, log_cols: list | None = None, net_note: str = "") -> None:
    """Generic 📒 Journal & stats body for a DataFrame of CLOSED trades (one row per trade/leg).

    `net` = net-P&L column (after costs); `gross` optional. `groups` = [(column, title), ...] breakdowns.
    Layout mirrors the Time-Value Seller page: metrics -> equity curve -> breakdowns -> trade log + CSV.
    """
    import pandas as _pd
    if df is None or len(df) == 0:
        st.info("No closed trades yet.")
        return
    df = df.copy()
    df[net] = _pd.to_numeric(df[net], errors="coerce")
    df = df[df[net].notna()].sort_values(date_col).reset_index(drop=True)
    if df.empty:
        st.info("No closed trades with a net P&L yet.")
        return
    p = df[net]; n = len(p); w = int((p > 0).sum())
    gw = p[p > 0].sum(); gl = -p[p <= 0].sum()
    eq = p.cumsum(); dd = (eq - eq.cummax()).min()
    c = st.columns(6)
    c[0].metric("Trades", n); c[1].metric("Win rate", f"{w / n * 100:.0f}%")
    c[2].metric("Net P&L", _fmt_pnl(p.sum())); c[3].metric("Expectancy/trade", _fmt_pnl(p.mean()))
    c[4].metric("Profit factor", f"{gw / gl:.2f}" if gl > 0 else "∞"); c[5].metric("Max drawdown", _fmt_pnl(dd))
    c = st.columns(4)
    if gross and gross in df:
        g = _pd.to_numeric(df[gross], errors="coerce")
        c[0].metric("Gross P&L", _fmt_pnl(g.sum())); c[1].metric("Costs", _fmt_pnl(-(g - p).sum()))
    c[2].metric("Avg win", _fmt_pnl(p[p > 0].mean() if w else None))
    c[3].metric("Avg loss", _fmt_pnl(p[p <= 0].mean() if n - w else None))
    if net_note:
        st.caption(net_note)
    st.markdown("**Cumulative net P&L**")
    st.line_chart(_pd.DataFrame({"cum": eq.values}, index=_pd.to_datetime(df[date_col], errors="coerce")), height=200)
    d = df.assign(_d=_pd.to_datetime(df[date_col], errors="coerce"))
    d["weekday"] = d["_d"].dt.day_name()
    gl_ = list(groups or []) + [("weekday", "By weekday")]
    cols = st.columns(2)
    for i, (col, title) in enumerate(gl_):
        if col not in d:
            continue
        t = d.groupby(col, dropna=False, observed=True).agg(trades=(net, "size"), wins=(net, lambda x: int((x > 0).sum())),
                                                            net=(net, "sum"), avg=(net, "mean")).reset_index()
        t["win %"] = (t["wins"] / t["trades"] * 100).round(0); t["net"] = t["net"].round(0); t["avg"] = t["avg"].round(0)
        with cols[i % 2]:
            st.markdown(f"**{title}**")
            st.dataframe(t.drop(columns="wins"), hide_index=True, width="stretch")
    st.markdown("**Trade log** (newest first)")
    show = df[[x for x in (log_cols or list(df.columns)) if x in df]].iloc[::-1]
    st.dataframe(show, hide_index=True, width="stretch")
    st.download_button("⬇️ CSV", show.to_csv(index=False).encode(), file_name=f"{key}_journal.csv", key=f"jcsv_{key}")


def render_range_lock_panel(ltps: dict):
    """cs_fyers: NIFTY Range Lock (09:35 short strangle with far hedges), paper or live by the Paper / Live switch."""
    import pandas as _pd
    BOT = "nifty_range_lock"
    RS = Path("/Users/ramakrishna/Developer/research/studies/nifty_range_lock")
    st.markdown("## 🤖 NIFTY Range Lock")
    st.caption("Sells the ~₹16 call and put and buys the ~₹2 hedges at 09:35, every trading day · 1.5x stop per short · "
               "day stop and profit lock · flat at 15:14. Run it on paper, live, or both with the box above.")
    # one file for paper, one more per live account; show the newest day's
    states = [x for x in (_load(f) for f in sorted(SPIKE_FADE_LOGS.glob(f"{BOT}_state*.json"))) if x]
    latest = max((x.get("date", "") for x in states), default="")
    states = [x for x in states if x.get("date", "") == latest]
    tab_today, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            if not states:
                st.warning("No state file yet: the bot has not run.")
            for state in states:
                c = st.columns(4)
                c[0].metric("Mode", state.get("mode", "—")); c[1].metric("Phase", state.get("phase", "—"))
                c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?")); c[3].metric("Account", state.get("broker", "—"))
                if state.get("reason"):
                    st.info(state["reason"])
                if state.get("phase") == "HALTED":
                    st.error(f"HALTED: check positions at {state.get('broker')} by hand.")
                legs = [{"leg": k, **v} for k, v in (state.get("legs") or {}).items()]
                if legs:
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
            ev = _paper_db(BOT, "SELECT ts, kind, data FROM events ORDER BY id DESC LIMIT 20")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_stats.open:
        with tab_stats:
            mode = st.radio("Book", ["PAPER", "LIVE"], horizontal=True, key="rl_book")
            df = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM sessions WHERE status='TRADED' AND mode=?", (mode,)))
            account = None
            if mode == "LIVE" and not df.empty and df["broker"].nunique() > 1:
                account = st.selectbox("Account", ["All accounts", *sorted(df["broker"].unique())], key="rl_account")
                account = None if account == "All accounts" else account
                if account:
                    df = df[df["broker"] == account]
            if not df.empty:
                vix = _pd.to_numeric(df["vix"], errors="coerce")
                df["vix_bucket"] = _pd.cut(vix, [0, 13, 16, 20, 100], labels=["<13", "13-16", "16-20", ">20"]).astype(str)
                from live_trading.shared.hurdle import hurdle_line
                lots = _pd.to_numeric(df["lots"], errors="coerce")
                lots = lots.groupby(df["broker"]).max().sum() if mode == "LIVE" else lots.max()
                capital = 200_000 * float(lots)          # ₹2L a lot, as in the study
                st.caption(hurdle_line(float(df["net_pnl"].sum()), capital, str(df["date"].min()), date.today())
                           + f" Capital assumed: ₹{capital / 1e5:.0f}L for {lots:.0f} lots.")
            _journal_view(df, f"{BOT}_{mode}", net="net_pnl", gross="gross_pnl",
                          groups=[("reason", "By exit reason"), ("dte", "By DTE"), ("expiry_day", "Expiry day"),
                                  ("legs_stopped", "By shorts stopped"), ("vix_bucket", "By VIX at entry")],
                          log_cols=["date", "broker", "lots", "expiry", "dte", "spot", "vix", "legs_stopped",
                                    "max_mark_pts", "min_mark_pts", "armed", "reason", "gross_pnl", "costs", "net_pnl"],
                          net_note="One row per day (four legs together). Net = fills minus modelled charges.")
            legs = _paper_db(BOT, "SELECT * FROM trades WHERE mode=? ORDER BY date DESC, leg LIMIT 200", (mode,))
            if account:
                legs = [r for r in legs if r["broker"] == account]
            if legs:
                lf = _pd.DataFrame(legs)
                st.metric("Total slippage vs signal price",
                          _fmt_pnl(-_pd.to_numeric(lf["slippage_rs"], errors="coerce").sum()))
                with st.expander("Per-leg trades (latest 200)"):
                    st.dataframe(lf, hide_index=True, width="stretch")
            skipped = _paper_db(BOT, "SELECT date, status, reason FROM sessions WHERE status<>'TRADED' AND mode=? "
                                     "ORDER BY date DESC LIMIT 60", (mode,))
            if skipped:
                st.markdown("**Skipped days**"); st.dataframe(_pd.DataFrame(skipped), hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            for fn in ("results_summary.md", "BOT_PLAN.md"):
                with st.expander(fn, expanded=(fn == "results_summary.md")):
                    try:
                        st.markdown((RS / fn).read_text(encoding="utf-8"))
                    except OSError:
                        st.warning(f"Research file not found: {RS / fn}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def render_expiry_straddle_sell_panel(ltps: dict):
    """cs_fyers paper: expiry-day short straddle (09:16 entry, SL 20% on quote-polled mid)."""
    import pandas as _pd
    BOT = "expiry_straddle_sell_paper"
    st.markdown("## 🤖 Expiry-Day Straddle Sell (paper)")
    st.caption("Sells the ATM straddle on expiry days at 09:16 · quote-polled SL · 5 slots · live copy (winged slot only) if switched above · first run 2026-10-13")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_stats, tab_logs = st.tabs(["📊 Today", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            c = st.columns(3)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", str(state.get("heartbeat_at", "—"))[:19])
            today = datetime.now().date().isoformat()
            rows = _paper_db(BOT, "SELECT date,slot,status,reason,strike,entry_ts,entry_mid_sum,stop_level,max_mid_sum,exit_kind,"
                                  "exit_ts,exit_mid_sum,pnl_quote_net_rs,pnl_ref_net_rs FROM days WHERE date=?", (today,))
            st.markdown("**Today's slots**")
            if rows:
                st.dataframe(_pd.DataFrame(rows), hide_index=True, width="stretch")
            else:
                st.caption("No rows today (not an expiry day, or bot not started yet).")
            ev = _paper_db(BOT, "SELECT * FROM events ORDER BY rowid DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT * FROM days WHERE entry_ts IS NOT NULL AND exit_kind IS NOT NULL")
            df = _pd.DataFrame(rows)
            if not df.empty:
                df["underlying"] = df["ce_sym"].astype(str).str.extract(r"NSE:([A-Z]+)|BSE:([A-Z]+)").bfill(axis=1).iloc[:, 0]
                df["exit_kind"] = df["exit_kind"].fillna("OPEN")
            _journal_view(df, BOT, net="pnl_quote_net_rs", gross="pnl_quote_rs",
                          groups=[("slot", "By slot / variant"), ("exit_kind", "By exit kind"), ("underlying", "By underlying")],
                          log_cols=["date", "slot", "underlying", "strike", "lot", "entry_ts", "entry_bid_sum", "stop_level",
                                    "max_mid_sum", "exit_kind", "exit_ts", "exit_ask_sum", "pnl_quote_rs", "cost_quote_rs",
                                    "pnl_quote_net_rs", "pnl_ref_net_rs"],
                          net_note="Net = quote-based fills (bid at entry / ask at exit) minus modelled costs. "
                                   "`pnl_ref_net_rs` (bar-based reference) is in the log table.")
            _live_copy_section(BOT)
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def _strangle300_stats(df) -> dict:
    """Headline metrics for one variant from its CLOSED session rows (date order)."""
    p = df["net_pnl"].astype(float)
    wins, losses = p[p > 0], p[p <= 0]
    eq = p.cumsum()
    return {"Days traded": len(p), "Win rate %": round(len(wins) / len(p) * 100), "Gross ₹": round(df["gross_pnl"].sum()),
            "Costs ₹": round(df["costs"].sum()), "Net ₹": round(p.sum()), "Expectancy/day ₹": round(p.mean()),
            "Avg win ₹": round(wins.mean()) if len(wins) else None, "Avg loss ₹": round(losses.mean()) if len(losses) else None,
            "Profit factor": round(wins.sum() / -losses.sum(), 2) if losses.sum() < 0 else None,
            "Max drawdown ₹": round((eq - eq.cummax().clip(lower=0)).min()), "Stop days": int((df["stops"] > 0).sum())}


def render_nifty_open_strangle300_panel(ltps: dict):
    """cs_fyers paper: NIFTY ATM±300 short strangle at 09:15:30, two stop variants side by side."""
    import pandas as _pd
    BOT = "nifty_open_strangle300_paper"
    VARS = {"nifty_open_strangle300_rs20": "rs20 (combined +20 pts)", "nifty_open_strangle300_leg75": "leg75 (leg 1.75x)"}
    st.markdown("## 🤖 NIFTY Open Strangle ±300 (paper)")
    st.caption("Sells CE ATM+300 and PE ATM−300 at 09:15:30, 10 lots per leg per variant, flat by 15:15 · PAPER ONLY, no order layer. "
               "Both variants share the same quotes and entry.")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_rules, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            today = datetime.now().date().isoformat()
            day = state.get("day") or {}
            if state.get("phase") == "RUNNING":
                try:
                    age = (datetime.now() - datetime.fromisoformat(state["heartbeat_at"])).total_seconds()
                    if age > 60:
                        st.error(f"Heartbeat is {int(age)}s old while the bot says RUNNING.")
                except Exception:
                    st.error("Bot state has no readable heartbeat.")
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Day status", day.get("status", "—")); c[3].metric("Heartbeat", str(state.get("heartbeat_at", "—"))[11:19] or "—")
            if day.get("date") != today:
                st.caption("No position today.")
            else:
                if day.get("reason"):
                    st.warning(f"Skipped: {day['reason']}")
                if day.get("atm"):
                    st.caption(f"Spot open {day.get('spot_open')} · ATM {day.get('atm')} · expiry {day.get('expiry')} · DTE {day.get('dte')} · "
                               f"VIX {day.get('vix')} · gap {day.get('gap_pct')}% · entry premium {day.get('combined_premium')}")
                rows = []
                for v, legs in (day.get("variants") or {}).items():
                    for side, leg in legs.items():
                        e, x = day["entry"][side], leg.get("exit") or {}
                        q = (day.get("last") or {}).get(side) or {}
                        mark = x.get("fill") or q.get("ltp")
                        rows.append({"variant": VARS.get(v, v), "leg": side, "strike": day["strikes"][side], "sold @": e["fill"],
                                     "LTP": q.get("ltp"), "status": "open" if leg.get("open") else x.get("reason"),
                                     "exit @": x.get("fill"), "gross ₹": round((e["fill"] - mark) * day["lot"] * 10) if mark else None,
                                     "max adverse pts": leg.get("mae")})
                if rows:
                    st.dataframe(_pd.DataFrame(rows), hide_index=True, width="stretch")
            ev = _paper_db(BOT, "SELECT ts, bot_name, kind, data FROM events ORDER BY id DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_rules.open:
        with tab_rules:
            st.table(_pd.DataFrame(
                [("Days", "Every NSE trading day, expiry included; nearest weekly expiry"),
                 ("Strikes", "ATM = 09:15 spot open rounded to 100; sell CE ATM+300 and PE ATM−300"),
                 ("Size", "10 lots per leg per variant (lot size from the instrument master)"),
                 ("Entry", "First tick of each leg from 09:15:30; either missing by 09:16:00 → skip the day"),
                 ("Stop rs20", "Combined premium up 20 points on entry LTP → exit both legs"),
                 ("Stop leg75", "Leg LTP at 1.75x its entry LTP → exit that leg only"),
                 ("Exit", "Next quote after a stop; all open legs at 15:15:00"),
                 ("Paper fills", "Sell at best bid, buy back at best ask"),
                 ("Not used", "No re-entry, target or entry filters"),
                 ("Margin (approx.)", "₹19.4 L per variant, about ₹26 L on expiry day")], columns=["Rule", "Value"]).set_index("Rule"))
    if tab_stats.open:
        with tab_stats:
            days = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM sessions WHERE status='CLOSED' ORDER BY date"))
            legs = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM trades ORDER BY date, bot_name, leg"))
            if days.empty:
                st.info("No closed days yet.")
            else:
                present = [v for v in VARS if (days["bot_name"] == v).any()]
                st.markdown("**Variants side by side** (one row of P&L per day)")
                st.dataframe(_pd.DataFrame({VARS[v]: _strangle300_stats(days[days["bot_name"] == v]) for v in present}),
                             width="stretch")
                st.markdown("**Cumulative net P&L**")
                cum = days.pivot(index="date", columns="bot_name", values="net_pnl").rename(columns=VARS).astype(float).cumsum()
                cum.index = _pd.to_datetime(cum.index)
                st.line_chart(cum, height=220)
                st.markdown("**Daily table** (newest first)")
                daily = days.pivot(index="date", columns="bot_name", values=["net_pnl", "stops"])
                daily.columns = [f"{'net ₹' if a == 'net_pnl' else 'stops'} · {b.rsplit('_', 1)[1]}" for a, b in daily.columns]
                st.dataframe(daily.iloc[::-1], width="stretch")
            if not legs.empty:
                legs["variant"] = legs["bot_name"].str.rsplit("_", n=1).str[1]
                legs["vix bucket"] = _pd.cut(_pd.to_numeric(legs["vix"], errors="coerce"), [0, 12, 15, 20, 999],
                                             labels=["<12", "12-15", "15-20", "20+"])
                st.markdown("**Breakdowns** (per leg, ₹ net)")
                cols = st.columns(2)
                for i, (col, title) in enumerate([("exit_reason", "By exit reason"), ("leg", "By leg"), ("dte", "By DTE"),
                                                  ("weekday", "By weekday"), ("vix bucket", "By VIX")]):
                    t = legs.pivot_table(index=col, columns="variant", values="net_pnl", aggfunc=["count", "sum"], observed=True)
                    t.columns = [f"{'legs' if a == 'count' else 'net ₹'} · {b}" for a, b in t.columns]
                    with cols[i % 2]:
                        st.markdown(f"**{title}**")
                        st.dataframe(t.round(0), width="stretch")
                st.markdown("**Fill quality** (review items: bid/ask fills vs modelled slippage, stop fill vs trigger)")
                q = legs.assign(entry_slip=legs["signal_price"] - legs["entry_price"],
                                exit_slip=legs["exit_price"] - legs["exit_signal_price"],
                                stop_fill_minus_trigger=legs["exit_price"] - legs["trigger_ltp"].astype(float))
                q = q.groupby("variant")[["entry_slip", "exit_slip", "stop_fill_minus_trigger", "slippage_rs", "entry_delay_s"]].mean()
                st.caption("Averages per leg: slips in points, slippage_rs in ₹ for the whole leg.")
                st.dataframe(q.round(3), width="stretch")
                st.markdown("**Trade log** (newest first)")
                show = legs.drop(columns=["variant", "vix bucket"]).iloc[::-1]
                st.dataframe(show, hide_index=True, width="stretch")
                st.download_button("⬇️ CSV", show.to_csv(index=False).encode(), file_name=f"{BOT}_journal.csv", key=f"jcsv_{BOT}")
            skips = _paper_db(BOT, "SELECT date, bot_name, reason FROM sessions WHERE status='SKIPPED' ORDER BY date DESC")
            issues = _paper_db(BOT, "SELECT ts, kind, data FROM events WHERE kind IN ('feed_gap','feed_recovered','stale_quote','restart',"
                                    "'state_unreadable') ORDER BY id DESC LIMIT 200")
            st.markdown("**Skipped days**")
            if skips:
                st.dataframe(_pd.DataFrame(skips), hide_index=True, width="stretch")
            else:
                st.caption("None.")
            st.markdown("**Feed gaps, stale quotes and restarts**")
            if issues:
                st.dataframe(_pd.DataFrame(issues), hide_index=True, width="stretch")
            else:
                st.caption("None.")
    if tab_research.open:
        with tab_research:
            st.caption("Backtest expectation at 650 qty, mean net per day: rs20 ₹3,118 (ticks 2023-25) / ₹2,256 (764 days); "
                       "leg75 ₹3,239 / ₹2,599. Stop days about 31-35% (rs20) and 53-54% (leg75). Marginal in 2026.")
            f = Path.home() / "Developer/research/studies/nifty_open_premium_decay/results_summary.md"
            if f.exists():
                st.markdown(f.read_text())
            else:
                st.info(f"Study summary not found: {f}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def render_straddle_wing_panel(ltps: dict):
    """cs_fyers paper: NIFTY weekly short ATM straddle (day one 09:20) + one 0.25x-triggered threatened-side wing."""
    import pandas as _pd
    BOT = "nifty_straddle_wing_paper"
    st.markdown("## 🤖 NIFTY Straddle + Triggered Wing (paper)")
    st.caption("Sell ATM straddle 09:20 on day one of the expiry week (10 lots) · hold to 15:15 expiry · buy ONE break-even wing on the "
               "threatened side once the straddle is down 0.25x its premium · PAPER ONLY, no order layer. Risk reduction held in "
               "walk-forward, profit did not: this run is evidence-gathering (spec SPEC_nifty_straddle_wing_paper.md).")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_stats, tab_logs = st.tabs(["📊 This week", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            c = st.columns(3)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", str(state.get("heartbeat_at", "—"))[:19])
            w = state.get("week")
            if w:
                keys = ["week_id", "status", "K", "P", "Ku", "Kl", "dte", "spot", "vix", "entry_ts", "exit_reason", "net_pnl", "straddle_alone_net"]
                st.dataframe(_pd.DataFrame([{k: w.get(k) for k in keys} | {"wing": (w.get("wing") or {}).get("status")}]),
                             hide_index=True, width="stretch")
            else:
                st.caption("No active week.")
            ev = _paper_db(BOT, "SELECT * FROM events ORDER BY rowid DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_stats.open:
        with tab_stats:
            df = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM weeks WHERE status='DONE'"))
            if not df.empty:
                df["date"] = df["expiry"]
                df["wing_status"] = df["wing_status"].fillna("NONE")
            _journal_view(df, BOT, net="net_pnl", gross="gross_pnl",
                          groups=[("exit_reason", "By exit reason"), ("wing_status", "By wing outcome"), ("threat_side", "By threatened side")],
                          log_cols=["week_id", "start_day", "K", "P", "Ku", "Kl", "dte", "spot", "vix", "trigger_ts", "trigger_loss",
                                    "threat_side", "wing_status", "straddle_gross", "wing_gross", "gross_pnl", "costs", "net_pnl",
                                    "straddle_alone_net", "exit_reason"],
                          net_note="Net = bid/ask(book) fills minus modelled costs. `straddle_alone_net` is the same shorts without the wing: "
                                   "wing value = net_pnl - straddle_alone_net. Per-leg rows are in the `trades` table.")
            legs = _paper_db(BOT, "SELECT * FROM trades ORDER BY id DESC LIMIT 60")
            if legs:
                with st.expander("Per-leg trades (latest 60)"):
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def render_triple_calendar_panel(ltps: dict):
    """cs_fyers paper: NIFTY triple calendar (sell ~21 DTE, buy next weekly, three strikes), 10 lots each."""
    import pandas as _pd
    BOT = "nifty_triple_calendar_paper"
    RS = Path("/Users/ramakrishna/Developer/research/studies/nifty_triple_calendar")
    st.markdown("## 🤖 NIFTY Triple Calendar (paper)")
    st.caption("Three calendars below, at and above spot (sell ~21 DTE, buy the next weekly), 10 lots each, entered on the week's "
               "last trading day from 14:00 · exit at +10% of debit net of charges or 7 days before the short expiry · PAPER ONLY, "
               "no order layer. The backtest REJECTED this strategy out of sample: this run measures real fills.")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            if not state:
                st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Process phase", state.get("phase", "—"))
            c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            c[3].metric("Open trades", len(state.get("positions", [])))
            if state.get("phase") == "RUNNING" and age is not None and age > 300:
                st.error(f"RUNNING but the heartbeat is {int(age // 60)} minutes old.")
            st.markdown("**Open trades**")
            cols = ["trade_id", "strikes", "short_expiry", "long_expiry", "entry_ts", "debit_rs", "last_net", "max_net", "min_net",
                    "spot", "vix", "margin_rs"]
            op = [{k: p.get(k) for k in cols} for p in state.get("positions", [])]
            if op:
                st.dataframe(_pd.DataFrame(op), hide_index=True, width="stretch")
                st.caption("`last_net` = net ₹ if closed at the last top-of-book quote. Target = 10% of `debit_rs`.")
            else:
                st.caption("Flat.")
            ev = _paper_db(BOT, "SELECT ts, trade_id, kind, data FROM events ORDER BY id DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule |
|---|---|
| Entry | Week's last trading day, 14:00–15:15, when all six legs have a bid and ask |
| Expiries | Sell 16–24 DTE (nearest 21), buy the one 5–9 days later |
| Strikes | ATM nearest 100 (CE); lower PE and upper CE at spot ∓ (expected move + 0.8%) |
| Size | 10 lots on each of the three calendars |
| Fills | buy at ask, sell at bid, walking 5 depth levels |
| Exit | net of charges ≥ 10% of debit, or short expiry − 7 days from 15:00. No price stop |
| Overlap | one new trade a week; earlier ones stay open |

`logs/nifty_triple_calendar_paper.KILL` blocks new entries only. Spec: `cs_fyers/SPEC_nifty_triple_calendar_paper.md`.
""")
    if tab_stats.open:
        with tab_stats:
            df = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM positions WHERE status='CLOSED'"))
            if not df.empty:
                df["entry_date"] = df["date"]
                df["date"] = df["exit_ts"].str[:10]
                vix = _pd.to_numeric(df["vix"], errors="coerce")
                df["vix_bucket"] = _pd.cut(vix, [0, 13, 16, 20, 100], labels=["<13", "13-16", "16-20", ">20"]).astype(str)
            _journal_view(df, BOT, net="net_pnl", gross="gross_pnl",
                          groups=[("exit_reason", "By exit reason"), ("vix_bucket", "By VIX at entry"), ("dte_short", "By short DTE"),
                                  ("strike_shifts", "By strikes moved")],
                          log_cols=["trade_id", "entry_ts", "exit_ts", "strikes", "short_expiry", "long_expiry", "lots", "qty", "spot",
                                    "vix", "em", "debit_rs", "signal_debit_rs", "slippage_rs", "margin_rs", "exit_reason", "exit_stale",
                                    "gross_pnl", "costs", "net_pnl", "ret_on_debit", "held_days"],
                          net_note="Net = bid/ask(depth) fills minus modelled charges. Open trades are not counted.")
            if not df.empty:
                st.metric("Total slippage vs signal price", _fmt_pnl(-_pd.to_numeric(df["slippage_rs"], errors="coerce").sum()))
            dy = _paper_db(BOT, "SELECT * FROM days ORDER BY date DESC LIMIT 60")
            if dy:
                st.markdown("**Daily record**"); st.dataframe(_pd.DataFrame(dy), hide_index=True, width="stretch")
            legs = _paper_db(BOT, "SELECT * FROM trades ORDER BY entry_ts DESC, symbol LIMIT 120")
            if legs:
                with st.expander("Per-leg trades (latest 120)"):
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            for fn in ("results_summary.md", "PREREG.md"):
                with st.expander(fn, expanded=(fn == "results_summary.md")):
                    try:
                        st.markdown((RS / fn).read_text(encoding="utf-8"))
                    except OSError:
                        st.warning(f"Research file not found: {RS / fn}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def render_banknifty_atm_carry_sell_panel(ltps: dict):
    """cs_fyers paper: BANKNIFTY monthly ATM CE/PE short, 0.5x target / 2x stop, carried to expiry (R1-noadd frozen spec)."""
    import pandas as _pd
    BOT = "banknifty_atm_carry_sell_paper"
    RS = Path("/Users/ramakrishna/Developer/research/studies/atm_ladder_sell")
    st.markdown("## 🤖 BANKNIFTY ATM Carry Sell (paper)")
    st.caption("Short ATM CE and PE (monthly, 10 lots/leg) at 09:16 whenever flat · buy-back target 0.5×P0, stop 2×P0 · carried to expiry · "
               "PAPER ONLY · first run 2026-10-23. POST-HOC spec (gate 6/7, MC p95 DD 40.5% vs 40%): this paper run is its only independent test.")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_pnl, tab_strat, tab_stats, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "📈 P&L vs targets", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet", "📜 Logs"],
        on_change="rerun")
    if tab_today.open:
        with tab_today:
            c = st.columns(3)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", str(state.get("heartbeat_at", "—"))[:19])
            st.markdown("**Open positions**")
            op = _paper_db(BOT, "SELECT cycle_id,leg,symbol,strike,expiry,qty,entry_ts,entry_px,target_px,stop_px,dte,max_mid,min_mid "
                                "FROM cycles WHERE status='OPEN' ORDER BY entry_ts")
            if op:
                st.dataframe(_pd.DataFrame(op), hide_index=True, width="stretch")
            else:
                st.caption("Flat.")
            dy = _paper_db(BOT, "SELECT * FROM days ORDER BY date DESC LIMIT 10")
            if dy:
                st.markdown("**Daily marks**"); st.dataframe(_pd.DataFrame(dy), hide_index=True, width="stretch")
            ev = _paper_db(BOT, "SELECT * FROM events ORDER BY rowid DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_pnl.open:
        with tab_pnl:
            op = _pd.DataFrame(_paper_db(BOT, "SELECT cycle_id,leg,strike,qty,entry_px,target_px,stop_px,max_mid,min_mid "
                                              "FROM cycles WHERE status='OPEN'"))
            st.markdown("**Open legs: where the option price sits between target and stop**")
            if op.empty:
                st.caption("No open legs.")
            else:
                for c_ in ("entry_px", "target_px", "stop_px", "max_mid", "min_mid"):
                    op[c_] = _pd.to_numeric(op[c_], errors="coerce")
                op["worst_seen_pct_to_stop"] = ((op["max_mid"] - op["entry_px"]) / (op["stop_px"] - op["entry_px"]) * 100).round(0)
                op["best_seen_pct_to_target"] = ((op["entry_px"] - op["min_mid"]) / (op["entry_px"] - op["target_px"]) * 100).round(0)
                st.dataframe(op, hide_index=True, width="stretch")
                st.caption("Short leg: price falling to target_px wins, rising to stop_px loses. 100% = level touched on a mid mark.")
            dy = _pd.DataFrame(_paper_db(BOT, "SELECT date,closed_net,open_mtm_gross FROM days ORDER BY date"))
            if not dy.empty:
                dy["cum_closed_net"] = _pd.to_numeric(dy["closed_net"], errors="coerce").fillna(0).cumsum()
                dy = dy.set_index(_pd.to_datetime(dy["date"]))
                st.markdown("**Cumulative closed net ₹ and open-leg mark ₹ (gross)**")
                st.line_chart(dy[["cum_closed_net", "open_mtm_gross"]], height=240)
            cl = _pd.DataFrame(_paper_db(BOT, "SELECT exit_date,net_pnl,ref_net FROM cycles WHERE status='CLOSED' AND ref_net IS NOT NULL "
                                              "ORDER BY exit_date"))
            if not cl.empty:
                st.markdown("**Live (quote-walk) vs model (1m-bar kernel) cumulative net ₹**")
                cl = cl.set_index(_pd.to_datetime(cl["exit_date"]))
                st.line_chart(cl[["net_pnl", "ref_net"]].apply(_pd.to_numeric, errors="coerce").cumsum(), height=240)
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule |
|---|---|
| Universe | BANKNIFTY monthly options. ATM CE and ATM PE are two independent single-entry shorts, 10 lots each |
| Strike | ATM = round(09:15 spot close / 100) × 100. Contract = first monthly expiry strictly after the entry day |
| Entry | 09:16 whenever the leg is flat (grace 120 s); P0 = fill walking the 5-level bid book. No DTE or VIX filter, no adds |
| Target | buy back at 0.5 × P0 (strict trade-through of the ask, fill at min(target, ask)) |
| Stop | 2.0 × P0 on quote mid ≥ stop level, fill walks the ask book |
| Carry | overnight to expiry; at expiry exit 15:28 on the ask walk. A leg that expired while the bot was down settles at intrinsic |
| Re-entry | next trading day after any exit (never same day) |
**Paper only.** No order layer; the bot refuses to start if its PAPER_MODE flag is "false". `logs/banknifty_atm_carry_sell_paper.KILL` stops entries.
**Reference track.** After 15:31 each cycle is replayed through the research 1m kernel (`ref_*` columns) so the live-vs-model gap is measured.
**Status of the evidence.** The spec was chosen after seeing R1's segment results; it passed 6 of 7 pre-declared gate items and failed only the MC p95 drawdown (40.5% vs 40%). This paper run is its first independent test.
""")
    if tab_stats.open:
        with tab_stats:
            df = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM cycles WHERE status='CLOSED'"))
            if not df.empty:
                df["date"] = df["exit_date"]
                df["dte_bucket"] = _pd.cut(_pd.to_numeric(df["dte"], errors="coerce"), [-1, 10, 20, 100], labels=["<=10", "11-20", ">20"]).astype(str)
            _journal_view(df, BOT, net="net_pnl", gross="gross_pnl",
                          groups=[("leg", "By leg"), ("exit_reason", "By exit reason"), ("weekday", "By entry weekday"),
                                  ("dte_bucket", "By DTE at entry")],
                          log_cols=["cycle_id", "leg", "symbol", "strike", "expiry", "qty", "entry_ts", "signal_px", "entry_px", "target_px",
                                    "stop_px", "dte", "vix", "exit_ts", "exit_px", "exit_reason", "hold_days", "gross_pnl", "costs",
                                    "net_pnl", "ref_kind", "ref_net"],
                          net_note="Net = quote-walk fills minus modelled costs. `ref_net` is the 1m-bar kernel replay (the research model) "
                                   "- the live-vs-model gap. Open legs are not counted until closed.")
    if tab_research.open:
        with tab_research:
            for fn in ("results_summary6.md", "PREREG_R1_noadd.md"):
                f = RS / fn
                with st.expander(fn, expanded=(fn == "results_summary6.md")):
                    try:
                        st.markdown(f.read_text(encoding="utf-8"))
                    except OSError:
                        st.warning(f"Research file not found: {f}")
    if tab_sheet.open:
        with tab_sheet:
            import streamlit.components.v1 as components
            f = RS / "results" / "NOADDPRE_BANKNIFTY_daily_mtm.html"
            st.caption("Backtest daily MTM report for the frozen spec (research, 2023-11 to 2026-10, capital 57.4 L). "
                       "The paper run's own equity curve is in the P&L and Journal tabs.")
            try:
                # report HTML sets no colours; the iframe is transparent over the dark app, so force a light page
                light = "<style>html,body{background:#fff !important;color:#111 !important}</style>"
                components.html(light + f.read_text(encoding="utf-8"), height=1800, scrolling=True)
            except OSError:
                st.warning(f"Tearsheet not found: {f}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def render_open_pair_live_panel(ltps: dict):
    """cs_fyers: 09:15:01 BUY 1 lot SENSEX CE + 1 lot BANKNIFTY PE, flat 15:14 (paper until the user flips the flag)."""
    import pandas as _pd
    BOT = "sensex_bnf_open_pair_live"
    st.markdown("## 🤖 Open Pair - SENSEX CE + BANKNIFTY PE (cs_fyers)")
    st.caption("BUY 1 lot ATM SENSEX CE and 1 lot ATM BANKNIFTY PE at 09:15:01 · hold to 15:14 · no stop, no target · max loss = premium. "
               "PAPER until PAPER_MODE_SENSEX_BNF_OPEN_PAIR=false. UNVALIDATED 1-lot experiment (8 paper sessions, 5 trend days).")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_stats, tab_logs = st.tabs(["📊 Today", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("Mode", state.get("mode", "?"))
            c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?")); c[3].metric("Heartbeat", str(state.get("heartbeat_at", "—"))[:19])
            if state.get("current_mtm") is not None:
                st.metric("Open MTM (gross, ₹)", f"{state['current_mtm']:,.0f}")
            if state.get("skip_reason"):
                st.warning(f"Skipped: {state['skip_reason']}")
            legs = _pd.DataFrame(_paper_db(BOT, "SELECT leg,symbol,qty,entry_price,signal_price,ltp,exit_price,exit_reason,net_pnl,partial "
                                                "FROM trades ORDER BY id DESC LIMIT 6"))
            if not legs.empty:
                st.markdown("**Latest legs**"); st.dataframe(legs, hide_index=True, width="stretch")
            ev = _paper_db(BOT, "SELECT ts,kind,leg,order_id,latency_ms FROM events WHERE kind NOT IN ('GET_ORDER') ORDER BY id DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**"); st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_stats.open:
        with tab_stats:
            df = _pd.DataFrame(_paper_db(BOT, "SELECT * FROM trades WHERE closed=1 AND exit_price IS NOT NULL"))
            if not df.empty:
                df["date"] = df["trade_date"]
                df["entry_slippage"] = _pd.to_numeric(df["entry_price"], errors="coerce") - _pd.to_numeric(df["signal_price"], errors="coerce")
            _journal_view(df, BOT, net="net_pnl", gross="gross_pnl",
                          groups=[("leg", "By leg"), ("exit_reason", "By exit reason"), ("mode", "By mode"), ("dte", "By DTE at entry")],
                          log_cols=["trade_date", "mode", "leg", "symbol", "strike", "expiry", "lots", "qty", "entry_time", "signal_price",
                                    "entry_price", "exit_time", "exit_price", "exit_reason", "spot", "vix", "dte", "spread_pct",
                                    "gross_pnl", "costs", "net_pnl", "partial"],
                          net_note="Net = fills minus modelled costs. One row per leg; the two legs are independent bets. "
                                   "Skipped signals are in the events table (kind SKIP_SIGNAL).")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


def _render_oe_edge_test(BOT: str) -> None:
    """Open Estimate edge test: does the sign of (open - estimate) predict the option's move after 09:15:01?

    Per leg (date x index x variant x CE/PE x mark), market-at-open P&L of the rule (SELL when open > estimate, BUY when
    below) is compared with a random-direction control (mean of the SELL and BUY P&L of the same leg, so spread and costs
    are in both) and with always-SELL. Days are the unit of inference: legs of one day share the same market move.
    """
    import numpy as _np
    import pandas as _pd
    st.markdown("---")
    st.markdown("### Edge test (all variants)")
    raw = _pd.DataFrame(_paper_db(BOT, "SELECT o.date,o.inst,o.variant,o.ot,o.side,o.strike,o.expiry,o.lot,o.est_err_pct,o.t0_bid,o.t0_ask,m.mark,m.exit_px,"
                                       "m.lim_net,m.mkt_net FROM orders o JOIN marks m ON m.key=o.key WHERE o.est_err_pct IS NOT NULL"))
    if raw.empty:
        st.info("No marked orders yet.")
        return
    k = ["date", "inst", "variant", "ot", "mark"]
    s_ = raw[raw["side"] == "SELL"].set_index(k)
    b_ = raw[raw["side"] == "BUY"].set_index(k)
    j = s_[["strike", "expiry", "lot", "est_err_pct", "t0_bid", "t0_ask", "exit_px", "mkt_net", "lim_net"]].join(
        b_[["exit_px", "mkt_net", "lim_net"]], lsuffix="_s", rsuffix="_b", how="inner").reset_index()
    j = j.dropna(subset=["mkt_net_s", "mkt_net_b"])
    if j.empty:
        st.info("No marked orders yet.")
        return
    sell_rule = j["est_err_pct"] > 0
    j["rule"] = _np.where(sell_rule, j["mkt_net_s"], j["mkt_net_b"])
    j["ctrl"] = (j["mkt_net_s"] + j["mkt_net_b"]) / 2
    j["edge"] = j["rule"] - j["ctrl"]
    mid0 = (j["t0_bid"] + j["t0_ask"]) / 2
    j["move_pct"] = ((j["exit_px_s"] + j["exit_px_b"]) / 2 - mid0) / mid0 * 100
    j["abs_err"] = j["est_err_pct"].abs()
    j["rule_lim"] = _np.where(sell_rule, j["lim_net_s"], j["lim_net_b"])

    # Delta-hedged rule P&L: static hedge with the index at the 09:15:01 spot (Black-76 delta from the leg's own mid),
    # closed at the mark's spot, cost 0.02% of hedge notional. Strips the directional part of the rule's P&L.
    import math as _m
    sp = _pd.DataFrame(_paper_db(BOT, "SELECT date,inst,mark,spot FROM spots"))
    sp = sp.set_index(["date", "inst", "mark"])["spot"] if not sp.empty else _pd.Series(dtype=float)

    def _ncdf(x):
        return 0.5 * (1 + _m.erf(x / _m.sqrt(2)))

    def _b76(F, K, T, v, ot):
        d1 = (_m.log(F / K) + 0.5 * v * v * T) / (v * _m.sqrt(T))
        d2 = d1 - v * _m.sqrt(T)
        return F * _ncdf(d1) - K * _ncdf(d2) if ot == "CE" else K * _ncdf(-d2) - F * _ncdf(-d1)

    def _delta(F, K, T, mid, ot):
        lo_, hi_ = 0.01, 5.0
        try:
            if not (_b76(F, K, T, lo_, ot) <= mid <= _b76(F, K, T, hi_, ot)):
                return _np.nan
            for _ in range(60):
                mid_v = (lo_ + hi_) / 2
                if _b76(F, K, T, mid_v, ot) < mid:
                    lo_ = mid_v
                else:
                    hi_ = mid_v
            d1 = (_m.log(F / K) + 0.5 * mid_v * mid_v * T) / (mid_v * _m.sqrt(T))
            return _ncdf(d1) if ot == "CE" else _ncdf(d1) - 1
        except Exception:
            return _np.nan

    _dl, _s0, _s1 = [], [], []
    for r in j.itertuples():
        S0 = sp.get((r.date, r.inst, "0915"), _np.nan)
        S1 = sp.get((r.date, r.inst, r.mark), _np.nan)
        d_ = _np.nan
        if S0 == S0 and S1 == S1 and r.expiry:
            try:
                T = max((datetime.fromisoformat(r.expiry + "T15:30") - datetime.fromisoformat(r.date + "T09:15")).total_seconds() / 86400 / 365, 1e-4)
                d_ = _delta(S0, r.strike, T, (r.t0_bid + r.t0_ask) / 2, r.ot)
            except Exception:
                d_ = _np.nan
        _dl.append(d_); _s0.append(S0); _s1.append(S1)
    j["delta"], j["S0"], j["S1"] = _dl, _s0, _s1
    nd = _np.where(sell_rule, -1.0, 1.0) * j["delta"] * j["lot"] * 10
    j["rule_h"] = j["rule"] - nd * (j["S1"] - j["S0"]) - nd.abs() * j["S0"] * 0.0002

    c = st.columns(3)
    marks = sorted(j["mark"].unique())
    mark = c[0].selectbox("Mark", marks, index=min(1, len(marks) - 1), key="oe_edge_mark")
    variants = ["(all)"] + sorted(j["variant"].unique())
    var = c[1].selectbox("Variant for buckets", variants, key="oe_edge_var")
    min_miss = c[2].number_input("Skip legs with |open - estimate| below (%)", 0.0, 50.0, 5.0, 1.0, key="oe_edge_minmiss",
                                 help="Legs whose miss is under this carry no edge in the paper data so far (under 5%).")
    j = j[j["abs_err"] >= min_miss]
    if j.empty:
        st.info("No legs pass the miss filter.")
        return
    ndays = j["date"].nunique()
    if ndays < 20:
        st.warning(f"Only {ndays} trading day(s) of data. The days are the independent observations, so nothing below is "
                   "conclusive before roughly 20-30 days. Treat it as a running scoreboard.")

    rng = _np.random.default_rng(0)

    def _ci(x):
        x = _np.asarray(x, float)
        if len(x) < 3:
            return (_np.nan, _np.nan)
        bs = rng.choice(x, size=(4000, len(x)), replace=True).mean(axis=1)
        return (_np.percentile(bs, 2.5), _np.percentile(bs, 97.5))

    rows = []
    for (v, m), g in j.groupby(["variant", "mark"]):
        if m != mark:
            continue
        dd = g.groupby("date").agg(rule=("rule", "sum"), ctrl=("ctrl", "sum"), edge=("edge", "sum"), sell=("mkt_net_s", "sum"),
                                   hedged=("rule_h", lambda x: x.sum(min_count=1)))
        lo, hi = _ci(dd["edge"])
        hd = dd["hedged"].dropna()
        hlo, hhi = _ci(hd)
        mv = g[["est_err_pct", "move_pct"]].dropna()
        corr = mv["est_err_pct"].rank().corr(mv["move_pct"].rank()) if len(mv) > 4 else _np.nan
        rows.append({"variant": v, "days": len(dd), "legs": len(g), "rule ₹/day": dd["rule"].mean(),
                     "random-dir ₹/day": dd["ctrl"].mean(), "always-SELL ₹/day": dd["sell"].mean(),
                     "edge ₹/day": dd["edge"].mean(), "edge 95% lo": lo, "edge 95% hi": hi,
                     "hedged rule ₹/day": hd.mean(), "hedged 95% lo": hlo, "hedged 95% hi": hhi,
                     "days edge>0 %": (dd["edge"] > 0).mean() * 100, "rank corr(err, move)": corr})
    if rows:
        st.markdown(f"#### Rule vs controls · market-at-open fills · mark {mark}")
        st.dataframe(_pd.DataFrame(rows).round(2), hide_index=True, width="stretch")
        st.caption("**edge** = rule P&L minus the random-direction control on the same legs (both net of spread and costs); "
                   "the interval is a day-level bootstrap and an edge needs it to sit above 0. **rank corr(err, move)**: "
                   "Spearman between (open - estimate) and the option's move from the 09:15:01 mid to the mark; a negative "
                   "value supports the sell-rich / buy-cheap rule, near 0 means the estimate carries no information, "
                   "and it ignores costs. `always-SELL` is the theta baseline any short-premium rule has to beat. "
                   "**hedged rule** is the rule P&L after a static delta hedge in the index (0.02% cost): the part that is not "
                   "direction. It needs its interval above 0 before the estimate itself can be said to carry an edge.")

    jb = j[j["mark"] == mark]
    if var != "(all)":
        jb = jb[jb["variant"] == var]
    if len(jb):
        jb = jb.assign(bucket=_pd.cut(jb["abs_err"], [0, 5, 15, 1e9], labels=["<5%", "5-15%", ">15%"], right=False))
        bk = (jb.groupby("bucket", observed=True).agg(legs=("edge", "size"), edge_per_leg=("edge", "mean"),
                                                      rule_per_leg=("rule", "mean"), hedged_per_leg=("rule_h", "mean"),
                                                      move_pct=("move_pct", "mean"))
              .round(2).reset_index())
        bk.columns = ["|error|", "legs", "edge ₹/leg", "rule ₹/leg", "hedged rule ₹/leg", "avg move % (open mid to mark)"]
        st.markdown(f"#### By estimate error size · {var} · mark {mark}")
        st.dataframe(bk, hide_index=True, width="stretch")
        st.caption("If the estimate has information the edge should grow with |error|. Flat or random across buckets means no signal.")

        lim = jb.dropna(subset=["rule_lim"])
        st.markdown("#### Limit at estimate vs market at open (rule trades)")
        l1 = st.columns(3)
        l1[0].metric("Rule legs", len(jb))
        l1[1].metric("Limit filled", f"{len(lim) / len(jb) * 100:.0f}%")
        l1[2].metric("Avg ₹/leg: limit vs market (filled legs)",
                     f"{lim['rule_lim'].mean():+.0f} vs {lim['rule'].mean():+.0f}" if len(lim) else "n/a")
        st.caption("Rule legs are the side that is already in the money against the estimate, so their limit usually fills "
                   "instantly at the quote and equals a market order. Limit orders only matter when the open lands near the estimate.")

    jm = j[j["mark"] == mark]
    dly = jm.groupby(["date", "variant"])["edge"].sum().unstack("variant").round(0)
    if len(dly):
        # Day direction: how far the CEs moved relative to the PEs from the 09:15:01 mid to the mark, averaged over indices.
        # Up day = CEs gained and PEs lost. Rule long-bias: +1 when every rule leg is long delta (BUY CE / SELL PE).
        piv = jm.groupby(["date", "inst", "ot"])["move_pct"].mean().unstack("ot")
        if {"CE", "PE"} <= set(piv.columns):
            score = (piv["CE"] - piv["PE"]).groupby("date").mean()
        else:
            score = _pd.Series(dtype=float)
        day_dir = score.map(lambda s: "UP" if s > 10 else ("DOWN" if s < -10 else "FLAT"))
        long_leg = ((jm["ot"] == "CE") != (jm["est_err_pct"] > 0)).astype(float)
        bias = (2 * long_leg - 1).groupby([jm["date"], jm["variant"]]).mean().unstack("variant")
        out = dly.copy()
        out.insert(0, "day move (CE-PE %)", score.round(1))
        out.insert(0, "day", day_dir)
        for v in bias.columns:
            out[f"{v} long-bias"] = bias[v].round(2)
        st.markdown(f"#### Edge ₹ per day · mark {mark}")
        st.dataframe(out.reset_index(), hide_index=True, width="stretch")
        st.caption("**day** classifies the market move: UP when the CEs gained and the PEs lost (CE-PE move above +10 points), "
                   "DOWN when the reverse, otherwise FLAT. **long-bias** is the share of rule legs that were long delta minus the "
                   "share that were short (+1 = every leg long). A big edge on an UP or DOWN day with a long-bias near ±1 is "
                   "mostly the rule being directional on a trend day, not the estimate carrying information.")

        rly = jm.groupby(["date", "variant"])["rule"].sum().unstack("variant")
        by = []
        for v in dly.columns:
            for d, g in dly[v].dropna().groupby(day_dir.reindex(dly.index)):
                by.append({"variant": v, "day": d, "days": len(g), "rule ₹/day": rly[v].reindex(g.index).mean(),
                           "edge ₹/day": g.mean(), "days edge>0 %": (g > 0).mean() * 100,
                           "avg long-bias": bias[v].reindex(g.index).mean() if v in bias.columns else _np.nan})
        if by:
            st.markdown(f"#### Edge by day direction · mark {mark}")
            st.dataframe(_pd.DataFrame(by).round(1), hide_index=True, width="stretch")
            st.caption("The informative row is FLAT or the day direction opposing the rule's long-bias: an edge there is the "
                       "estimate, not the trend. Needs several days in each row before it means anything.")


def render_open_estimate_panel(ltps: dict):
    """cs_fyers paper: shadow limit orders at the estimated NIFTY/BN/SENSEX option opens."""
    import pandas as _pd
    BOT = "open_estimate_paper"
    st.markdown("## 🤖 Open Estimate (paper)")
    st.caption("Shadow limit orders at the pre-open estimated option price (09:15:01), 2 estimate variants (preopen, preopen_rfwd) · PAPER ONLY")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_stats, tab_logs = st.tabs(["📊 Today", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            st.json(state, expanded=False)
            today = datetime.now().date().isoformat()
            rows = _paper_db(BOT, "SELECT key,inst,variant,ot,side,strike,est,limit_px,status,fill_px,fill_kind,est_err_pct FROM orders "
                                  "WHERE date=? ORDER BY inst,variant,ot,side", (today,))
            st.markdown("**Today's shadow orders**")
            if rows:
                od = _pd.DataFrame(rows)
                mk = _pd.DataFrame(_paper_db(BOT, "SELECT m.key, m.mark, m.lim_net, m.mkt_net FROM marks m JOIN orders o ON o.key=m.key "
                                                  "WHERE o.date=?", (today,)))
                if not mk.empty:
                    piv = mk.pivot(index="key", columns="mark", values="lim_net")
                    piv.columns = [f"mtm_{c}" for c in piv.columns]
                    od = od.merge(piv, left_on="key", right_index=True, how="left")
                    last = mk.sort_values("mark").groupby("key").tail(1).set_index("key")
                    od["mtm_latest"] = od["key"].map(last["lim_net"])
                    od["mkt_latest"] = od["key"].map(last["mkt_net"])
                    od["mark_at"] = od["key"].map(last["mark"])
                    f = od[od["fill_px"].notna() & od["mtm_latest"].notna()]
                    if len(f):
                        sm = (f.groupby("variant").agg(filled=("key", "size"), mark=("mark_at", "max"),
                                                       mtm_net=("mtm_latest", "sum")).round(0).reset_index())
                        sm.columns = ["variant", "filled orders", "latest mark", "MTM net ₹ (filled orders)"]
                        st.dataframe(sm, hide_index=True, width="stretch")
                        st.caption("MTM = the shadow order's own net P&L (fill price to the quote at that mark, after costs). Marks are taken at "
                                   "09:20 / 09:30 / 10:00 / 15:15; `mkt_latest` is the same leg had it been a market order at 09:15:01. "
                                   "BUY and SELL rows of the same leg are opposite bets, so summing filled rows mixes directions; "
                                   "the Edge test in Journal & stats is the proper read.")
                st.dataframe(od.drop(columns=["key"]), hide_index=True, width="stretch")
            else:
                st.caption("None today.")
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT o.date, o.inst, o.variant, o.ot, o.side, o.strike, o.quality, o.est, o.limit_px, o.status, "
                                  "o.t0_bid, o.t0_ask, o.fill_px, o.fill_kind, o.est_err_pct, o.touched, m.mark, m.exit_px, m.lim_gross, "
                                  "m.lim_net, m.mkt_gross, m.mkt_net FROM orders o JOIN marks m ON m.key=o.key")
            df = _pd.DataFrame(rows)
            df = df[df["variant"] == "preopen"] if not df.empty else df
            if df.empty:
                st.info("No marked preopen trades yet.")
            else:
                st.caption("**Signal** = the pre-open estimate (`preopen` estimator; other estimators are still logged in the DB, hidden here). "
                           "**Direction** = sign of (open − estimate): open above estimate → option rich → **SELL**; "
                           "open below → cheap → **BUY**. One trade per option per day, taken in that direction.")
                df["abs_err_%"] = df["est_err_pct"].abs().round(1)
                # ── 1. estimate accuracy strip ──
                sig = df.drop_duplicates(["date", "inst", "ot"])
                c = st.columns(4)
                c[0].metric("Options estimated", len(sig))
                c[1].metric("Mean |error|", f"{sig['abs_err_%'].mean():.1f}%")
                c[2].metric("Bias (+ = open above est)", f"{sig['est_err_pct'].mean():+.1f}%")
                c[3].metric("Within 5%", f"{(sig['abs_err_%'] < 5).mean() * 100:.0f}%")
                # ── 2. controls ──
                c = st.columns(3)
                exe = c[0].radio("Execution", ["Market at open", "Limit at estimate (filled only)"], key="oe_exec")
                marks = sorted(df["mark"].unique())
                mark = c[1].selectbox("Exit mark", marks, index=min(1, len(marks) - 1), key="oe_mark",
                                      help="Time the position is marked/closed: 0920, 0930, 1000 or 1515.")
                unit = c[2].radio("Trade unit", ["Straddle (CE+PE per index-day)", "Single legs"], key="oe_unit")
                is_lim = exe.startswith("Limit")
                net_col, gross_col = ("lim_net", "lim_gross") if is_lim else ("mkt_net", "mkt_gross")
                d = df[df["mark"] == mark].copy()
                d["want"] = _pd.Series(["SELL" if e > 0 else "BUY" for e in d["est_err_pct"]], index=d.index)
                d = d[(d["side"] == d["want"]) & d[net_col].notna()]
                if is_lim:
                    d = d[d["fill_kind"].notna()]
                d = d.rename(columns={net_col: "net", gross_col: "gross"})
                if unit.startswith("Straddle") and len(d):
                    g = d.groupby(["date", "inst"])
                    d = g.agg(strike=("strike", "first"), legs=("ot", "count"), net=("net", "sum"), gross=("gross", "sum"),
                              sides=("side", lambda x: "/".join(sorted(set(x)))), est_err_pct=("est_err_pct", "mean")).reset_index()
                    d["side"] = d["sides"].where(~d["sides"].str.contains("/"), "MIXED")
                    d["ot"] = "CE+PE"
                else:
                    d["legs"] = 1
                if len(d):
                    # ── 3. scorecards ──
                    sc = (d.groupby("side").agg(trades=("net", "size"), net=("net", "sum"),
                                                 win=("net", lambda x: (x > 0).mean() * 100), avg=("net", "mean")).round(0).reset_index())
                    sc.columns = ["direction", "trades", "net ₹", "win %", "avg ₹/trade"]
                    st.markdown("#### By direction")
                    st.dataframe(sc, hide_index=True, width="stretch")
                    st.markdown("#### Index × direction")
                    gr = d.groupby(["inst", "side"]).agg(trades=("net", "size"), net=("net", "sum"),
                                                         win=("net", lambda x: (x > 0).mean() * 100)).round(0).reset_index()
                    gr.columns = ["index", "direction", "trades", "net ₹", "win %"]
                    st.dataframe(gr, hide_index=True, width="stretch")
                st.markdown(f"#### Journal — {unit.split(' (')[0]} · {exe} · exit {mark}")
                _journal_view(d, BOT, net="net", gross="gross", groups=[("side", "By direction"), ("inst", "By index")],
                              log_cols=[c_ for c_ in ["date", "inst", "side", "ot", "legs", "strike", "est_err_pct", "gross", "net"] if c_ in d.columns],
                              net_note="Net after modelled costs. Market mode takes the opening quote; limit mode counts only filled orders. "
                                       "Straddle = both legs of the index-day, each taken in its own direction (MIXED if the legs disagree).")
            _render_oe_edge_test(BOT)
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log", key=f"log_{BOT}")


CRK_LOGS = Path(os.environ.get("CRK_LOGS", Path.home() / "Developer" / "crk_fyers" / "logs"))


def render_crk_banknifty_bb_panel(ltps: dict):
    """crk_fyers banknifty_bb (paper) — journal from crk_fyers/logs/paper_trades.db."""
    import sqlite3 as _sq
    import pandas as _pd
    BOT = "banknifty_bb"
    st.markdown("## 🤖 BANKNIFTY BB (crk_fyers, paper)")
    st.caption("Runs in ~/Developer/crk_fyers · journal = logs/paper_trades.db · net of modelled Fyers charges (costs backfilled for old rows; signal context only from 2026-10-14)")
    state = _load(CRK_LOGS / "banknifty_bb_state.json") or {}
    tab_today, tab_stats, tab_logs = st.tabs(["📊 Today", "📒 Journal & stats", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?")); c[1].metric("ATM", state.get("atm_strike", "—"))
            c[2].metric("CE LTP", state.get("ce_ltp", "—")); c[3].metric("PE LTP", state.get("pe_ltp", "—"))
            st.caption(f"State written {state.get('timestamp', '—')}")
            try:
                _con = _sq.connect(f"file:{CRK_LOGS / 'paper_trades.db'}?mode=ro", uri=True, timeout=5)
                _td = _pd.read_sql_query("SELECT * FROM paper_trades WHERE bot LIKE 'banknifty_bb%' AND date=? ORDER BY entry_time",
                                         _con, params=(datetime.now().date().isoformat(),))
                _con.close()
            except Exception as e:
                _td = _pd.DataFrame(); st.warning(f"paper_trades.db unavailable: {e}")
            st.markdown("**Today's trades**")
            if _td.empty:
                st.info("No trades today yet.")
            else:
                _pos = state.get("position") or {}
                _rows = []
                for _, r in _td.iterrows():
                    is_open = _pd.isna(r["exit_price"])
                    ltp = _pos.get("last_ltp") if is_open else None
                    live = (r["entry_price"] - ltp) * r["qty"] if (is_open and ltp) else None
                    _rows.append({
                        "status": "OPEN" if is_open else "closed",
                        "symbol": r["symbol"], "qty": int(r["qty"]),
                        "entry time": str(r["entry_time"])[11:19], "entry": round(r["entry_price"], 2),
                        "stop": _pos.get("sl_level") if is_open else None,
                        "last / exit": round(ltp, 2) if is_open and ltp else (round(r["exit_price"], 2) if not is_open else None),
                        "exit time": "" if is_open else str(r["exit_time"])[11:19],
                        "exit reason": "" if is_open else str(r["exit_reason"]),
                        "P&L ₹ (open = unrealised, gross)": round(live if is_open else (r["net_pnl"] if _pd.notna(r["net_pnl"]) else r["pnl"]), 0) if (not is_open or live is not None) else None,
                    })
                st.dataframe(_pd.DataFrame(_rows), hide_index=True, use_container_width=True)
    df = _pd.DataFrame()
    try:
        con = _sq.connect(f"file:{CRK_LOGS / 'paper_trades.db'}?mode=ro", uri=True, timeout=5)
        df = _pd.read_sql_query("SELECT * FROM paper_trades WHERE bot LIKE 'banknifty_bb%' ORDER BY entry_time", con)
        con.close()
    except Exception as e:
        st.warning(f"paper_trades.db unavailable: {e}")
    if not df.empty:
        df["side_ot"] = df["symbol"].str.extract(r"(CE|PE)$")
        df["exit type"] = df["exit_reason"].astype(str).str.extract(r"^([A-Za-z_]+)")
        t0 = _pd.to_datetime(df["entry_time"], errors="coerce"); t1 = _pd.to_datetime(df["exit_time"], errors="coerce")
        df["hold_min"] = ((t1 - t0).dt.total_seconds() / 60).round(0)
        df["entry hour"] = t0.dt.hour
        if "net_pnl" not in df.columns:
            df["net_pnl"] = df["pnl"]
        df["gross_pnl"] = df["gross_pnl"].fillna(df["pnl"]) if "gross_pnl" in df.columns else df["pnl"]
        df["net_pnl"] = df["net_pnl"].fillna(df["pnl"])
        if "dte" in df.columns and df["dte"].notna().any():
            df["dte bucket"] = _pd.cut(_pd.to_numeric(df["dte"], errors="coerce"), [-1, 2, 5, 10, 100], labels=["0-2", "3-5", "6-10", "11+"])
    if tab_stats.open:
        with tab_stats:
            _journal_view(df, BOT, net="net_pnl", gross="gross_pnl", groups=[("exit type", "By exit type"), ("side_ot", "By CE/PE"),
                                                                    ("entry hour", "By entry hour"), ("bot", "By bot variant")]
                                  + ([("dte bucket", "By DTE at entry")] if "dte bucket" in df.columns else []),
                          log_cols=["date", "bot", "symbol", "qty", "entry_time", "entry_price", "exit_time", "exit_price",
                                    "exit_reason", "hold_min", "gross_pnl", "costs", "net_pnl", "bb_upper", "bb_mid", "sess_mean", "sl_level", "dte"],
                          net_note="Net = gross − modelled Fyers charges (no slippage: paper fills at signal price). "
                                   "Signal context (BB upper/mid, session mean, SL, DTE) is recorded for trades from 2026-10-14; older rows show blanks.")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(CRK_LOGS / "banknifty_bb.log", key="log_crk_bnf_bb")




def _btst_status(state: dict) -> str:
    """One plain sentence: what the BTST bot is doing now."""
    if not state:
        return ("**Not started.** The bot has never run, so nothing is waiting to trade. "
                "It starts with the next cs_fyers launcher start.")
    legs = state.get("legs") or []
    held = [l for l in legs if l.get("status") == "OPEN"]
    resting = [l for l in legs if l.get("status") == "RESTING"]
    name = lambda l: f"{l.get('side')} {l.get('strike')}"
    holding = ", ".join(f"{name(l)} bought at {l.get('entry_price') or 0:.2f}" for l in held)
    day, phase = state.get("date"), state.get("phase")
    if phase == "KILLED":
        return "**Stopped by the kill switch.** No new entries."
    if phase == "DONE_FOR_TODAY" or day != datetime.now().date().isoformat():
        if held:
            return f"**Holding overnight:** {holding}. Sells at 09:25 on the next trading day."
        marked = state.get("marked") or {}
        why = f" Skipped: {marked.get('reason')}." if marked.get("status") == "SKIPPED" else ""
        return f"**Not running.** Last ran {day}; nothing open.{why}"
    if resting:
        waits = ", ".join(f"{name(l)} to reach {l.get('trigger') or 0:.2f}" for l in resting)
        extra = f" Also holding {holding}." if held else ""
        return f"**Waiting to enter:** {waits}.{extra}"
    if held:
        return f"**In a trade:** {holding}."
    if not state.get("marked"):
        return "**Waiting for 09:20** to pick the strikes."
    return "**Nothing waiting and nothing open** today."


def render_nifty_btst_option_buying_panel(ltps: dict):
    """cs_fyers bot nifty_btst_option_buying (real-money code, PAPER until the flag is flipped)."""
    import pandas as _pd
    BOT = "nifty_btst_option_buying"
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    mode = str(state.get("mode") or "PAPER").upper()
    st.markdown(f"## 🤖 NIFTY BTST Option Buying ({'LIVE' if mode == 'LIVE' else 'paper'})")
    st.caption("NIFTY weekly · 09:20 buy stops at 1.5× the CE and PE priced nearest ₹62.5 · 50% stop · sell next trading "
               "day 09:25 · 1 lot per side · PAPER until PAPER_MODE_NIFTY_BTST_OPTION_BUYING=false is set in cs_fyers/.env")
    st.info(_btst_status(state))
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Mode", mode)
            c[1].metric("Phase", state.get("phase", "—"))
            c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[3].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            if age is not None and age > 300 and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.HALT").exists():
                st.error(f"HALT file present (logs/{BOT}.HALT) — no new entries until it is deleted.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no entries; own legs are sold.")
            marked = state.get("marked") or {}
            if marked.get("status") == "SKIPPED":
                st.info(f"No entry on {state.get('date')}: {marked.get('reason')}")
            elif marked:
                st.caption(" · ".join(f"{k} {marked[k]['strike']} marked {marked[k]['mark']:.2f}"
                                      for k in ("CE", "PE") if k in marked))
            st.markdown("**Legs**")
            legs = [{"date": l.get("date"), "side": l.get("side"), "strike": l.get("strike"),
                     "expiry": l.get("expiry"), "mode": "paper" if l.get("paper") else "LIVE",
                     "status": l.get("status"), "buy stop": l.get("trigger"), "entry": l.get("entry_price"),
                     "ltp": l.get("ltp"), "exit": l.get("exit_price"), "reason": l.get("exit_reason"),
                     "open P&L ₹": l.get("mtm") if l.get("status") == "OPEN" else None}
                    for l in state.get("legs") or []]
            if legs:
                st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
            else:
                st.caption("No legs.")
            days = _paper_db(BOT, "SELECT date, paper, status, entries, realized_net, open_mtm, daily_mtm, note "
                                  "FROM days ORDER BY date DESC LIMIT 10")
            if days:
                st.markdown("**Recent days**")
                st.dataframe(_pd.DataFrame(days), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Time | Rule |
|---|---|
| 09:15 | carried position: today's sell stop at 50% of its entry; already below it → sell at market |
| 09:20 | mark the CE and PE whose 09:19 close is closest to ₹62.5 (₹50–₹75), else skip the day |
| 09:20–15:29 | buy stop at 1.5 × the mark on each side, independent, one entry each |
| on a fill | sell stop at 50% of the fill price; no target, no re-entry |
| next trading day 09:25 | cancel the stop, sell at market |

Nearest weekly expiry strictly after today, 1 lot, NRML. `logs/nifty_btst_option_buying.KILL` cancels the buy stops
and sells the bot's own legs. Capital: keep about ₹1 lakh per lot (backtest drawdown ₹52,000).
""")
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE status='CLOSED' ORDER BY exit_ts")
            if not rows:
                st.info("No closed trades yet.")
            else:
                d = _pd.DataFrame(rows)
                pick = st.radio("Mode", ["Paper", "Live"], horizontal=True, key=f"{BOT}_mode",
                                index=1 if mode == "LIVE" else 0)
                d = d[d["paper"] == (1 if pick == "Paper" else 0)].copy()
                if d.empty:
                    st.info(f"No closed {pick.lower()} trades yet.")
                else:
                    eq = d.groupby("exit_day")["net_pnl"].sum().sort_index().cumsum()
                    k = st.columns(5)
                    k[0].metric("Closed trades", len(d))
                    k[1].metric("Net P&L ₹", f"{d['net_pnl'].sum():+,.0f}")
                    k[2].metric("Win rate", f"{(d['net_pnl'] > 0).mean():.0%}")
                    k[3].metric("Max drawdown ₹", f"{(eq - eq.cummax().clip(lower=0)).min():,.0f}")
                    m = d.dropna(subset=["ref_net"])
                    k[4].metric("Actual − model ₹", f"{(m['net_pnl'] - m['ref_net']).sum():+,.0f}" if len(m) else "—",
                                help="Net P&L minus what the backtest's fill rules give for the same trades")
                    st.markdown("**Cumulative net ₹ by exit day**")
                    st.line_chart(eq)
                    d["weekday"] = _pd.to_datetime(d["date"]).dt.day_name()
                    for title, col in (("By exit reason", "exit_reason"), ("By side", "side"),
                                       ("By days to expiry", "dte"), ("By entry weekday", "weekday")):
                        st.markdown(f"**{title}**")
                        st.dataframe(d.groupby(col)["net_pnl"].agg(["size", "sum", "mean"]).round(0).reset_index(),
                                     hide_index=True, width="stretch")
                    st.markdown("**Trades**")
                    st.dataframe(d.sort_values("exit_ts", ascending=False), hide_index=True, width="stretch")
                    st.download_button("CSV", d.to_csv(index=False), f"{BOT}_trades.csv", "text/csv", key=f"{BOT}_csv")
    if tab_research.open:
        with tab_research:
            path = Path.home() / "Developer" / "research" / "studies" / BOT / "results_summary.md"
            if path.exists():
                st.markdown(path.read_text(encoding="utf-8"))
            else:
                st.warning(f"Research file not found: {path}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_banknifty_btst_breakout_panel(ltps: dict):
    """cs_fyers bot banknifty_btst_breakout (real-money code, PAPER until the flag is flipped)."""
    import pandas as _pd
    BOT = "banknifty_btst_breakout"
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    mode = str(state.get("mode") or "PAPER").upper()
    st.markdown(f"## 🤖 BANKNIFTY BTST Breakout ({'LIVE' if mode == 'LIVE' else 'paper'})")
    st.caption("BANKNIFTY monthly · 09:20 buy stops at 1.25× the CE and PE priced nearest 0.318× the ATM straddle · 50% stop · sell next trading "
               "day 09:25 · 1 lot per side · PAPER until PAPER_MODE_BANKNIFTY_BTST_BREAKOUT=false is set in cs_fyers/.env")
    st.info(_btst_status(state))
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Mode", mode)
            c[1].metric("Phase", state.get("phase", "—"))
            c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[3].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            if age is not None and age > 300 and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.HALT").exists():
                st.error(f"HALT file present (logs/{BOT}.HALT) — no new entries until it is deleted.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no entries; own legs are sold.")
            marked = state.get("marked") or {}
            if marked.get("status") == "SKIPPED":
                st.info(f"No entry on {state.get('date')}: {marked.get('reason')}")
            elif marked:
                st.caption(" · ".join(f"{k} {marked[k]['strike']} marked {marked[k]['mark']:.2f}"
                                      for k in ("CE", "PE") if k in marked))
            st.markdown("**Legs**")
            legs = [{"date": l.get("date"), "side": l.get("side"), "strike": l.get("strike"),
                     "expiry": l.get("expiry"), "mode": "paper" if l.get("paper") else "LIVE",
                     "status": l.get("status"), "buy stop": l.get("trigger"), "entry": l.get("entry_price"),
                     "ltp": l.get("ltp"), "exit": l.get("exit_price"), "reason": l.get("exit_reason"),
                     "open P&L ₹": l.get("mtm") if l.get("status") == "OPEN" else None}
                    for l in state.get("legs") or []]
            if legs:
                st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
            else:
                st.caption("No legs.")
            days = _paper_db(BOT, "SELECT date, paper, status, entries, realized_net, open_mtm, daily_mtm, note "
                                  "FROM days ORDER BY date DESC LIMIT 10")
            if days:
                st.markdown("**Recent days**")
                st.dataframe(_pd.DataFrame(days), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Time | Rule |
|---|---|
| 09:15 | carried position: today's sell stop at 50% of its entry; already below it → sell at market |
| 09:20 | S = ATM CE + PE at 09:19; mark the CE and PE closest to 0.318 × S (within 0.8×–1.2× of that), else skip the day |
| 09:20–15:29 | buy stop at 1.25 × the mark on each side, independent, one entry each |
| on a fill | sell stop at 50% of the fill price; no target, no re-entry |
| next trading day 09:25 | cancel the stop, sell at market |

Nearest monthly expiry strictly after today, 1 lot, NRML. `logs/banknifty_btst_breakout.KILL` cancels the buy stops
and sells the bot's own legs. Capital: ₹2 lakh per lot (backtest drawdown ₹1.34 lakh). Review after 3 months, or if paper drawdown passes ₹80,000.
""")
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE status='CLOSED' ORDER BY exit_ts")
            if not rows:
                st.info("No closed trades yet.")
            else:
                d = _pd.DataFrame(rows)
                pick = st.radio("Mode", ["Paper", "Live"], horizontal=True, key=f"{BOT}_mode",
                                index=1 if mode == "LIVE" else 0)
                d = d[d["paper"] == (1 if pick == "Paper" else 0)].copy()
                if d.empty:
                    st.info(f"No closed {pick.lower()} trades yet.")
                else:
                    eq = d.groupby("exit_day")["net_pnl"].sum().sort_index().cumsum()
                    k = st.columns(5)
                    k[0].metric("Closed trades", len(d))
                    k[1].metric("Net P&L ₹", f"{d['net_pnl'].sum():+,.0f}")
                    k[2].metric("Win rate", f"{(d['net_pnl'] > 0).mean():.0%}")
                    k[3].metric("Max drawdown ₹", f"{(eq - eq.cummax().clip(lower=0)).min():,.0f}")
                    m = d.dropna(subset=["ref_net"])
                    k[4].metric("Actual − model ₹", f"{(m['net_pnl'] - m['ref_net']).sum():+,.0f}" if len(m) else "—",
                                help="Net P&L minus what the backtest's fill rules give for the same trades")
                    st.markdown("**Cumulative net ₹ by exit day**")
                    st.line_chart(eq)
                    d["weekday"] = _pd.to_datetime(d["date"]).dt.day_name()
                    for title, col in (("By exit reason", "exit_reason"), ("By side", "side"),
                                       ("By days to expiry", "dte"), ("By entry weekday", "weekday")):
                        st.markdown(f"**{title}**")
                        st.dataframe(d.groupby(col)["net_pnl"].agg(["size", "sum", "mean"]).round(0).reset_index(),
                                     hide_index=True, width="stretch")
                    st.markdown("**Trades**")
                    st.dataframe(d.sort_values("exit_ts", ascending=False), hide_index=True, width="stretch")
                    st.download_button("CSV", d.to_csv(index=False), f"{BOT}_trades.csv", "text/csv", key=f"{BOT}_csv")
    if tab_research.open:
        with tab_research:
            path = Path.home() / "Developer" / "research" / "studies" / "pattern_discovery_scan" / "results_summary_breakout.md"
            if path.exists():
                st.markdown(path.read_text(encoding="utf-8"))
            else:
                st.warning(f"Research file not found: {path}")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_second_swing_sell_panel(ltps: dict):
    """cs_fyers paper: sell the NIFTY ATM option on the second lower high / higher low; forward test of a study."""
    import pandas as _pd
    BOT = "second_swing_sell_paper"
    STUDY = Path("/Users/ramakrishna/Developer/research/studies/price_action_lh_hl")
    st.markdown("## 🤖 Second Swing Sell (paper)")
    st.caption("NIFTY 1-minute · second lower high sells the ATM CE, second higher low sells the ATM PE · stop at the "
               "first swing · target 9R · square off 15:15 · 10 lots · PAPER ONLY · judged 1 Jan to 26 Feb 2027")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    gate = state.get("gate") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")

    def _rows(sql: str, params: tuple = ()) -> "_pd.DataFrame":
        return _pd.DataFrame(_paper_db(BOT, sql, params))

    if tab_today.open:
        with tab_today:
            today = datetime.now().date().isoformat()
            current = state.get("date") == today
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?") if current else "idle")
            c[1].metric("Last run", state.get("date", "—"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            c[3].metric("Test", gate.get("verdict", "not started"))
            if age is not None and age > 300 and current and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no new entries; the open position is bought back.")
            m = st.columns(4)
            m[0].metric("Signals today", state.get("signals_today", 0) if current else 0)
            m[1].metric("Trades today", state.get("trades_today", 0) if current else 0)
            m[2].metric("Open MTM ₹ (gross)", _fmt_pnl(state.get("open_mtm_rs") if current else 0))
            m[3].metric("Realised net ₹", _fmt_pnl(state.get("realised_rs") if current else 0))
            trades = _rows("SELECT entry_ts, direction, symbol, qty, entry_price, stop_spot, target_spot, status, "
                           "exit_ts, exit_reason, exit_price, net_pnl FROM trades WHERE date=? ORDER BY entry_ts",
                           (today,))
            if trades.empty:
                st.caption("No trades today.")
            else:
                st.markdown("**Today's trades**")
                st.dataframe(trades, hide_index=True, width="stretch")
            sig = _rows("SELECT signal_ts, direction, spot, stop_spot, risk_pts, action FROM signals WHERE date=? "
                        "ORDER BY signal_ts", (today,))
            if not sig.empty:
                st.markdown("**Today's signals, taken or not**")
                st.dataframe(sig, hide_index=True, width="stretch")
            ev = _rows("SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if not ev.empty:
                st.markdown("**Recent events**")
                st.dataframe(ev, hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule |
|---|---|
| Swing | 1-minute candle whose high (low) is beyond the 3 before and 3 after it; known 3 candles later; reset daily |
| Short setup | a top (higher swing high or day high), then a lower swing high, then a lower one again |
| Long setup | the mirror on swing lows |
| Entry | at the close of the confirming candle: short sells the ATM CE, long sells the ATM PE, at the bid |
| Option | NIFTY nearest weekly expiry, 10 lots |
| Stop | NIFTY touches the first lower high / higher low |
| Target | 9 x the distance from entry to the stop |
| Time | last entry 15:00, square off 15:15, one position at a time |

Stop and target are read from completed 1-minute candles, then the option is bought back at the ask.
`logs/second_swing_sell_paper.KILL` blocks entries and buys back the open position. These are naked short options.
""")
    if tab_stats.open:
        with tab_stats:
            d = _rows("SELECT * FROM trades WHERE status='CLOSED'")
            st.markdown("**Pass conditions, on trades from 1 Jan to 26 Feb 2027**")
            if gate.get("checks"):
                st.dataframe(_pd.DataFrame([{"Condition": x["name"], "Value": x["value"],
                                             "Met": "—" if x["ok"] is None else "✅" if x["ok"] else "❌"}
                                            for x in gate["checks"]]), hide_index=True, width="stretch")
                st.caption(f"Verdict {gate.get('verdict')} · {gate.get('trades', 0)} trades · capital "
                           f"₹{gate.get('capital_rs', 0):,.0f} (₹20L assumed margin + 1.5 x largest fall) · largest "
                           f"fall ₹{gate.get('max_drawdown_rs', 0):,.0f} = {gate.get('max_drawdown_pct_capital', 0)}% "
                           f"of capital, {gate.get('max_drawdown_pct_peak', 0)}% of peak · below start "
                           f"{gate.get('days_below_start', 0)} days, most ₹{gate.get('most_below_start_rs', 0):,.0f}")
            else:
                st.caption("Not evaluated yet.")
            if d.empty:
                st.info("No closed trades yet.")
            else:
                from live_trading.shared.hurdle import hurdle_line
                capital = max(gate.get("capital_rs") or 0, 2_859_012)  # the backtest's standard capital
                st.caption(hurdle_line(float(d["net_pnl"].sum()), capital, str(d["date"].min()), date.today())
                           + f" Capital assumed: ₹{capital:,.0f}. Includes any days before 1 Jan.")
                d["hour"] = d["entry_ts"].str[11:13] + ":00"
                d["stop_distance"] = _pd.cut(d["risk_pts"].astype(float), [0, 10, 20, 40, 1e9],
                                             labels=["<10", "10-20", "20-40", ">40"]).astype(str)
                _journal_view(d, BOT, net="net_pnl", gross="gross_pnl",
                              groups=[("direction", "Long / short"), ("exit_reason", "By exit reason"),
                                      ("stop_distance", "By stop distance (NIFTY points)"), ("hour", "By entry hour"),
                                      ("dte", "By days to expiry"), ("regime", "By VIX")],
                              log_cols=["date", "direction", "symbol", "strike", "ot", "expiry", "lots", "qty",
                                        "signal_ts", "entry_ts", "entry_price", "signal_price", "exit_ts",
                                        "exit_price", "exit_reason", "gross_pnl", "costs", "net_pnl", "spot_entry",
                                        "stop_spot", "target_spot", "risk_pts", "top", "l1", "l2", "dte", "vix",
                                        "regime", "mae_rs", "mfe_rs", "ref_net_rs"])
                both = d.dropna(subset=["ref_net_rs"])
                if not both.empty:
                    st.caption(f"Fill check on {len(both)} trades: paper (bid/ask) ₹{both['net_pnl'].sum():,.0f} · "
                               f"backtest fill model ₹{both['ref_net_rs'].sum():,.0f}")
            days = _rows("SELECT * FROM days ORDER BY date DESC")
            if not days.empty:
                st.markdown("**Days**")
                st.dataframe(days, hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab(str(STUDY / "results_summary.md"))
            st.markdown("---")
            render_research_findings_tab(str(STUDY / "FORWARD.md"))
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_smc_sweep_sell_panel(ltps: dict):
    """cs_fyers paper: NIFTY 5s sweep -> CHoCH -> 50% retrace, sold ATM option; forward run of a study's mode B."""
    import pandas as _pd
    BOT = "smc_sweep_sell_paper"
    st.markdown("## 🤖 SMC Sweep Sell (paper)")
    st.caption("NIFTY 5-second · liquidity sweep, reclaim, change of character, 50% retrace limit · bullish sells "
               "the ATM PE, bearish the ATM CE · stop and 2R target on NIFTY · out 15:14 · 10 lots · PAPER ONLY · "
               "first session 4 Jan 2027 · execution review 26 Feb 2027")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")

    def _rows(sql: str, params: tuple = ()) -> "_pd.DataFrame":
        return _pd.DataFrame(_paper_db(BOT, sql, params))

    if tab_today.open:
        with tab_today:
            today = datetime.now().date().isoformat()
            current = state.get("date") == today
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?") if current else "idle")
            c[1].metric("Last run", state.get("date", "—"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            c[3].metric("5s bars", state.get("bars_seen", 0) if current else 0)
            if age is not None and age > 300 and current and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no new entries; open positions are bought back.")
            m = st.columns(4)
            m[0].metric("Signals today", state.get("signals_today", 0) if current else 0)
            m[1].metric("Trades today", state.get("trades_today", 0) if current else 0)
            m[2].metric("Open MTM ₹ (gross)", _fmt_pnl(state.get("open_mtm_rs") if current else 0))
            m[3].metric("Realised net ₹", _fmt_pnl(state.get("realised_rs") if current else 0))
            trades = _rows("SELECT entry_ts, direction, pool, symbol, qty, entry_price, stop_spot, target_spot, "
                           "status, exit_ts, exit_reason, exit_price, net_pnl FROM trades WHERE date=? "
                           "ORDER BY entry_ts", (today,))
            if trades.empty:
                st.caption("No trades today.")
            else:
                st.markdown("**Today's trades**")
                st.dataframe(trades, hide_index=True, width="stretch")
            sig = _rows("SELECT signal_ts, direction, pool, entry_spot, stop_spot, risk_pts, action, why, spot_r "
                        "FROM signals WHERE date=? ORDER BY signal_ts", (today,))
            if not sig.empty:
                st.markdown("**Today's signals, taken or not**")
                st.dataframe(sig, hide_index=True, width="stretch")
            if current and state.get("pools"):
                st.markdown("**Unswept liquidity pools**")
                st.dataframe(_pd.DataFrame(state["pools"]), hide_index=True, width="stretch")
            ev = _rows("SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if not ev.empty:
                st.markdown("**Recent events**")
                st.dataframe(ev, hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule (frozen: study mode B) |
|---|---|
| Pools | opening range, previous-day high / low, equal highs / lows on 12-bar and 60-bar pivots; both sides |
| Sweep and reclaim | NIFTY trades beyond a pool, then closes back inside it |
| CHoCH | a 5-second close beyond the last opposite pivot |
| Entry | limit at the 50% retrace of the move from the sweep extreme |
| Option | sell the ATM PE (bullish) or ATM CE (bearish), nearest weekly expiry, 10 lots of 65, at the bid |
| Stop / target | on NIFTY: the sweep extreme, and 2 times that risk (R between 6 and 40 points) |
| Time | square off 15:14 · one open trade per direction |
| Skipped option leg | spread over 8%, quote older than 10 s, or the signal seen late |

Exits are bought back at the ask. `logs/smc_sweep_sell_paper.KILL` blocks entries and buys back open
positions. These are naked short options. The study has not shown an edge.
""")
    if tab_stats.open:
        with tab_stats:
            st.info("The 26 Feb 2027 review judges execution only: signal match with the study, fill realism, "
                    "slippage and costs. The edge verdict is the study's, at 110 sessions (about end April 2027). "
                    "February results do not change the rules.")
            d = _rows("SELECT * FROM trades WHERE status='CLOSED'")
            if d.empty:
                st.info("No closed trades yet.")
            else:
                from live_trading.shared.hurdle import hurdle_line
                capital = 4_000_000  # one CE and one PE short of 10 lots can be open together
                st.caption(hurdle_line(float(d["net_pnl"].sum()), capital, str(d["date"].min()), date.today())
                           + f" Capital assumed: ₹{capital:,.0f}.")
                k = st.columns(3)
                k[0].metric("Slippage ₹ (total)", _fmt_pnl(d["slippage_rs"].astype(float).sum()))
                k[1].metric("Mean spot R", f"{d['spot_r'].astype(float).mean():+.3f}")
                k[2].metric("Costs ₹", f"{d['costs'].astype(float).sum():,.0f}")
                d["hour"] = d["entry_ts"].str[11:13] + ":00"
                d["risk_band"] = _pd.cut(d["risk_pts"].astype(float), [0, 10, 20, 30, 1e9],
                                         labels=["6-10", "10-20", "20-30", "30-40"]).astype(str)
                _journal_view(d, BOT, net="net_pnl", gross="gross_pnl",
                              groups=[("direction", "Long / short"), ("pool", "By pool"),
                                      ("exit_reason", "By exit reason"), ("risk_band", "By R (NIFTY points)"),
                                      ("hour", "By entry hour"), ("dte", "By days to expiry"), ("regime", "By VIX")],
                              log_cols=["date", "direction", "pool", "symbol", "strike", "ot", "expiry", "lots", "qty",
                                        "signal_ts", "entry_ts", "signal_price", "entry_price", "exit_ts",
                                        "exit_signal_price", "exit_price", "exit_reason", "slippage_rs", "gross_pnl",
                                        "costs", "net_pnl", "spot_r", "risk_pts", "stop_spot", "target_spot",
                                        "level_price", "extreme_price", "dte", "vix", "regime", "mae_rs", "mfe_rs"])
            days = _rows("SELECT * FROM days ORDER BY date DESC")
            if not days.empty:
                st.markdown("**Days** (bars_ws from live ticks, bars_hist filled from history)")
                st.dataframe(days, hide_index=True, width="stretch")
            skipped = _rows("SELECT signal_ts, direction, pool, risk_pts, action, why, spot_r FROM signals "
                            "WHERE action NOT LIKE 'sold%' ORDER BY signal_ts DESC")
            if not skipped.empty:
                st.markdown("**Signals not traded**")
                st.dataframe(skipped, hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("smc_5s_structure_study/FINDINGS_stage2.md")
            st.markdown("---")
            render_research_findings_tab("smc_5s_structure_study/FORWARD_STATUS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_open_estimate_sell_panel(ltps: dict):
    """cs_fyers paper: sell the ATM legs that open at or above the Open Estimate; 40-session pre-registered test."""
    import pandas as _pd
    BOT = "open_estimate_sell_paper"
    STUDY = Path("/Users/ramakrishna/Developer/research/studies/open_estimate_sell_rich")
    CAPITAL = 1_000_000
    st.markdown("## 🤖 Open Estimate Sell (paper)")
    st.caption("NIFTY / BANKNIFTY / SENSEX ATM CE + PE · at 09:15:01 sells each leg whose bid is at or above its Open "
               "Estimate · 1 lot · total margin capped at ₹10L · bought back 15:15 · no stop · PAPER ONLY · "
               "40 sessions from 2026-12-31 (review about 2027-02-25)")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    gate = state.get("gate") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")

    def _rows(sql: str, params: tuple = ()) -> "_pd.DataFrame":
        return _pd.DataFrame(_paper_db(BOT, sql, params))

    if tab_today.open:
        with tab_today:
            today = datetime.now().date().isoformat()
            current = state.get("date") == today
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?") if current else "idle")
            c[1].metric("Last run", state.get("date", "—"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            c[3].metric("Sessions", f"{gate.get('sessions', 0)} / {gate.get('target', 40)}")
            st.progress(min(gate.get("sessions", 0) / 40, 1.0), text=f"Test verdict: {gate.get('verdict', 'not started')}")
            if age is not None and age > 300 and current and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no new entries; open legs are bought back.")
            day = (state.get("day") or {}) if current else {}
            if day.get("status") in ("SKIPPED", "MISSED"):
                st.info(f"{day['status'].title()}: {day.get('reason')}")
            legs = (state.get("legs") or []) if current else []
            if legs:
                sold = [x for x in legs if x["table"] == "trades"]
                m = st.columns(5)
                m[0].metric("Legs sold", f"{len(sold)} of {len(legs)}")
                m[1].metric("Premium sold ₹", f"{day.get('premium_sold_rs') or 0:,.0f}")
                m[2].metric("Margin ₹", f"{day['margin_rs']:,.0f}" if day.get("margin_rs") else "—",
                            help=f"Fyers basket margin of the sold legs; cap ₹{CAPITAL:,.0f}")
                m[3].metric("Open MTM ₹ (gross)", _fmt_pnl(state.get("open_mtm_rs")))
                m[4].metric("Realised net ₹", _fmt_pnl(state.get("realised_rs")))
                view = _pd.DataFrame([{
                    "Index": x["inst"], "Strike": int(x["strike"]), "Type": x["ot"], "Expiry": x["expiry"],
                    "Estimate": x["estimate"], "Bid at 09:15": x["entry_bid"], "Bid vs est %": x["edge_pct"],
                    "Action": "SOLD" if x["table"] == "trades" else
                              ("skipped: capital" if x["why"] == "CAPITAL" else "not sold (below estimate)"),
                    "Qty": int(x["qty"]), "Last ask": x.get("last_ask"), "Exit": x.get("exit_price"),
                    "Exit reason": x.get("exit_reason"),
                    "P&L ₹": x.get("net_pnl") if x.get("exit_price") else
                             round((x["entry_price"] - (x.get("last_ask") or x["entry_price"])) * x["qty"], 2),
                } for x in legs])
                st.markdown("**Sold legs** (open P&L is gross, closed P&L is after costs)")
                st.dataframe(view[view["Action"] == "SOLD"], hide_index=True, width="stretch")
                st.markdown("**Not sold** (control group, P&L is what selling them would have made)")
                st.dataframe(view[view["Action"] != "SOLD"], hide_index=True, width="stretch")
            else:
                st.caption("No legs judged today. Entry is at 09:15:01 on trading days.")
            ev = _rows("SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if not ev.empty:
                st.markdown("**Recent events**")
                st.dataframe(ev, hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Idea.** The Open Estimate says what each at-the-money option should be worth at the open. When the market's opening bid
is at or above that value the leg looks expensive: sell it and buy it back before the close.

| Step | Rule |
|---|---|
| Estimate | `preopen_rfwd` case, central cell (estimated open spot, no IV shift) |
| Legs | NIFTY weekly, BANKNIFTY monthly, SENSEX weekly: ATM CE and PE at the estimate's strike (6 legs) |
| Judge | once per leg on the first valid bid/ask from 09:15:01; a leg with no quote by 09:15:59 is left out |
| Sell | if bid ≥ estimate (rounded to 0.05): sell 1 lot at the bid. No resting orders, no late entry |
| Capital | basket margin of the sold legs ≤ ₹10,00,000; otherwise the smallest bid/estimate leg is dropped |
| Exit | 15:15 at the ask. No stop, no target |
| Test | first 40 sessions from 2026-12-31 (a day with no qualifying leg counts) |

**Pass needs all four**, on the sold legs after costs: net profit · profit without the best 3 days · profit with 1% of premium
worse on entry and exit · net as % of premium sold better than selling all six legs.

`logs/open_estimate_sell_paper.KILL` blocks entry and buys back open legs. These are naked short options with no stop.
""")
    if tab_stats.open:
        with tab_stats:
            sold = _rows("SELECT * FROM trades WHERE status='CLOSED'")
            unsold = _rows("SELECT * FROM shadow WHERE status='CLOSED'")
            st.markdown("**Pre-registered pass conditions**")
            if gate.get("checks"):
                st.dataframe(_pd.DataFrame([{"Condition": x["name"], "Value": x["value"],
                                             "Met": "—" if x["ok"] is None else "✅" if x["ok"] else "❌"}
                                            for x in gate["checks"]]), hide_index=True, width="stretch")
                st.caption(f"Session {gate.get('sessions', 0)} of {gate.get('target', 40)} · verdict "
                           f"{gate.get('verdict')} · max drawdown {_fmt_pnl(gate.get('max_drawdown_rs'))} · "
                           f"worst day {_fmt_pnl(gate.get('worst_day_rs'))}. Conditions are judged only at session 40.")
            else:
                st.caption("Not evaluated yet.")
            if sold.empty:
                st.info("No closed trades yet.")
            else:
                from live_trading.shared.hurdle import hurdle_line
                st.caption(hurdle_line(float(sold["net_pnl"].sum()), CAPITAL, str(sold["date"].min()), date.today())
                           + " Capital assumed: ₹10L (the cap).")
                d = sold.copy()
                d["edge_bucket"] = _pd.cut(d["edge_pct"], [-1, 2, 5, 10, 20, 1e9],
                                           labels=["0-2%", "2-5%", "5-10%", "10-20%", ">20%"]).astype(str)
                d["gap_bucket"] = _pd.cut(d["gap_pct"].astype(float), [-1e9, -0.3, -0.1, 0.1, 0.3, 1e9],
                                          labels=["< -0.3%", "-0.3 to -0.1", "±0.1%", "0.1 to 0.3", "> 0.3%"]).astype(str)
                d["vix_bucket"] = _pd.cut(d["vix"].astype(float), [0, 13, 16, 20, 100],
                                          labels=["<13", "13-16", "16-20", ">20"]).astype(str)
                _journal_view(d, BOT, net="net_pnl", gross="gross_pnl",
                              groups=[("inst", "By index"), ("ot", "CE / PE"), ("edge_bucket", "Bid above estimate by"),
                                      ("gap_bucket", "Spot vs estimated open"), ("dte", "By days to expiry"),
                                      ("vix_bucket", "By VIX"), ("exit_reason", "By exit reason")],
                              log_cols=["date", "inst", "symbol", "strike", "ot", "expiry", "side", "lots", "qty",
                                        "entry_ts", "entry_price", "signal_price", "estimate", "edge_pct", "exit_ts",
                                        "exit_price", "exit_reason", "gross_pnl", "costs", "net_pnl", "dte", "vix",
                                        "spot_entry", "est_spot", "mae_rs", "mfe_rs"])
                st.markdown("**Would an earlier exit have been better?** (net ₹, using each trade's 15:15 costs)")
                st.dataframe(_pd.DataFrame(
                    [{"Exit": f"{m[:2]}:{m[2:]}", "Legs": int(d[f"px_{m}"].notna().sum()),
                      "Net ₹": round((((d["entry_price"] - d[f"px_{m}"].astype(float)) * d["qty"]) - d["costs"]).sum())}
                     for m in ("0920", "0930", "1000", "1030")]
                    + [{"Exit": "15:15 (actual)", "Legs": len(d), "Net ₹": round(d["net_pnl"].sum())}]),
                    hide_index=True, width="stretch")
            if not sold.empty or not unsold.empty:
                st.markdown("**Sold legs against the legs left alone**")
                groups = [("sold", sold), ("not sold", unsold)]
                st.dataframe(_pd.DataFrame([{
                    "Group": name, "Legs": len(x), "Net ₹": round(x["net_pnl"].sum()),
                    "Net % of premium": round(100 * x["net_pnl"].sum() / (x["entry_price"] * x["qty"]).sum(), 2),
                } for name, x in groups if not x.empty]), hide_index=True, width="stretch")
            days = _rows("SELECT * FROM days ORDER BY date DESC")
            if not days.empty:
                st.markdown("**Days**")
                st.dataframe(days, hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab(str(STUDY / "FINDINGS.md"))
            st.markdown("---")
            render_research_findings_tab(str(STUDY / "PREREG.md"))
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_time_value_sell_panel(ltps: dict):
    """cs_fyers paper: sell time value across NIFTY ATM ±5 strikes."""
    import pandas as _pd
    BOT = "time_value_sell_paper"
    st.markdown("## 🤖 Time-Value Seller (paper)")
    st.caption("NIFTY ATM ±5 strikes · sells the time-value basket at 09:20 (and 13:00 on expiry day) · 1 lot per leg · "
               "PAPER ONLY · first run 2026-10-07 · review ~2026-10-20")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(3)
            c[0].metric("Phase", state.get("phase", "?"))
            c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            if age is not None and age > 300 and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            today = datetime.now().date().isoformat()
            b = _paper_db(BOT, "SELECT * FROM baskets WHERE date=? ORDER BY cohort", (today,))
            st.markdown("**Today's baskets**")
            if b:
                st.dataframe(_pd.DataFrame(b)[["cohort", "status", "reason", "expiry", "entry_ts", "spot", "atm", "n_sold",
                                               "tv_collected_rs", "net_delta", "exp_move"]],
                             hide_index=True, width="stretch")
                legs = _paper_db(BOT, "SELECT cohort, sym, strike, ot, bid_entry, tv_entry, tv_exit, exit_kind, net_rs, status "
                                      "FROM legs WHERE date=? ORDER BY cohort, strike, ot", (today,))
                if legs:
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
            else:
                st.caption("No basket yet today.")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Idea.** An option's price above its intrinsic value is time value, which decays to zero by expiry. The bot sells the
time value across the NIFTY strikes around the money and buys each leg back once most of it has decayed.

| Step | Rule |
|---|---|
| Cohorts | 09:20 every day, plus 13:00 on expiry day; a cohort seen more than 300 s late is skipped |
| Strikes | ATM ± 5 strikes (step 50), CE and PE, nearest expiry, up to 22 legs, 1 lot each |
| Time value | tv = bid − intrinsic, with intrinsic measured from the forward implied by ATM put-call parity |
| Sell filter | sell a leg only if tv ≥ max(2 pts, 3 × its round-trip cost) |
| Leg take-profit | buy back when ≥ 80% of that leg's time value has decayed |
| Basket stop | basket MTM ≤ −1.0 × time value collected → close every open leg |
| Time exit | 15:15 |

Sold at the bid, bought back at the ask. An edge check against 5-day realised volatility is logged but does not gate entries.
`logs/time_value_sell_paper.KILL` blocks new baskets.
""")
    if tab_stats.open:
        with tab_stats:
            closed = _paper_db(BOT, "SELECT l.* FROM legs l JOIN baskets b ON b.date = l.date AND b.cohort = l.cohort "
                                    "WHERE b.status = 'CLOSED' AND l.net_rs IS NOT NULL")
            if not closed:
                st.info("No closed legs yet.")
            else:
                d = _pd.DataFrame(closed)
                bas = d.groupby(["date", "cohort"]).agg(legs=("net_rs", "size"), tv_sold=("tv_entry", "sum"),
                                                        net=("net_rs", "sum")).reset_index()
                k = st.columns(4)
                k[0].metric("Closed baskets", len(bas))
                k[1].metric("Net P&L ₹", f"{d['net_rs'].sum():+,.0f}")
                k[2].metric("Winning baskets", f"{(bas['net'] > 0).mean():.0%}")
                k[3].metric("Closed legs", len(d))
                st.markdown("**By basket**")
                st.dataframe(bas.sort_values(["date", "cohort"], ascending=False), hide_index=True, width="stretch")
                d["moneyness_bucket"] = d["moneyness"].round(0) if "moneyness" in d else None
                st.markdown("**By option type and exit kind**")
                st.dataframe(d.groupby(["ot", "exit_kind"]).agg(legs=("net_rs", "size"), net=("net_rs", "sum"),
                                                               mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**By strike offset from ATM (steps; + = above ATM)**")
                st.dataframe(d.groupby(["moneyness_bucket", "ot"]).agg(legs=("net_rs", "size"), net=("net_rs", "sum"),
                                                                      mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**Cumulative net ₹ by day**")
                st.line_chart(d.groupby("date")["net_rs"].sum().sort_index().cumsum())
    if tab_research.open:
        with tab_research:
            st.info("No research study behind this bot. It is your idea from 2026-10-06, run as a paper test from "
                    "2026-10-07 with a review planned around 2026-10-20. The Journal & stats tab is the evidence so far.")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_nifty_expiry_hourly_straddle_panel(ltps: dict):
    """cs_fyers: NIFTY expiry-day hourly ATM straddle seller (real-money code, PAPER until the flag is flipped)."""
    import json as _json
    import pandas as _pd
    BOT = "nifty_expiry_hourly_straddle_live"
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    mode = str(state.get("mode") or "PAPER").upper()
    st.markdown(f"## 🤖 NIFTY Expiry Hourly Straddle ({'LIVE' if mode == 'LIVE' else 'paper'})")
    st.caption("NIFTY expiry days only · SELL ATM CE + PE every hour 09:30–14:30 (up to 6 straddles) · 4 lots per leg · "
               "skip the day if India VIX < 13 at 09:30 · portfolio stop −₹30,000 per lot (−₹1,20,000 at 4 lots) · exit 15:15 · "
               "PAPER until PAPER_MODE_NIFTY_EXPIRY_HOURLY_STRADDLE=false is set in cs_fyers/.env")
    today = datetime.now().date().isoformat()
    state_today = (state.get("trade_date") == today)
    (tab_over, tab_flow, tab_state, tab_research, tab_perf, tab_stats, tab_logs) = st.tabs(
        ["📊 Overview", "🗺️ Strategy Flowchart", "🧭 Live Decision State", "📖 Research Findings",
         "📈 Performance", "📒 Journal & stats", "📜 Logs"], on_change="rerun")

    def _closed_legs() -> "_pd.DataFrame":
        rows = _paper_db(BOT, "SELECT * FROM trades WHERE closed=1 AND entry_price IS NOT NULL ORDER BY date, slot, leg")
        return _pd.DataFrame(rows)

    # ── Overview ─────────────────────────────────────────────────────────────
    if tab_over.open:
        with tab_over:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(5)
            c[0].metric("Mode", mode)
            c[1].metric("Phase", state.get("phase", "?") if state_today else "no state today")
            c[2].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[3].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            c[4].metric("Lots / leg", state.get("n_lots", "—"))
            if age is not None and age > 300 and state_today and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")
            if (SPIKE_FADE_LOGS / f"{BOT}.HALT").exists():
                st.error(f"HALT file present (logs/{BOT}.HALT) — the bot refuses to trade until it is removed.")
            if (SPIKE_FADE_LOGS / f"{BOT}.KILL").exists():
                st.warning(f"KILL file present (logs/{BOT}.KILL) — no new entries; open legs are bought back.")
            if not state_today:
                st.info("The bot has not written state today. It trades only on NIFTY expiry days and exits quietly on others.")
            else:
                if state.get("phase") == "SKIPPED":
                    st.info(f"Day skipped: {state.get('skip_reason') or 'see events'}")
                stop_level = state.get("stop_level")
                m = st.columns(5)
                m[0].metric("Day P&L ₹ (gross, MTM)", _fmt_pnl(state.get("day_pnl")) if state.get("day_pnl") is not None else "—")
                m[1].metric("Portfolio stop ₹", f"{stop_level:,.0f}" if stop_level is not None else "—")
                m[2].metric("Min / max day P&L ₹",
                            f"{(state.get('min_day_pnl') or 0):+,.0f} / {(state.get('max_day_pnl') or 0):+,.0f}")
                m[3].metric("VIX at 09:30", f"{state['vix_0930']:.2f}" if state.get("vix_0930") is not None else "—")
                m[4].metric("Stop hit", f"yes {str(state.get('stop_at') or '')[11:19]}" if state.get("stopped") else "no")
                legs = []
                for key, s in (state.get("slots") or {}).items():
                    for lk, lg in (s.get("legs") or {}).items():
                        legs.append({
                            "slot": s.get("time") or key, "slot phase": s.get("phase"), "leg": lk,
                            "symbol": lg.get("symbol"), "qty": lg.get("qty"), "open qty": lg.get("open_qty"),
                            "entry": lg.get("entry_price"), "ltp": lg.get("ltp"), "exit": lg.get("exit_price"),
                            "exit reason": lg.get("exit_reason"), "gross ₹": lg.get("gross_pnl"),
                            "net ₹": lg.get("net_pnl"),
                        })
                st.markdown("**Today's legs**")
                if legs:
                    st.dataframe(_pd.DataFrame(legs), hide_index=True, width="stretch")
                else:
                    st.caption("No legs yet today.")
            last = _paper_db(BOT, "SELECT date, mode, status, gate, vix_0930, n_slots_traded, stop_triggered, "
                                  "gross_pnl, costs, net_pnl, exit_reason, note FROM days ORDER BY date DESC LIMIT 10")
            if last:
                st.markdown("**Recent days**")
                st.dataframe(_pd.DataFrame(last), hide_index=True, width="stretch")

    # ── Strategy flowchart ───────────────────────────────────────────────────
    if tab_flow.open:
        with tab_flow:
            st.markdown("""
**Idea.** On NIFTY expiry day the at-the-money options lose their remaining time value by the close. The bot sells a fresh
ATM straddle every hour and buys everything back at 15:15, with one loss limit for the whole day's book.

```
 09:15  start ──► is today a NIFTY expiry day? ──no──► exit quietly (SKIPPED)
                          │ yes
 09:30  India VIX ≥ 13 ? ──no──► skip the whole day (SKIP_DAY)
                          │ yes
 09:30, 10:30, 11:30, 12:30, 13:30, 14:30   (each slot)
        ├─ KILL / HALT / stop already hit?            ──► no entry
        ├─ ATM = NIFTY spot rounded to 50; resolve CE + PE of today's expiry
        ├─ checks: lot size band, freeze qty, quote sane
        ├─ basket margin × 1.2 ≤ available margin ?   ──no──► skip slot (MARGIN_SKIP)
        ├─ SELL CE and PE, marketable LIMIT (below the bid), wait 15 s, never chase
        └─ only one leg filled?                       ──► buy it back at MARKET (REJECT_FLATTEN)
 every minute
        day P&L (realised + open MTM) ≤ −₹30,000 × lots ?
                          │ yes
                          └─► buy back every open leg, no more entries today (PORTFOLIO_STOP)
 15:15  buy back all legs (LIMIT above the ask → MARKET after 10 s)   (EOD_1515)
 15:20  safety: anything still open goes at MARKET
 15:30  legs still open ──► critical alert, process exits with an error
```

| Item | Rule |
|---|---|
| Size | 4 lots per leg per slot (cap 4); 6 slots → up to 24 lots short per side |
| Entry price | SELL LIMIT = lower of (bid − 2 ticks) and (bid × 0.98); unfilled after 15 s → cancel and skip |
| Stop | one stop for the whole book, checked once a minute on last traded prices |
| Restart | state is written before each order; on restart the bot re-reads its own orders by tag and carries on |
| Manual stop | `logs/nifty_expiry_hourly_straddle_live.KILL` → buy back everything (exit reason MANUAL) |
| Shared account | `nifty_straddle_scalp_live` can sell the same ATM strike at 10:30; the bot tracks only its own orders and logs a SHARED_STRIKE event |
""")

    # ── Live decision state ──────────────────────────────────────────────────
    if tab_state.open:
        with tab_state:
            if not state:
                st.info("No state file yet.")
            else:
                if not state_today:
                    st.caption(f"State is from {state.get('trade_date', '?')}, not today.")
                g = st.columns(4)
                g[0].metric("Expiry day", "yes" if state.get("expiry_day") else "no")
                g[1].metric("Expiry", state.get("expiry") or "—")
                g[2].metric("VIX gate", state.get("gate") or "—")
                g[3].metric("Quote age", f"{state.get('ltp_last_tick_age_sec'):.0f}s"
                            if isinstance(state.get("ltp_last_tick_age_sec"), (int, float)) else "—")
                slots = []
                for key, s in (state.get("slots") or {}).items():
                    slots.append({
                        "slot": s.get("time") or key, "phase": s.get("phase"), "reason": s.get("reason"),
                        "strike": s.get("strike"), "spot": s.get("spot"), "vix": s.get("vix"),
                        "margin need ₹": s.get("margin_need"), "entry time": s.get("entry_time"),
                        "notes": "; ".join(s.get("notes") or []) if isinstance(s.get("notes"), list) else s.get("notes"),
                    })
                st.markdown("**Slots**")
                if slots:
                    st.dataframe(_pd.DataFrame(slots), hide_index=True, width="stretch")
                else:
                    st.caption("No slot state.")
            ev = _paper_db(BOT, "SELECT ts, slot, leg, kind, data FROM events ORDER BY ts DESC LIMIT 60")
            st.markdown("**Recent decisions and events** (skips, margin checks, stops, reconciles)")
            if ev:
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
            else:
                st.caption("No events recorded yet.")
            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ── Research findings ────────────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            st.markdown("""
Study: `~/Developer/research/studies/nifty_expiry_hourly_straddle_sell` (2026-11-13). Backtest on 352 NIFTY expiry days,
2020-01-09 to 2026-11-03, 1-minute option bars, costs included.

| Configuration | Net ₹ | Out-of-sample ₹ (from 2025-07) | Worst day ₹ | Max drawdown ₹ |
|---|---|---|---|---|
| 10 lots, no stop, no filter | +75.7 L | +21.4 L | −8.7 L | −17.0 L |
| **4 lots, VIX ≥ 13, stop −₹1.2 L (what the bot runs)** | **+33.8 L** | **+4.5 L (26 days)** | **−1.6 L** | **−3.4 L** |

For the deployed configuration: in-sample net +29.3 L; Monte Carlo 95th-percentile drawdown −7.9 L; capital basis ₹60 L;
the portfolio stop triggers on about 9% of days.

**Weak points**
- The edge is decaying: yearly t-statistics have been below 1 since 2022.
- The out-of-sample window with the VIX filter is only 26 expiry days.
- Buying wings (iron-fly variants) removed the edge, so the position is naked short and relies on the portfolio stop.
  The stop is checked once a minute on last prices; a fast move can fill worse than −₹1.2 L.
- The same idea on SENSEX expiry days was rejected at the out-of-sample gate; there is no SENSEX bot.
""")

    # ── Performance ──────────────────────────────────────────────────────────
    if tab_perf.open:
        with tab_perf:
            days = _paper_db(BOT, "SELECT * FROM days WHERE n_slots_traded > 0 ORDER BY date")
            if not days:
                st.info("No traded days yet.")
            else:
                dd = _pd.DataFrame(days)
                net = dd["net_pnl"].fillna(0)
                eq = net.cumsum()
                k = st.columns(6)
                k[0].metric("Traded days", len(dd))
                k[1].metric("Net ₹", f"{net.sum():+,.0f}")
                k[2].metric("Winning days", f"{(net > 0).mean():.0%}")
                k[3].metric("Worst day ₹", f"{net.min():+,.0f}")
                k[4].metric("Max drawdown ₹", f"{(eq - eq.cummax()).min():+,.0f}")
                k[5].metric("Stop days", int(dd["stop_triggered"].fillna(0).sum()))
                st.caption("Paper and live days are both counted; the mode column says which. Backtest at 4 lots: "
                           "+₹33.8 L over 352 expiry days (about +₹9,600 per expiry day, skipped days included), "
                           "stop on ~9% of days.")
                st.markdown("**Cumulative net ₹ by day**")
                st.line_chart(_pd.Series(eq.values, index=dd["date"]))
                st.dataframe(dd[[c_ for c_ in ["date", "mode", "status", "vix_0930", "n_lots", "n_slots_traded",
                                               "stop_triggered", "stop_time", "min_day_pnl", "max_day_pnl", "gross_pnl",
                                               "costs", "net_pnl", "exit_reason", "note"] if c_ in dd.columns]]
                             .sort_values("date", ascending=False), hide_index=True, width="stretch")

    # ── Journal & stats ──────────────────────────────────────────────────────
    if tab_stats.open:
        with tab_stats:
            d = _closed_legs()
            if d.empty:
                st.info("No closed legs journalled yet.")
            else:
                modes = sorted(d["mode"].dropna().unique().tolist())
                pick = st.multiselect("Mode", modes, default=modes, key=f"{BOT}_mode")
                d = d[d["mode"].isin(pick)] if pick else d
                k = st.columns(6)
                k[0].metric("Closed legs", len(d))
                k[1].metric("Gross ₹", f"{d['gross_pnl'].sum():+,.0f}")
                k[2].metric("Costs ₹", f"{d['costs'].sum():,.0f}")
                k[3].metric("Net ₹", f"{d['net_pnl'].sum():+,.0f}")
                k[4].metric("Winning legs", f"{(d['net_pnl'] > 0).mean():.0%}")
                slip = d["entry_slippage"].dropna() if "entry_slippage" in d else []
                k[5].metric("Mean entry slippage (pts)", f"{slip.mean():+.2f}" if len(slip) else "—")

                def _grp(col):
                    return (d.groupby(col).agg(legs=("net_pnl", "size"), gross=("gross_pnl", "sum"),
                                               costs=("costs", "sum"), net=("net_pnl", "sum"), mean=("net_pnl", "mean"))
                            .round(0).reset_index())
                st.markdown("**By entry slot**")
                st.dataframe(_grp("slot"), hide_index=True, width="stretch")
                st.markdown("**By exit reason**")
                st.dataframe(_grp("exit_reason"), hide_index=True, width="stretch")
                st.markdown("**By option type**")
                st.dataframe(_grp("option_type"), hide_index=True, width="stretch")
                if "vix_0930" in d and d["vix_0930"].notna().any():
                    d["vix_bucket"] = _pd.cut(d["vix_0930"], [0, 13, 15, 18, 22, 100],
                                              labels=["<13", "13–15", "15–18", "18–22", "22+"]).astype(str)
                    st.markdown("**By VIX at 09:30**")
                    st.dataframe(_grp("vix_bucket"), hide_index=True, width="stretch")
                st.markdown("**Cumulative net ₹ by day**")
                st.line_chart(d.groupby("date")["net_pnl"].sum().sort_index().cumsum())
                st.markdown("**Trade journal (one row per leg, entry context included)**")
                cols = ["date", "mode", "slot", "leg", "symbol", "strike", "expiry", "side", "lots", "qty",
                        "entry_time", "signal_price", "entry_price", "entry_slippage", "exit_time", "exit_price",
                        "exit_reason", "gross_pnl", "costs", "net_pnl", "spot", "vix", "vix_0930", "dte",
                        "day_pnl_at_entry", "spread_pct", "n_open_straddles", "regime", "note"]
                jd = d[[c_ for c_ in cols if c_ in d.columns]].sort_values(["date", "slot", "leg"], ascending=False)
                st.dataframe(jd, hide_index=True, width="stretch")
                st.download_button("Download journal CSV", jd.to_csv(index=False), file_name=f"{BOT}_journal.csv",
                                   mime="text/csv", key=f"{BOT}_csv")
            sk = _paper_db(BOT, "SELECT ts, date, slot, kind, data FROM events "
                                "WHERE kind IN ('SKIP_DAY','SKIP_SLOT','MARGIN_SKIP','REJECT_FLATTEN','PORTFOLIO_STOP','KILL') "
                                "ORDER BY ts DESC LIMIT 200")
            st.markdown("**Skipped signals and stops**")
            if sk:
                sd = _pd.DataFrame(sk)

                def _why(x):
                    try:
                        j = _json.loads(x) if x else {}
                        return j.get("reason") or j.get("msg") or ""
                    except Exception:
                        return ""
                sd["reason"] = sd["data"].map(_why)
                st.dataframe(sd[["ts", "date", "slot", "kind", "reason", "data"]], hide_index=True, width="stretch")
            else:
                st.caption("None recorded yet.")

    # ── Logs ─────────────────────────────────────────────────────────────────
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def render_nifty_ict_fvg_sweep_paper_panel(ltps: dict):
    """cs_fyers paper: NIFTY ICT FVG + Liquidity Sweep Confluence Bot."""
    import pandas as _pd
    BOT = "nifty_ict_fvg_sweep_paper"
    st.markdown("## 🤖 Nifty ICT FVG Sweep (paper)")
    st.caption(
        "NIFTY 1m · Stacked Liquidity (Equal Highs/Lows ±5.0 pts, k_swing=1) + Intraday FVG Sweep & Rejection "
        "+ 1.2×ATR Displacement BOS · BUY 10 lots ATM CE / PE · Target at BOS swing / Stop at sweep extreme / 15:15 EOD · "
        "PAPER ONLY · Stage 11 forward evidence"
    )
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"],
        on_change="rerun",
    )

    # ── TAB 1 — TODAY ────────────────────────────────────────────────────────
    if tab_today.open:
        with tab_today:
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Phase", state.get("phase", "?"))
            c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
            c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            act = state.get("active_trade")
            c[3].metric("Position", act.get("opt_sym", "flat") if act else "flat")

            if age is not None and age > 300 and state.get("phase") == "RUNNING":
                st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")

            if act:
                with st.container(border=True):
                    st.markdown(f"**Active Position: {act.get('opt_sym', '—')}**")
                    m1, m2, m3, m4 = st.columns(4)
                    m1.metric("Direction", act.get("direction", "").upper())
                    m1_lot = act.get("qty", 0)
                    m2.metric("Entry Ask / Qty", f"₹{act.get('entry_ask', 0):.2f} ({m1_lot} qty)")
                    m3.metric("Spot Entry", f"{act.get('entry_spot', 0):.2f}")
                    m4.metric("Spot SL / Target", f"{act.get('stop_loss_spot', 0):.1f} / {act.get('target_spot', 0):.1f}")

            today = datetime.now().date().isoformat()
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE date=? ORDER BY entry_ts DESC", (today,))
            st.markdown("**Today's trades**")
            if rows:
                df = _pd.DataFrame(rows)
                cols = [
                    "signal_ts", "direction", "opt_sym", "entry_ask",
                    "exit_ts", "exit_kind", "exit_bid", "pnl_quote_net_rs", "ref_net_rs", "status"
                ]
                st.dataframe(df[[col for col in cols if col in df.columns]], hide_index=True, width="stretch")
                done = df[df["status"] == "DONE"]
                c1, c2 = st.columns(2)
                c1.metric("Today's closed net ₹ (live quotes)", f"{done['pnl_quote_net_rs'].sum():+,.0f}" if len(done) else "—")
                rr = done["ref_net_rs"].dropna() if "ref_net_rs" in done else []
                c2.metric("Same trades, backtest fill model ₹", f"{rr.sum():+,.0f}" if len(rr) else "—")
            else:
                st.caption("No trades today.")

            sigs = _paper_db(BOT, "SELECT * FROM signals WHERE date=? ORDER BY updated DESC", (today,))
            if sigs:
                st.markdown("**Today's detected signals**")
                st.dataframe(_pd.DataFrame(sigs), hide_index=True, width="stretch")

            ev = _paper_db(BOT, "SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events (skips / notifications)**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")

            with st.expander("📋 Raw state"):
                st.json(state or {})

    # ── TAB 2 — STRATEGY ─────────────────────────────────────────────────────
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
### Strategy Rules: ICT FVG + Liquidity Sweep Confluence

**Core Concept:** Pure liquidity sweep trading often fails because price can trend further. This strategy requires a **liquidity pool** (equal highs or equal lows) to sit directly adjacent to an **old Fair Value Gap (FVG)**. Sweeping the liquidity forces stops into the FVG, triggering institutional rebalancing and sharp rejection.

| Step | Rule | Description |
|---|---|---|
| **1. Liquidity Pool** | Equal Highs / Lows | Equal highs (buyside) or equal lows (sellside) within **5.0 points tolerance** ($k_{\\text{swing}}=1$). |
| **2. Old FVG Confluence** | Intraday FVG | Prior intraday FVG sitting just beneath equal lows or above equal highs in the current session. |
| **3. Sweep & Rejection** | Wick Rejection | Candle wicks past equal level into the old FVG, but candle body closes back inside the level. |
| **4. Displacement & BOS** | $\\ge 1.2\\times\\text{ATR}(14)$ | Strong momentum candle with body $\\ge 1.2\\times\\text{ATR}(14)$ breaking market structure beyond prior swing. |
| **5. New FVG Formation** | Consequent Encroachment | Aggressive displacement creates a new 3-candle FVG. Entry is placed at the 50% midpoint (CE). |
| **6. Order Execution** | ATM Options BUY | Pullback touches CE $\\rightarrow$ BUY 10 lots ATM Option (BUY CE for Bullish, BUY PE for Bearish). |
| **7. Trade Management** | SL / Target / EOD | Stop Loss at sweep extreme wick; Take Profit at prior BOS swing level; Force-close at **15:15 IST**. |

---

### Dual Fill Models
- **Live Quotes Track (`quote`):** Bought at live ask price, closed at live bid price.
- **Reference Track (`ref`):** Option 1m bar open price $\\pm$ dynamic slippage + statutory transaction charges (exact study fill model).
""")

    # ── TAB 3 — JOURNAL & STATS ──────────────────────────────────────────────
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE status='DONE' ORDER BY date DESC, signal_ts DESC")
            if not rows:
                st.info("No closed trades journalled yet.")
            else:
                df = _pd.DataFrame(rows)
                k = st.columns(5)
                k[0].metric("Closed trades", len(df))
                net_quote = df["pnl_quote_net_rs"].sum() if "pnl_quote_net_rs" in df else 0
                k[1].metric("Net ₹ (live quotes)", f"{net_quote:+,.0f}")
                wr = (df["pnl_quote_net_rs"] > 0).mean() if "pnl_quote_net_rs" in df else 0
                k[2].metric("Win rate", f"{wr:.0%}")
                ref = df["ref_net_rs"].dropna() if "ref_net_rs" in df else []
                k[3].metric("Net ₹ (backtest model)", f"{ref.sum():+,.0f}" if len(ref) else "—")
                k[4].metric("Live − model ₹", f"{df.loc[ref.index, 'pnl_quote_net_rs'].sum() - ref.sum():+,.0f}" if len(ref) else "—")

                if "exit_kind" in df:
                    st.markdown("**By exit reason**")
                    st.dataframe(
                        df.groupby("exit_kind").agg(
                            trades=("pnl_quote_net_rs", "size"),
                            net=("pnl_quote_net_rs", "sum"),
                            mean=("pnl_quote_net_rs", "mean")
                        ).round(0).reset_index(),
                        hide_index=True, width="stretch"
                    )

                if "direction" in df:
                    st.markdown("**By trade direction**")
                    st.dataframe(
                        df.groupby("direction").agg(
                            trades=("pnl_quote_net_rs", "size"),
                            net=("pnl_quote_net_rs", "sum"),
                            mean=("pnl_quote_net_rs", "mean")
                        ).round(0).reset_index(),
                        hide_index=True, width="stretch"
                    )

                if "date" in df and "pnl_quote_net_rs" in df:
                    st.markdown("**Cumulative net ₹ by day — live quotes vs backtest model**")
                    agg_dict = {"live": ("pnl_quote_net_rs", "sum")}
                    if "ref_net_rs" in df:
                        agg_dict["model"] = ("ref_net_rs", "sum")
                    d_chart = df.groupby("date").agg(**agg_dict).sort_index().cumsum()
                    st.line_chart(d_chart)

                st.markdown("**Trade Journal**")
                st.dataframe(df, hide_index=True, width="stretch")

    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("ict_fvg_liquidity_sweep_study/FINDINGS.md")

    # ── TAB 5 — LOGS ─────────────────────────────────────────────────────────
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / f"{BOT}.log")


def _paper_state_strip_ema(bot: str) -> None:
    state = _load(SPIKE_FADE_LOGS / f"{bot}_state.json")
    if not state:
        st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
        return
    age = None
    try:
        age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
    except Exception:
        pass
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Process phase", state.get("phase", "?"))
    c2.metric("Trade date", state.get("trade_date") or state.get("date", "?"))
    c3.metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
    c4.metric("Open position", state.get("open") or "flat")
    if age is not None and age > 300 and state.get("phase") == "RUNNING":
        st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")


def render_iron_fly_pos_tp_panel(ltps: dict):
    """cs_fyers bot nifty_iron_fly_positional_tp (direct Fyers client, fyers-sumana token service; paper-first)."""
    import pandas as _pd
    BOT = "nifty_iron_fly_positional_tp"
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    st.markdown("## 🤖 Iron Fly Positional TP")
    st.caption(
        "NIFTY short iron fly ATM ±100 · 27 lots NRML (1,755 qty, freeze 1,800) · week-open 09:16 entry · exit all legs when "
        "credit-to-close falls ₹10/share, re-enter (same day <14:45, else next morning) · no SL · forced exit 15:15 expiry day · "
        "cs_fyers direct Fyers client (fyers-sumana) · PAPER until PAPER_MODE_NIFTY_IRON_FLY_POSITIONAL_TP=false · "
        "backtest (30 lots, Fyers costs): +73L, Sharpe 2.2, maxDD −5%, OOS +17.5L; 2026 weak")
    tab_today, tab_strat, tab_stats, tab_research, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "📜 Logs"], on_change="rerun")
    if tab_today.open:
        with tab_today:
            if not state:
                st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
            age = None
            try:
                age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat", ""))).total_seconds()
            except Exception:
                pass
            c = st.columns(4)
            c[0].metric("Mode", state.get("mode", "?"))
            c[1].metric("Phase", state.get("phase", "?"))
            c[2].metric("Week expiry", (state.get("week") or {}).get("expiry", "—"))
            c[3].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
            pos = state.get("position")
            if pos and pos.get("status") == "OPEN":
                m = st.columns(4)
                m[0].metric("ATM strike", pos.get("strike"))
                m[1].metric("Entry credit /sh", f"{pos.get('entry_credit', 0):.2f}")
                m[2].metric("Cost now / TP at", f"{pos.get('last_cost', 0):.2f} / ≤ {pos.get('tp_level', 0):.2f}")
                m[3].metric("MTM ₹", f"{pos.get('mtm', 0):+,.0f}")
            elif pos:
                st.error(f"Position status {pos.get('status')} — check by hand.")
            else:
                st.info("Flat.")
            if (SPIKE_FADE_LOGS / f"{BOT}.HALT").exists():
                st.error("HALT file present — no new entries until it is deleted.")
            tr = _paper_db(BOT, "SELECT id, trade_date, mode, status, cycle_no, reentry, strike, entry_time, exit_time, "
                                "signal_credit, entry_credit, exit_cost, exit_reason, gross_pnl, costs, net_pnl, current_mtm "
                                "FROM trades ORDER BY id DESC LIMIT 20")
            st.markdown("**Latest trades**")
            if tr:
                st.dataframe(_pd.DataFrame(tr), hide_index=True, width="stretch")
            else:
                st.caption("No trades yet.")
            ev = _paper_db(BOT, "SELECT ts, kind, data FROM events ORDER BY id DESC LIMIT 15")
            if ev:
                st.markdown("**Decisions / events**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
| Step | Rule |
|---|---|
| Week | first trading day after the previous NIFTY weekly expiry → this expiry (holiday-aware) |
| Entry | 09:16 (window to 09:30, else the week is skipped): BUY CE/PE wings at ATM±100 first, then SELL ATM CE + PE; NRML |
| Target | cost-to-close = (SCE+SPE)−(BCE+BPE) ≤ entry credit − ₹10/share → buy shorts back, then sell wings |
| Re-entry | after a target: same day if before 14:45 at the new ATM, else next trading day 09:16; never after expiry day |
| Exit A | expiry day 15:15 (marketable LIMIT → MARKET after 12 s; safety MARKET 15:25) |
| Stop | none (a 25% SL removed the whole backtest gain) |
| Guards | N_LOTS ≤ 27, qty ≤ freeze 1,800 (no slicing), own-symbol guard, HALT file on any half-built/half-closed fly |
""")
    if tab_stats.open:
        with tab_stats:
            cl = _paper_db(BOT, "SELECT * FROM trades WHERE status='CLOSED' ORDER BY id")
            if not cl:
                st.caption("No closed trades yet — the paper run needs ~20 trades for the Stage-11 gate.")
            else:
                df = _pd.DataFrame(cl)
                net = df["net_pnl"].fillna(0)
                w = net[net > 0]
                c = st.columns(5)
                c[0].metric("Trades", len(df))
                c[1].metric("Net ₹ (after costs)", f"{net.sum():+,.0f}")
                c[2].metric("Win rate", f"{(net > 0).mean() * 100:.0f}%")
                c[3].metric("Avg cost ₹", f"{df['costs'].mean():,.0f}")
                c[4].metric("Target exits", int((df['exit_reason'] == 'TARGET').sum()))
                st.line_chart(net.cumsum().rename("cumulative net ₹"))
                if "signal_credit" in df and "entry_credit" in df:
                    slip = (df["signal_credit"] - df["entry_credit"]).dropna()
                    if len(slip):
                        st.caption(f"Entry slippage (signal credit − fill credit): avg {slip.mean():.2f}/share")
                st.markdown("**By exit reason**")
                st.dataframe(df.groupby("exit_reason")["net_pnl"].agg(["count", "sum", "mean"]).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**All closed trades**")
                st.dataframe(df, hide_index=True, width="stretch")
                st.download_button("CSV", df.to_csv(index=False), f"{BOT}_trades.csv")
    if tab_research.open:
        with tab_research:
            st.markdown("""
**Study:** `research/studies/vwap_distance_short_straddle_ironfly` (v5/v6) · FLY100, TP ₹10 + re-entry, exit A.

Backtest 2020–Dec 2026 at 30 lots with Fyers costs/margin: **+73.1L net**, 1,120 trades, 77% win, maxDD −5%, Sharpe 2.2.
861 target exits +193.6L; 259 forced exits −120.5L (worst −1.41L). In-sample +55.6L, OOS since May 2025 +17.5L; 2026 YTD +4.4L.
**Caveats:** no size-slippage model (upper bound), 1-minute bars, no tick-exact fills, margin ≈ ₹75k/lot (27 lots ≈ ₹20L).
""")
    if tab_logs.open:
        with tab_logs:
            lp = SPIKE_FADE_LOGS / f"{BOT}.log"
            if lp.exists():
                st.code("\n".join(lp.read_text(errors="replace").splitlines()[-120:]))
            else:
                st.caption("No log yet.")


def render_vwap_rsi_div_sell_panel(ltps: dict):
    """Paper-only: NIFTY session-VWAP ±3σ band + RSI divergence + S/R → SELL ATM option."""
    import pandas as _pd
    BOT = "vwap_rsi_div_sell_paper"
    st.markdown("## 🤖 VWAP RSI Div Sell (paper)")
    st.caption(
        "NIFTY 1m · session VWAP (equal-weight hlc3) ±3σ band touch + RSI(14) regular divergence (pivots 30–180 min apart) "
        "+ extreme within 0.1% of PDH/PDL/PDC, opening-range H/L or a round 500 · bearish → SELL ATM CE, bullish → SELL ATM PE · "
        "first 3σ signal per direction per day only · 10 lots · sold at bid, bought back at ask · +50% premium stop, else 15:15 · "
        "PAPER ONLY · first run 2026-10-05 · backtest 36 trades / 6.7 yrs, net +₹1.66L, PF 1.82, bootstrap P 0.10 — FAILED the "
        "gate; this is forward evidence, not a validated strategy"
    )
    tab_today, tab_strat, tab_stats, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet", "📜 Logs"],
        on_change="rerun")
    if tab_today.open:
        with tab_today:
            state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
            _paper_state_strip_vwap(BOT, state)
            today = datetime.now().date().isoformat()
            live = state.get("date") == today
            mk = state.get("market") or {}
            if live and mk:
                st.markdown(f"**Live indicators** (last completed bar {str(mk.get('bar', ''))[11:16]})")
                k = st.columns(6)
                spot, vw, sd = mk.get("spot"), mk.get("vwap"), mk.get("sd") or 0
                k[0].metric("NIFTY spot", f"{spot:,.2f}")
                k[1].metric("Session VWAP", f"{vw:,.2f}", f"{spot - vw:+.1f}")
                k[2].metric("σ position", f"{(spot - vw) / sd:+.2f}σ" if sd else "—")
                k[3].metric("+3σ (sell CE zone)", f"{mk.get('up3'):,.2f}", f"{mk.get('up3') - spot:+.1f} away", delta_color="off")
                k[4].metric("−3σ (sell PE zone)", f"{mk.get('dn3'):,.2f}", f"{mk.get('dn3') - spot:+.1f} away", delta_color="off")
                k[5].metric("RSI(14)", f"{mk.get('rsi'):.1f}")
                lv = mk.get("levels") or {}
                rnd = round((spot or 0) / 500) * 500
                st.caption("S/R levels: " + " · ".join(f"{n} {v:,.2f}" for n, v in lv.items())
                           + f" · nearest round 500: {rnd:,} · tolerance ±0.1% (≈{(spot or 0) * 0.001:.0f} pts)"
                           + f" · ±2σ {mk.get('up2'):,.2f} / {mk.get('dn2'):,.2f} · day H/L {mk.get('day_high'):,.2f} / {mk.get('day_low'):,.2f}")
                ser = state.get("series") or []
                if ser:
                    sdf = _pd.DataFrame(ser, columns=["t", "spot", "vwap", "+2σ", "−2σ", "+3σ", "−3σ", "rsi"]).set_index("t")
                    import altair as _alt
                    _m = sdf[["spot", "vwap", "+2σ", "−2σ", "+3σ", "−3σ"]].reset_index().melt("t", var_name="line", value_name="px")
                    st.altair_chart(_alt.Chart(_m).mark_line().encode(
                        x=_alt.X("t:O", title=None, axis=_alt.Axis(labelOverlap=True)),
                        y=_alt.Y("px:Q", title=None, scale=_alt.Scale(zero=False)),
                        color="line:N").properties(height=320), use_container_width=True)
                    _r = sdf[["rsi"]].reset_index()
                    st.altair_chart(_alt.Chart(_r).mark_line().encode(
                        x=_alt.X("t:O", title=None, axis=_alt.Axis(labelOverlap=True)),
                        y=_alt.Y("rsi:Q", title="RSI", scale=_alt.Scale(domain=[0, 100]))).properties(height=140), use_container_width=True)
            elif not live:
                st.info("No live data for today yet — the bot runs 09:15–15:16 on trading days.")
            sig = _paper_db(BOT, "SELECT * FROM signals WHERE date=? ORDER BY conf_ts", (today,))
            st.markdown("**Today's divergences (2σ context and 3σ signals)**")
            if sig:
                sd_ = _pd.DataFrame(sig)
                for c in ("p1_ts", "p2_ts", "conf_ts"):
                    sd_[c] = sd_[c].str[11:16]
                sd_["sr"] = sd_["sr"].map({1: "yes", 0: "no"})
                st.dataframe(sd_[["kb", "dir", "p1_ts", "p2_ts", "conf_ts", "gap_min", "ext", "band", "rsi1", "rsi2", "sr",
                                  "sr_near", "action"]], hide_index=True, width="stretch")
            else:
                st.caption("No divergence touching a 2σ/3σ band yet today.")
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE date=? ORDER BY n DESC", (today,))
            st.markdown("**Today's trades (entries & exits)**")
            if rows:
                df = _pd.DataFrame(rows)
                cols = ["n", "sold", "opt_sym", "strike", "conf_ts", "sr_near", "fill_ts", "entry_bid", "stop_ask", "exit_ts",
                        "exit_kind", "exit_ask", "max_ask", "net_rs", "ref_net_rs"]
                st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, width="stretch")
                done = df[df["net_rs"].notna()]
                c1, c2 = st.columns(2)
                c1.metric("Today's closed net ₹ (live quotes)", f"{done['net_rs'].sum():+,.0f}" if len(done) else "—")
                rr = done["ref_net_rs"].dropna() if "ref_net_rs" in done else []
                c2.metric("Same trades, backtest fill model ₹", f"{rr.sum():+,.0f}" if len(rr) else "after close")
                for s, p in (state.get("open") or {}).items():
                    la = p.get("last_ask")
                    st.info(f"Open {s}: {p['opt_sym']} sold @ {p['entry_bid']} · last ask {la if la is not None else '—'} · "
                            f"stop at ask ≥ {p['stop_ask']:.2f} · max ask {p.get('max_ask')} · unrealised ≈ "
                            + (f"₹{(p['entry_bid'] - la) * p.get('qty', 650):+,.0f} (gross)" if la is not None else "—"))
            else:
                st.caption("No trades today.")
            ev = _paper_db(BOT, "SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events (skips / warnings / errors)**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Indicators (NIFTY spot 1m, reset each session at 09:15).** Session VWAP of hlc3 with *equal* weights (the index has no
volume, so the study used this "TWAP" form) and its running standard deviation σ; bands at ±2σ and ±3σ. RSI(14), Wilder.

**Divergence.** A pivot high/low needs 5 bars on each side, so it is known 5 bars after it forms (the *confirm bar*).

| Step | Bearish (top) | Bullish (bottom) |
|---|---|---|
| P2 | pivot high, above every high since P1 | pivot low, below every low since P1 |
| P1 | most recent pivot high 30–180 min before P2 | most recent pivot low 30–180 min before P2 |
| RSI | RSI(P2) < RSI(P1) | RSI(P2) > RSI(P1) |
| Band | high(P2) ≥ VWAP + 3σ at P2 | low(P2) ≤ VWAP − 3σ at P2 |
| S/R | P2 high within 0.1% of PDH/PDL/PDC, ORH/ORL (09:15–09:29) or a round 500 | same, on P2 low |
| Trade | SELL ATM **CE** at the bid | SELL ATM **PE** at the bid |

Confirm bar 09:45–14:30. Only the **first** 3σ divergence per direction per day counts; if it is not near S/R, no trade and that
direction is done for the day. CE and PE can be open together. 2σ divergences are logged for context only.

**Exit.** Buy back at the ask when ask ≥ 1.5 × entry bid (stop), otherwise at ~15:15 (after the 15:14 bar). Never overnight.

**Size & skips.** 10 lots (650 qty), strike = confirm-bar close rounded to 50, nearest expiry after today. Skipped if seen
more than 90 s after the confirm bar (e.g. after a restart) or bid under ₹2. `touch cs_fyers/logs/vwap_rsi_div_sell_paper.KILL`
closes open positions and blocks entries.

**Paper vs backtest.** Each closed trade also gets a backtest-model P&L (option 1m bar open after the confirm bar, stop on bar
high filled at max(stop, open), else 15:15 open, ± slippage) so the live-quote vs backtest gap is measured trade by trade.
Expect roughly 5–6 trades a year.
""")
    if tab_stats.open:
        with tab_stats:
            rows = _paper_db(BOT, "SELECT * FROM trades WHERE net_rs IS NOT NULL ORDER BY date DESC, n DESC")
            sig_all = _paper_db(BOT, "SELECT kb, dir, sr, action FROM signals")
            if sig_all:
                sa = _pd.DataFrame(sig_all)
                s3 = sa[sa.kb == 3]
                k = st.columns(4)
                k[0].metric("2σ divergences seen", int((sa.kb == 2).sum()))
                k[1].metric("3σ divergences seen", len(s3))
                k[2].metric("…near S/R", int(s3.sr.sum()))
                k[3].metric("…traded", int(s3.action.str.startswith("SOLD").sum()))
            if not rows:
                st.info("No closed trades journalled yet.")
            else:
                df = _pd.DataFrame(rows)
                k = st.columns(5)
                k[0].metric("Closed trades", len(df))
                k[1].metric("Net ₹ (live quotes)", f"{df['net_rs'].sum():+,.0f}")
                k[2].metric("Win rate", f"{(df['net_rs'] > 0).mean():.0%}")
                ref = df["ref_net_rs"].dropna()
                k[3].metric("Net ₹ (backtest model)", f"{ref.sum():+,.0f}" if len(ref) else "—")
                k[4].metric("Live − model ₹", f"{df.loc[ref.index, 'net_rs'].sum() - ref.sum():+,.0f}" if len(ref) else "—")
                st.markdown("**By exit reason**")
                st.dataframe(df.groupby("exit_kind").agg(trades=("net_rs", "size"), net=("net_rs", "sum"), mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**By sold side**")
                st.dataframe(df.groupby("sold").agg(trades=("net_rs", "size"), net=("net_rs", "sum"), mean=("net_rs", "mean")).round(0).reset_index(),
                             hide_index=True, width="stretch")
                st.markdown("**Cumulative net ₹ by day — live quotes vs backtest model**")
                d = df.groupby("date").agg(live=("net_rs", "sum"), model=("ref_net_rs", "sum")).sort_index().cumsum()
                st.line_chart(d)
                st.markdown("**Journal**")
                st.dataframe(df, hide_index=True, width="stretch")
            allsig = _paper_db(BOT, "SELECT * FROM signals ORDER BY date DESC, conf_ts DESC")
            if allsig:
                st.markdown("**All divergences journalled**")
                st.dataframe(_pd.DataFrame(allsig), hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("vwap_band_rsi_div_sell_study/FINDINGS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / "vwap_rsi_div_sell_paper.log")
    if tab_sheet.open:
        with tab_sheet:
            ts_path = Path("/Users/ramakrishna/Developer/options_data/research/vwap_band_rsi_div_sell_study/tearsheet/index.html")
            if ts_path.exists():
                import streamlit.components.v1 as _components
                _components.html(_dark_tearsheet(ts_path.read_text(encoding="utf-8")), height=1400, scrolling=True)
            else:
                st.warning("Tearsheet not found.")


def render_put_bwb_panel(ltps: dict):
    """Paper-only: NIFTY / BANKNIFTY monthly put broken-wing butterfly (BWB_V1_X3: roll-up + PT50 + time exit)."""
    import pandas as _pd
    import altair as _alt
    idx = st.radio("Index", ["NIFTY", "BANKNIFTY"], horizontal=True, key="put_bwb_index")
    BOT = {"NIFTY": "put_bwb_paper", "BANKNIFTY": "put_bwb_paper_banknifty"}[idx]
    # Backtest reference per index (study put_bwb_study: NIFTY = trades_combined; BANKNIFTY = D18 cross-index, frozen rules)
    REF = {"NIFTY": dict(title="NIFTY 2020–2026 (80 cycles)", net="+1,73,492", win="51%", mean="+2,169",
                         exits="time 76 · PT 3 · expiry 1", rom="3.6%", time_n="76/80", pt_n="3/80",
                         sub="1m-data subset (Dec-2023 → Sep-2026, 33 cycles): +₹1,14,054. Top-5 cycles = 83% of the net; "
                             "profit comes mostly from un-rolled down/flat months (FINDINGS F5–F8).",
                         head="backtest 80 cycles 2020–26, net +₹1.73L, bootstrap P 0.001 — post-hoc variant pick, so this "
                              "is forward evidence"),
           "BANKNIFTY": dict(title="BANKNIFTY 2020–2026 (79 cycles, frozen NIFTY rules)", net="+1,05,105", win="56%",
                             mean="+1,330", exits="time 73 · PT 5 · expiry 1", rom="3.2%", time_n="73/79", pt_n="5/79",
                             sub="1m-data subset (Dec-2023 → Sep-2026, 32 traded cycles): +₹76,284; parity replay 33/33. "
                                 "PF 2.00, max DD −₹14.4k, 5/7 years positive (FINDINGS F8). Far wing (K3) is thin — expect "
                                 "stale fills.",
                             head="out-of-sample on a 2nd index with no retuning: 79 cycles 2020–26, net +₹1.05L, bootstrap "
                                  "P 0.017 · correlated with the NIFTY cycle, so not independent evidence")}[idx]
    st.markdown(f"## 🤖 Put BWB (paper) · {idx}")
    st.caption(
        f"{idx} monthly put broken-wing butterfly · entry 09:30 on the first trading day ≥ expiry − 30 · +1 K1 (S0 −1.3%) / "
        "−2 K2 (−3.5%) / +1 K3 (−6.5%) · one rally roll of the shorts at S0 +1.5% · take profit at 50% of max profit · "
        "time exit 15:15 on the last trading day ≤ expiry − 7 · 1 lot per wing · PAPER ONLY · first live-quote entry "
        "Mon 2026-10-26 (Nov-23 expiry); the Oct-27 cycle is a late shadow (model fills) · " + REF["head"]
    )
    tab_today, tab_pnl, tab_strat, tab_stats, tab_research, tab_sheet, tab_logs = st.tabs(
        ["📊 Today", "📈 P&L vs targets", "🗺️ Strategy", "📒 Journal & stats", "📖 Research Findings", "🧾 Tearsheet",
         "📜 Logs"],
        on_change="rerun")
    state = _load(SPIKE_FADE_LOGS / f"{BOT}_state.json") or {}
    cycles = _paper_db(BOT, "SELECT * FROM cycles ORDER BY expiry DESC")
    if tab_today.open:
        with tab_today:
            if not state:
                st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
            else:
                age = None
                try:
                    age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
                except Exception:
                    pass
                nx = state.get("next_entry") or {}
                c = st.columns(5)
                c[0].metric("Process phase", state.get("phase", "?"))
                c[1].metric("Heartbeat", f"{age / 60:.0f} min ago" if age is not None else "—")
                c[2].metric("Open cycles", len(state.get("open") or {}))
                c[3].metric("Closed cycles", state.get("n_closed", 0))
                c[4].metric("Next entry", nx.get("entry_day", "—"), f"for {nx['expiry']}" if nx.get("expiry") else None,
                            delta_color="off")
            for exp, cy in sorted((state.get("open") or {}).items()):
                tag = " · late shadow (model fills)" if cy.get("shadow") else ""
                st.markdown(f"### Cycle {exp} — {cy.get('status')}{tag}")
                if cy.get("status") == "WAIT":
                    st.info(f"Entry pending: {len(cy.get('pending') or [])} fills queued for the next bar.")
                    continue
                spot, S0 = cy.get("spot"), cy.get("S0")
                k = st.columns(6)
                k[0].metric(f"{idx} (last bar)", f"{spot:,.2f}" if spot else "—",
                            f"{(spot / S0 - 1):+.2%} vs S0" if spot and S0 else None)
                k[1].metric("MTM ₹ (model)", f"{cy.get('mtm_ref') or 0:+,.0f}",
                            f"{(cy.get('mtm_ref') or 0) / cy['pt_target']:.0%} of PT" if cy.get("pt_target") else None,
                            delta_color="off")
                lq = cy.get("liq_quote")
                k[2].metric("Close-now ₹ (quotes)", f"{lq:+,.0f}" if lq is not None else "—")
                k[3].metric("PT target ₹", f"{cy.get('pt_target') or 0:,.0f}")
                k[4].metric("Max loss ₹", f"{-(cy.get('maxloss') or 0):,.0f}")
                k[5].metric("Rally roll at", f"{cy.get('rally_level') or 0:,.2f}",
                            "used" if cy.get("rally_done") else (f"{cy['rally_level'] - spot:+.0f} pts" if spot else None),
                            delta_color="off")
                days_left = (date.fromisoformat(cy["exit_day"]) - datetime.now().date()).days if cy.get("exit_day") else None
                st.caption(f"Entry {str(cy.get('entry_ts', ''))[:16].replace('T', ' ')} · S0 {S0:,.2f} · net debit "
                           f"₹{-(cy.get('entry_cash') or 0):,.0f} · max profit ₹{cy.get('maxprof') or 0:,.0f} (at K2) · margin "
                           f"≈₹{cy.get('margin') or 0:,.0f} · time exit {cy.get('exit_day')} 15:15"
                           + (f" ({days_left} days)" if days_left is not None else "")
                           + f" · last bar {str(cy.get('last_bar', ''))[:16].replace('T', ' ')}"
                           + (f" · rolled: {cy['roll_desc']}" if cy.get("roll_desc") else ""))
                legs = cy.get("legs") or {}
                syms = cy.get("syms") or {}
                lot = cy.get("lot") or 0
                st.markdown("**Legs**")
                st.dataframe(_pd.DataFrame([dict(strike=float(s), symbol=syms.get(s, ""), lots=l, qty=l * lot,
                                                 side="long" if l > 0 else "short",
                                                 dist_from_spot=f"{(float(s) / spot - 1):+.2%}" if spot else "")
                                            for s, l in sorted(legs.items(), key=lambda x: -float(x[0]))]),
                             hide_index=True, width="stretch")
                f = _paper_db(BOT, "SELECT * FROM fills WHERE expiry=? ORDER BY seq", (exp,))
                if f:
                    st.markdown("**Fills** (px = model fill used for P&L; quote_px = live bid/ask when seen fresh)")
                    st.dataframe(_pd.DataFrame(f)[["seq", "dec_ts", "fill_ts", "why", "strike", "lots", "px", "ref_px",
                                                   "quote_px", "stale", "model_only", "fee_ref"]],
                                 hide_index=True, width="stretch")
            if state and not state.get("open"):
                st.info("No open cycle — waiting for the next entry day.")
            ev = _paper_db(BOT, "SELECT ts, kind, msg FROM events ORDER BY ts DESC LIMIT 15")
            if ev:
                st.markdown("**Recent events**")
                st.dataframe(_pd.DataFrame(ev), hide_index=True, width="stretch")
    if tab_pnl.open:
        with tab_pnl:
            exps = [c["expiry"] for c in cycles if c["status"] in ("OPEN", "CLOSED")]
            if not exps:
                st.info("No entered cycle yet.")
            else:
                exp = st.selectbox("Cycle (expiry)", exps, key="bwb_pnl_exp")
                cy = next(c for c in cycles if c["expiry"] == exp)
                mk = _pd.DataFrame(_paper_db(BOT, "SELECT ts, spot, mtm_ref, liq_quote FROM marks WHERE expiry=? ORDER BY ts", (exp,)))
                if mk.empty:
                    st.info("No marks yet.")
                else:
                    mk["ts"] = _pd.to_datetime(mk["ts"])
                    lines = _pd.DataFrame({"level": ["PT target", "Max loss", "Break-even"],
                                           "y": [cy["pt_target"], -cy["maxloss"], 0.0]})
                    pnl = mk.melt("ts", ["mtm_ref", "liq_quote"], var_name="track", value_name="rs").dropna()
                    pnl["track"] = pnl["track"].map({"mtm_ref": "MTM (model, bar close)", "liq_quote": "Close-now (bid/ask)"})
                    base = _alt.Chart(pnl).mark_line().encode(
                        x=_alt.X("ts:T", title=None), y=_alt.Y("rs:Q", title="₹", scale=_alt.Scale(zero=False)),
                        color=_alt.Color("track:N", title=None))
                    rules = _alt.Chart(lines).mark_rule(strokeDash=[4, 4]).encode(
                        y="y:Q", color=_alt.Color("level:N", title=None, scale=_alt.Scale(
                            domain=["PT target", "Max loss", "Break-even", "MTM (model, bar close)", "Close-now (bid/ask)"],
                            range=["#2ea043", "#da3633", "#8b949e", "#58a6ff", "#d29922"])))
                    st.markdown(f"**Cycle P&L vs targets** · PT ₹{cy['pt_target']:,.0f} · max loss −₹{cy['maxloss']:,.0f}")
                    st.altair_chart((base + rules).properties(height=320), use_container_width=True)
                    levels = _pd.DataFrame({"level": ["S0", "Rally roll", "K1 (long)", "K2 (short)", "K3 (long)"],
                                            "y": [cy["S0"], cy["S0"] * 1.015, cy["K1"], cy["K2"], cy["K3"]]})
                    sp = _alt.Chart(mk).mark_line(color="#c9d1d9").encode(
                        x=_alt.X("ts:T", title=None), y=_alt.Y("spot:Q", title=idx, scale=_alt.Scale(zero=False)))
                    lv = _alt.Chart(levels).mark_rule(strokeDash=[4, 4]).encode(y="y:Q", color=_alt.Color("level:N", title=None))
                    st.markdown(f"**{idx} vs strikes and the roll trigger**")
                    st.altair_chart((sp + lv).properties(height=280), use_container_width=True)
                    last = mk.iloc[-1]
                    st.caption(f"Last mark {last['ts']:%Y-%m-%d %H:%M} · spot {last['spot']:,.2f} · MTM ₹{last['mtm_ref']:+,.0f}"
                               + (f" · exit {cy['exit_reason']} at {cy['exit_ts']} · net ₹{cy['net_ref']:+,.0f}" if cy.get("exit_reason") else ""))
                    st.caption(f"The backtest exits most cycles at the time exit ({REF['time_n']}), not at the PT ({REF['pt_n']}): expect MTM to "
                               "drift around a few thousand ₹ and be closed 7 days before expiry.")
    if tab_strat.open:
        with tab_strat:
            st.markdown("""
**Structure (per cycle).** Monthly puts (NIFTY and BANKNIFTY run the same frozen rules as separate bots), 1 lot per wing: **+1** K1 ≈ S0 × (1 − 1.3%), **−2** K2 ≈ S0 × (1 − 3.5%),
**+1** K3 ≈ S0 × (1 − 6.5%). The lower wing is wider than the upper one, so it is entered for a small debit (or credit);
max profit is at K2 on expiry, and the loss below K3 is capped.

| Step | Rule |
|---|---|
| Entry | 09:29 bar decision on the first trading day ≥ expiry − 30, filled ~09:30. Strikes = nearest strikes that printed in the last 30 bars (ties → lower) |
| Profit target | close everything when MTM ≥ 50% of max profit |
| Rally roll (once) | 1m spot close ≥ S0 × 1.015 → buy back the 2 shorts, sell 2 at min(spot × 0.965, K1 − 100) if that strike is above the old short |
| Time exit | 15:15 decision on the last trading day ≤ expiry − 7 (filled 15:16) |
| Settle | intrinsic on the expiry's last bar (only if nothing else fired) |

Priority when several fire on one bar: PT > rally roll > time.

**Fills.** P&L uses the study model: next 1m bar's option open (previous close if missing → `stale`) ± slippage
(0.3% 09:15–09:45, 0.2% after 15:00, else 0.1%) + fees. When the decision is seen within 90 s of the bar close the bot also
records the live ask/bid (`quote_px`), so live-vs-model is measured leg by leg. Late decisions (restart catch-up) are
model-only and the cycle is flagged `quote_complete = 0`.

**Restarts.** One sequential bar engine replays everything since the last processed bar from Fyers history, so missed
days and weekends are caught up exactly. Parity with the study, bar for bar: NIFTY 34/34 Tier-M cycles (net ₹1,14,054
both), BANKNIFTY 33/33 (net ₹76,284 both).

**Safety.** No order layer. `PAPER_MODE_PUT_BWB=false` (NIFTY) / `PAPER_MODE_PUT_BWB_BANKNIFTY=false` → refuses to
start. `touch cs_fyers/logs/put_bwb_paper.KILL` (or `put_bwb_paper_banknifty.KILL`) → paper-close that index's open
cycle and stop new cycles.
""")
    if tab_stats.open:
        with tab_stats:
            st.markdown(f"**Backtest reference — BWB_V1_X3, {REF['title']}**")
            b = st.columns(5)
            b[0].metric("Net ₹", REF["net"])
            b[1].metric("Win rate", REF["win"])
            b[2].metric("Mean / cycle ₹", REF["mean"])
            b[3].metric("Exit mix", REF["exits"])
            b[4].metric("Return on margin / cycle", REF["rom"])
            st.caption(REF["sub"])
            df = _pd.DataFrame(cycles)
            if df.empty:
                st.info("No cycles journalled yet.")
            else:
                done = df[df.status == "CLOSED"]
                st.markdown("**Paper cycles**")
                k = st.columns(5)
                k[0].metric("Closed cycles", len(done))
                k[1].metric("Net ₹ (model)", f"{done['net_ref'].sum():+,.0f}" if len(done) else "—")
                k[2].metric("Win rate", f"{(done['net_ref'] > 0).mean():.0%}" if len(done) else "—")
                k[3].metric("Mean / cycle ₹", f"{done['net_ref'].mean():+,.0f}" if len(done) else "—", f"backtest {REF['mean']}",
                            delta_color="off")
                qc = done[done.quote_complete == 1]
                k[4].metric("Net ₹ (live quotes)", f"{qc['net_quote'].sum():+,.0f}" if len(qc) else "—",
                            f"{len(qc)} cycles fully quoted", delta_color="off")
                if len(done):
                    st.dataframe(done.groupby("exit_reason").agg(cycles=("net_ref", "size"), net=("net_ref", "sum"),
                                                                 mean=("net_ref", "mean")).round(0).reset_index(),
                                 hide_index=True, width="stretch")
                cols = ["expiry", "status", "shadow", "entry_ts", "S0", "K1", "K2", "K3", "entry_cash", "maxprof", "maxloss",
                        "margin", "rolled", "roll_desc", "exit_ts", "exit_reason", "net_ref", "net_quote", "quote_complete",
                        "stale_fills", "last_bar"]
                st.markdown("**Journal**")
                st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, width="stretch")
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("put_bwb_study/FINDINGS.md")
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(SPIKE_FADE_LOGS / ("put_bwb_paper.log" if idx == "NIFTY" else f"put_bwb_paper_{idx.lower()}.log"))
    if tab_sheet.open:
        with tab_sheet:
            ts_path = Path("/Users/ramakrishna/Developer/options_data/research/put_bwb_study/tearsheet/bwb_v1_x3/index.html")
            if idx != "NIFTY":
                st.info("The tearsheet covers the NIFTY backtest only; BANKNIFTY figures are in the Journal & stats tab and "
                        "FINDINGS F8.")
            if ts_path.exists():
                import streamlit.components.v1 as _components
                _components.html(_dark_tearsheet(ts_path.read_text(encoding="utf-8")), height=1800, scrolling=True)
            else:
                st.warning("Tearsheet not found.")


def _paper_state_strip_vwap(bot: str, state: dict) -> None:
    if not state:
        st.warning("No state file yet — the bot has not run in the cs_fyers launcher.")
        return
    age = None
    try:
        age = (datetime.now() - datetime.fromisoformat(state.get("heartbeat_at", ""))).total_seconds()
    except Exception:
        pass
    opn = state.get("open") or {}
    c = st.columns(6)
    c[0].metric("Process phase", state.get("phase", "?"))
    c[1].metric("Trade date", state.get("trade_date") or state.get("date", "?"))
    c[2].metric("Heartbeat", f"{int(age)}s ago" if age is not None else "—")
    c[3].metric("Open positions", ", ".join(f"{s} {p['opt_sym']}" for s, p in opn.items()) or "flat")
    c[4].metric("Bearish side (CE)", "done" if state.get("bear_side_done") else "watching")
    c[5].metric("Bullish side (PE)", "done" if state.get("bull_side_done") else "watching")
    if age is not None and age > 300 and state.get("phase") == "RUNNING":
        st.error("Heartbeat is stale while phase=RUNNING — check the bot process.")


def render_atm_poc_reversion_panel(ltps: dict):
    """
    Five-tab panel for the ATM Opening-Range POC Reversion Bot:
      Tab 1 — Overview (per-option CE/PE position cards + key metrics)
      Tab 2 — Strategy Flowchart
      Tab 3 — Live Decision State (OR lock / breakout / POC reversion / scale-in gates, per option)
      Tab 4 — Research Findings
      Tab 5 — Performance
    """
    state = _load(STATE_FILES.get("ATM_POC_REVERSION"))
    today_iso = datetime.now().date().isoformat()
    is_today = bool(state) and state.get("date") == today_iso

    st.markdown("## 🤖 ATM POC Reversion Bot")
    st.caption(
        "ATM CE+PE expanding intraday Volume-Profile POC from 09:15, OR locked 09:29 · "
        "breakout beyond OR, confirmed by that bar's CLOSE → mean-reversion to that option's "
        "own live POC (short/long), fill = confirming bar's close · "
        "up to 2 scale-in adds (A=₹15 dist, B=15min gap, C=₹5 price gap) · no-add target ₹30 · "
        "live-only SL ₹60 (2×THRESHOLD, not backtest-validated) · EOD 15:14 · 10 lots · "
        "NIFTY-only · IS Sharpe 3.005 / OOS 13.088 (short-window) · round-2 correction 2026-08-30"
    )

    tab_overview, tab_flow, tab_state, tab_research, tab_perf, tab_logs = st.tabs([
        "📊 Overview",
        "🗺️ Strategy Flowchart",
        "🧠 Live Decision State",
        "📖 Research Findings",
        "📒 Journal & stats",
        "📜 Logs",
    ], on_change="rerun")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 — OVERVIEW
    # ══════════════════════════════════════════════════════════════════════════
    if tab_overview.open:
        with tab_overview:
            if not state or not is_today:
                st.info("🟢 SCANNING — no session data for today yet. Waiting for 09:15 IST session start.")
            else:
                tracks = state.get("tracks", {})
                session_started = state.get("session_started", False)
                updated = state.get("last_update", "")[:19].replace("T", " ")

                any_open = any(
                    (track.get("state") or {}).get(d, {}).get("entered")
                    and not (track.get("state") or {}).get(d, {}).get("closed")
                    for track in tracks.values() for d in ("short", "long")
                )

                if any_open:
                    banner_icon, banner_msg, banner_col = "📌", "IN POSITION — monitoring SL/target/EOD", "#7b61ff"
                elif not session_started:
                    banner_icon, banner_msg, banner_col = "⏳", "WAITING FOR SESSION START (09:15 IST)", "#94a3b8"
                elif not tracks or not all(t.get("or_locked") for t in tracks.values()):
                    banner_icon, banner_msg, banner_col = "🟡", "BUILDING OPENING RANGE (09:15-09:29 IST)", "#fbbf24"
                else:
                    banner_icon, banner_msg, banner_col = "🟢", "SCANNING — waiting for OR breakout", "#00c875"

                st.markdown(
                    f'<div style="background:{banner_col}22;border-left:4px solid {banner_col};'
                    f'padding:10px 16px;border-radius:6px;margin-bottom:12px;">'
                    f'<span style="font-size:1.3em">{banner_icon}</span> '
                    f'<strong style="color:{banner_col};font-size:1.05em">{banner_msg}</strong>'
                    f'<span style="float:right;opacity:.6;font-size:.85em">Updated {updated}</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )

                for opt_type, label in (("CE", "📈 CE Track"), ("PE", "📉 PE Track")):
                    track = tracks.get(opt_type)
                    if not track:
                        continue
                    st.markdown(f"### {label} — {track.get('symbol', '—')}")
                    c1, c2, c3, c4, c5 = st.columns(5)
                    c1.metric("Strike", track.get("strike", "—"))
                    c2.metric("Expiry", track.get("expiry", "—"))
                    or_hi, or_lo = track.get("or_high"), track.get("or_low")
                    c3.metric("OR High / Low", f"{or_hi:.2f} / {or_lo:.2f}" if or_hi is not None and or_lo is not None else "—")
                    poc = track.get("poc_price")
                    c4.metric("Live POC", f"₹{poc:.2f}" if poc is not None else "—")
                    c5.metric("Lot Size", track.get("lot_size", "—"))

                    if track.get("skip_today"):
                        st.warning("Skipped today — opening range invalid or no valid breakout setup.")

                    track_state = track.get("state") or {}
                    had_any_direction = False
                    for direction, side_label in (
                        ("short", "🔴 SHORT (faded upside breakout)"),
                        ("long", "🟢 LONG (faded downside breakout)"),
                    ):
                        st_d = track_state.get(direction)
                        if not st_d or not st_d.get("entered"):
                            continue
                        had_any_direction = True
                        legs = st_d.get("legs", [])
                        qty = sum(leg["qty"] for leg in legs)
                        avg_entry = sum(leg["price"] * leg["qty"] for leg in legs) / qty if qty else 0.0
                        sym = track.get("symbol", "")
                        closed = st_d.get("closed", False)

                        t1, t2, t3, t4, t5 = st.columns(5)
                        t1.metric(side_label, sym)
                        t2.metric("Avg Entry ₹", f"{avg_entry:.2f}")
                        if closed:
                            exit_p = float(st_d.get("exit_price", avg_entry))
                            pnl = ((avg_entry - exit_p) if direction == "short" else (exit_p - avg_entry)) * qty
                            t3.metric("Exit ₹", f"{exit_p:.2f}")
                            t4.metric("P&L", f"₹{pnl:+,.0f}")
                            t5.metric("Reason", st_d.get("exit_reason") or "—")
                        else:
                            ltp = ltps.get(sym, avg_entry)
                            pnl = ((avg_entry - ltp) if direction == "short" else (ltp - avg_entry)) * qty
                            t3.metric("LTP ₹", f"{ltp:.2f}")
                            t4.metric("MTM", f"₹{pnl:+,.0f}")
                            sl_p, tgt = st_d.get("sl_price"), st_d.get("target")
                            t5.metric("SL / Target", f"₹{sl_p:.0f} / ₹{tgt:.0f}" if sl_p is not None and tgt is not None else "—")

                        u1, u2 = st.columns(2)
                        u1.metric("Adds Used", f"{st_d.get('n_adds', 0)} / 2")
                        u2.metric("Legs", ", ".join(leg.get("leg", "?") for leg in legs) or "—")

                    if not had_any_direction:
                        st.caption("No breakout triggered for this option yet today.")

                    st.markdown("---")

                _render_today_trades_detail(_load_today_trades("atm_poc_reversion_bot"))

            with st.expander("📋 Raw state"):
                st.json(state or {})

            if state and state.get("last_update"):
                age_sec, age_label = _staleness(state["last_update"])
                st.caption(f"State file: {age_label} · last_update {state['last_update'][11:19]}")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 — STRATEGY FLOWCHART
    # ══════════════════════════════════════════════════════════════════════════
    if tab_flow.open:
        with tab_flow:
            render_strategy_flowchart(
                "ATM POC Reversion Bot — Execution Logic (per option, CE and PE independent)",
                "Evaluated on every completed 1-minute bar (09:15-15:14 IST), separately for ATM CE and ATM PE.",
                [
                    fc_start("📅 09:15 — Session Open"),
                    fc_action("📚 Resolve NIFTY ATM strike · nearest weekly expiry (min_dte=2) · lot size"),
                    fc_action("📊 09:15-09:29 — Build expanding intraday Volume Profile",
                              "Running POC (price with max traded volume) updates every bar"),
                    fc_check("🔒 09:29 — Opening Range Locked",
                             "OR high / OR low = high/low of the 09:15-09:29 bars"),
                    fc_check("🔍 Bar's wick beyond OR high/low, AND that same bar's CLOSE also beyond it?",
                             "Confirmed-close mechanic: a wick poking past the level is not enough — "
                             "the bar must close beyond it too. Fill price = that bar's close, not the wick."),
                    fc_split("Confirmed ABOVE OR high", fc_node_entry("🔴 SHORT", "fade toward live POC"),
                              "Confirmed BELOW OR low", fc_node_entry("🟢 LONG", "fade toward live POC")),
                    fc_check("📐 Price extends further adverse after entry (same confirmed-close rule)?"),
                    fc_filter("⚖️ Scale-in gates: A (dist to POC ≤ ₹15) AND B (≥15min since last extreme) "
                              "AND C (≥₹5 price gap vs prior extreme)?",
                              no_label="No add — keep running position"),
                    fc_action("➕ Scale-in Add (up to 2 total)",
                              "Re-evaluates target as dynamic once an add occurs"),
                    fc_exit("🎯 Target — no-add THRESHOLD ₹30 move toward POC (or dynamic target post-add)"),
                    fc_exit("🛑 Stop-loss — live-only addition — entry ± 2×THRESHOLD (₹60) adverse"),
                    fc_exit("🏁 EOD 15:14 IST — unconditional close, no exceptions"),
                ],
            )

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 — LIVE DECISION STATE
    # ══════════════════════════════════════════════════════════════════════════
    if tab_state.open:
        with tab_state:
            @st.fragment
            def _refresh_tab_state():
                state = _load(STATE_FILES.get("ATM_POC_REVERSION"))
                if state and is_today and state.get("tracks"):
                    for opt_type, opt_label in (("CE", "📈 CE Track"), ("PE", "📉 PE Track")):
                        track = state["tracks"].get(opt_type)
                        if not track:
                            continue
                        st.markdown(f"#### {opt_label} — {track.get('symbol', '—')}")

                        or_hi, or_lo, poc = track.get("or_high"), track.get("or_low"), track.get("poc_price")
                        metrics = [
                            ("Strike", track.get("strike") or "—"),
                            ("OR High", f"{or_hi:.2f}" if or_hi is not None else "—"),
                            ("OR Low", f"{or_lo:.2f}" if or_lo is not None else "—"),
                            ("Live POC", f"₹{poc:.2f}" if poc is not None else "—"),
                            ("POC Volume", track.get("poc_vol") or "—"),
                            ("Lot Size", track.get("lot_size") or "—"),
                        ]

                        track_state = track.get("state") or {}
                        short_d, long_d = track_state.get("short"), track_state.get("long")
                        any_open = any(
                            d and d.get("entered") and not d.get("closed") for d in (short_d, long_d)
                        )
                        any_closed = any(d and d.get("closed") for d in (short_d, long_d) if d)

                        filters = [
                            ("🔒", "Opening range locked (09:29 IST)", bool(track.get("or_locked")),
                             f"OR {or_hi:.1f}/{or_lo:.1f}" if or_hi is not None and or_lo is not None else "—"),
                            ("🔴", "Upside breakout -> SHORT triggered", bool(short_d),
                             f"extreme={short_d.get('running_extreme'):.2f}" if short_d and short_d.get("running_extreme") is not None else "—"),
                            ("🟢", "Downside breakout -> LONG triggered", bool(long_d),
                             f"extreme={long_d.get('running_extreme'):.2f}" if long_d and long_d.get("running_extreme") is not None else "—"),
                            ("➕", "Scale-in add fired (A+B+C gates)",
                             max((short_d or {}).get("n_adds", 0), (long_d or {}).get("n_adds", 0)) > 0,
                             f"adds={max((short_d or {}).get('n_adds', 0), (long_d or {}).get('n_adds', 0))}"),
                            ("🏁", "Position closed", any_closed,
                             (short_d or long_d or {}).get("exit_reason") or "—"),
                        ]

                        if any_open:
                            readiness = ("📌", "IN POSITION — monitoring SL/target/EOD", "#7b61ff")
                        elif any_closed:
                            readiness = ("✅", "CLOSED FOR TODAY", "#00c875")
                        elif track.get("skip_today"):
                            readiness = ("⏸", "SKIPPED TODAY — invalid OR / no valid setup", "#94a3b8")
                        elif track.get("or_locked"):
                            readiness = ("🟢", "SCANNING — waiting for OR breakout", "#00c875")
                        else:
                            readiness = ("🟡", "BUILDING OPENING RANGE", "#fbbf24")

                        render_decision_state(
                            state, key=f"poc_reversion_{opt_type}",
                            updates_note="written every ~2s while the bot is running",
                            metrics=metrics,
                            filters=filters,
                            readiness=readiness,
                        )
                        st.markdown("---")
                else:
                    st.error("🔌 Bot not running — state file absent. Start the bot to see live decision data.")

            _refresh_tab_state()
    # ── TAB 4 — RESEARCH FINDINGS ────────────────────────────────────────────
    if tab_research.open:
        with tab_research:
            render_research_findings_tab("atm_opening_range_poc_reversion_study/results_summary.md")

    # ── TAB 5 — PERFORMANCE ──────────────────────────────────────────────────
    if tab_logs.open:
        with tab_logs:
            render_bot_log_tab(BOT_LOG_DIR / "atm_poc_reversion_bot.log")

    if tab_perf.open:
        with tab_perf:
            render_bot_performance_tab("atm_poc_reversion_bot")


def render_nifty_ema_spread_panel(ltps: dict):
    _render_ema_spread_panel(
        ltps,
        state_key     = "NIFTY_EMA_SPREAD",
        title         = "NIFTY EMA Spread Bot",
        caption       = ("EMA(5,13) crossover · 15-min NIFTY index bars · 50pt ATM debit spread "
                         "· NRML positional · TP 1.5R · SL 0.05R · 10/10 stages · OOS Sharpe 6.14"),
        underlying    = "NIFTY",
        spread_width  = 50,
        exchange      = "NFO",
        research_path = "index_spread_study/results_summary.md",
        bot_name      = "nifty_ema_spread_bot",
    )


def render_banknifty_ema_spread_panel(ltps: dict):
    _render_ema_spread_panel(
        ltps,
        state_key     = "BANKNIFTY_EMA_SPREAD",
        title         = "BANKNIFTY EMA Spread Bot",
        caption       = ("EMA(5,13) crossover · 15-min BANKNIFTY index bars · 100pt ATM debit spread "
                         "· NRML positional · TP 1.5R · SL 0.05R · Stage 9 confirm · OOS Sharpe 3.00"),
        underlying    = "BANKNIFTY",
        spread_width  = 100,
        exchange      = "NFO",
        research_path = "index_spread_study/results_summary.md",
        bot_name      = "banknifty_ema_spread_bot",
    )


def render_sensex_ema_spread_panel(ltps: dict):
    _render_ema_spread_panel(
        ltps,
        state_key     = "SENSEX_EMA_SPREAD",
        title         = "SENSEX EMA Spread Bot",
        caption       = ("EMA(5,13) crossover · 15-min SENSEX index bars · 100pt ATM debit spread "
                         "· NRML positional · TP 1.5R · SL 0.05R · Stage 9 confirm · OOS Sharpe 2.90"),
        underlying    = "SENSEX",
        spread_width  = 100,
        exchange      = "BFO",
        research_path = "index_spread_study/results_summary.md",
        bot_name      = "sensex_ema_spread_bot",
    )


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

@st.fragment(run_every="5s")
def _render_portfolio_fragment(sym_exchange):
    """Self-refreshing Portfolio Snapshot. Must be called unconditionally at a
    fixed script position in main() — a run_every fragment called only inside a
    conditional branch keeps ticking after nav_view moves away from it, and its
    stale reruns then bleed into whatever page is showing (see incident 2026-09-08).
    """
    if st.session_state.get("nav_view") != "🏠 Dashboard Overview":
        return
    positionbook = _fetch_positionbook_full()
    ltps         = _all_ltps(sym_exchange, pb=positionbook)
    render_portfolio_snapshot({**ltps, **_board_quotes()}, positionbook=positionbook)


def _board_quotes() -> dict[str, float]:
    from live_trading import live_board
    rows, _ = live_board.current_rows(SPIKE_FADE_LOGS, BOT_LOG_DIR, datetime.now())
    return live_board.published_quotes(rows)


@st.fragment(run_every=10)
def _render_bot_strip_fragment():
    """The bot page's Live Board lines. Called unconditionally, like the Overview fragment above."""
    from live_trading import live_board
    key = live_board.PAGES.get(st.session_state.get("nav_view"))
    if key:
        live_board.draw_bot(SPIKE_FADE_LOGS, BOT_LOG_DIR, key)


def _sibling_url(port: int, path: str = "/") -> str:
    """Build a link to another dashboard on the host the browser is using.

    A hardcoded localhost link resolves to the viewing device, so it breaks
    when the dashboard is opened from another machine (e.g. over Tailscale).
    """
    host = "localhost"
    try:
        raw = st.context.headers.get("X-Forwarded-Host") or st.context.headers.get("Host") or ""
        raw = raw.split(",")[0].strip()
        if raw.startswith("["):
            host = raw.split("]")[0] + "]"
        elif raw:
            host = raw.rsplit(":", 1)[0] if raw.count(":") == 1 else raw
    except Exception:
        pass
    return f"http://{host or 'localhost'}:{port}{path}"


def main():
    # Single workspace (fyers_crk consolidated 2026-09-26): no account selector.
    selected_ws_id = next(iter(WORKSPACES))
    st.sidebar.markdown(
        f'<a href="{_sibling_url(8502)}" target="_self" style="display:block;text-align:center;padding:.45rem;'
        'border:1px solid rgba(250,250,250,.3);border-radius:.5rem;text-decoration:none;color:inherit;">'
        '📊 Portfolio dashboard →</a>',
        unsafe_allow_html=True,
    )
    st.sidebar.markdown('---')

    # Re-setup globals based on the selection for the current page run
    global WS_PATHS, WS_ENV, LOGS_DIR, NTS_OBI_LOGS_DIR, REGISTRY_FILE, COMMANDS_FILE, STATE_FILES
    WS_PATHS = get_workspace_paths(selected_ws_id)
    WS_ENV   = get_ws_env(selected_ws_id)

    LOGS_DIR            = WS_PATHS["LOGS_DIR"]
    NTS_OBI_LOGS_DIR    = WS_PATHS["NTS_OBI_LOGS_DIR"]
    # EQUITY_OBI_LOGS_DIR removed — RETIRED 2026-06-19
    REGISTRY_FILE       = WS_PATHS["REGISTRY_FILE"]
    COMMANDS_FILE       = WS_PATHS["COMMANDS_FILE"]
    STATE_FILES         = WS_PATHS["STATE_FILES"]

    # This ensures bot logic pointing to these globals uses the selected workspace
    load_dotenv(WS_PATHS["ROOT"] / ".env")


    # Session-state-backed navigation: each section is its own radio widget,
    # with styled markdown headers between them. on_change callbacks sync the
    # selected item into st.session_state["nav_view"] so all sections stay
    # in agreement about which view is active.
    if "nav_view" not in st.session_state:
        st.session_state["nav_view"] = "🏠 Dashboard Overview"

    _cur = st.session_state["nav_view"]

    def _nav_changed(radio_key: str) -> None:
        val = st.session_state.get(radio_key)
        if val:
            st.session_state["nav_view"] = val

    _GRP_OV  = ["🚦 Live Board", "🏠 Dashboard Overview", "🏭 Bot Fleet Status"]
    _GRP_OPT = [
        "🤖 Nifty BB Call Sell", "🤖 Nifty BB OB", "🤖 Nifty Trend Seller", "🤖 SENSEX Trend Seller",
        "🤖 HTF PO3 Bot", "🤖 BNF BB Opening Candle",
        "🤖 BB Mean Reversion",
        # "🤖 HA Options Bot",  # RETIRED 2026-07-10
        "🤖 NIFTY MACD Map", "🤖 NIFTY EOD Hold", "🤖 MA Cross Seller", "🔬 NTS + OBI Gate",
        "🤖 MACD M2 Sell Options", "🤖 GEX ICT V2",
        "🤖 NIFTY ATM Straddle Scalp", "🤖 ATM POC Reversion",
        "🤖 Straddle Spike-Fade", "🤖 Structure Sell", "🤖 FVG Reversal", "🤖 EMA Cross Sell",
        "🤖 VWAP RSI Div Sell", "🤖 Straddle Scalp (cs_fyers)", "🤖 Time-Value Seller",
        "🤖 Nifty ICT FVG Sweep", "🤖 NIFTY Range Lock", "🤖 Expiry Straddle Sell", "🤖 Open Strangle ±300", "🤖 Open Estimate", "🤖 Open Estimate Sell", "🤖 Second Swing Sell", "🤖 SMC Sweep Sell", "🤖 Open Pair (cs_fyers)", "🤖 BANKNIFTY BB (crk)",
        "🤖 NIFTY Expiry Hourly Straddle",
    ]
    # _GRP_OPT = DAY TRADING bots only (flat by EOD). Positional bots (held
    # overnight / to expiry) live in _GRP_WK / _GRP_MO by holding horizon.
    # Stock trading bots (not screeners) — none active right now; the
    # section header only renders when this list is non-empty.
    _GRP_STKBOT: list[str] = [
        # "🤖 Pre-Open Gap Fade",  # RETIRED 2026-06-24
        # "🔬 Equity OBI",  # RETIRED 2026-06-19
        # "🤖 Gap Fade EOD",   # RETIRED 2026-06-04
        # "🤖 EMA Swing Scanner",  # RETIRED 2026-06-04
    ]
    _GRP_STK = [  # screeners
        "🔬 VP Swing Screener",
        "🔬 VP Swing Screener (Daily)",
        "🔬 NIFTY Microcap Screener",
        "🔬 NIFTY50 Screener",
    ]
    _GRP_WK  = ["📅 NIFTY Iron Fly Weekly", "📅 SENSEX Iron Fly Weekly",
                "📅 NIFTY EMA Spread", "📅 SENSEX EMA Spread",
                "📅 BNF Trend Pullback Positional",  # multi-day, exits on next regime cross
                "🤖 Triple Calendar", "🤖 Straddle + Wing", "🤖 Iron Fly Positional TP",
                "🤖 NIFTY BTST Option Buying"]
    _GRP_MO  = ["📅 BANKNIFTY Iron Fly Monthly", "📆 Flat Blue Line Monthly",
                "📆 BANKNIFTY EMA Spread", "📆 Put BWB", "🤖 BN ATM Carry Sell",
                "🤖 BANKNIFTY BTST Breakout"]
    _GRP_SYS = ["⚙️ Infrastructure", "🎛️ Bot Controls", "🧾 Order Desk"]
    _GRP_ANA = ["📊 Performance Hub"]

    # Nav label -> bot_registry.py "bot" key, so we can filter each bot nav
    # group down to only the bots that actually run in the selected workspace
    # AND are not retired. Labels with no entry here (system/analytics/
    # non-bot items) always show.
    _NAV_LABEL_TO_BOT: dict[str, str] = {
        "🤖 Nifty BB Call Sell":              "nifty_bb_ce_sell_bot",
        "🤖 Nifty BB OB":                     "nifty_bb_overbought_bot",
        "🤖 Nifty Trend Seller":              "nifty_trend_seller_bot",
        "🤖 SENSEX Trend Seller":             "sensex_trend_seller_bot",
        "🤖 HTF PO3 Bot":                     "htf_po3_bot",
        "🤖 BNF BB Opening Candle":           "banknifty_bb_opening_candle_bot",
        "🤖 BB Mean Reversion":               "bb_mean_reversion_bot",
        "🤖 NIFTY MACD Map":                  "nifty_macd_map_bot",
        "🤖 NIFTY EOD Hold":                  "nifty_eod_hold_bot",
        "🤖 MA Cross Seller":                 "nifty_ma_cross_seller_bot",
        "🔬 NTS + OBI Gate":                  "NTS_OBI",
        "🤖 MACD M2 Sell Options":            "macd_m2_sell_options_bot",
        "📅 BNF Trend Pullback Positional":   "banknifty_trend_pullback_positional_bot",
        "🤖 GEX ICT V2":                      "nifty_gex_ict_v2_bot",
        # "🤖 Nifty ICT FVG Sweep":             "nifty_ict_fvg_sweep_bot",  # Migrated to cs_fyers paper-only bot
        "🤖 NIFTY ATM Straddle Scalp":        "nifty_atm_straddle_scalp_bot",
        "🤖 ATM POC Reversion":               "atm_poc_reversion_bot",
        "🔬 VP Swing Screener":               "vp_swing_screener",
        "📅 NIFTY Iron Fly Weekly":           "nifty_iron_fly_weekly_bot",
        "📅 SENSEX Iron Fly Weekly":          "sensex_iron_fly_weekly_bot",
        "📅 NIFTY EMA Spread":                "nifty_ema_spread_bot",
        "📅 SENSEX EMA Spread":               "sensex_ema_spread_bot",
        "📅 BANKNIFTY Iron Fly Monthly":      "banknifty_iron_fly_monthly_bot",
        "📆 Flat Blue Line Monthly":          "flat_blue_line_monthly_bot",
        "📆 BANKNIFTY EMA Spread":            "banknifty_ema_spread_bot",
    }

    def _workspace_status(label: str) -> str | None:
        """Effective status ('live'/'paper'/'retired') for label in the
        selected workspace, or None if unmapped/doesn't run here."""
        if label in _CSF_RETIRED_NAV:
            return "retired"
        bot_name = _NAV_LABEL_TO_BOT.get(label)
        if bot_name is None:
            return None
        meta = _REGISTRY_BOT_META.get(bot_name)
        if meta is None:
            return None
        return _status_in_workspace(meta, selected_ws_id)

    def _shown_in_workspace(label: str) -> bool:
        if label in _CSF_RETIRED_NAV:
            return False
        bot_name = _NAV_LABEL_TO_BOT.get(label)
        if bot_name is None:
            return True
        status = _workspace_status(label)
        return status is not None and status != "retired"

    # Retired bots are pulled out of their normal group into a dedicated
    # "RETIRED BOTS" section instead of disappearing outright, so their
    # historical performance stays reachable from the dashboard.
    _GRP_RETIRED = [
        l for l in _GRP_OPT + _GRP_STKBOT + _GRP_STK + _GRP_WK + _GRP_MO
        if _workspace_status(l) == "retired"
    ]

    _GRP_OPT = [l for l in _GRP_OPT if _shown_in_workspace(l)]
    _GRP_STKBOT = [l for l in _GRP_STKBOT if _shown_in_workspace(l)]
    _GRP_STK = [l for l in _GRP_STK if _shown_in_workspace(l)]
    _GRP_WK  = [l for l in _GRP_WK  if _shown_in_workspace(l)]
    _GRP_MO  = [l for l in _GRP_MO  if _shown_in_workspace(l)]

    from live_trading.order_desk_page import PAGE_BOTS, mode_popup, sidebar_mark

    def _nav_radio(key: str, items: list[str]) -> None:
        # Only the radio holding the active view shows a selected item.
        st.session_state[key] = _cur if _cur in items else None
        st.radio(" ", items, key=key, label_visibility="collapsed",
                 on_change=_nav_changed, args=(key,))

    def _nav_group(key: str, items: list[str]) -> None:
        """One menu section. A bot with a Paper / Live switch gets its own row with a mode mark."""
        run: list[str] = []
        part = 0

        def _flush() -> None:
            nonlocal part
            if run:
                with st.sidebar:
                    _nav_radio(f"{key}_{part}", list(run))
                run.clear()
                part += 1

        for label in items:
            bot = PAGE_BOTS.get(label)
            if not bot:
                run.append(label)
                continue
            _flush()
            with st.sidebar.container(key=f"navrow_{bot}", horizontal=True, vertical_alignment="center",
                                      gap="small"):
                _nav_radio(f"{key}_{bot}", [label])
                if st.button(sidebar_mark(bot), key=f"navmode_{bot}", help="Paper / Live"):
                    mode_popup(label)
        _flush()

    def _sec_hdr(label: str) -> None:
        st.sidebar.markdown(
            f'<div style="color:#00d4ff;font-weight:700;font-size:0.72em;'
            f'letter-spacing:0.10em;padding:10px 4px 3px 4px;'
            f'border-top:1px solid #1e2a45;margin-top:4px">'
            f'{label}</div>',
            unsafe_allow_html=True,
        )

    _nav_group("nav_ov", _GRP_OV)
    st.sidebar.caption("Marks: 🟢 paper · 🔴 live · click to change. No mark: paper only.")

    st.sidebar.markdown(
        f'<a href="{_sibling_url(8502, "/?page=gl_indices")}" target="_self" style="display:block;'
        'text-align:center;padding:.45rem;margin:10px 0 2px;border:1px solid rgba(250,250,250,.3);'
        'border-radius:.5rem;text-decoration:none;color:inherit;">🌍 Global Indices →</a>',
        unsafe_allow_html=True,
    )
    st.sidebar.markdown(
        f'<a href="{_sibling_url(8502, "/?page=nw_news")}" target="_self" style="display:block;'
        'text-align:center;padding:.45rem;margin:4px 0 2px;border:1px solid rgba(250,250,250,.3);'
        'border-radius:.5rem;text-decoration:none;color:inherit;">📰 Portfolio News →</a>',
        unsafe_allow_html=True,
    )
    _sec_hdr("⚡ DAY TRADING BOTS")
    _nav_group("nav_opt", _GRP_OPT)

    _sec_hdr("📅 WEEKLY BOTS (POSITIONAL)")
    _nav_group("nav_wk", _GRP_WK)

    _sec_hdr("📆 MONTHLY BOTS (POSITIONAL)")
    _nav_group("nav_mo", _GRP_MO)

    if _GRP_STKBOT:
        _sec_hdr("📈 STOCK BOTS")
        _nav_group("nav_stkbot", _GRP_STKBOT)

    _sec_hdr("🔬 SCREENERS")
    _nav_group("nav_stk", _GRP_STK)

    _sec_hdr("⚙️ SYSTEM")
    _nav_group("nav_sys", _GRP_SYS)

    _sec_hdr("📊 ANALYTICS")
    _nav_group("nav_ana", _GRP_ANA)

    if _GRP_RETIRED:
        _sec_hdr("🗄️ RETIRED BOTS")
        _nav_group("nav_retired", _GRP_RETIRED)

    view = st.session_state["nav_view"]

    st.sidebar.markdown("---")

    # ── Global Data Fetching ────────────────────────────────────────────────
    # Fetch positionbook once and share it across LTP resolution + overview page
    sym_exchange = _collect_all_open_symbols()
    if view in ("🚦 Live Board", "🏠 Dashboard Overview", "🏭 Bot Fleet Status"):
        # Dashboard Overview / Fleet Status only uses the self-refreshing fragment below, which
        # fetches its own fresh positionbook/ltps internally — skip the duplicate
        # fetch here since nothing in this view's branch uses these values.
        positionbook, ltps = None, {}
    else:
        positionbook = _fetch_positionbook_full()
        ltps         = _all_ltps(sym_exchange, pb=positionbook)   # positionbook first, multiquotes fallback
        ltps         = {**ltps, **_board_quotes()}

    # ── Portfolio Snapshot (self-refreshing fragment) ───────────────────────
    # Called unconditionally at a fixed script position so it never becomes an
    # orphaned run_every fragment when nav_view switches to another page.
    if view == "🏠 Dashboard Overview":
        st.subheader("🏠 Portfolio & System Overview")
    _render_portfolio_fragment(sym_exchange)

    from live_trading.order_desk_page import render_page_switch
    render_page_switch(view)          # Paper / Live box on the pages of bots that can place orders
    _render_bot_strip_fragment()      # status and live P&L, the same as on the Live Board

    # ── View Routing ────────────────────────────────────────────────────────
    if view == "🚦 Live Board":
        from live_trading import live_board
        live_board.render(SPIKE_FADE_LOGS, BOT_LOG_DIR)

    elif view == "🏠 Dashboard Overview":
        pass  # portfolio snapshot fragment above is the whole page

    elif view == "🏭 Bot Fleet Status":
        st.subheader("🏭 Bot Fleet Status")
        render_fleet_status()

    # ── Options Bots ────────────────────────────────────────────────────────
    elif view == "🤖 Nifty BB Call Sell":
        render_bb_ce_sell_panel(ltps)

    elif view == "🤖 Nifty BB OB":
        render_bb_overbought_panel(ltps)

    elif view == "🤖 Nifty Trend Seller":
        render_nts_panel(ltps)

    elif view == "🤖 SENSEX Trend Seller":
        render_sensex_ts_panel(ltps)

    elif view == "🤖 HTF PO3 Bot":
        render_htf_po3_panel(ltps)

    elif view == "🤖 BNF BB Opening Candle":
        render_bnf_bb_opening_candle_panel(ltps)

    elif view == "🤖 BB Mean Reversion":
        render_bb_mean_reversion_panel(ltps)

    elif view == "🤖 NIFTY MACD Map":
        render_nifty_macd_map_panel(ltps)

    elif view == "🤖 NIFTY EOD Hold":
        render_nifty_eod_hold_panel(ltps)

    elif view == "🤖 MA Cross Seller":
        render_nifty_ma_cross_panel(ltps)

    elif view == "🤖 GEX ICT V2":
        render_nifty_gex_ict_v2_panel(ltps)

    elif view == "🤖 Nifty ICT FVG Sweep":
        render_nifty_ict_fvg_sweep_paper_panel(ltps)

    elif view == "🤖 NIFTY ATM Straddle Scalp":
        render_nifty_atm_straddle_scalp_panel(ltps)

    elif view == "🤖 ATM POC Reversion":
        render_atm_poc_reversion_panel(ltps)

    elif view == "🤖 Straddle Spike-Fade":
        render_straddle_spike_fade_panel(ltps)

    elif view == "🤖 Structure Sell":
        render_structure_sell_panel(ltps)

    elif view == "🤖 FVG Reversal":
        render_fvg_reversal_panel(ltps)

    elif view == "🤖 EMA Cross Sell":
        render_ema_cross_sell_panel(ltps)

    elif view == "🤖 VWAP RSI Div Sell":
        render_vwap_rsi_div_sell_panel(ltps)

    elif view == "🤖 Straddle Scalp (cs_fyers)":
        render_straddle_scalp_live_panel(ltps)

    elif view == "🤖 Time-Value Seller":
        render_time_value_sell_panel(ltps)

    elif view == "🤖 NIFTY BTST Option Buying":
        render_nifty_btst_option_buying_panel(ltps)
    elif view == "🤖 BANKNIFTY BTST Breakout":
        render_banknifty_btst_breakout_panel(ltps)
    elif view == "🤖 Iron Fly Positional TP":
        render_iron_fly_pos_tp_panel(ltps)

    elif view == "🤖 Expiry Straddle Sell":
        render_expiry_straddle_sell_panel(ltps)

    elif view == "🤖 Straddle + Wing":
        render_straddle_wing_panel(ltps)

    elif view == "🤖 Triple Calendar":
        render_triple_calendar_panel(ltps)
    elif view == "🤖 Open Strangle ±300":
        render_nifty_open_strangle300_panel(ltps)

    elif view == "🤖 BN ATM Carry Sell":
        render_banknifty_atm_carry_sell_panel(ltps)

    elif view == "🤖 Second Swing Sell":
        render_second_swing_sell_panel(ltps)
    elif view == "🤖 SMC Sweep Sell":
        render_smc_sweep_sell_panel(ltps)
    elif view == "🤖 Open Estimate Sell":
        render_open_estimate_sell_panel(ltps)
    elif view == "🤖 Open Estimate":
        render_open_estimate_panel(ltps)

    elif view == "🤖 Open Pair (cs_fyers)":
        render_open_pair_live_panel(ltps)

    elif view == "🤖 NIFTY Expiry Hourly Straddle":
        render_nifty_expiry_hourly_straddle_panel(ltps)

    elif view == "🤖 BANKNIFTY BB (crk)":
        render_crk_banknifty_bb_panel(ltps)

    elif view == "📆 Put BWB":
        render_put_bwb_panel(ltps)

    elif view == "🔬 NTS + OBI Gate":
        render_nts_obi_panel(ltps)

    elif view == "🤖 MACD M2 Sell Options":
        render_macd_m2_sell_panel(ltps)

    elif view == "📅 BNF Trend Pullback Positional":
        render_bnf_trend_pullback_panel(ltps)

    # ── Stock Bots ───────────────────────────────────────────────────────────
    elif view == "🤖 Pre-Open Gap Fade":
        render_gap_fade_panel(ltps)

    elif view == "🔬 VP Swing Screener":
        render_vp_swing_screener_panel(ltps)

    elif view == "🔬 VP Swing Screener (Daily)":
        render_vp_swing_daily_screener_panel(ltps)

    elif view == "🔬 NIFTY Microcap Screener":
        render_nifty_microcap_screener_panel(ltps)

    elif view == "🔬 NIFTY50 Screener":
        render_nifty50_screener_panel(ltps)

    # "🤖 Gap Fade EOD" — RETIRED 2026-06-04
    # "🤖 EMA Swing Scanner" — RETIRED 2026-06-04

    # "🔬 Equity OBI" — RETIRED 2026-06-19
    # "🤖 HA Options Bot" — RETIRED 2026-07-10

    # ── Weekly Positions ─────────────────────────────────────────────────────
    elif view == "📅 NIFTY Iron Fly Weekly":
        render_iron_fly_panel(ltps)

    elif view == "📅 SENSEX Iron Fly Weekly":
        render_sensex_iron_fly_panel(ltps)

    elif view == "📅 BANKNIFTY Iron Fly Monthly":
        render_bnf_iron_fly_monthly_panel(ltps)

    elif view == "📆 Flat Blue Line Monthly":
        render_flat_blue_line_monthly_panel(ltps)

    elif view == "📅 NIFTY EMA Spread":
        render_nifty_ema_spread_panel(ltps)

    elif view == "📆 BANKNIFTY EMA Spread":
        render_banknifty_ema_spread_panel(ltps)

    elif view == "📅 SENSEX EMA Spread":
        render_sensex_ema_spread_panel(ltps)

    # ── System ───────────────────────────────────────────────────────────────
    elif view == "⚙️ Infrastructure":
        st.subheader("⚙️ System Infrastructure")
        render_heartbeats()

    elif view == "🎛️ Bot Controls":
        from live_trading.order_desk_page import render_trade_mode_control
        render_trade_mode_control()
        st.markdown("---")
        render_bot_controls()

    elif view == "🧾 Order Desk":
        from live_trading.order_desk_page import render_order_desk
        render_order_desk()

    elif view == "🤖 NIFTY Range Lock":
        render_range_lock_panel(ltps)

    # ── Analytics ────────────────────────────────────────────────────────────
    elif view == "📊 Performance Hub":
        render_performance_hub()

    # ── Sidebar: Refresh Controls ────────────────────────────────────────────
    refresh_options = {
        "Off (manual)": None,
        "3 seconds":    3,
        "5 seconds":    5,
        "10 seconds":   10,
        "30 seconds":   30,
        "60 seconds":   60,
    }
    refresh_label = st.sidebar.selectbox(
        "🔄 Auto-Refresh Rate",
        options=list(refresh_options.keys()),
        index=0,   # default: Off
        key="refresh_rate",
    )
    refresh_secs = refresh_options[refresh_label]

    st.sidebar.markdown("---")
    st.sidebar.caption(f"Last Refresh: {datetime.now().strftime('%H:%M:%S')}")
    if refresh_secs is None:
        st.sidebar.caption("⏸ Auto-refresh is **OFF**")
        if st.sidebar.button("⚡ Refresh Now", width='stretch'):
            st.rerun()
    else:
        st.sidebar.caption(f"🔄 Refreshes every **{refresh_secs}s**")

    # ── Auto-refresh (only when enabled) ────────────────────────────────────
    if refresh_secs is not None:
        time.sleep(refresh_secs)
        st.rerun()


if __name__ == "__main__":
    main()
