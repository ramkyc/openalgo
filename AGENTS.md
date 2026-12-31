## graphify Knowledge Graph

This project has a graphify knowledge graph at `graphify-out/`.

**Rules:**
- Before answering architecture or codebase questions, read `graphify-out/GRAPH_REPORT.md` for god nodes and community structure
- For specific questions, run: `/graphify query "<question>"` to traverse the graph
- After modifying code files in this session, run:
  `python3 -c "from graphify.watch import _rebuild_code; from pathlib import Path; _rebuild_code(Path('.'))"`

## Related Projects

| Project | Path | Purpose |
|---|---|---|
| **options_data** | `~/Developer/options_data/` | Research pipeline, 11-stage backtesting, DuckDB data store |
| **fyers_cs** | `~/Developer/fyers_cs/openalgo/` | THIS repo: OpenAlgo instance (port 5000), sandbox paper bots |
| **cs_fyers** | `~/Developer/cs_fyers/` | Direct Fyers API repo for real and paper bots; every new bot goes there |

The user is slowly moving away from this repo and from OpenAlgo. Do not add new bots here.

**When working on a bot or strategy:** always read `~/Developer/options_data/CLAUDE.md` first.

## Bot journal & stats data — MANDATORY for every new bot (any AI or human)
Applies to Claude Code, Antigravity/Gemini, Codex, Cursor, or anyone else writing a bot. A bot is NOT done until it records, per closed trade, a queryable row with: bot_name (literal registry key), date, symbol/strike/expiry/side/lots, entry+exit timestamps and fill prices, the intended signal price (slippage), an `exit_reason` enum, gross + costs + **net** P&L, and the **signal context at entry** (indicator/filter values, DTE, VIX, regime). Skipped signals go to a decisions/events record. The dashboard must have a "📒 Journal & stats" tab fed by this data (reference: `render_time_value_sell_panel`), and cs_fyers bots must be in `_CSF_FLEET`. Full spec: `~/Developer/fyers_cs/openalgo/docs/trading/deployment-checklist.md` → "Journal & Stats Data Contract". Read it before writing any bot; reject/redo work that lacks it.

## Market data location (2026-12-25)
Market data lives on the SSD at `/Volumes/QuantData/research/` (stocks, futures, options; also `~/Developer/research/data/`). New bots and studies save market data only there; bot state, journals and logs stay with the bot. `~/Developer/options_data` is legacy and read-only. Read `~/Developer/research/docs/DATA_LAYOUT.md` before using or saving data.

## Upgrading OpenAlgo: keep the strategy-wise positions view

Required after every upstream update, before it is called done. It was missed once: upstream's prebuilt `frontend/dist` replaced ours, so the Strategy column and grouping vanished from the screen although the source still had them.

1. Rebuild the page from our source: in `frontend/`, `npm ci && npm run build`. Never keep upstream's `frontend/dist` while our pages differ from upstream's.
2. Run `uv run pytest test/test_frontend_dist_strategy.py` (it reads the built page), and in `frontend/`, `NODE_OPTIONS=--no-experimental-webstorage npx vitest run src/pages/Positions.test.tsx`.
3. Commit the rebuilt `frontend/dist` (new files need `git add -f`; leave out `*.gz` and `*.br`).
4. Open `/positions` and check Settings -> Grouping -> Strategy.

Upstream added its own strategy view after release 2.0.4.4 (commits `522b777f5` and `1cfb93109`). When a release containing it is adopted, take upstream's pages and `frontend/dist` in place of ours, run `uv run upgrade/migrate_all.py`, and change the test to check upstream's version. It has no "Strategy & Underlying" grouping; ask the user before dropping ours.
