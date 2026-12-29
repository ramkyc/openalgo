import json
import sqlite3
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from streamlit.testing.v1 import AppTest

from live_trading import live_board as lb  # noqa: E402
from live_trading.shared import bot_status as bs  # noqa: E402

NOW = datetime(2026, 12, 29, 10, 0, 0)  # Tuesday, market open
EVENING = datetime(2026, 12, 29, 17, 0, 0)
EMA = "ema_cross_sell_paper"


def _publish(
    folder: Path,
    bot: str,
    books: list,
    at: datetime = NOW,
    *,
    final: bool = False,
    switch_setting: str = "",
) -> None:
    bs.Publisher(bot, folder, now=lambda: at).publish(
        lambda: books, final=final, switch_setting=switch_setting
    )


def _held(ltp: float | None = 90.0) -> dict:
    return bs.position(
        "CE", [bs.leg("CE", "SELL", 650, 100.0, ltp)], sl=bs.level("+50%", 150.0, ltp)
    )


def _rows(
    tmp_path: Path, now: datetime = NOW, mode: str = bs.SANDBOX, switches: dict | None = None
) -> list[lb.Row]:
    rows, _ = lb.build_rows(tmp_path / "cs", tmp_path / "oa", now, mode, switches)
    return rows


def _one(rows: list, key: str) -> list[lb.Row]:
    return [r for r in rows if r.key == key]


def _dirs(tmp_path: Path) -> tuple[Path, Path]:
    for name in ("cs", "oa"):
        (tmp_path / name).mkdir()
    return tmp_path / "cs", tmp_path / "oa"


def test_helper_writes_atomically_and_never_raises(tmp_path: Path) -> None:
    pub = bs.Publisher("x", tmp_path)
    pub.publish(lambda: [bs.book(bs.WAITING, "soon")])
    assert json.loads((tmp_path / "x_status.json").read_text())["books"][0]["status"] == bs.WAITING
    assert not list(tmp_path.glob("*.tmp"))
    bs.Publisher("y", tmp_path).publish(
        lambda: 1 / 0  # type: ignore[arg-type, return-value]
    )  # a bug in the builder must not reach the bot
    bs.Publisher("z", tmp_path / "missing" / "dir").publish(lambda: [object()])  # type: ignore[list-item]


def test_every_bot_appears_with_nothing_published(tmp_path: Path) -> None:
    _dirs(tmp_path)
    rows = _rows(tmp_path)
    assert {r.key for r in rows} == {b.key for b in lb.ROSTER}
    assert {r.status for r in rows} == {lb.NOT_STARTED}


def test_sort_order_and_money_kept_apart(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    _publish(
        cs,
        EMA,
        [
            bs.book(bs.IN_TRADE, "paper", positions=[_held()], realised_today_rs=100.0),
            bs.book(
                bs.IN_TRADE,
                "live",
                mode=bs.LIVE,
                account_id="fyers-sumana",
                account_label="Fyers (Sumana)",
                lots=1,
                positions=[_held(110.0)],
                realised_today_rs=-50.0,
            ),
        ],
    )
    _publish(
        cs,
        "nifty_range_lock",
        [
            bs.book(bs.WAITING, "09:35", mode=bs.LIVE, account_label="Zerodha", lots=2),
            bs.book(bs.NOT_TODAY, "no", mode=bs.LIVE, account_label="Dhan", lots=1),
        ],
    )
    _publish(cs, "time_value_sell_paper", [bs.book(bs.DONE, "done", realised_today_rs=5.0)])
    _publish(cs, "open_estimate_paper", [bs.book(bs.MISSED, "late")])
    _publish(cs, "nifty_btst_option_buying", [bs.book(bs.ATTENTION, "halted")])
    rows = _rows(tmp_path)
    order = [lb.ORDER.index(r.status) for r in rows]
    assert order == sorted(order)
    assert [r.mode for r in _one(rows, EMA)] == [bs.LIVE, bs.PAPER]
    t = lb.totals(rows)
    assert t["Paper"]["mtm"] == 6500.0 and t["Paper"]["realised"] == 105.0
    assert t["Live"]["mtm"] == -6500.0 and t["Live"]["realised"] == -50.0
    accounts = {a["Account"]: a for a in lb.by_account(rows)}
    assert set(accounts) == {"Fyers (Sumana)", "Zerodha", "Dhan"}
    assert (
        accounts["Fyers (Sumana)"]["Open lots"] == 1
        and accounts["Fyers (Sumana)"]["Open MTM ₹"] == -6500.0
    )


def test_stale_and_unpriced_need_attention_only_while_market_is_open(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    _publish(
        cs,
        EMA,
        [bs.book(bs.IN_TRADE, "held", positions=[_held()])],
        at=datetime(2026, 12, 29, 9, 55),
    )
    assert _one(_rows(tmp_path), EMA)[0].status == bs.ATTENTION
    assert _one(_rows(tmp_path, now=EVENING), EMA)[0].status == bs.IN_TRADE
    _publish(cs, EMA, [bs.book(bs.IN_TRADE, "held", positions=[_held(None)])])
    row = _one(_rows(tmp_path), EMA)[0]
    assert row.status == bs.ATTENTION and row.mtm is None and "no price" in row.headline


def test_deliberate_exit_is_not_stale(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    _publish(cs, EMA, [bs.book(bs.DONE, "finished")], at=datetime(2026, 12, 29, 9, 30), final=True)
    assert _one(_rows(tmp_path), EMA)[0].status == bs.DONE


def test_yesterday_status(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    before = datetime(2026, 12, 28, 15, 30)
    _publish(
        cs,
        "nifty_btst_option_buying",
        [bs.book(bs.IN_TRADE, "carried", positions=[_held()])],
        at=before,
        final=True,
    )
    _publish(cs, EMA, [bs.book(bs.DONE, "finished", realised_today_rs=9.0)], at=before, final=True)
    rows = _rows(tmp_path, now=datetime(2026, 12, 29, 8, 0))
    carried, idle = _one(rows, "nifty_btst_option_buying")[0], _one(rows, EMA)[0]
    assert carried.status == bs.IN_TRADE and carried.note.startswith("as of 28 Dec")
    assert idle.status == lb.NOT_STARTED and idle.realised is None


def test_changed_switch_keeps_the_positions_mode(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    _publish(
        cs,
        "nifty_btst_option_buying",
        [bs.book(bs.IN_TRADE, "held", mode=bs.LIVE, positions=[_held()])],
    )
    row = _one(
        _rows(tmp_path, switches={"nifty_btst_option_buying": "paper"}), "nifty_btst_option_buying"
    )[0]
    assert row.mode == bs.LIVE and row.note == "switch: PAPER from next start"


def test_openalgo_mode_comes_from_openalgo_not_the_bot(tmp_path: Path) -> None:
    _, oa = _dirs(tmp_path)
    key = "nifty_gex_ict_v2_bot"
    _publish(oa, key, [bs.book(bs.WAITING, "break", mode=bs.PAPER)])
    assert _one(_rows(tmp_path, mode=bs.LIVE), key)[0].mode == bs.LIVE
    row = _one(_rows(tmp_path, mode=lb.UNKNOWN_MODE), key)[0]
    assert row.status == bs.ATTENTION
    assert lb.totals([row]) == lb.totals([])


def test_analyzer_setting(tmp_path: Path) -> None:
    db = tmp_path / "openalgo.db"
    assert lb.read_openalgo_mode(db) == lb.UNKNOWN_MODE and not db.exists()
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE settings (id INTEGER PRIMARY KEY, analyze_mode BOOLEAN)")
    for flag, expected in ((1, bs.SANDBOX), (0, bs.LIVE), (None, lb.UNKNOWN_MODE)):
        with con:
            con.execute("DELETE FROM settings")
            con.execute("INSERT INTO settings VALUES (1, ?)", (flag,))
        assert lb.read_openalgo_mode(db) == expected
    con.close()


def test_broken_file_shows_as_attention_without_hiding_others(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    (cs / f"{EMA}_status.json").write_text("{not json")
    rows = _rows(tmp_path)
    assert _one(rows, EMA)[0].status == bs.ATTENTION
    assert len(rows) == len(lb.ROSTER)


def test_basic_line_reads_the_state_file_when_the_journal_is_empty(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    beat = EVENING.isoformat()
    week = {
        "status": "OPEN",
        "expiry": "2026-12-29",
        "qty": 650,
        "ce_sym": "CE",
        "pe_sym": "PE",
        "entry_fill": [138.57, 157.35],
        "wing": {"status": "NONE"},
    }
    states = {
        "nifty_straddle_wing_paper": {"heartbeat_at": beat, "week": week},
        "expiry_straddle_sell_paper": {
            "heartbeat_at": beat,
            "slots": {"0916": {"reason": "not an expiry day (nearest expiry 2027-01-05)"}},
        },
        "nifty_iron_fly_positional_tp": {
            "heartbeat": beat,
            "week": {"skipped": "ENTRY_WINDOW_MISSED"},
        },
    }
    for key, state in states.items():
        (cs / f"{key}_state.json").write_text(json.dumps(state))
    rows = _rows(tmp_path, EVENING)
    wing = _one(rows, "nifty_straddle_wing_paper")[0]
    assert wing.status == bs.IN_TRADE
    assert [leg["entry"] for leg in wing.positions[0]["legs"]] == [138.57, 157.35]
    assert _one(rows, "expiry_straddle_sell_paper")[0].status == bs.NOT_TODAY
    assert _one(rows, "nifty_iron_fly_positional_tp")[0].status == bs.MISSED
    assert _one(rows, "open_estimate_paper")[0].headline == "no record from this bot yet"


def test_an_opened_line_stays_open_when_its_figures_change() -> None:
    def page() -> None:
        import streamlit as st

        from live_trading import live_board as lb
        from live_trading.shared import bot_status as bs

        st.session_state["n"] = st.session_state.get("n", 0) + 1
        row = lb.Row("Bot", "bot", bs.WAITING, f"refresh {st.session_state['n']}", note="detail")
        lb._draw(row)

    app = AppTest.from_function(page).run()
    assert not app.caption
    app.button[0].click().run()
    app.run()
    assert [c.value for c in app.caption] == ["detail"]
    app.button[0].click().run()
    assert not app.caption


def test_expiry_straddle_leg_entries_come_from_its_entry_events(tmp_path: Path) -> None:
    cs, _ = _dirs(tmp_path)
    with closing(sqlite3.connect(cs / "expiry_straddle_sell_paper.db")) as con, con:
        con.execute("CREATE TABLE events (ts TEXT, slot TEXT, kind TEXT, msg TEXT)")
        for slot, tail in (("0916", ""), ("0916F", " wings WCE/WPE ask (7.51, 7.05)")):
            msg = f"K 25350 CE/PE bid (58.7, 53.8) mid (58.85, 53.925) lot 65{tail}"
            con.execute(
                "INSERT INTO events VALUES (?, ?, 'ENTRY', ?)", (NOW.isoformat(), slot, msg)
            )
    straddle = [bs.leg("CE", "SELL", 650, None, 99.0), bs.leg("PE", "SELL", 650, None, 21.0)]
    wings = [bs.leg("WCE", "BUY", 650, None, 10.0), bs.leg("WPE", "BUY", 650, None, 2.0)]
    positions = [{"legs": straddle}, {"legs": [dict(x) for x in straddle] + wings}]
    row = lb.Row(
        "Expiry Straddle", "expiry_straddle_sell_paper", bs.IN_TRADE, "", positions=positions
    )
    lb._fill_straddle_entries([row], cs / "expiry_straddle_sell_paper.db", NOW)
    assert [x["entry"] for x in row.positions[0]["legs"]] == [58.7, 53.8]
    assert [x["entry"] for x in row.positions[1]["legs"]] == [58.7, 53.8, 7.51, 7.05]


def _held_row(**kwargs) -> lb.Row:
    leg = {"symbol": "BNFPE", "side": "BUY", "qty": 180, "entry": 896.2, "ltp": 920.0}
    return lb.Row(
        "BB Mean Reversion",
        "bb_mean_reversion_bot",
        "IN_TRADE",
        "",
        positions=[{"legs": [leg]}],
        **kwargs,
    )


def test_other_pages_take_the_boards_prices():
    assert lb.published_quotes([_held_row()]) == {"BNFPE": 920.0}
    assert lb.open_legs([_held_row()])[0]["MTM ₹"] == 4284.0


def test_yesterdays_price_does_not_override_a_live_quote():
    assert lb.published_quotes([_held_row(note="as of 28 Dec 15:30")]) == {}


def test_every_bot_has_a_page_in_the_menu():
    source = (Path(lb.__file__).parent / "streamlit_dashboard.py").read_text()
    assert set(lb.PAGES.values()) == {bot.key for bot in lb.ROSTER}
    for label in lb.PAGES:
        assert f'elif view == "{label}":' in source


def test_overview_reads_the_fields_bb_mean_reversion_writes():
    source = (Path(lb.__file__).parent / "streamlit_dashboard.py").read_text()
    block = source.split('_add_open("BB Mean Rev"')[0][-700:]
    assert 't.get("entry_opt"' in block and "entry_prem" not in block
    assert '_add_open("BB Mean Rev", sym, "BUY PE"' in source


def test_openalgo_realised_is_net_of_costs(tmp_path):
    with closing(sqlite3.connect(tmp_path / "performance.db")) as con:
        con.execute(
            "CREATE TABLE trades (bot_name TEXT, exit_time TEXT, gross_pnl REAL, net_pnl REAL)"
        )
        con.execute(
            "INSERT INTO trades VALUES ('nifty_gex_ict_v2_bot', '2026-12-29T09:51:00', 715, 522.81)"
        )
        con.execute(
            "INSERT INTO trades VALUES ('nifty_gex_ict_v2_bot', '2026-12-28T15:14:00', 5850, 5696)"
        )
        con.commit()
    (tmp_path / "nifty_gex_ict_v2_bot_status.json").write_text(
        json.dumps(
            {
                "date": "2026-12-29",
                "updated_at": NOW.isoformat(),
                "books": [{"status": "DONE", "realised_today_rs": 715}],
            }
        )
    )
    rows, _ = lb.build_rows(tmp_path, tmp_path, NOW, bs.SANDBOX)
    assert [r.realised for r in rows if r.key == "nifty_gex_ict_v2_bot"] == [522.81]


def test_a_stop_level_already_in_the_text_is_not_repeated():
    lv = {"text": "straddle mid +20% at 135.34", "level": 135.34, "now": 88.0}
    assert lb.level_text(lv) == "straddle mid +20% at 135.34, now 88.00"


def test_a_retired_bots_state_file_is_ignored():
    path = Path("logs/sensex_ema_spread_state.json")
    assert lb.retired_state("SENSEX_EMA_SPREAD", path)
    assert lb.retired_state("BNF_BB_OC", None)
    assert not lb.retired_state("BB_MEAN_REV", Path("logs/bb_mean_reversion_state.json"))


def test_overview_reads_no_state_file_past_the_retirement_check():
    source = (Path(lb.__file__).parent / "streamlit_dashboard.py").read_text()
    overview = source.split("def render_portfolio_snapshot")[1].split("# ── Untracked positions")[0]
    assert "_load(STATE_FILES" not in overview


def test_a_rupee_loss_limit_is_not_repeated_as_a_negative_level():
    lv = {"text": "basket loss ₹26,803", "level": -26802.75, "now": -9548.5}
    assert lb.level_text(lv) == f"basket loss ₹26,803; now at {lb.rupees(-9548.5)}"


def test_a_price_stop_shows_its_level_and_the_price_now():
    lv = {"text": "ask +50%", "level": 278.4, "now": 186.45}
    assert lb.level_text(lv) == "ask +50% at 278.40, now 186.45"


def test_every_trade_date_tile_reads_both_spellings():
    source = (Path(lb.__file__).parent / "streamlit_dashboard.py").read_text()
    tiles = [x for x in source.split("\n") if 'metric("Trade date"' in x]
    assert tiles
    assert all('state.get("trade_date") or state.get("date"' in x for x in tiles)
