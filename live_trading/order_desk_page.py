"""
Order Desk page and the bots' Paper / Live control.

This page sends nothing to a broker itself. It talks to the cs_fyers order desk service on this Mac
(cd ~/Developer/cs_fyers && uv run python -m order_desk.main), which holds the broker adapters, the PIN,
the limits and the journal.
"""
from __future__ import annotations

import os

import pandas as pd
import requests
import streamlit as st

URL = os.environ.get("ORDER_DESK_URL", "http://127.0.0.1:5030")


def _call(method: str, path: str, params: dict | None = None, body: dict | None = None):
    """(data, None) or (None, plain error text). Never retries: a retry could send an order twice."""
    try:
        r = requests.request(method, URL + path, params=params, json=body, headers={"X-Order-Desk": "1"},
                             timeout=90 if path in ("/send", "/preview", "/cancel") else 20)
        data = r.json()
    except requests.RequestException as e:
        return None, f"order desk not reachable: {type(e).__name__}"
    except ValueError:
        return None, "order desk sent an unreadable reply"
    if r.status_code != 200:
        return None, data.get("error", f"HTTP {r.status_code}") if isinstance(data, dict) else f"HTTP {r.status_code}"
    return data, None


def _status():
    status, err = _call("GET", "/status", params={"token": st.session_state.get("od_token", "")})
    if err:
        st.error(err)
        st.code("cd ~/Developer/cs_fyers && uv run python -m order_desk.main", language="bash")
    return status


def _pin_box(status: dict, key: str) -> bool:
    """Show the arming state and PIN entry. True when this browser session is armed."""
    left = status["armed_secs"]
    if left:
        c1, c2 = st.columns([4, 1])
        c1.warning(f"Armed for live actions: {left // 60}:{left % 60:02d} left.")
        if c2.button("Disarm", key=f"disarm_{key}"):
            _call("POST", "/disarm")
            st.session_state.pop("od_token", None)
            st.rerun()
        return True
    if not status["pin_set"]:
        st.info("No PIN yet, so nothing can go live. Set one in a terminal:")
        st.code("cd ~/Developer/cs_fyers && uv run python -m order_desk.security set-pin", language="bash")
        return False
    with st.form(f"arm_{key}", clear_on_submit=True):
        pin = st.text_input("PIN (arms live actions for 5 minutes)", type="password")
        if st.form_submit_button("Arm"):
            data, err = _call("POST", "/arm", body={"pin": pin})
            if err:
                st.error(err)
            else:
                st.session_state["od_token"] = data["token"]
                st.rerun()
    return False


# ── Bots: Paper / Live ───────────────────────────────────────────────────────
def render_trade_mode_control() -> None:
    st.markdown("### 🔀 Paper / Live")
    st.caption("Only bots with a real order path are listed; every other bot is paper by construction. "
               "A change applies the next time the bot starts or takes a new trade, and never while it holds "
               "a position. Going live needs the PIN and the typed confirmation.")
    status = _status()
    if not status:
        return
    modes, err = _call("GET", "/modes")
    if err:
        st.error(err)
        return
    accounts = status["accounts"]
    armed = _pin_box(status, "modes")
    for m in modes:
        bot, live = m["bot"], m["mode"] == "live"
        note = f" · from {m['source']}" if m["source"] != "switch" else f" · set {m['set_at'][:16]}"
        book = m.get("accounts") or [{"broker": m["broker"], "lots": m["lots"]}]
        where = ", ".join(f"{accounts.get(r['broker'], r['broker'])} {r['lots']} lots" for r in book)
        title = f"{'🔴 LIVE' if live else '🟢 PAPER'} · {m['label']} · {where}{note}"
        with st.expander(title):
            if m["error"]:
                st.error(f"Switch file unreadable, so the bot stays on paper: {m['error']}")
            if m["open_position"]:
                st.warning(f"Cannot change now: {m['open_position']}.")
            if m.get("multi"):
                st.caption("Tick each account and set its lots. Live places one trade per ticked account; "
                           "paper stays a single trade at the first ticked account's lots.")
                current = {r["broker"]: r["lots"] for r in book}
                picks = []
                for account in m["brokers"]:
                    c1, c2 = st.columns([3, 1])
                    on = c1.checkbox(accounts.get(account, account), account in current, key=f"tm_on_{bot}_{account}")
                    lots = c2.number_input("Lots", 1, m["max_lots"], current.get(account, m["max_lots"]),
                                           key=f"tm_l_{bot}_{account}", disabled=not on,
                                           label_visibility="collapsed")
                    if on:
                        picks.append({"broker": account, "lots": int(lots)})
            else:
                c1, c2 = st.columns(2)
                broker = c1.selectbox("Account", m["brokers"], index=m["brokers"].index(m["broker"]),
                                      format_func=lambda a: accounts.get(a, a), key=f"tm_b_{bot}")
                lots = c2.number_input("Lots", 1, m["max_lots"], m["lots"], key=f"tm_l_{bot}",
                                       disabled=not m["lots_editable"])
                picks = [{"broker": broker, "lots": int(lots)}]
            untested = [accounts.get(r["broker"], r["broker"]) for r in picks if r["broker"] not in status["tested"]]
            if untested:
                st.info("Not yet passed the one-lot test on the Order Desk page (needed to go live): "
                        + ", ".join(untested))
            confirm = st.text_input(f"To go live, type: LIVE {bot}", key=f"tm_c_{bot}")
            b1, b2 = st.columns(2)
            first = picks[0] if picks else {"broker": m["broker"], "lots": m["lots"]}
            body = {"bot": bot, **first, "accounts": picks, "confirm": confirm,
                    "token": st.session_state.get("od_token")}
            go_live = b1.button("Go LIVE", key=f"tm_live_{bot}",
                                disabled=not (armed and picks and confirm.strip() == f"LIVE {bot}") or untested != []
                                or bool(m["open_position"]))
            to_paper = b2.button("Set to Paper", key=f"tm_paper_{bot}", disabled=not picks or bool(m["open_position"]))
            if go_live or to_paper:
                _, err = _call("POST", "/mode", body={**body, "mode": "live" if go_live else "paper"})
                if err:
                    st.error(err)
                else:
                    st.rerun()


# ── Order ticket ─────────────────────────────────────────────────────────────
def _leg_inputs(i: int, kind: str) -> dict | None:
    c = st.columns([2, 2.2, 2, 1.6, 1.6, 2])
    expiry, strike, opt = "", 0, "EQ"
    if kind == "Stock":
        underlying = c[0].text_input("NSE symbol", key=f"od_sym_{i}", placeholder="SBIN").strip().upper()
    else:
        underlying = c[0].selectbox("Underlying", ["NIFTY", "BANKNIFTY"], key=f"od_u_{i}")
        opt = "FUT"
        expiries, err = _call("GET", "/expiries", params={"underlying": underlying,
                                                          "kind": "FUT" if kind == "Future" else "OPT"})
        if err or not expiries:
            st.error(err or "no expiries")
            return None
        expiry = c[1].selectbox("Expiry", expiries, key=f"od_e_{kind}_{i}")
    if kind == "Option":
        step = 50 if underlying == "NIFTY" else 100
        strike = int(c[2].number_input("Strike", 0, 200000, 0, step, key=f"od_k_{i}"))
        opt = c[3].radio("CE/PE", ["CE", "PE"], key=f"od_o_{i}", horizontal=True)
    side = c[4].radio("Side", ["BUY", "SELL"], key=f"od_s_{i}")
    price = c[5].number_input("Limit price", 0.0, 1000000.0, 0.0, 0.05, key=f"od_p_{kind}_{i}", format="%.2f")
    leg = {"underlying": underlying, "expiry": expiry, "strike": strike, "opt": opt, "side": side, "price": price}
    if not underlying or (kind == "Option" and not strike):
        return None
    q, err = _call("GET", "/quote", params={k: leg[k] for k in ("underlying", "expiry", "strike", "opt")})
    st.caption(err or f"last {q['ltp']} · bid {q['bid']} · ask {q['ask']} · lot {q['lot_size']}")
    return leg


def _preview(ticket: dict) -> None:
    data, err = _call("POST", "/preview", body=ticket)
    st.session_state.pop("od_result", None)
    if err:
        st.session_state.pop("od_preview", None)
        st.error(err)
    else:
        st.session_state["od_preview"] = data


def _show_preview(status: dict) -> None:
    p = st.session_state.get("od_preview")
    if not p:
        return
    live = p["mode"] == "live"
    st.markdown(f"#### Preview · {'🔴 LIVE' if live else '🟢 PAPER'} · valid {p['expires_in']} s")
    st.dataframe(pd.DataFrame(p["legs"])[["side", "symbol", "strike", "opt", "expiry", "price", "ltp", "bid", "ask",
                                          "lot_size"]], hide_index=True, width="stretch")
    for msg in p["problems"]:
        st.error(msg)
    stock = p["legs"][0]["opt"] == "EQ"
    for a in p["accounts"]:
        qty = a["lots"] * p["legs"][0]["lot_size"]
        money = f" · funds ₹{a['funds']:,.0f}, rough need ₹{a.get('need', 0):,.0f}" if a["funds"] is not None else ""
        size = f"{a['lots']} shares" if stock else f"{a['lots']} lots ({qty} qty per leg)"
        line = f"**{a['label']}** · {size}{money}"
        if a["problems"]:
            st.error(f"{line} — will be skipped: {'; '.join(a['problems'])}")
        else:
            st.success(line)
            for w in a["warnings"]:
                st.warning(f"{a['label']}: {w}")
    ready = not p["problems"] and any(not a["problems"] for a in p["accounts"])
    armed = _pin_box(status, "ticket") if live else True
    label = "Confirm: send LIVE orders" if live else "Send paper orders"
    if st.button(label, type="primary", disabled=not (ready and armed), key="od_send"):
        # the preview id doubles as the request id: this preview can be sent at most once
        data, err = _call("POST", "/send", body={"preview_id": p["preview_id"], "request_id": p["preview_id"],
                                                 "token": st.session_state.get("od_token")})
        st.session_state.pop("od_preview", None)
        if err:
            st.session_state["od_result"] = {"error": err}
        else:
            st.session_state["od_result"] = data
        st.rerun()


def _show_result() -> None:
    res = st.session_state.get("od_result")
    if not res:
        return
    if "error" in res:
        st.error(f"{res['error']}. If this was a live send, check Orders below and the broker's app before retrying.")
        return
    st.markdown(f"#### Result · {res['mode']}")
    for a in res["accounts"]:
        (st.success if a["ok"] else st.error)(f"{a['account']}: {'done' if a['ok'] else a['message']}")
        if a["orders"]:
            st.dataframe(pd.DataFrame(a["orders"]), hide_index=True, width="stretch")


def _square_off(account: str, mode: str, legs: list[dict]) -> None:
    """Build the reverse ticket at the touch price and preview it; sending still needs the confirm step."""
    out = []
    for leg in legs:
        q, err = _call("GET", "/quote", params={k: leg[k] for k in ("underlying", "expiry", "strike", "opt")})
        if err:
            st.error(err)
            return
        side = "SELL" if leg["qty"] > 0 else "BUY"
        price = (q["bid"] if side == "SELL" else q["ask"]) or q["ltp"]
        out.append({**{k: leg[k] for k in ("underlying", "expiry", "strike", "opt")}, "side": side, "price": price})
    lots = {abs(leg["qty"]) // leg["lot_size"] for leg in legs}
    if len(lots) != 1:
        st.error("These legs have different quantities: close them one at a time.")
        return
    _preview({"mode": mode, "legs": out, "accounts": [{"account": account, "lots": lots.pop()}]})
    st.rerun()


def _books(status: dict) -> None:
    accounts = status["accounts"]
    account = st.selectbox("Account", list(accounts), format_func=lambda a: accounts[a], key="od_book_acc")
    mode = st.radio("Book", ["paper", "live"], horizontal=True, key="od_book_mode")
    legs, err = _call("GET", "/open_legs", params={"account": account, "mode": mode})
    if err:
        st.error(err)
    else:
        st.markdown("**Open from this desk today** (intraday product)")
        if legs:
            st.dataframe(pd.DataFrame(legs), hide_index=True, width="stretch")
            pick = st.multiselect("Legs to close", [x["symbol"] for x in legs], key="od_close_pick")
            if st.button("Preview square-off", disabled=not pick, key="od_close"):
                _square_off(account, mode, [x for x in legs if x["symbol"] in pick])
        else:
            st.caption("Nothing open.")
    if mode != "live":
        return
    if st.button("Load the broker's orders and positions", key="od_load"):
        st.session_state["od_books"] = (account, _call("GET", "/orders", params={"account": account}),
                                        _call("GET", "/positions", params={"account": account}))
    books = st.session_state.get("od_books")
    if not books or books[0] != account:
        return
    for title, (rows, err) in (("Orders today", books[1]), ("Positions", books[2])):
        st.markdown(f"**{title}**")
        if err or rows is None:
            st.error(err or "could not read from the broker")
        elif rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        else:
            st.caption("None reported. Some brokers also report nothing when the request fails.")
    open_ids = [r["order_id"] for r in (books[1][0] or []) if r["state"] == "OPEN"]
    if open_ids:
        oid = st.selectbox("Resting order to cancel", open_ids, key="od_cancel_id")
        if _pin_box(status, "cancel") and st.button("Cancel this order", key="od_cancel"):
            data, err = _call("POST", "/cancel", body={"account": account, "order_id": oid,
                                                       "token": st.session_state.get("od_token")})
            if err:
                st.error(err)
            else:
                st.success(f"{oid}: {data['state']}")


def render_order_desk() -> None:
    st.markdown("## 🧾 Order Desk")
    st.caption("Limit orders on index options, index futures and NSE stocks to the accounts you tick, as intraday "
               "orders. Buy legs go first. Paper is the default and needs no PIN.")
    status = _status()
    if not status:
        return
    c1, c2 = st.columns([2, 1])
    if status["stopped"]:
        c1.error("All new LIVE orders are stopped. Resuming needs the PIN.")
        if _pin_box(status, "resume") and c2.button("Resume", key="od_resume"):
            _, err = _call("POST", "/resume", body={"token": st.session_state.get("od_token")})
            st.error(err) if err else st.rerun()
    elif c2.button("⛔ Stop all new orders", key="od_stop"):
        _call("POST", "/stop")
        st.rerun()

    accounts, tested = status["accounts"], status["tested"]
    mode = st.radio("Mode", ["paper", "live"], horizontal=True, key="od_mode",
                    format_func=lambda m: "🟢 Paper" if m == "paper" else "🔴 Live")
    k1, k2 = st.columns([3, 1])
    kind = k1.radio("Instrument", ["Option", "Future", "Stock"], horizontal=True, key="od_kind")
    n = k2.number_input("Legs", 1, status["limits"]["max_legs"], 1, key="od_n")
    stock = kind == "Stock"
    legs = [_leg_inputs(i, kind) for i in range(int(n))]
    st.markdown("**Accounts and shares**" if stock else "**Accounts and lots**")
    cap = status["limits"]["max_shares_per_leg" if stock else "max_lots_per_leg"]
    picks = []
    for account, label in accounts.items():
        c = st.columns([3, 2, 5])
        on = c[0].checkbox(label, key=f"od_a_{account}")
        lots = c[1].number_input("Shares" if stock else "Lots", 1, cap, 1,
                                 key=f"od_a{'s' if stock else 'l'}_{account}", label_visibility="collapsed")
        c[2].caption(f"tested {tested[account]}" if account in tested
                     else "live: one-lot, one-leg test only until marked good")
        if on:
            picks.append({"account": account, "lots": int(lots)})
    ok = all(leg and leg["price"] > 0 for leg in legs) and picks
    if st.button("Preview", disabled=not ok, key="od_prev"):
        _preview({"mode": mode, "legs": legs, "accounts": picks})
    _show_preview(status)
    _show_result()

    untested = [a for a in accounts if a not in tested]
    if untested:
        with st.expander("Mark an account's one-lot test as good"):
            st.caption("Only after you have compared the test order with the broker's own app.")
            account = st.selectbox("Account", untested, format_func=lambda a: accounts[a], key="od_t_acc")
            if _pin_box(status, "tested") and st.button("It matched: unlock this account", key="od_t"):
                _, err = _call("POST", "/tested", body={"account": account,
                                                        "token": st.session_state.get("od_token")})
                st.error(err) if err else st.rerun()
    st.markdown("---")
    _books(status)
    st.markdown("---")
    with st.expander("Desk journal (latest 100)"):
        rows, err = _call("GET", "/journal")
        if err:
            st.error(err)
        elif rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        else:
            st.caption("No orders yet.")
