import asyncio
import json
import math
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import Conflict, OrderQuote, control, equity_order_quote, equity_sample
from sentinel.models import utc_ms
from sentinel.orders import cancel_order, place_conditional
from sentinel.paper import order_reserved
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.strategies.base import Idea
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, quote, store  # noqa: F401
from test_phase13b_active_desk import action_headers

SLIP = CONFIG["paper"]["slippage_bps"] / 10_000
PERP_FEE = CONFIG["paper"]["taker_fee_bps"]["perp"] / 10_000


def test_migration_015_keeps_rows_and_adds_order_tables(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:14]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (4,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (7,1,'f','1','ETHUSDT','binance','perp','LONG','EXECUTED',100,98,104,.5,'f',4,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (31,7,'f','1','ETHUSDT','binance','perp','LONG','OPEN',1,100,98,104,5000,0,0)""")
        before = db.execute("SELECT * FROM paper_positions").fetchall()
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        after = db.execute("SELECT * FROM paper_positions").fetchall()
        assert [row[:len(before[0])] for row in after] == before
        assert db.execute("SELECT tp1_price,tp1_close_pct,tp1_hit,auto_breakeven_on_tp1 FROM paper_positions").fetchone() == (
            None, None, 0, 0)
        base = ("INSERT INTO pending_orders(created_ts_ms,expires_ts_ms,order_type,symbol,venue,market_type,direction,"
                "trigger_price,stop_loss,take_profit,risk_pct,leverage) VALUES ")
        for bad in ("(1,2,'LIMIT','X','v','spot','SHORT',1,2,0.5,1,1)", "(1,2,'LIMIT','X','v','spot','LONG',1,0.5,2,1,5)",
                    "(1,1,'LIMIT','X','v','perp','LONG',1,0.5,2,1,1)", "(1,2,'MARKET','X','v','perp','LONG',1,0.5,2,1,1)",
                    "(1,2,'LIMIT','X','v','perp','LONG',1,0.5,2,NULL,1)"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(base + bad)
        db.execute(base + "(1,2,'LIMIT','X','v','perp','LONG',1,0.5,2,1,1)")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE pending_orders SET status='FILLED'")  # A fill needs its position and time.


def http(db_path, requests, headers=True):
    async def run():
        async with TestServer(create_app(db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            out = []
            for path, payload in requests:
                async with client.post(server.make_url(path), json=payload,
                                       headers=action_headers(server) if headers else {}) as response:
                    body = await response.json() if response.content_type == "application/json" else await response.text()
                    out.append((response.status, body))
            return out
    return asyncio.run(run())


def stock(store, symbol, now, price):
    with store.db:
        save_equity(store.db, stock_quote(symbol, now, price=price))


def sample(store, symbol):
    return equity_order_quote(equity_sample(store.db, symbol))


LIMIT_NVDA = {"symbol": "NVDA", "market_type": "equity_sim", "direction": "LONG", "sizing_mode": "RISK_PCT",
              "risk_pct": 1.0, "stop_loss": 125.0, "take_profit": 140.0, "order_type": "LIMIT", "trigger_price": 128.0}


def test_limit_placement_reserves_margin_and_rejects_bad_orders(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    stock(store, "AMD", now, 131)
    results = http(store.db_path, [
        ("/api/orders/conditional", LIMIT_NVDA),
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "trigger_price": 133.0}),  # pullback above price
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "order_type": "STOP_ENTRY", "trigger_price": 129.0}),
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "stop_loss": 129.0}),  # stop above entry
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "tp1_price": 141.0}),  # TP1 beyond target
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "ttl_hours": 200}),
        ("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD", "order_type": "MARKET"}),
        ("/api/orders/conditional", {**LIMIT_NVDA}),  # duplicate working symbol
    ])
    assert [status for status, _ in results] == [201, 400, 400, 400, 400, 400, 400, 409]
    order = results[0][1]
    assert (order["status"], order["order_type"], order["trigger_price"], order["sizing_mode"]) == (
        "WORKING", "LIMIT", 128.0, "RISK_PCT")
    assert "below the current price" in results[1][1]["error"] and "above the current price" in results[2][1]["error"]
    # 1% risk over a 3.00 stop distance at a 128.00 limit (no slippage on the entry).
    qty = 100 / (128 - 125 * (1 - SLIP))
    assert order["reserved_margin_usd"] == pytest.approx(qty * 128)
    assert order_reserved(store.db) == pytest.approx(order["reserved_margin_usd"])
    status, note = store.db.execute("SELECT status,decision_note FROM trade_proposals WHERE id=?",
                                    (order["proposal_id"],)).fetchone()
    assert status == "APPROVED" and note == f"Working LIMIT order #{order['id']}"
    assert http(store.db_path, [("/api/orders/conditional", LIMIT_NVDA)], headers=False)[0][0] == 403

    # Reservations count against Paper.allocation's portfolio headroom; a fill excludes its own.
    with store.db:
        store.db.execute("UPDATE pending_orders SET reserved_margin_usd=10000 WHERE id=?", (order["id"],))
    probe = equity_order_quote(equity_sample(store.db, "AMD")).quote
    idea = Idea("LONG", 131, 125, 140, .5, "f")
    assert radar.paper.allocation(probe, idea, now, 1.0, leverage=1)[1] == "PORTFOLIO_MARGIN_CAP"
    assert radar.paper.allocation(probe, idea, now, 1.0, leverage=1, exclude_order=order["id"])[1] is None
    (status, body), = http(store.db_path, [("/api/orders/conditional", {**LIMIT_NVDA, "symbol": "AMD"})])
    assert status == 409 and "PORTFOLIO_MARGIN_CAP" in body["error"]

    # Cancelling frees the reservation and resolves the linked proposal.
    results = http(store.db_path, [(f"/api/orders/{order['id']}/cancel", {}), (f"/api/orders/{order['id']}/cancel", {}),
                                   ("/api/orders/999/cancel", {})])
    assert [status for status, _ in results] == [200, 409, 404]
    assert order_reserved(store.db) == 0
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (order["proposal_id"],)).fetchone() == ("REJECTED",)
    assert [row[0] for row in store.db.execute("SELECT event_type FROM audit_log WHERE entity_type='order' ORDER BY id")] == [
        "ORDER_PLACED", "ORDER_CANCELLED"]


def test_working_order_cap(store):
    now = utc_ms()
    runtime(store, now)
    for index in range(10):
        symbol = f"T{index}"
        stock(store, symbol, now, 131)
        place_conditional(store.db, now, {**LIMIT_NVDA, "symbol": symbol, "risk_pct": .01}, sample(store, symbol), CONFIG["paper"])
    stock(store, "ZZ", now, 131)
    with pytest.raises(Conflict, match="10 working orders"):
        place_conditional(store.db, now, {**LIMIT_NVDA, "symbol": "ZZ"}, sample(store, "ZZ"), CONFIG["paper"])


def test_limit_fills_exactly_at_its_price_and_stop_entry_short_pays_slippage(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    stock(store, "AMD", now, 131)
    limit = place_conditional(store.db, now, LIMIT_NVDA, sample(store, "NVDA"), CONFIG["paper"])
    stop = place_conditional(store.db, now, {**LIMIT_NVDA, "symbol": "AMD", "direction": "SHORT", "order_type": "STOP_ENTRY",
                                             "trigger_price": 128.0, "stop_loss": 133.0, "take_profit": 120.0},
                             sample(store, "AMD"), CONFIG["paper"])
    radar.execution_tick(now + 1)
    assert store.db.execute("SELECT count(*) FROM paper_positions").fetchone() == (0,)
    with store.db:  # Execution paused: no trigger fills.
        store.db.execute("UPDATE runtime_settings SET value_json='\"PAUSED\"' WHERE key='execution_mode'")
    stock(store, "NVDA", now + 2, 127.5)
    radar.execution_tick(now + 3)
    assert store.db.execute("SELECT count(*) FROM paper_positions").fetchone() == (0,)
    with store.db:
        store.db.execute("UPDATE runtime_settings SET value_json='\"MANUAL\"' WHERE key='execution_mode'")
    stock(store, "AMD", now + 4, 127.9)
    radar.execution_tick(now + 5)
    rows = {row[0]: row[1:] for row in store.db.execute(
        "SELECT symbol,entry_price,direction,season_id FROM paper_positions")}
    assert rows["NVDA"][0] == 128.0  # Limit price, no improvement from the gap and no slippage.
    bid = 127.9 * (1 - 3 / 10_000)
    assert rows["AMD"][0] == pytest.approx(bid * (1 - SLIP)) and rows["AMD"][1] == "SHORT"
    orders = dict(store.db.execute("SELECT id,status FROM pending_orders").fetchall())
    assert orders == {limit["id"]: "FILLED", stop["id"]: "FILLED"}
    assert order_reserved(store.db) == 0
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (limit["proposal_id"],)).fetchone() == ("EXECUTED",)
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='ORDER_FILLED'").fetchone() == (2,)


def test_proposal_limit_order_outlives_review_window_then_expires(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    ident = emit(store.db, now, stock_quote("NVDA", now), "LONG", "CATALYST", 98)[0]
    ref, stop_loss, target = store.db.execute("SELECT ref_price,stop_loss,take_profit FROM trade_proposals WHERE id=?",
                                              (ident,)).fetchone()
    (status, order), = http(store.db_path, [(f"/api/proposals/{ident}/approve",
                                             {"order_type": "LIMIT", "trigger_price": round(ref * .995, 2), "ttl_hours": 6})])
    assert status == 201 and order["proposal_id"] == ident and order["stop_loss"] == stop_loss
    radar.execution_tick(now + 10)
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (ident,)).fetchone() == ("APPROVED",)
    radar.execution_tick(now + 5 * 3_600_000)  # Past the 4h review window, inside the 6h order.
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (ident,)).fetchone() == ("APPROVED",)
    radar.execution_tick(now + 6 * 3_600_000 + 60_000)
    assert store.db.execute("SELECT status FROM pending_orders").fetchone() == ("EXPIRED",)
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (ident,)).fetchone() == ("EXPIRED",)
    assert order_reserved(store.db) == 0


def reconcile(store, radar):
    starting = 10000.0
    closed, = store.db.execute("SELECT TOTAL(net_pnl_usd) FROM paper_positions WHERE status='CLOSED'").fetchone()
    partial_open, unrealized = store.db.execute(
        "SELECT TOTAL(realized_partial_pnl_usd),TOTAL(unrealized_pnl_usd) FROM paper_positions WHERE status='OPEN'").fetchone()
    assert abs(radar.paper.account().equity - (starting + closed + partial_open + unrealized)) < 1e-6
    last, = store.db.execute("SELECT equity_usd FROM paper_equity_ledger ORDER BY id DESC LIMIT 1").fetchone()
    return last


def test_tp1_partial_breakeven_and_exact_reconciliation(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    place_conditional(store.db, now, {**LIMIT_NVDA, "tp1_price": 134.0, "tp1_close_pct": 50,
                                      "auto_breakeven_on_tp1": True}, sample(store, "NVDA"), CONFIG["paper"])
    stock(store, "NVDA", now + 1, 127.9)
    radar.execution_tick(now + 2)
    pid, qty, tp1, pct, hit, be = store.db.execute(
        "SELECT id,qty,tp1_price,tp1_close_pct,tp1_hit,auto_breakeven_on_tp1 FROM paper_positions").fetchone()
    assert (tp1, pct, hit, be) == (134.0, 50.0, 0, 1)
    stock(store, "NVDA", now + 3, 134.5)
    radar.execution_tick(now + 4)
    remaining, hit, stop, status = store.db.execute("SELECT qty,tp1_hit,stop_loss,status FROM paper_positions").fetchone()
    assert status == "OPEN" and hit == 1 and remaining == pytest.approx(qty / 2)
    assert stop == pytest.approx(128.0 * (1 + SLIP))  # Equity fee is zero: entry plus one slippage.
    partial, = store.db.execute("SELECT close_pct FROM position_partials WHERE position_id=?", (pid,)).fetchone()
    assert partial == 50
    event, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='TP1_HIT_AUTO_BREAKEVEN'").fetchone()
    assert json.loads(event)["previous_stop"] == 125.0
    reconcile(store, radar)
    stock(store, "NVDA", now + 5, 135.0)
    radar.execution_tick(now + 6)  # TP1 never fires twice.
    assert store.db.execute("SELECT count(*) FROM position_partials").fetchone() == (1,)
    stock(store, "NVDA", now + 7, 140.5)
    radar.execution_tick(now + 8)
    assert store.db.execute("SELECT status,exit_reason FROM paper_positions").fetchone() == ("CLOSED", "TAKE_PROFIT")
    last = reconcile(store, radar)
    assert abs(last - radar.paper.account().equity) < 1e-6


def test_tp1_never_loosens_a_tighter_stop_and_perp_breakeven_includes_fees(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    place_conditional(store.db, now, {**LIMIT_NVDA, "tp1_price": 134.0, "tp1_close_pct": 25,
                                      "auto_breakeven_on_tp1": True}, sample(store, "NVDA"), CONFIG["paper"])
    stock(store, "NVDA", now + 1, 127.9)
    radar.execution_tick(now + 2)
    pid, = store.db.execute("SELECT id FROM paper_positions").fetchone()
    stock(store, "NVDA", now + 3, 131.5)
    control(store.db, now + 3, "modify", pid, {"stop_loss": 129.5}, paper_config=CONFIG["paper"])
    stock(store, "NVDA", now + 4, 134.2)
    radar.execution_tick(now + 5)
    assert store.db.execute("SELECT stop_loss,tp1_hit FROM paper_positions").fetchone() == (129.5, 1)
    event, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='TP1_HIT_AUTO_BREAKEVEN'").fetchone()
    assert json.loads(event)["new_stop"] == 129.5
    with pytest.raises(Conflict, match="already filled"):
        control(store.db, now + 6, "modify", pid, {"tp1_price": 136.0}, paper_config=CONFIG["paper"])

    # A perp limit fills at its price and lifts the stop by two taker fees plus slippage.
    later = now + 100
    book = quote("BTCUSDT", later, bid=99.98, ask=100.0)
    store.quote("crypto_perp", later, book)
    perp = place_conditional(store.db, later, {"symbol": "BTCUSDT", "market_type": "perp", "direction": "LONG",
                                               "sizing_mode": "RISK_PCT", "risk_pct": .5, "stop_loss": 98.0,
                                               "take_profit": 103.0, "order_type": "LIMIT", "trigger_price": 99.5,
                                               "tp1_price": 101.0, "auto_breakeven_on_tp1": True, "leverage": 1},
                             OrderQuote(book), CONFIG["paper"])
    assert perp["tp1_close_pct"] == 50.0
    dip = quote("BTCUSDT", later + 10, bid=99.4, ask=99.45)
    radar.runtime.quotes["BTCUSDT", "perp"] = dip
    radar.execution_tick(later + 10)
    entry, = store.db.execute("SELECT entry_price FROM paper_positions WHERE symbol='BTCUSDT'").fetchone()
    assert entry == 99.5
    radar.paper.on_quote(quote("BTCUSDT", later + 20, bid=101.1, ask=101.12))
    stop, hit = store.db.execute("SELECT stop_loss,tp1_hit FROM paper_positions WHERE symbol='BTCUSDT'").fetchone()
    assert hit == 1 and stop == pytest.approx(99.5 * (1 + 2 * PERP_FEE + SLIP))
    reconcile(store, radar)


def test_market_approval_tp1_and_modify_endpoint(store):
    now = utc_ms()
    radar = runtime(store, now)
    stock(store, "NVDA", now, 131)
    ident = emit(store.db, now, stock_quote("NVDA", now), "LONG", "CATALYST", 98)[0]
    ref, target = store.db.execute("SELECT ref_price,take_profit FROM trade_proposals WHERE id=?", (ident,)).fetchone()
    with pytest.raises(ValueError, match="TP1 must be between"):
        control(store.db, now, "approve", ident, {"tp1_price": target + 1})
    tp1 = round((ref + target) / 2, 2)
    control(store.db, now, "approve", ident, {"tp1_price": tp1, "tp1_close_pct": 75, "auto_breakeven_on_tp1": False})
    radar.execution_tick(now + 1)
    pid, price, pct, be = store.db.execute(
        "SELECT id,tp1_price,tp1_close_pct,auto_breakeven_on_tp1 FROM paper_positions").fetchone()
    assert (price, pct, be) == (tp1, 75.0, 0)
    stock(store, "NVDA", now + 2, 131)
    results = http(store.db_path, [(f"/api/positions/{pid}/modify", {"tp1_price": target + 5}),
                                   (f"/api/positions/{pid}/modify", {"tp1_price": round(tp1 + .5, 2), "tp1_close_pct": 25,
                                                                     "auto_breakeven_on_tp1": True}),
                                   (f"/api/positions/{pid}/modify", {"tp1_price": None})])
    assert [status for status, _ in results] == [400, 200, 200]
    assert results[1][1]["tp1_close_pct"] == 25 and results[1][1]["auto_breakeven_on_tp1"] == 1
    assert results[2][1]["tp1_price"] is None and results[2][1]["auto_breakeven_on_tp1"] == 0
    snapshot = dashboard_snapshot(store.db, now + 3)
    assert "tp1_price" in snapshot["open_positions"][0] and snapshot["account"]["reserved_order_margin_usd"] == 0
    assert snapshot["working_orders"] == []
