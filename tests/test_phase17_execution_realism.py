import asyncio
import hashlib
import hmac
import json
import os
import sqlite3
import stat
from contextlib import closing
from types import SimpleNamespace
from urllib.parse import parse_qsl

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from sentinel import venues
from sentinel.desk import control, settings
from sentinel.exchange_rules import (parse_exchange_info, quantize_price, quantize_qty_down, save_exchange_filters,
                                     validate_order_filters, walk_orderbook)
from sentinel.integrations import secrets_path, seed_defaults
from sentinel.models import synthetic_quote, utc_ms
from sentinel.paper import transaction
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.reconcile import reconcile_all, reconcile_venue
from sentinel.sanity import SanityResult, SecondaryQuotes, check_price_sanity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.strategies.base import Idea
from sentinel.venues import alpaca_paper as alpaca_module
from sentinel.venues.alpaca_paper import AlpacaPaper
from sentinel.venues.base import VenueOrderResult, assert_demo_url
from sentinel.venues.binance_demo import BinanceDemo
from sentinel.venues.mirror import VenueMirror
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, quote, store  # noqa: F401
from test_phase12b import mover
from test_phase13b_active_desk import action_headers
from test_phase14d_seasons_sim import open_stock

KEY, SECRET = "demoKEY1234567890abcdef", "demoSECRETzyxwvut987654321"


def setting(db, key):
    return json.loads(db.execute("SELECT value_json FROM runtime_settings WHERE key=?", (key,)).fetchone()[0])


# 1. Migration ---------------------------------------------------------------------------------------------------
def test_migration_020_preserves_rows_and_seeds_sim_only(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:19]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO integrations(kind,name,config_json,created_ts_ms,updated_ts_ms) VALUES ('telegram','T','{}',1,1)")
        db.execute("INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json) "
                   "VALUES ('WAL_BLOAT','WARN',5,'big','{}')")
        db.execute("UPDATE paper_risk_state SET soft_pause_reason='FLATTEN_ALL',soft_pause_ts_ms=7")
        before = {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
                  for name in ("integrations", "watchdog_incidents", "paper_risk_state", "paper_positions", "audit_log")}
        settings_before = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall() for name in before} == before
        new = {"venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}
        assert [r for r in db.execute("SELECT * FROM runtime_settings ORDER BY key") if r[0] not in new] == settings_before
        assert (setting(db, "venue_mirror_mode"), setting(db, "max_depth_slippage_bps"),
                setting(db, "max_venue_divergence_pct"), setting(db, "reconcile_auto_pause_on_drift")) == ("SIM_ONLY", 35.0, .75, True)
        for key, value in (("venue_mirror_mode", '"LIVE"'), ("max_depth_slippage_bps", "4"), ("max_venue_divergence_pct", "5.5")):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute("UPDATE runtime_settings SET value_json=? WHERE key=?", (value, key))
        db.execute("UPDATE paper_risk_state SET soft_pause_reason='VENUE_DRIFT'")
        db.execute("INSERT INTO integrations(kind,name,enabled,config_json,created_ts_ms,updated_ts_ms) "
                   "VALUES ('binance_demo','B',0,'{}',1,1)")
        db.execute("INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json) "
                   "VALUES ('NAKED_POSITION','CRITICAL',5,'x','{}')")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("""INSERT INTO venue_orders(venue,symbol,market_type,role,side,order_type,client_order_id,status,
                requested_qty,created_ts_ms,updated_ts_ms) VALUES ('binance','X','perp','ENTRY','BUY','MARKET','c','FILLED',1,1,1)""")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO exchange_filters VALUES ('X','binance','perp','0','0.1',1,5,NULL,1)")


# 2. Precision -------------------------------------------------------------------------------------------------------
def test_decimal_quantization_and_filter_parsing():
    assert quantize_qty_down(0.1 + 0.2, "0.1") == 0.3  # 0.30000000000000004 floors cleanly to 0.3
    assert quantize_qty_down(1.23456789, "0.001") == 1.234 and quantize_qty_down(0.0009, "0.001") == 0.0
    assert quantize_qty_down(57.9, "1") == 57.0
    assert quantize_price(100.123, "0.01", "UP") == 100.13 and quantize_price(100.127, "0.01", "DOWN") == 100.12
    assert quantize_price(0.1 + 0.2, "0.1", "DOWN") == 0.3
    flt = {"step_size": "0.001", "min_qty": 0.001, "min_notional": 5.0}
    assert validate_order_filters(0.0004, 100, flt) == (0.0, "BELOW_MIN_QTY")
    assert validate_order_filters(0.0491, 100, flt) == (0.0, "BELOW_MIN_NOTIONAL")
    assert validate_order_filters(0.0519, 100, flt) == (0.051, None)
    payload = {"symbols": [
        {"symbol": "BTCUSDT", "status": "TRADING", "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.10"}, {"filterType": "LOT_SIZE", "stepSize": "0.001000", "minQty": "0.001"},
            {"filterType": "MIN_NOTIONAL", "notional": "100"}]},
        {"symbol": "ETHUSDT", "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"}, {"filterType": "LOT_SIZE", "stepSize": "0.00010000", "minQty": "0.0001"},
            {"filterType": "NOTIONAL", "minNotional": "5.00000000"}]},
        {"symbol": "OLDUSDT", "status": "BREAK", "filters": []}]}
    rows = parse_exchange_info(payload, "perp")
    assert [(r["symbol"], r["tick_size"], r["step_size"], r["min_qty"], r["min_notional"]) for r in rows] == [
        ("BTCUSDT", "0.1", "0.001", 0.001, 100.0), ("ETHUSDT", "0.01", "0.0001", 0.0001, 5.0)]


def perp_setup(store, now):
    radar = runtime(store, now)
    paper = radar.paper
    idea = Idea("LONG", 100, 98, 105, .5, "t")
    live = quote("DOGEUSDT", now)
    return radar, paper, idea, live


def test_allocation_enforces_exchange_minimums_and_steps(store):
    now = utc_ms()
    _, paper, idea, live = perp_setup(store, now)
    order, reason = paper.allocation(live, idea, now)
    assert reason is None and order[0] != round(order[0], 3)  # no rule cached: unchanged
    with store.db:
        save_exchange_filters(store.db, [{"symbol": "DOGEUSDT", "market_type": "perp", "tick_size": "0.00001",
                                          "step_size": "1", "min_qty": 1.0, "min_notional": 5.0}], now)
    order, reason = paper.allocation(live, idea, now)
    assert reason is None and order[0] == float(int(order[0]))
    with store.db:
        store.db.execute("UPDATE exchange_filters SET min_notional=1e9")
    assert paper.allocation(live, idea, now) == (None, "BELOW_MIN_NOTIONAL")
    with store.db:
        store.db.execute("UPDATE exchange_filters SET min_notional=5, min_qty=1e9")
    assert paper.allocation(live, idea, now) == (None, "BELOW_MIN_QTY")


# 3. Order-book depth ----------------------------------------------------------------------------------------------------
def test_walker_exact_vwap_for_buy_and_sell():
    asks = [(101.0, 2.0), (100.0, 1.0), (102.0, 5.0)]
    fill = walk_orderbook(asks, 2.5, "BUY")
    assert fill.fillable and fill.levels_consumed == 2 and fill.top_price == 100.0
    assert fill.vwap_price == pytest.approx((100 + 101 * 1.5) / 2.5) and fill.slippage_bps == pytest.approx(60.0)
    bids = [(98.0, 1.0), (99.0, 1.0)]
    sell = walk_orderbook(bids, 1.5, "SELL")
    assert sell.vwap_price == pytest.approx((99 + 49) / 1.5)
    assert sell.slippage_bps == pytest.approx((99 - (99 + 49) / 1.5) / 99 * 10_000)
    short = walk_orderbook(asks, 10, "BUY")
    assert not short.fillable and short.available_qty == 8.0


def open_perp(store, radar, symbol, now, *, depth=None, sanity=None, stop=98, target=105):
    ident = emit(store.db, now, mover(symbol, now), "LONG", "MOVER", high_volume=True)[0]
    control(store.db, now + 1, "approve", ident, {"stop_loss": stop, "take_profit": target})
    radar.runtime.quotes[symbol, "perp"] = quote(symbol, now + 2)
    if depth is not None:
        radar.depths[symbol, "perp"] = (now + 2, depth)
    if sanity is not None:
        radar.sanity_checks[symbol] = (now + 2, sanity)
    radar.execution_tick(now + 3)
    return ident


BOOK = {"bids": [(99.98, 1000.0)], "asks": [(100.0, 5.0), (100.05, 10.0), (100.2, 1000.0)]}


def test_depth_fill_records_orderbook_walk_and_rejects_thin_or_expensive_books(store):
    now = utc_ms()
    radar = runtime(store, now)
    open_perp(store, radar, "DOGEUSDT", now, depth=BOOK)
    pid, qty, entry = store.db.execute("SELECT id,qty,entry_price FROM paper_positions").fetchone()
    walked = walk_orderbook(BOOK["asks"], qty, "BUY")
    assert entry == walked.vwap_price and walked.levels_consumed == 3
    fill_model, slip = store.db.execute(
        "SELECT fill_model,simulated_depth_slippage_bps FROM trade_telemetry WHERE position_id=?", (pid,)).fetchone()
    assert fill_model == "orderbook_walk" and slip == pytest.approx(walked.slippage_bps) and 0 < slip < 35
    assert "fill_model=orderbook_walk" in store.db.execute(
        "SELECT note FROM paper_equity_ledger WHERE event_type='OPEN'").fetchone()[0]
    ident = open_perp(store, radar, "XRPUSDT", now + 10, depth={"bids": BOOK["bids"], "asks": [(100.0, 1.0), (101.0, 1e6)]})
    assert store.db.execute("SELECT status,decision_note FROM trade_proposals WHERE id=?", (ident,)).fetchone() == (
        "FAILED", "EXCESSIVE_BOOK_SLIPPAGE")
    ident = open_perp(store, radar, "ADAUSDT", now + 20, depth={"bids": BOOK["bids"], "asks": [(100.0, 3.0)]})
    assert store.db.execute("SELECT status,decision_note FROM trade_proposals WHERE id=?", (ident,)).fetchone() == (
        "FAILED", "INSUFFICIENT_BOOK_DEPTH")
    ident = open_perp(store, radar, "LTCUSDT", now + 30)  # no book: modeled slippage
    pid = store.db.execute("SELECT position_id FROM trade_proposals WHERE id=?", (ident,)).fetchone()[0]
    assert store.db.execute("SELECT fill_model,simulated_depth_slippage_bps FROM trade_telemetry WHERE position_id=?",
                            (pid,)).fetchone() == ("modeled_bps", None)


# 4. Demo host guard ---------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("url", ["https://fapi.binance.com/fapi/v1/order", "https://api.binance.com/api/v3/order",
                                 "https://api.alpaca.markets/v2/orders", "http://demo-fapi.binance.com/fapi/v1/order",
                                 "https://user:pw@demo-fapi.binance.com/x", "https://demo-fapi.binance.com.evil.io/x",
                                 "http://127.0.0.1:8080/fapi/v1/order"])
def test_live_and_lookalike_hosts_are_refused(url):
    with pytest.raises(ValueError, match="strictly forbidden"):
        assert_demo_url(url)


@pytest.mark.parametrize("url", ["https://demo-fapi.binance.com/fapi/v1/order", "https://demo-api.binance.com/api/v3/order",
                                 "https://paper-api.alpaca.markets/v2/orders", "https://data.alpaca.markets/v2/stocks"])
def test_demo_hosts_are_accepted(url):
    assert assert_demo_url(url) == url


def test_adapters_refuse_live_base_urls_before_any_request():
    async def scenario():
        async with aiohttp.ClientSession() as session:
            with pytest.raises(ValueError, match="strictly forbidden"):
                await BinanceDemo(session, KEY, SECRET, fapi="https://fapi.binance.com").test_connection()
            with pytest.raises(ValueError, match="strictly forbidden"):
                await AlpacaPaper(session, KEY, SECRET, trading="https://api.alpaca.markets").test_connection()
    asyncio.run(scenario())


# 5. Mocked venues ------------------------------------------------------------------------------------------------------
class BinanceMock:
    def __init__(self):
        self.calls, self.orders, self.algos, self.positions = [], {}, {}, {}
        self.margin_calls, self.next_id, self.fail_orders = 0, 1000, False
        self.app = web.Application()
        for method, path in (("GET", "/fapi/v2/balance"), ("POST", "/fapi/v1/marginType"), ("POST", "/fapi/v1/leverage"),
                             ("POST", "/fapi/v1/order"), ("GET", "/fapi/v1/order"), ("POST", "/fapi/v1/algoOrder"),
                             ("DELETE", "/fapi/v1/algoOrder"), ("GET", "/fapi/v1/openAlgoOrders"),
                             ("GET", "/fapi/v2/positionRisk"), ("DELETE", "/fapi/v1/algoOpenOrders"),
                             ("DELETE", "/fapi/v1/allOpenOrders")):
            self.app.router.add_route(method, path, self.handle)

    async def handle(self, request):
        raw = request.query_string
        body, signature = raw.rsplit("&signature=", 1)
        if request.headers.get("X-MBX-APIKEY") != KEY or not hmac.compare_digest(
                signature, hmac.new(SECRET.encode(), body.encode(), hashlib.sha256).hexdigest()):
            return web.json_response({"code": -1022, "msg": "Signature for this request is not valid."}, status=400)
        params = dict(parse_qsl(body))
        assert params["recvWindow"] == "5000" and params["timestamp"].isdigit()
        self.calls.append((request.method, request.path, params))
        key = request.method, request.path
        if key == ("GET", "/fapi/v2/balance"):
            return web.json_response([{"asset": "USDT", "balance": "5000.0", "availableBalance": "4800.5"}])
        if key == ("POST", "/fapi/v1/marginType"):
            self.margin_calls += 1
            return web.json_response({"code": -4046, "msg": "No need to change margin type."}, status=400)
        if key == ("POST", "/fapi/v1/leverage"):
            return web.json_response({"leverage": int(params["leverage"]), "symbol": params["symbol"]})
        if key == ("POST", "/fapi/v1/order"):
            if self.fail_orders:
                return web.json_response({"code": -2019, "msg": "Margin is insufficient."}, status=400)
            cid = params["newClientOrderId"]
            if cid in self.orders:
                return web.json_response({"code": -4116, "msg": "ClientOrderId is duplicated."}, status=400)
            qty = float(params["quantity"])
            price = 100.10 if params["side"] == "BUY" else 99.90
            self.next_id += 1
            delta = qty if params["side"] == "BUY" else -qty
            self.positions[params["symbol"]] = self.positions.get(params["symbol"], 0) + delta
            self.orders[cid] = {"orderId": self.next_id, "status": "FILLED", "executedQty": params["quantity"],
                                "avgPrice": f"{price:.2f}", "reduceOnly": params.get("reduceOnly") == "true"}
            return web.json_response(self.orders[cid])
        if key == ("GET", "/fapi/v1/order"):
            return web.json_response(self.orders[params["origClientOrderId"]])
        if key == ("POST", "/fapi/v1/algoOrder"):
            assert params["algoType"] == "CONDITIONAL" and params["closePosition"] == "true"
            assert params["workingType"] == "MARK_PRICE"
            self.next_id += 1
            self.algos[str(self.next_id)] = params
            return web.json_response({"algoId": self.next_id, "clientAlgoId": params["clientAlgoId"], "algoStatus": "NEW"})
        if key == ("DELETE", "/fapi/v1/algoOrder"):
            self.algos.pop(params["algoId"], None)
            return web.json_response({"algoId": int(params["algoId"]), "code": "200"})
        if key == ("GET", "/fapi/v1/openAlgoOrders"):
            return web.json_response([{"algoId": int(i), "symbol": a["symbol"], "orderType": a["type"],
                                       "triggerPrice": a["triggerPrice"], "closePosition": True} for i, a in self.algos.items()])
        if key == ("GET", "/fapi/v2/positionRisk"):
            return web.json_response([{"symbol": s, "positionAmt": str(q), "entryPrice": "100.1"} for s, q in self.positions.items()])
        return web.json_response({"code": 200, "msg": "ok"})


def mirror_on(store, now):
    control(store.db, now, "mode", 0, {"venue_mirror_mode": "SHADOW_MIRROR"})


def test_binance_demo_mirror_lifecycle_signed_idempotent_and_drift(store):
    async def scenario():
        mock = BinanceMock()
        async with TestServer(mock.app) as server, aiohttp.ClientSession() as session:
            base = str(server.make_url("")).rstrip("/")
            adapter = BinanceDemo(session, KEY, SECRET, fapi=base, _allow_test_loopback=True)
            assert (await adapter.test_connection())["balance_usdt"] == 5000.0
            assert "credentials hidden" in repr(adapter) and KEY not in repr(adapter)
            now = utc_ms()
            radar = runtime(store, now)
            mirror_on(store, now)
            with store.db:
                save_exchange_filters(store.db, [{"symbol": "DOGEUSDT", "market_type": "perp", "tick_size": "0.01",
                                                  "step_size": "0.1", "min_qty": 0.1, "min_notional": 5.0}], now)
            open_perp(store, radar, "DOGEUSDT", now + 10)
            pid, qty, entry = store.db.execute("SELECT id,qty,entry_price FROM paper_positions").fetchone()
            mirror = VenueMirror(store.db, {"binance_demo": adapter})
            await mirror.sync(now + 20)
            rows = {r[0]: r[1:] for r in store.db.execute(
                "SELECT role,status,requested_qty,venue_fill_price,sim_vs_venue_slippage_bps,latency_ms,trigger_price,client_order_id "
                "FROM venue_orders WHERE position_id=? ORDER BY id", (pid,))}
            status, req, fill, drift, latency, _, cid = rows["ENTRY"]
            assert (status, cid, fill, req) == ("FILLED", f"snt-{pid}-entry", 100.10, quantize_qty_down(qty, "0.1"))
            assert drift == pytest.approx((100.10 - entry) / entry * 10_000) and latency >= 0
            assert rows["STOP"][0] == "WORKING" and rows["STOP"][5] == 98.0
            assert rows["TAKE_PROFIT"][0] == "WORKING" and rows["TAKE_PROFIT"][5] == 105.0
            assert {a["type"] for a in mock.algos.values()} == {"STOP_MARKET", "TAKE_PROFIT_MARKET"}
            assert mock.margin_calls == 1 and any(p == "/fapi/v1/leverage" for _, p, _ in mock.calls)
            assert store.db.execute("SELECT venue_fill_price,sim_vs_venue_drift_bps FROM trade_telemetry WHERE position_id=?",
                                    (pid,)).fetchone() == (100.10, pytest.approx(drift))
            # Same client id again: the venue refuses the duplicate and the adapter returns the original order.
            again = await adapter.place_market_order("DOGEUSDT", "perp", "BUY", 1.0, f"snt-{pid}-entry")
            assert again.exchange_order_id == str(mock.orders[f"snt-{pid}-entry"]["orderId"])
            # A moved stop is cancel-and-replace (algo orders cannot be modified).
            with store.db:
                store.db.execute("UPDATE paper_positions SET stop_loss=99.123 WHERE id=?", (pid,))
            await mirror.sync(now + 21)  # within 5 s of the last change: no churn
            assert sum(1 for a in mock.algos.values() if a["type"] == "STOP_MARKET") == 1
            await mirror.sync(now + 6_000)
            stops = store.db.execute("SELECT status,trigger_price FROM venue_orders WHERE position_id=? AND role='STOP' ORDER BY id",
                                     (pid,)).fetchall()
            assert stops == [("CANCELLED", 98.0), ("WORKING", 99.13)]  # long stop rounded up to the tick
            assert [a["triggerPrice"] for a in mock.algos.values() if a["type"] == "STOP_MARKET"] == ["99.13"]
            # Partial close, then close.
            with store.db:
                store.db.execute("UPDATE paper_positions SET qty=qty/2 WHERE id=?", (pid,))
            await mirror.sync(now + 12_000)
            partial = store.db.execute("SELECT status,requested_qty FROM venue_orders WHERE role='PARTIAL_CLOSE'").fetchone()
            assert partial[0] == "FILLED" and mock.orders[f"snt-{pid}-pc-0"]["reduceOnly"]
            with store.db:
                store.db.execute("UPDATE paper_positions SET status='CLOSED',closed_ts_ms=?,exit_price=100,exit_reason='SIGNAL_EXIT',"
                                 "gross_pnl_usd=0,net_pnl_usd=0,unrealized_pnl_usd=0 WHERE id=?", (now + 15_000, pid))
            await mirror.sync(now + 16_000)
            assert store.db.execute("SELECT status FROM venue_orders WHERE role='CLOSE'").fetchone() == ("FILLED",)
            assert not mock.algos and abs(mock.positions["DOGEUSDT"]) < 1e-9
            # A definite refusal is recorded and audited, and never touches the local book.
            mock.fail_orders = True
            open_perp(store, radar, "XRPUSDT", now + 20_000)
            await mirror.sync(now + 21_000)
            failed = store.db.execute("SELECT status,error_text FROM venue_orders WHERE symbol='XRPUSDT'").fetchone()
            assert failed[0] == "FAILED" and "-2019" in failed[1] and KEY not in failed[1]
            assert store.db.execute("SELECT status FROM paper_positions WHERE symbol='XRPUSDT'").fetchone() == ("OPEN",)
            assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='VENUE_MIRROR_FAILED'").fetchone() == (1,)
            # Signature check: a wrong secret is refused by the venue.
            bad = BinanceDemo(session, KEY, "wrong-secret-value", fapi=base, _allow_test_loopback=True)
            with pytest.raises(venues.base.VenueError, match="-1022"):
                await bad.test_connection()
    asyncio.run(scenario())


class AlpacaMock:
    def __init__(self):
        self.orders, self.positions, self.patches, self.fail, self.slow = {}, {}, [], False, False
        self.app = web.Application()
        self.app.router.add_get("/v2/account", self.account)
        self.app.router.add_get("/v2/stocks/{symbol}/quotes/latest", self.latest)
        self.app.router.add_post("/v2/orders", self.create)
        self.app.router.add_get("/v2/orders:by_client_order_id", self.by_client)
        self.app.router.add_get("/v2/orders/{id}", self.get)
        self.app.router.add_patch("/v2/orders/{id}", self.patch)
        self.app.router.add_delete("/v2/positions/{symbol}", self.close)
        self.app.router.add_get("/v2/positions", self.list_positions)
        self.app.router.add_get("/v2/orders", self.list_orders)

    def auth(self, request):
        assert request.headers["APCA-API-KEY-ID"] == KEY and request.headers["APCA-API-SECRET-KEY"] == SECRET

    async def account(self, request):
        self.auth(request)
        return web.json_response({"account_blocked": False, "trading_blocked": False, "equity": "100000", "buying_power": "200000"})

    async def latest(self, request):
        self.auth(request)
        assert request.query["feed"] == "iex"
        return web.json_response({"symbol": request.match_info["symbol"], "quote": {"bp": 130.9, "ap": 131.1, "bs": 2, "as": 3}})

    async def create(self, request):
        self.auth(request)
        if self.slow:
            await asyncio.sleep(1)
        if self.fail:
            return web.json_response({"message": "internal error"}, status=500)
        body = await request.json()
        ident = f"ord-{len(self.orders) + 1}"
        legs = [{"id": ident + "-tp", "type": "limit", "status": "held", "symbol": body["symbol"], "limit_price": body["take_profit"]["limit_price"]},
                {"id": ident + "-sl", "type": "stop", "status": "held", "symbol": body["symbol"], "stop_price": body["stop_loss"]["stop_price"]}] \
            if body.get("order_class") == "bracket" else []
        self.orders[ident] = {"id": ident, "client_order_id": body["client_order_id"], "status": "accepted", "symbol": body["symbol"],
                              "qty": body["qty"], "filled_qty": "0", "filled_avg_price": None, "legs": legs, "body": body}
        return web.json_response(self.orders[ident])

    async def by_client(self, request):
        cid = request.query["client_order_id"]
        found = next((o for o in self.orders.values() if o["client_order_id"] == cid), None)
        if found is None:
            return web.json_response({"message": "order not found"}, status=404)
        return web.json_response(found)

    async def get(self, request):
        order = self.orders[request.match_info["id"]]
        order.update(status="filled", filled_qty=order["qty"], filled_avg_price="131.05")
        self.positions[order["symbol"]] = float(order["qty"])
        return web.json_response(order)

    async def patch(self, request):
        body = await request.json()
        self.patches.append((request.match_info["id"], body))
        return web.json_response({"id": request.match_info["id"] + "-r", "status": "accepted", "symbol": "NVDA"})

    async def close(self, request):
        self.positions.pop(request.match_info["symbol"], None)
        return web.json_response({"id": "close-1", "status": "accepted", "symbol": request.match_info["symbol"]})

    async def list_positions(self, request):
        return web.json_response([{"symbol": s, "qty": str(q), "side": "long", "avg_entry_price": "131"} for s, q in self.positions.items()])

    async def list_orders(self, request):
        return web.json_response([])


def test_alpaca_bracket_mirror_iex_quote_and_non_blocking_failures(store, monkeypatch):
    async def scenario():
        mock = AlpacaMock()
        async with TestServer(mock.app) as server, aiohttp.ClientSession() as session:
            base = str(server.make_url("")).rstrip("/")
            adapter = AlpacaPaper(session, KEY, SECRET, trading=base, data=base, _allow_test_loopback=True)
            assert (await adapter.test_connection())["equity"] == 100000.0
            now = utc_ms()
            radar = runtime(store, now)
            radar.adapter_override = {"alpaca_paper": adapter}
            # Live IEX mid replaces the delayed Yahoo price.
            upgraded = await radar.alpaca_upgrade(stock_quote("NVDA", now))
            assert (upgraded["source"], upgraded["price"], upgraded["is_delayed"]) == ("alpaca_iex", 131.0, 0)
            with store.db:
                save_equity(store.db, upgraded)
            sample, meta = radar._resolve_quote("NVDA", "equity_sim", "yahoo", upgraded["received_ts_ms"] + 10)
            assert sample.is_delayed == 0 and meta["quote_source"] == "live_bbo"
            mirror_on(store, now)
            pid = open_stock(store, radar, "AMD", now + 100)
            qty = store.db.execute("SELECT qty FROM paper_positions WHERE id=?", (pid,)).fetchone()[0]
            mirror = VenueMirror(store.db, {"alpaca_paper": adapter})
            await mirror.sync(now + 200)
            entry = store.db.execute("SELECT status,order_type,requested_qty FROM venue_orders WHERE role='ENTRY'").fetchone()
            assert entry == ("WORKING", "BRACKET", float(int(qty)))
            sent = next(iter(mock.orders.values()))["body"]
            assert (sent["order_class"], sent["type"], sent["time_in_force"], sent["qty"]) == ("bracket", "market", "day", str(int(qty)))
            legs = store.db.execute("SELECT role,exchange_order_id,status FROM venue_orders WHERE role IN ('STOP','TAKE_PROFIT') ORDER BY role").fetchall()
            assert legs == [("STOP", "ord-1-sl", "WORKING"), ("TAKE_PROFIT", "ord-1-tp", "WORKING")]
            await mirror.sync(now + 300)  # the fill arrives asynchronously
            assert store.db.execute("SELECT status,venue_fill_price FROM venue_orders WHERE role='ENTRY'").fetchone() == ("FILLED", 131.05)
            with store.db:
                store.db.execute("UPDATE paper_positions SET stop_loss=stop_loss+1 WHERE id=?", (pid,))
            await mirror.sync(now + 10_000)
            assert mock.patches and mock.patches[-1][0] == "ord-1-sl" and "stop_price" in mock.patches[-1][1]
            # A 500 or a timeout leaves the outcome unknown; the local book is untouched.
            mock.fail = True
            pid2 = open_stock(store, radar, "INTC", now + 20_000)
            await mirror.sync(now + 20_100)
            row = store.db.execute("SELECT status,error_text FROM venue_orders WHERE position_id=? AND role='ENTRY'", (pid2,)).fetchone()
            assert row[0] == "SUBMITTED" and row[1].startswith("Outcome unknown") and "500" in row[1]
            mock.fail = False
            await mirror.sync(now + 20_200)  # the venue never received it: a definite failure, safe to leave
            assert store.db.execute("SELECT status,error_text FROM venue_orders WHERE position_id=? AND role='ENTRY'",
                                    (pid2,)).fetchone() == ("FAILED", "Not received by the venue")
            mock.slow = True
            monkeypatch.setattr(alpaca_module, "VENUE_TIMEOUT", aiohttp.ClientTimeout(total=.2))
            pid3 = open_stock(store, radar, "MU", now + 30_000)
            await mirror.sync(now + 30_100)
            row = store.db.execute("SELECT status,error_text FROM venue_orders WHERE position_id=? AND role='ENTRY'", (pid3,)).fetchone()
            assert row[0] == "SUBMITTED" and "unreachable" in row[1]
            assert store.db.execute("SELECT count(*) FROM paper_positions WHERE status='OPEN'").fetchone() == (3,)
    asyncio.run(scenario())


def test_demo_keys_never_leak(store):
    async def scenario():
        now = utc_ms()
        runtime(store, now)
        seed_defaults(store.db, {}, now)
        ident = store.db.execute("SELECT id,enabled FROM integrations WHERE kind='binance_demo'").fetchone()
        assert ident[1] == 0  # seeded disabled
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            async with client.post(server.make_url(f"/api/integrations/{ident[0]}/update"),
                                   json={"secret": {"api_key": KEY, "api_secret": SECRET}, "enabled": True},
                                   headers=action_headers(server)) as response:
                assert response.status == 200
                text = await response.text()
            async with client.get(server.make_url("/api/snapshot")) as response:
                snap = await response.text()
            async with client.post(server.make_url(f"/api/integrations/{ident[0]}/update"),
                                   json={"secret": {"api_key": "x", "api_secret": "y"}}, headers=action_headers(server)) as response:
                assert response.status == 400
        audit_text = json.dumps(store.db.execute("SELECT * FROM audit_log").fetchall())
        for blob in (text, snap, audit_text):
            assert KEY not in blob and SECRET not in blob
        assert "••••" + KEY[-4:] in snap
        path = secrets_path(store.db_path)
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o600 and SECRET in path.read_text()
    asyncio.run(scenario())


# 6. Reconciliation -------------------------------------------------------------------------------------------------------
class FakeVenue:
    def __init__(self, positions, orders, *, stop_fails=False):
        self.positions, self.orders, self.stop_fails = positions, orders, stop_fails
        self.placed, self.cancelled = [], []

    async def fetch_open_state(self):
        return self.positions, self.orders

    async def place_stop(self, symbol, side, qty, price, cid):
        if self.stop_fails:
            raise venues.base.VenueError("Binance Demo 400 -2021: Order would immediately trigger.")
        self.placed.append((symbol, side, qty, price, cid))
        return VenueOrderResult("777", "WORKING")

    async def cancel_open_orders(self, symbol, ids=None):
        self.cancelled.append((symbol, tuple(ids or ())))


def mirrored_position(store, radar, symbol, now):
    open_perp(store, radar, symbol, now)
    pid = store.db.execute("SELECT id FROM paper_positions WHERE symbol=?", (symbol,)).fetchone()[0]
    with store.db:
        store.db.execute("""INSERT INTO venue_orders(position_id,venue,symbol,market_type,role,side,order_type,client_order_id,
            status,requested_qty,filled_qty,created_ts_ms,updated_ts_ms) VALUES (?,'binance_demo',?,'perp','ENTRY','BUY','MARKET',?,
            'FILLED',10,10,?,?)""", (pid, symbol, f"snt-{pid}-entry", now, now))
    return pid


def test_reconcile_repairs_naked_and_cleans_orphans(store):
    now = utc_ms()
    radar = runtime(store, now)
    mirror_on(store, now)
    pid = mirrored_position(store, radar, "DOGEUSDT", now + 10)
    venue = FakeVenue([{"symbol": "DOGEUSDT", "qty": 10.0, "entry_price": 100}],
                      [{"id": "5", "symbol": "OLDUSDT", "kind": "STOP", "protective": True, "trigger": 1.0}])
    run = asyncio.run(reconcile_venue(store.db, "binance_demo", venue, now + 100))
    assert run["status"] == "REPAIRED" and run["orphaned_orders_cancelled"] == 1 and run["naked_positions_count"] == 0
    assert venue.placed == [("DOGEUSDT", "SELL", 10.0, 98.0, f"snt-{pid}-sl-r0")] and venue.cancelled == [("OLDUSDT", ("5",))]
    events = [r[0] for r in store.db.execute("SELECT event_type FROM audit_log WHERE event_type IN "
                                             "('NAKED_POSITION_REPAIRED','ORPHAN_ORDER_CANCELLED') ORDER BY id")]
    assert events == ["NAKED_POSITION_REPAIRED", "ORPHAN_ORDER_CANCELLED"]
    assert store.db.execute("SELECT status,exchange_order_id FROM venue_orders WHERE role='STOP'").fetchone() == ("WORKING", "777")
    assert setting(store.db, "execution_mode") == "MANUAL"


@pytest.mark.parametrize("case", ["naked_repair_fails", "ghost"])
def test_critical_drift_opens_incident_and_pauses(store, case):
    now = utc_ms()
    radar = runtime(store, now)
    mirror_on(store, now)
    if case == "ghost":
        venue = FakeVenue([{"symbol": "PEPEUSDT", "qty": -50.0, "entry_price": 1}], [])
        key = "VENUE_DRIFT"
    else:
        mirrored_position(store, radar, "DOGEUSDT", now + 10)
        venue = FakeVenue([{"symbol": "DOGEUSDT", "qty": 10.0, "entry_price": 100}], [], stop_fails=True)
        key = "NAKED_POSITION"
    alerts = []
    runs = asyncio.run(reconcile_all(store.db, {"binance_demo": venue}, now + 100, alerts.append))
    assert runs[0]["status"] == "DRIFT_DETECTED"
    assert store.db.execute("SELECT check_key,severity,status FROM watchdog_incidents").fetchone() == (key, "CRITICAL", "OPEN")
    assert setting(store.db, "execution_mode") == "PAUSED"
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == ("VENUE_DRIFT",)
    assert any("paused" in alert for alert in alerts)
    # The watchdog's own cycle leaves venue incidents alone; a clean pass resolves it.
    from sentinel.watchdog import Watchdog
    Watchdog(store, started_ts_ms=now).cycle(now + 200)
    assert store.db.execute("SELECT status FROM watchdog_incidents WHERE check_key=?", (key,)).fetchone() == ("OPEN",)
    clean = FakeVenue([{"symbol": "DOGEUSDT", "qty": 10.0, "entry_price": 100}] if case != "ghost" else [],
                      [{"id": "1", "symbol": "DOGEUSDT", "kind": "STOP", "protective": True, "trigger": 98}])
    asyncio.run(reconcile_venue(store.db, "binance_demo", clean, now + 300))
    assert store.db.execute("SELECT status FROM watchdog_incidents WHERE check_key=?", (key,)).fetchone() == ("RESOLVED",)


def test_externally_closed_is_a_warning_and_sim_only_makes_no_calls(store):
    now = utc_ms()
    radar = runtime(store, now)
    venue = FakeVenue([], [])
    assert asyncio.run(reconcile_all(store.db, {"binance_demo": venue}, now)) == []  # SIM_ONLY: nothing runs
    mirror_on(store, now)
    mirrored_position(store, radar, "DOGEUSDT", now + 10)
    run = asyncio.run(reconcile_venue(store.db, "binance_demo", venue, now + 100))
    assert run["status"] == "DRIFT_DETECTED" and run["missing_venue_count"] == 1
    assert store.db.execute("SELECT check_key,severity FROM watchdog_incidents").fetchone() == ("VENUE_DRIFT", "WARN")
    assert setting(store.db, "execution_mode") == "MANUAL"  # a warning does not pause
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='VENUE_POSITION_CLOSED_EXTERNALLY'").fetchone() == (1,)
    view = dashboard_snapshot(store.db, now + 200)["reconciliation"]
    assert view["last_run_by_venue"]["binance_demo"]["status"] == "DRIFT_DETECTED" and view["mode"] == "SHADOW_MIRROR"


def test_reconcile_endpoint_needs_csrf_and_reports_sim_only(store):
    async def scenario():
        now = utc_ms()
        runtime(store, now)
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            async with client.post(server.make_url("/api/reconcile/run"), json={}) as response:
                assert response.status == 403
            async with client.post(server.make_url("/api/reconcile/run"), json={}, headers=action_headers(server)) as response:
                body = await response.json()
                assert response.status == 200 and body["runs"] == [] and "off" in body["message"]
    asyncio.run(scenario())


# 7. Price sanity ------------------------------------------------------------------------------------------------------------
def sanity_server(okx_price=None, bybit_price=None):
    app = web.Application()

    async def okx(request):
        if okx_price is None:
            return web.json_response({"code": "51001", "msg": "Instrument ID does not exist", "data": []}, status=404)
        assert request.query["instId"] == "DOGE-USDT-SWAP"
        return web.json_response({"code": "0", "data": [{"bidPx": str(okx_price - .01), "askPx": str(okx_price + .01), "last": str(okx_price)}]})

    async def bybit(request):
        if bybit_price is None:
            return web.Response(status=404)
        return web.json_response({"retCode": 0, "result": {"list": [{"bid1Price": str(bybit_price), "ask1Price": str(bybit_price), "lastPrice": str(bybit_price)}]}})
    app.router.add_get("/okx", okx)
    app.router.add_get("/bybit", bybit)
    return app


def sanity_check(app, primary):
    async def scenario():
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            quotes = SecondaryQuotes(okx=str(server.make_url("/okx")), bybit=str(server.make_url("/bybit")))
            return await check_price_sanity(session, "DOGEUSDT", primary, .75, quotes)
    return asyncio.run(scenario())


def test_sanity_ok_diverged_and_fail_open():
    ok = sanity_check(sanity_server(okx_price=99.95), 99.99)
    assert (ok.status, ok.secondary_venue) == ("OK", "OKX") and ok.divergence_pct == pytest.approx(0.04 / 99.95 * 100)
    far = sanity_check(sanity_server(okx_price=98.6), 99.99)
    assert far.status == "DIVERGED" and far.divergence_pct == pytest.approx(1.39 / 98.6 * 100)
    fallback = sanity_check(sanity_server(bybit_price=100.0), 99.99)
    assert (fallback.status, fallback.secondary_venue) == ("OK", "Bybit")
    assert sanity_check(sanity_server(), 99.99) == SanityResult("UNAVAILABLE", None, None, None)


def test_divergence_blocks_entry_and_ok_stamps_telemetry(store):
    now = utc_ms()
    radar = runtime(store, now)
    ok = open_perp(store, radar, "DOGEUSDT", now, sanity=SanityResult("OK", "OKX", 99.95, 0.04))
    pid = store.db.execute("SELECT position_id FROM trade_proposals WHERE id=?", (ok,)).fetchone()[0]
    assert store.db.execute("SELECT venue_divergence_pct_entry FROM trade_telemetry WHERE position_id=?", (pid,)).fetchone() == (0.04,)
    blocked = open_perp(store, radar, "XRPUSDT", now + 10, sanity=SanityResult("DIVERGED", "OKX", 98.6, 1.40))
    assert store.db.execute("SELECT status,decision_note,position_id FROM trade_proposals WHERE id=?", (blocked,)).fetchone() == (
        "FAILED", "PRICE_VENUE_DIVERGENCE", None)
    details = json.loads(store.db.execute("SELECT details_json FROM audit_log WHERE entity_id=? AND event_type='PROPOSAL_FAILED'",
                                          (blocked,)).fetchone()[0])
    assert (details["secondary_price"], details["divergence_pct"]) == (98.6, 1.40) and details["primary_price"] == pytest.approx(99.99)
    assert store.db.execute("SELECT check_key,severity FROM watchdog_incidents").fetchone() == ("PRICE_DIVERGENCE", "WARN")
    unavailable = open_perp(store, radar, "ADAUSDT", now + 20, sanity=SanityResult("UNAVAILABLE", None, None, None))
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (unavailable,)).fetchone() == ("EXECUTED",)


def test_settings_validate_realism_controls(store):
    now = utc_ms()
    runtime(store, now)
    current = control(store.db, now, "mode", 0, {"venue_mirror_mode": "SHADOW_MIRROR", "max_depth_slippage_bps": 20,
                                                  "max_venue_divergence_pct": .5, "reconcile_auto_pause_on_drift": False})
    assert (current["venue_mirror_mode"], current["max_depth_slippage_bps"], current["max_venue_divergence_pct"],
            current["reconcile_auto_pause_on_drift"]) == ("SHADOW_MIRROR", 20, .5, False)
    for bad in ({"venue_mirror_mode": "LIVE"}, {"max_depth_slippage_bps": 201}, {"max_venue_divergence_pct": .05},
                {"reconcile_auto_pause_on_drift": "yes"}):
        with pytest.raises(ValueError):
            control(store.db, now, "mode", 0, bad)
