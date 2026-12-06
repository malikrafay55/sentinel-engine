"""Phase 17 demo-execution failure paths, with deterministic scripted venues.

Covers a venue accepting a request before the client times out, a restart between the venue's reply and local
persistence, delayed and out-of-order updates, protective-order failures, reconciliation records and the
SIM_ONLY guarantee. No network.
"""
import asyncio
import json

import pytest

from sentinel.desk import control, settings
from sentinel.models import utc_ms
from sentinel.reconcile import reconcile_all, reconcile_venue
from sentinel.venues.base import VenueError, VenueOrderResult
from sentinel.venues.mirror import MAX_ATTEMPTS, RETRY_MS, VenueMirror
from test_hitl_radar import runtime
from test_paper import store  # noqa: F401
from test_phase17_execution_realism import mirror_on, open_perp


class Crash(BaseException):
    """Stands in for the process dying mid-call: nothing after it runs."""


def timeout():
    return VenueError("Binance Demo unreachable: TimeoutError", ambiguous=True)


class ScriptedVenue:
    """A demo venue whose next replies can be scripted per method."""

    def __init__(self):
        self.calls, self.orders, self.positions, self.script = [], {}, {}, {}
        self.next_id = 500

    def plan(self, method, *outcomes):
        self.script.setdefault(method, []).extend(outcomes)

    def _outcome(self, method):
        queue = self.script.get(method)
        return queue.pop(0) if queue else "ok"

    def _book(self, cid, status, qty, price, conditional=False, **extra):
        self.next_id += 1
        self.orders[cid] = {"id": str(self.next_id), "status": status, "filled": qty if status == "FILLED" else 0.0,
                            "price": price, "conditional": conditional, **extra}
        return self.orders[cid]

    def _result(self, order, latency=7):
        return VenueOrderResult(order["id"], order["status"], order["filled"],
                                order["price"] if order["filled"] else None, latency)

    async def configure_perp(self, symbol, margin_mode, leverage):
        self.calls.append(("configure", symbol))

    async def place_market_order(self, symbol, market_type, side, qty, cid, reduce_only=False):
        self.calls.append(("market", cid, side, qty, reduce_only))
        outcome = self._outcome("market")
        if outcome == "refuse":
            raise VenueError("Binance Demo 400 -2019: Margin is insufficient.", code=-2019, status=400)
        if outcome == "drop":
            raise timeout()  # never reached the venue
        order = self._book(cid, "FILLED", qty, 100.1 if side == "BUY" else 99.9, side=side)
        self.positions[symbol] = self.positions.get(symbol, 0) + (qty if side == "BUY" else -qty)
        if outcome == "accept_then_timeout":
            raise timeout()
        if outcome == "accept_then_crash":
            raise Crash()
        return self._result(order)

    async def place_conditional(self, symbol, side, order_type, trigger, cid):
        self.calls.append(("conditional", cid, order_type, trigger))
        outcome = self._outcome("conditional")
        if outcome == "refuse":
            raise VenueError("Binance Demo 400 -2021: Order would immediately trigger.", code=-2021, status=400)
        order = self._book(cid, "WORKING", 0.0, None, conditional=True, symbol=symbol, kind=order_type)
        if outcome == "accept_then_timeout":
            raise timeout()
        return VenueOrderResult(order["id"], "WORKING", latency_ms=5)

    async def cancel_open_orders(self, symbol, ids=None):
        self.calls.append(("cancel", tuple(ids or ())))
        for order in self.orders.values():
            if order["id"] in (ids or ()):
                order["status"] = "CANCELLED"

    async def find_order(self, symbol, cid, *, conditional=False):
        self.calls.append(("find", cid, conditional))
        outcome = self._outcome("find")
        if outcome == "error":
            raise timeout()
        if isinstance(outcome, VenueOrderResult):
            return outcome
        order = self.orders.get(cid)
        return None if order is None else self._result(order)

    async def fetch_open_state(self):
        self.calls.append(("state",))
        positions = [{"symbol": s, "qty": q, "entry_price": 100.1} for s, q in self.positions.items() if abs(q) > 1e-12]
        orders = [{"id": o["id"], "symbol": o["symbol"], "kind": "STOP" if o["kind"] == "STOP_MARKET" else "TAKE_PROFIT",
                   "protective": True, "trigger": None}
                  for o in self.orders.values() if o["conditional"] and o["status"] == "WORKING"]
        return positions, orders

    async def place_stop(self, symbol, side, qty, price, cid):
        self.calls.append(("stop", cid))
        return VenueOrderResult("900", "WORKING")

    def count(self, kind, cid=None):
        return sum(1 for call in self.calls if call[0] == kind and (cid is None or call[1] == cid))


def rows(store, pid, role=None):
    sql = "SELECT role,status,client_order_id,filled_qty,error_text FROM venue_orders WHERE position_id=?"
    args = [pid]
    if role:
        sql += " AND role=?"
        args.append(role)
    return store.db.execute(sql + " ORDER BY id", args).fetchall()


def setup(store):
    now = utc_ms()
    radar = runtime(store, now)
    mirror_on(store, now)
    open_perp(store, radar, "DOGEUSDT", now + 10)
    pid, qty = store.db.execute("SELECT id,qty FROM paper_positions WHERE symbol='DOGEUSDT'").fetchone()
    return now, radar, pid, qty


def close_locally(store, pid, ts):
    with store.db:
        store.db.execute("UPDATE paper_positions SET status='CLOSED',closed_ts_ms=?,exit_price=100,exit_reason='SIGNAL_EXIT',"
                         "gross_pnl_usd=0,net_pnl_usd=0,unrealized_pnl_usd=0 WHERE id=?", (ts, pid))


def run(coro):
    return asyncio.run(coro)


def test_entry_accepted_before_timeout_is_resolved_without_a_duplicate(store):
    now, _, pid, qty = setup(store)
    venue = ScriptedVenue()
    venue.plan("market", "accept_then_timeout")
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    entry = rows(store, pid, "ENTRY")
    assert len(entry) == 1 and entry[0][1] == "SUBMITTED" and entry[0][4].startswith("Outcome unknown")
    assert venue.count("conditional") == 0  # nothing else is sent while the entry is unknown
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='VENUE_MIRROR_UNCERTAIN'").fetchone() == (1,)
    # Reconciliation sees the venue position but treats it as pending, not as a ghost, and does not pause.
    run_ = run(reconcile_venue(store.db, "binance_demo", venue, now + 25))
    assert run_["status"] == "OK" and json.loads(store.db.execute(
        "SELECT details_json FROM reconciliation_runs WHERE id=?", (run_["id"],)).fetchone()[0])["pending"] == ["DOGEUSDT"]
    assert settings(store.db, now)["execution_mode"] != "PAUSED"
    run(mirror.sync(now + 30))
    assert [r[:2] for r in rows(store, pid)] == [("ENTRY", "FILLED"), ("STOP", "WORKING"), ("TAKE_PROFIT", "WORKING")]
    assert rows(store, pid, "ENTRY")[0][4] is None  # the unknown note clears once resolved
    for later in (now + 40, now + 50, now + 60):  # repeated processing is idempotent
        run(mirror.sync(later))
    assert venue.count("market") == 1 and venue.count("conditional") == 2
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='VENUE_MIRROR_RESOLVED'").fetchone() == (1,)


def test_restart_between_venue_reply_and_local_record_cannot_duplicate_the_entry(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("market", "accept_then_crash")
    with pytest.raises(Crash):
        run(VenueMirror(store.db, {"binance_demo": venue}).sync(now + 20))
    # The intent row was committed before the call, so the restarted engine knows an order may exist.
    assert rows(store, pid, "ENTRY") == [("ENTRY", "SUBMITTED", f"snt-{pid}-entry", 0.0, None)]
    restarted = VenueMirror(store.db, {"binance_demo": venue})
    run(restarted.sync(now + 30))
    run(restarted.sync(now + 40))
    assert venue.count("market") == 1
    assert [r[:2] for r in rows(store, pid)] == [("ENTRY", "FILLED"), ("STOP", "WORKING"), ("TAKE_PROFIT", "WORKING")]


def test_entry_never_received_fails_cleanly_and_lookup_errors_keep_waiting(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("market", "drop")
    venue.plan("find", "error", "error")
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    run(mirror.sync(now + 30))  # lookup fails: still unknown, nothing else sent
    run(mirror.sync(now + 40))
    assert rows(store, pid, "ENTRY")[0][1] == "SUBMITTED" and venue.count("market") == 1
    run(mirror.sync(now + 50))  # lookup works: the venue never had it
    assert rows(store, pid, "ENTRY")[0][1:3] == ("FAILED", f"snt-{pid}-entry")
    assert rows(store, pid, "ENTRY")[0][4] == "Not received by the venue"
    run(mirror.sync(now + 60))
    assert venue.count("market") == 1 and venue.count("conditional") == 0


def test_close_timeout_after_acceptance_is_not_sent_twice(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    close_locally(store, pid, now + 30)
    venue.plan("market", "accept_then_timeout")
    run(mirror.sync(now + 40))
    assert rows(store, pid, "CLOSE")[0][1] == "SUBMITTED"
    run(mirror.sync(now + 50))
    run(mirror.sync(now + 60))
    assert venue.count("market", f"snt-{pid}-close") == 1 and rows(store, pid, "CLOSE")[0][1] == "FILLED"
    assert abs(venue.positions["DOGEUSDT"]) < 1e-12


def test_close_that_never_arrived_retries_with_a_new_client_id_after_a_pause(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    close_locally(store, pid, now + 30)
    venue.plan("market", "refuse")
    run(mirror.sync(now + 40))
    assert rows(store, pid, "CLOSE")[0][1] == "FAILED"
    run(mirror.sync(now + 41))  # within the retry pause: no new order
    assert venue.count("market") == 2
    run(mirror.sync(now + 41 + RETRY_MS))
    closes = rows(store, pid, "CLOSE")
    assert [c[1:3] for c in closes] == [("FAILED", f"snt-{pid}-close"), ("FILLED", f"snt-{pid}-close-1")]
    run(mirror.sync(now + 42 + 2 * RETRY_MS))
    assert venue.count("market") == 3


def test_partial_close_timeout_after_acceptance_is_not_repeated(store):
    now, _, pid, qty = setup(store)
    venue = ScriptedVenue()
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    with store.db:
        store.db.execute("UPDATE paper_positions SET qty=? WHERE id=?", (qty / 2, pid))
    venue.plan("market", "accept_then_timeout")
    run(mirror.sync(now + 30))
    run(mirror.sync(now + 40))  # resolves the first partial instead of sending a second
    run(mirror.sync(now + 50))
    partials = rows(store, pid, "PARTIAL_CLOSE")
    assert len(partials) == 1 and partials[0][1] == "FILLED"
    assert venue.positions["DOGEUSDT"] == pytest.approx(qty / 2)


def test_protective_failures_are_durable_visible_and_bounded(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("conditional", "refuse", "ok", *(["refuse"] * MAX_ATTEMPTS))  # stop fails, target works, stop keeps failing
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    assert [r[:2] for r in rows(store, pid, "STOP")] == [("STOP", "FAILED")]
    assert "-2021" in rows(store, pid, "STOP")[0][4]
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='VENUE_MIRROR_FAILED'").fetchone() == (1,)
    run(mirror.sync(now + 21))  # retry waits
    assert len(rows(store, pid, "STOP")) == 1
    for attempt in range(1, MAX_ATTEMPTS + 1):
        run(mirror.sync(now + 21 + attempt * RETRY_MS))
    stops = rows(store, pid, "STOP")
    assert [s[1] for s in stops] == ["FAILED"] * MAX_ATTEMPTS
    assert [s[2] for s in stops] == [f"snt-{pid}-sl-{i}" for i in range(MAX_ATTEMPTS)]
    incident = store.db.execute("SELECT check_key,severity,status,summary FROM watchdog_incidents").fetchone()
    assert incident[:3] == ("NAKED_POSITION", "CRITICAL", "OPEN") and "after 3 attempts" in incident[3]
    assert rows(store, pid, "TAKE_PROFIT")[0][1] == "WORKING"
    count = venue.count("conditional")
    run(mirror.sync(now + 99 * RETRY_MS))
    assert venue.count("conditional") == count  # bounded: reconciliation takes it from here


def test_protective_accepted_before_timeout_is_found_by_client_id(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("conditional", "accept_then_timeout")
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    assert rows(store, pid, "STOP")[0][1] == "SUBMITTED"
    run(mirror.sync(now + 30))
    assert rows(store, pid, "STOP")[0][1] == "WORKING"
    assert ("find", f"snt-{pid}-sl-0", True) in venue.calls  # conditional orders are looked up as algo orders
    run(mirror.sync(now + 40))
    assert venue.count("conditional") == 2


def test_delayed_and_out_of_order_updates_never_move_an_order_backwards(store):
    now, _, pid, qty = setup(store)
    venue = ScriptedVenue()
    venue.plan("market", "accept_then_timeout")
    venue.plan("find", VenueOrderResult("x1", "PARTIALLY_FILLED", qty / 3, 100.1))
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    run(mirror.sync(now + 30))  # a delayed partial view first
    ident = store.db.execute("SELECT id FROM venue_orders WHERE position_id=? AND role='ENTRY'", (pid,)).fetchone()[0]
    assert rows(store, pid, "ENTRY")[0][1] == "PARTIALLY_FILLED"
    mirror.settle(ident, now + 40, VenueOrderResult("x1", "FILLED", qty, 100.1))
    mirror.settle(ident, now + 35, VenueOrderResult("x1", "WORKING", 0.0, None))  # late, older reply
    mirror.settle(ident, now + 45, VenueOrderResult("x1", "PARTIALLY_FILLED", qty / 3, 100.1))
    assert rows(store, pid, "ENTRY")[0][1] == "FILLED" and rows(store, pid, "ENTRY")[0][3] == pytest.approx(qty)
    updated = store.db.execute("SELECT updated_ts_ms FROM venue_orders WHERE id=?", (ident,)).fetchone()[0]
    assert updated == now + 45  # the timestamp never goes backwards either


def test_reconciliation_records_findings_and_changes_and_critical_drift_pauses(store):
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    run(mirror.sync(now + 20))
    # The venue loses the stop, and holds a position Sentinel never opened.
    for order in venue.orders.values():
        if order.get("kind") == "STOP_MARKET":
            order["status"] = "CANCELLED"
    venue.positions["PEPEUSDT"] = 1000.0
    result = run(reconcile_venue(store.db, "binance_demo", venue, now + 30))
    details = json.loads(store.db.execute("SELECT details_json FROM reconciliation_runs WHERE id=?",
                                          (result["id"],)).fetchone()[0])
    assert result["status"] == "DRIFT_DETECTED"
    assert details["naked"] == ["DOGEUSDT"] and details["repaired"][0]["symbol"] == "DOGEUSDT"
    assert details["ghosts"] == [{"symbol": "PEPEUSDT", "qty": 1000.0}]
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='NAKED_POSITION_REPAIRED'").fetchone() == (1,)
    assert settings(store.db, now)["execution_mode"] == "PAUSED"
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == ("VENUE_DRIFT",)
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='DESK_PAUSED_VENUE_DRIFT'").fetchone() == (1,)


def test_sim_only_makes_no_demo_calls_even_with_unresolved_orders(store):
    now, radar, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("market", "accept_then_timeout")
    run(VenueMirror(store.db, {"binance_demo": venue}).sync(now + 20))
    calls = len(venue.calls)
    control(store.db, now + 30, "mode", 0, {"venue_mirror_mode": "SIM_ONLY"})
    close_locally(store, pid, now + 40)
    mirror = VenueMirror(store.db, {"binance_demo": venue})
    assert run(mirror.sync(now + 50)) == 0
    assert run(reconcile_all(store.db, {"binance_demo": venue}, now + 60)) == []
    radar.adapter_override = {"binance_demo": venue}
    assert run(radar.venue_tick(now + 70, now)) == now
    assert len(venue.calls) == calls


def test_binance_adapter_classifies_ambiguity_and_finds_orders_by_client_id():
    import aiohttp
    from aiohttp import web
    from aiohttp.test_utils import TestServer
    from sentinel.venues import binance_demo
    from sentinel.venues.binance_demo import BinanceDemo
    from test_phase17_execution_realism import KEY, SECRET, BinanceMock

    class Mock(BinanceMock):
        def __init__(self):
            super().__init__()
            self.mode = "ok"
            self.app.router.add_route("GET", "/fapi/v1/algoOrder", self.handle)

        async def handle(self, request):
            if request.method == "POST" and request.path == "/fapi/v1/order" and self.mode != "ok":
                if self.mode == "unknown":
                    return web.json_response({"code": -1007, "msg": "Timeout waiting for response from backend server."},
                                             status=408)
                if self.mode == "slow":  # the venue books the order, then the reply is late
                    reply = await super().handle(request)
                    await asyncio.sleep(1)
                    return reply
                return web.Response(status=503, text="busy")
            if request.method == "GET" and request.path == "/fapi/v1/order":
                cid = dict(p.split("=", 1) for p in request.query_string.split("&"))["origClientOrderId"]
                if cid not in self.orders:
                    return web.json_response({"code": -2013, "msg": "Order does not exist."}, status=400)
            if request.method == "GET" and request.path == "/fapi/v1/algoOrder":
                cid = dict(p.split("=", 1) for p in request.query_string.split("&"))["clientAlgoId"]
                found = next(((i, a) for i, a in self.algos.items() if a["clientAlgoId"] == cid), None)
                if found is None:
                    return web.json_response({"code": -2013, "msg": "Order does not exist."}, status=400)
                return web.json_response({"algoId": int(found[0]), "clientAlgoId": cid, "algoStatus": "NEW"})
            return await super().handle(request)

    async def scenario(monkeypatch_timeout):
        mock = Mock()
        async with TestServer(mock.app) as server, aiohttp.ClientSession() as session:
            base = str(server.make_url("")).rstrip("/")
            adapter = BinanceDemo(session, KEY, SECRET, fapi=base, _allow_test_loopback=True)
            for mode, ambiguous in (("busy", True), ("unknown", True)):
                mock.mode = mode
                with pytest.raises(VenueError) as caught:
                    await adapter.place_market_order("DOGEUSDT", "perp", "BUY", 1.0, f"cid-{mode}")
                assert caught.value.ambiguous is ambiguous
            mock.mode, mock.fail_orders = "ok", True
            with pytest.raises(VenueError) as caught:
                await adapter.place_market_order("DOGEUSDT", "perp", "BUY", 1.0, "cid-refused")
            assert caught.value.ambiguous is False and caught.value.code == -2019
            mock.fail_orders = False
            # Accepted by the venue after the client gave up: ambiguous, then found by client id.
            mock.mode = "slow"
            monkeypatch_timeout()
            with pytest.raises(VenueError) as caught:
                await adapter.place_market_order("DOGEUSDT", "perp", "BUY", 2.0, "cid-slow")
            assert caught.value.ambiguous is True and "unreachable" in str(caught.value)
            found = await adapter.find_order("DOGEUSDT", "cid-slow")
            assert (found.status, found.filled_qty) == ("FILLED", 2.0)
            assert await adapter.find_order("DOGEUSDT", "cid-never") is None
            await adapter.place_conditional("DOGEUSDT", "SELL", "STOP_MARKET", 98.0, "cid-stop")
            algo = await adapter.find_order("DOGEUSDT", "cid-stop", conditional=True)
            assert algo.status == "WORKING" and algo.exchange_order_id
            assert await adapter.find_order("DOGEUSDT", "cid-none", conditional=True) is None

    original = binance_demo.VENUE_TIMEOUT

    def shorten():
        binance_demo.VENUE_TIMEOUT = aiohttp.ClientTimeout(total=.3)
    try:
        asyncio.run(scenario(shorten))
    finally:
        binance_demo.VENUE_TIMEOUT = original


def test_failed_protection_and_unknown_orders_show_in_the_dashboard(store):
    from sentinel.web import dashboard_snapshot
    from test_paper import CONFIG
    now, _, pid, _ = setup(store)
    venue = ScriptedVenue()
    venue.plan("conditional", "refuse", "accept_then_timeout")
    run(VenueMirror(store.db, {"binance_demo": venue}).sync(now + 20))
    attention = dashboard_snapshot(store.db, now + 30, CONFIG["paper"])["reconciliation"]["attention"]
    assert sorted((a["role"], a["status"]) for a in attention) == [("STOP", "FAILED"), ("TAKE_PROFIT", "SUBMITTED")]
    assert next(a for a in attention if a["role"] == "STOP")["error_text"].startswith("Binance Demo 400 -2021")
    run(VenueMirror(store.db, {"binance_demo": venue}).sync(now + 40 + RETRY_MS))
    assert dashboard_snapshot(store.db, now + 50 + RETRY_MS, CONFIG["paper"])["reconciliation"]["attention"] == []
