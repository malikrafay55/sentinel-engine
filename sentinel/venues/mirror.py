"""Shadow-mirror local paper positions onto demo venues.

The local SQLite simulator stays the source of truth. The mirror polls local state each engine tick and makes
the demo venue follow it: entry with native stop and target, stop/target moves (cancel and replace), partial
closes and closes. Every venue failure is recorded and audited; nothing here rolls back or blocks the local
engine. Network calls happen outside any SQLite transaction.
"""
import json
import logging
import math

from ..desk import audit, settings
from ..exchange_rules import exchange_filter, quantize_price, quantize_qty_down
from ..paper import records, transaction
from .base import VenueError, safe_text

LOG = logging.getLogger(__name__)
STOP_REPLACE_MS = 5_000
LIVE = ("SUBMITTED", "WORKING", "FILLED", "PARTIALLY_FILLED")


def venue_for(position):
    if position["market_type"] == "perp" and position["venue"] == "binance":
        return "binance_demo"
    if position["market_type"] == "equity_sim":
        return "alpaca_paper"
    return None  # Spot stays simulator-only.


def mirror_mode(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='venue_orders'").fetchone():
        return None, None
    row = db.execute("SELECT value_json,updated_ts_ms FROM runtime_settings WHERE key='venue_mirror_mode'").fetchone()
    return (json.loads(row[0]), row[1]) if row else (None, None)


def drift_bps(sign, sim, venue):
    if not sim or not venue:
        return None
    return sign * (venue - sim) / sim * 10_000


class VenueMirror:
    def __init__(self, db, adapters=None, notify=None):
        self.db, self.adapters, self.notify = db, adapters or {}, notify

    def rows(self, position_id):
        return [dict(row) for row in records(self.db, "SELECT * FROM venue_orders WHERE position_id=? ORDER BY id",
                                             (position_id,))]

    def insert(self, now, position, venue, role, side, order_type, cid, qty, *, trigger=None, sim=None):
        with transaction(self.db):
            return self.db.execute("""
                INSERT INTO venue_orders(position_id,venue,symbol,market_type,role,side,order_type,client_order_id,status,
                    requested_qty,trigger_price,sim_fill_price,created_ts_ms,updated_ts_ms)
                VALUES (?,?,?,?,?,?,?,?,'SUBMITTED',?,?,?,?,?)
            """, (position["id"], venue, position["symbol"], position["market_type"], role, side, order_type, cid, qty,
                  trigger, sim, now, now)).lastrowid

    def settle(self, ident, now, result=None, *, error=None, sign=1, status=None):
        with transaction(self.db):
            row = dict(records(self.db, "SELECT * FROM venue_orders WHERE id=?", (ident,))[0])
            if error is not None:
                self.db.execute("UPDATE venue_orders SET status=?,error_text=?,updated_ts_ms=? WHERE id=?",
                                (status or "FAILED", safe_text(error, 500), max(now, row["created_ts_ms"]), ident))
                audit(self.db, now, "SYSTEM", "VENUE_MIRROR_FAILED", "position", row["position_id"],
                      f"{row['venue']} {row['role'].lower()} not mirrored", venue=row["venue"], role=row["role"],
                      client_order_id=row["client_order_id"], error=safe_text(error, 300))
                return row
            drift = drift_bps(sign, row["sim_fill_price"], result.avg_fill_price)
            self.db.execute("""
                UPDATE venue_orders SET status=?,exchange_order_id=COALESCE(?,exchange_order_id),filled_qty=?,
                    venue_fill_price=COALESCE(?,venue_fill_price),sim_vs_venue_slippage_bps=COALESCE(?,sim_vs_venue_slippage_bps),
                    latency_ms=COALESCE(?,latency_ms),updated_ts_ms=? WHERE id=?
            """, (status or result.status, result.exchange_order_id, result.filled_qty, result.avg_fill_price, drift,
                  result.latency_ms, max(now, row["created_ts_ms"]), ident))
            if row["role"] == "ENTRY" and result.avg_fill_price and self.db.execute(
                    "SELECT 1 FROM pragma_table_info('trade_telemetry') WHERE name='venue_fill_price'").fetchone():
                self.db.execute("UPDATE trade_telemetry SET venue_fill_price=?,sim_vs_venue_drift_bps=? WHERE position_id=?",
                                (result.avg_fill_price, drift, row["position_id"]))
            return row

    async def sync(self, now):
        mode, since = mirror_mode(self.db)
        if mode != "SHADOW_MIRROR" or not self.adapters:
            return 0
        positions = [dict(row) for row in records(self.db, """
            SELECT * FROM paper_positions WHERE (status='OPEN' AND opened_ts_ms>=?)
               OR id IN (SELECT position_id FROM venue_orders WHERE role='ENTRY' AND status IN ('SUBMITTED','WORKING','FILLED','PARTIALLY_FILLED'))
            ORDER BY id
        """, (since,))]
        done = 0
        for position in positions:
            venue = venue_for(position)
            adapter = self.adapters.get(venue)
            if adapter is None:
                continue
            try:
                done += await self.sync_position(position, venue, adapter, now)
            except Exception:  # A mirror problem must never stop the local engine.
                LOG.warning("venue mirror skipped position %s", position["id"], exc_info=True)
        return done

    async def sync_position(self, position, venue, adapter, now):
        orders = self.rows(position["id"])
        entry = next((o for o in reversed(orders) if o["role"] == "ENTRY"), None)
        sign = 1 if position["direction"] == "LONG" else -1
        if entry is None:
            if position["status"] == "OPEN":
                await self.mirror_entry(position, venue, adapter, now)
                return 1
            return 0
        if entry["status"] in ("FAILED", "REJECTED", "CANCELLED"):
            return 0
        if entry["status"] in ("SUBMITTED", "WORKING") and hasattr(adapter, "get_order") and entry["exchange_order_id"]:
            result = await adapter.get_order(entry["exchange_order_id"])
            self.settle(entry["id"], now, result, sign=sign)
            entry = next(o for o in self.rows(position["id"]) if o["id"] == entry["id"])
            if entry["status"] not in ("FILLED", "PARTIALLY_FILLED"):
                return 0
        closed = sum(o["filled_qty"] for o in orders if o["role"] in ("PARTIAL_CLOSE", "CLOSE") and o["status"] in ("FILLED", "PARTIALLY_FILLED"))
        open_qty = max(0.0, entry["filled_qty"] - closed)
        working = {role: next((o for o in reversed(orders) if o["role"] == role and o["status"] == "WORKING"), None)
                   for role in ("STOP", "TAKE_PROFIT")}
        if position["status"] != "OPEN":
            if open_qty > 0 and not any(o["role"] == "CLOSE" and o["status"] in LIVE for o in orders):
                await self.mirror_close(position, venue, adapter, now, open_qty, working, sign)
                return 1
            return 0
        target = self.venue_qty(position, venue, position["qty"])
        if open_qty - target > 1e-12 and target >= 0:
            await self.mirror_partial(position, venue, adapter, now, open_qty - target, target, working, orders, sign)
            return 1
        changed = 0
        for role, column in (("STOP", "stop_loss"), ("TAKE_PROFIT", "take_profit")):
            current = working[role]
            wanted = self.protective_price(position, venue, role, position[column])
            if current is not None and wanted is not None and abs(current["trigger_price"] - wanted) > 1e-12 \
                    and now - current["updated_ts_ms"] >= STOP_REPLACE_MS:
                await self.replace_protective(position, venue, adapter, now, role, current, wanted, open_qty, orders, sign)
                changed += 1
        return changed

    def venue_qty(self, position, venue, qty):
        if venue == "alpaca_paper":
            return float(math.floor(qty + 1e-9))
        flt = exchange_filter(self.db, position["symbol"], "binance", "perp")
        return quantize_qty_down(qty, flt["step_size"]) if flt else qty

    def protective_price(self, position, venue, role, price):
        if price is None:
            return None
        long = position["direction"] == "LONG"
        if venue == "alpaca_paper":
            tick = "0.01"
        else:
            flt = exchange_filter(self.db, position["symbol"], "binance", "perp")
            if not flt:
                return price
            tick = flt["tick_size"]
        # Round toward the safe side: stops a little tighter, targets a little nearer.
        up = (role == "STOP") == long
        return quantize_price(price, tick, "UP" if up else "DOWN")

    async def mirror_entry(self, position, venue, adapter, now):
        sign = 1 if position["direction"] == "LONG" else -1
        side, close_side = ("BUY", "SELL") if sign == 1 else ("SELL", "BUY")
        qty = self.venue_qty(position, venue, position["qty"])
        if venue == "binance_demo":
            flt = exchange_filter(self.db, position["symbol"], "binance", "perp")
            reason = None
            if flt and (qty < flt["min_qty"] or qty * position["entry_price"] < flt["min_notional"]):
                reason = "BELOW_MIN_QTY" if qty < flt["min_qty"] else "BELOW_MIN_NOTIONAL"
        else:
            reason = "BELOW_MIN_QTY: Alpaca brackets need at least one whole share" if qty < 1 else None
        ident = self.insert(now, position, venue, "ENTRY", side, "MARKET" if venue == "binance_demo" else "BRACKET",
                            f"snt-{position['id']}-entry", max(qty, 1e-12), sim=position["entry_price"])
        if reason:
            self.settle(ident, now, error=reason, status="REJECTED")
            return
        stop = self.protective_price(position, venue, "STOP", position["stop_loss"])
        target = self.protective_price(position, venue, "TAKE_PROFIT", position["take_profit"])
        try:
            if venue == "binance_demo":
                await adapter.configure_perp(position["symbol"], position["margin_mode"] or "CROSS", position["leverage"] or 1)
                result = await adapter.place_market_order(position["symbol"], "perp", side, qty, f"snt-{position['id']}-entry")
            else:
                result = await adapter.place_bracket_order(position["symbol"], side, qty, stop, target,
                                                           f"snt-{position['id']}-entry")
        except VenueError as error:
            self.settle(ident, now, error=str(error))
            return
        self.settle(ident, now, result, sign=sign)
        with transaction(self.db):
            audit(self.db, now, "SYSTEM", "VENUE_MIRROR_ENTRY", "position", position["id"],
                  f"Mirrored to {venue}", venue=venue, status=result.status, filled_qty=result.filled_qty,
                  venue_fill_price=result.avg_fill_price, latency_ms=result.latency_ms)
        if venue == "alpaca_paper":
            for role, price in (("STOP", stop), ("TAKE_PROFIT", target)):
                leg = result.legs.get(role)
                row = self.insert(now, position, venue, role, close_side, "STOP" if role == "STOP" else "LIMIT",
                                  f"snt-{position['id']}-{'sl' if role == 'STOP' else 'tp'}-0", qty, trigger=price)
                if leg:
                    self.settle(row, now, type(result)(leg, "WORKING"), status="WORKING")
                else:
                    self.settle(row, now, error="Bracket leg not returned by Alpaca")
            return
        if result.status not in ("FILLED", "PARTIALLY_FILLED"):
            return
        prefix = f"snt-{position['id']}"
        for role, price, order_type, suffix in (("STOP", stop, "STOP_MARKET", "sl"),
                                                ("TAKE_PROFIT", target, "TAKE_PROFIT_MARKET", "tp")):
            if price is None:
                continue
            row = self.insert(now, position, venue, role, close_side, order_type, f"{prefix}-{suffix}-0",
                              result.filled_qty, trigger=price)
            try:
                placed = await adapter.place_conditional(position["symbol"], close_side, order_type, price, f"{prefix}-{suffix}-0")
            except VenueError as error:
                self.settle(row, now, error=str(error))
                continue
            self.settle(row, now, placed, status="WORKING")

    async def replace_protective(self, position, venue, adapter, now, role, current, wanted, qty, orders, sign):
        close_side = "SELL" if sign == 1 else "BUY"
        count = sum(1 for o in orders if o["role"] == role)
        suffix = "sl" if role == "STOP" else "tp"
        cid = f"snt-{position['id']}-{suffix}-{count}"
        row = self.insert(now, position, venue, role, close_side, current["order_type"], cid, max(qty, 1e-12), trigger=wanted)
        try:
            if venue == "binance_demo":
                await adapter.cancel_open_orders(position["symbol"], [current["exchange_order_id"]])
                placed = await adapter.place_conditional(position["symbol"], close_side, current["order_type"], wanted, cid)
            else:
                placed = await adapter.replace_stop_or_target(
                    current["exchange_order_id"], stop_price=wanted if role == "STOP" else None,
                    limit_price=wanted if role == "TAKE_PROFIT" else None)
        except VenueError as error:
            self.settle(row, now, error=str(error))
            return
        with transaction(self.db):
            self.db.execute("UPDATE venue_orders SET status='CANCELLED',updated_ts_ms=? WHERE id=?",
                            (max(now, current["created_ts_ms"]), current["id"]))
        self.settle(row, now, placed, status="WORKING")
        with transaction(self.db):
            audit(self.db, now, "SYSTEM", "VENUE_MIRROR_" + role, "position", position["id"],
                  f"{role.replace('_', ' ').title()} moved on {venue}", venue=venue, trigger_price=wanted)

    async def mirror_partial(self, position, venue, adapter, now, reduce_qty, remaining, working, orders, sign):
        close_side = "SELL" if sign == 1 else "BUY"
        count = sum(1 for o in orders if o["role"] == "PARTIAL_CLOSE")
        cid = f"snt-{position['id']}-pc-{count}"
        row = self.insert(now, position, venue, "PARTIAL_CLOSE", close_side, "MARKET", cid, reduce_qty)
        try:
            if venue == "binance_demo":
                result = await adapter.place_market_order(position["symbol"], "perp", close_side, reduce_qty, cid,
                                                          reduce_only=True)
            else:
                for leg in working.values():
                    if leg and remaining >= 1:
                        await adapter.replace_stop_or_target(leg["exchange_order_id"], qty=remaining)
                result = await adapter.close_position(position["symbol"], reduce_qty)
        except VenueError as error:
            self.settle(row, now, error=str(error))
            return
        self.settle(row, now, result, sign=-sign,
                    status="FILLED" if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING") else None)
        if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING"):
            with transaction(self.db):  # Alpaca fills a market close asynchronously; count it as requested.
                self.db.execute("UPDATE venue_orders SET filled_qty=? WHERE id=?", (reduce_qty, row))

    async def mirror_close(self, position, venue, adapter, now, qty, working, sign):
        close_side = "SELL" if sign == 1 else "BUY"
        ids = [leg["exchange_order_id"] for leg in working.values() if leg and leg["exchange_order_id"]]
        row = self.insert(now, position, venue, "CLOSE", close_side, "MARKET", f"snt-{position['id']}-close", qty,
                          sim=position["exit_price"])
        try:
            if ids:
                await adapter.cancel_open_orders(position["symbol"], ids)
            if venue == "binance_demo":
                result = await adapter.place_market_order(position["symbol"], "perp", close_side, qty,
                                                          f"snt-{position['id']}-close", reduce_only=True)
            else:
                result = await adapter.close_position(position["symbol"])
        except VenueError as error:
            self.settle(row, now, error=str(error))
            return
        with transaction(self.db):
            self.db.execute("UPDATE venue_orders SET status='CANCELLED',updated_ts_ms=MAX(?,created_ts_ms) "
                            "WHERE position_id=? AND role IN ('STOP','TAKE_PROFIT') AND status='WORKING'", (now, position["id"]))
        self.settle(row, now, result, sign=-sign,
                    status="FILLED" if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING") else None)
        if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING"):
            with transaction(self.db):
                self.db.execute("UPDATE venue_orders SET filled_qty=? WHERE id=?", (qty, row))
        with transaction(self.db):
            audit(self.db, now, "SYSTEM", "VENUE_MIRROR_CLOSE", "position", position["id"], f"Closed on {venue}",
                  venue=venue, qty=qty, venue_fill_price=result.avg_fill_price)


def venue_fidelity(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='venue_orders'").fetchone():
        return None
    total, ok, drift, latency = db.execute("""
        SELECT count(*), sum(status IN ('FILLED','PARTIALLY_FILLED')), AVG(sim_vs_venue_slippage_bps), AVG(latency_ms)
        FROM venue_orders WHERE role='ENTRY'
    """).fetchone()
    return {"mirrored_count": total, "success_rate_pct": 100 * (ok or 0) / total if total else None,
            "avg_sim_vs_venue_bps": drift, "avg_latency_ms": latency}
