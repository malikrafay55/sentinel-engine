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
from .base import VenueError, VenueOrderResult, safe_text

LOG = logging.getLogger(__name__)
STOP_REPLACE_MS = 5_000
LIVE = ("SUBMITTED", "WORKING", "FILLED", "PARTIALLY_FILLED")
RANK = {"SUBMITTED": 0, "WORKING": 1, "PARTIALLY_FILLED": 2, "FILLED": 3}
STICKY = ("FILLED", "CANCELLED", "REJECTED")
MAX_ATTEMPTS = 3  # protective orders and closes, per role, before it is left to reconciliation
RETRY_MS = 30_000
UNKNOWN_PREFIX = "Outcome unknown, checking by client id: "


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
            wanted, current = status or result.status, row["status"]
            late_fill = current == "CANCELLED" and wanted == "FILLED" and (result.filled_qty or 0) > 0
            if (current in STICKY and not late_fill) or RANK.get(wanted, 9) < RANK.get(current, -1):
                wanted = current  # A late or repeated update never moves an order backwards.
            filled = max(row["filled_qty"], result.filled_qty or 0)
            error_text = None if row["error_text"] and row["error_text"].startswith(UNKNOWN_PREFIX) else row["error_text"]
            self.db.execute("""
                UPDATE venue_orders SET status=?,exchange_order_id=COALESCE(?,exchange_order_id),filled_qty=?,
                    venue_fill_price=COALESCE(?,venue_fill_price),sim_vs_venue_slippage_bps=COALESCE(?,sim_vs_venue_slippage_bps),
                    latency_ms=COALESCE(?,latency_ms),error_text=?,updated_ts_ms=? WHERE id=?
            """, (wanted, result.exchange_order_id, filled, result.avg_fill_price, drift,
                  result.latency_ms, error_text, max(now, row["created_ts_ms"], row["updated_ts_ms"]), ident))
            if row["role"] == "ENTRY" and result.avg_fill_price and self.db.execute(
                    "SELECT 1 FROM pragma_table_info('trade_telemetry') WHERE name='venue_fill_price'").fetchone():
                self.db.execute("UPDATE trade_telemetry SET venue_fill_price=?,sim_vs_venue_drift_bps=? WHERE position_id=?",
                                (result.avg_fill_price, drift, row["position_id"]))
            return row

    def hold(self, ident, now, error):
        """The venue may have the order: keep it SUBMITTED, say so, and resolve it by client id next tick."""
        with transaction(self.db):
            row = dict(records(self.db, "SELECT * FROM venue_orders WHERE id=?", (ident,))[0])
            self.db.execute("UPDATE venue_orders SET error_text=?,updated_ts_ms=? WHERE id=?",
                            (safe_text(UNKNOWN_PREFIX + str(error), 500), max(now, row["created_ts_ms"]), ident))
            audit(self.db, now, "SYSTEM", "VENUE_MIRROR_UNCERTAIN", "position", row["position_id"],
                  f"{row['venue']} {row['role'].lower()} outcome unknown", venue=row["venue"], role=row["role"],
                  client_order_id=row["client_order_id"], error=safe_text(error, 300))

    def failed(self, ident, now, error):
        if getattr(error, "ambiguous", False):
            self.hold(ident, now, error)
        else:
            self.settle(ident, now, error=str(error))

    @staticmethod
    def unresolved(orders):
        return [o for o in orders if o["status"] == "SUBMITTED" and not o["exchange_order_id"]]

    async def resolve(self, position, venue, adapter, orders, now, sign):
        """Settle orders whose outcome is unknown (a timeout, or a restart before the reply was stored).

        Returns True while any stays unknown; the caller then sends nothing else for this position.
        """
        waiting = False
        for row in self.unresolved(orders):
            finder = getattr(adapter, "find_order", None)
            if finder is None:
                waiting = True
                continue
            conditional = venue == "binance_demo" and row["role"] in ("STOP", "TAKE_PROFIT")
            try:
                found = await finder(position["symbol"], row["client_order_id"], conditional=conditional)
            except VenueError as error:
                LOG.info("venue lookup for %s still unknown: %s", row["client_order_id"], safe_text(error))
                waiting = True
                continue
            if found is None:
                self.settle(row["id"], now, error="Not received by the venue", status="FAILED")
                continue
            side = -sign if row["role"] in ("PARTIAL_CLOSE", "CLOSE") else sign
            self.settle(row["id"], now, found, sign=side)
            with transaction(self.db):
                audit(self.db, now, "SYSTEM", "VENUE_MIRROR_RESOLVED", "position", position["id"],
                      f"{venue} {row['role'].lower()} found as {found.status.lower()}", venue=venue, role=row["role"],
                      client_order_id=row["client_order_id"], status=found.status, filled_qty=found.filled_qty)
            if row["role"] == "ENTRY" and venue == "alpaca_paper":
                self.record_legs(position, venue, found, now, found.filled_qty or row["requested_qty"], sign)
        return waiting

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
        sign = 1 if position["direction"] == "LONG" else -1
        if self.unresolved(orders):
            if await self.resolve(position, venue, adapter, orders, now, sign):
                return 0
            orders = self.rows(position["id"])
        entry = next((o for o in reversed(orders) if o["role"] == "ENTRY"), None)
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
            closes = [o for o in orders if o["role"] == "CLOSE"]
            if open_qty > 0 and not any(o["status"] in LIVE for o in closes) and self.may_retry(closes, now):
                await self.mirror_close(position, venue, adapter, now, open_qty, working, sign, attempt=len(closes))
                return 1
            return 0
        target = self.venue_qty(position, venue, position["qty"])
        if open_qty - target > 1e-12 and target >= 0:
            await self.mirror_partial(position, venue, adapter, now, open_qty - target, target, working, orders, sign)
            return 1
        changed = 0
        if venue == "binance_demo" and open_qty > 0:
            changed += await self.ensure_protection(position, venue, adapter, now, open_qty, orders, sign)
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
            self.failed(ident, now, error)
            return
        self.settle(ident, now, result, sign=sign)
        with transaction(self.db):
            audit(self.db, now, "SYSTEM", "VENUE_MIRROR_ENTRY", "position", position["id"],
                  f"Mirrored to {venue}", venue=venue, status=result.status, filled_qty=result.filled_qty,
                  venue_fill_price=result.avg_fill_price, latency_ms=result.latency_ms)
        if venue == "alpaca_paper":
            self.record_legs(position, venue, result, now, qty, sign)
            return
        if result.status in ("FILLED", "PARTIALLY_FILLED"):
            await self.ensure_protection(position, venue, adapter, now, result.filled_qty, self.rows(position["id"]), sign)

    def record_legs(self, position, venue, result, now, qty, sign):
        """Alpaca bracket legs become STOP / TAKE_PROFIT rows; a missing leg is a durable failure."""
        close_side = "SELL" if sign == 1 else "BUY"
        existing = {o["role"] for o in self.rows(position["id"]) if o["role"] in ("STOP", "TAKE_PROFIT")}
        for role, column in (("STOP", "stop_loss"), ("TAKE_PROFIT", "take_profit")):
            if role in existing:
                continue
            price = self.protective_price(position, venue, role, position[column])
            leg = result.legs.get(role)
            row = self.insert(now, position, venue, role, close_side, "STOP" if role == "STOP" else "LIMIT",
                              f"snt-{position['id']}-{'sl' if role == 'STOP' else 'tp'}-0", max(qty, 1e-12), trigger=price)
            if leg:
                self.settle(row, now, VenueOrderResult(leg, "WORKING"), status="WORKING")
            else:
                self.settle(row, now, error="Bracket leg not returned by Alpaca")

    @staticmethod
    def may_retry(rows, now):
        failures = [o for o in rows if o["status"] in ("FAILED", "REJECTED")]
        return len(failures) < MAX_ATTEMPTS and (not failures or now - failures[-1]["updated_ts_ms"] >= RETRY_MS)

    async def ensure_protection(self, position, venue, adapter, now, qty, orders, sign):
        """Keep a server-side stop and target on the demo venue, retrying a failed placement a few times."""
        close_side = "SELL" if sign == 1 else "BUY"
        placed_count = 0
        for role, column, order_type, suffix in (("STOP", "stop_loss", "STOP_MARKET", "sl"),
                                                 ("TAKE_PROFIT", "take_profit", "TAKE_PROFIT_MARKET", "tp")):
            price = self.protective_price(position, venue, role, position[column])
            rows = [o for o in orders if o["role"] == role]
            if price is None or any(o["status"] in ("SUBMITTED", "WORKING") for o in rows):
                continue
            if any(o["status"] == "FILLED" for o in rows):
                continue  # It already triggered; the close follows from the local book.
            if not self.may_retry(rows, now):
                if role == "STOP" and len([o for o in rows if o["status"] in ("FAILED", "REJECTED")]) >= MAX_ATTEMPTS:
                    from ..reconcile import open_incident  # reconcile imports this module
                    with transaction(self.db):
                        open_incident(self.db, now, "NAKED_POSITION", "CRITICAL",
                                      f"Stop could not be placed on {venue} for {position['symbol']} after {MAX_ATTEMPTS} attempts",
                                      {"venue": venue, "symbols": [position["symbol"]], "position_id": position["id"]})
                continue
            cid = f"snt-{position['id']}-{suffix}-{len(rows)}"
            row = self.insert(now, position, venue, role, close_side, order_type, cid, max(qty, 1e-12), trigger=price)
            try:
                result = await adapter.place_conditional(position["symbol"], close_side, order_type, price, cid)
            except VenueError as error:
                self.failed(row, now, error)
                continue
            self.settle(row, now, result, status="WORKING")
            placed_count += 1
        return placed_count

    async def replace_protective(self, position, venue, adapter, now, role, current, wanted, qty, orders, sign):
        close_side = "SELL" if sign == 1 else "BUY"
        count = sum(1 for o in orders if o["role"] == role)
        suffix = "sl" if role == "STOP" else "tp"
        cid = f"snt-{position['id']}-{suffix}-{count}"
        if venue == "binance_demo":
            try:
                await adapter.cancel_open_orders(position["symbol"], [current["exchange_order_id"]])
            except VenueError as error:
                LOG.warning("venue %s cancel before replace failed: %s", role, safe_text(error))
                return  # The old order stays working; try again on a later tick.
            with transaction(self.db):
                self.db.execute("UPDATE venue_orders SET status='CANCELLED',updated_ts_ms=MAX(?,updated_ts_ms) WHERE id=?",
                                (now, current["id"]))
        row = self.insert(now, position, venue, role, close_side, current["order_type"], cid, max(qty, 1e-12), trigger=wanted)
        try:
            if venue == "binance_demo":
                placed = await adapter.place_conditional(position["symbol"], close_side, current["order_type"], wanted, cid)
            else:
                placed = await adapter.replace_stop_or_target(
                    current["exchange_order_id"], stop_price=wanted if role == "STOP" else None,
                    limit_price=wanted if role == "TAKE_PROFIT" else None)
        except VenueError as error:
            self.failed(row, now, error)  # On Binance the old order is gone; ensure_protection places a new one.
            return
        if venue != "binance_demo":
            with transaction(self.db):
                self.db.execute("UPDATE venue_orders SET status='CANCELLED',updated_ts_ms=MAX(?,updated_ts_ms) WHERE id=?",
                                (now, current["id"]))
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
            self.failed(row, now, error)
            return
        self.settle(row, now, result, sign=-sign,
                    status="FILLED" if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING") else None)
        if venue == "alpaca_paper" and result.status in ("SUBMITTED", "WORKING"):
            with transaction(self.db):  # Alpaca fills a market close asynchronously; count it as requested.
                self.db.execute("UPDATE venue_orders SET filled_qty=? WHERE id=?", (reduce_qty, row))

    async def mirror_close(self, position, venue, adapter, now, qty, working, sign, attempt=0):
        close_side = "SELL" if sign == 1 else "BUY"
        ids = [leg["exchange_order_id"] for leg in working.values() if leg and leg["exchange_order_id"]]
        cid = f"snt-{position['id']}-close" + (f"-{attempt}" if attempt else "")
        row = self.insert(now, position, venue, "CLOSE", close_side, "MARKET", cid, qty, sim=position["exit_price"])
        try:
            if ids:
                await adapter.cancel_open_orders(position["symbol"], ids)
            if venue == "binance_demo":
                result = await adapter.place_market_order(position["symbol"], "perp", close_side, qty, cid, reduce_only=True)
            else:
                result = await adapter.close_position(position["symbol"])
        except VenueError as error:
            self.failed(row, now, error)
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
