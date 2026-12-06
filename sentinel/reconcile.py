"""Compare each demo venue with the local paper book every 60 seconds and repair or flag drift.

Checks per venue: naked positions (no server-side stop; repaired from the local stop when possible), ghost
positions (open on the venue, not locally), positions closed externally (open locally, flat on the venue), and
orphaned protective orders (cancelled). Critical drift can pause the desk. Network calls happen outside
SQLite transactions; the plan and the record are written in short transactions.
"""
import json
import logging

from .desk import audit, settings
from .paper import records, transaction
from .venues.base import VenueError, safe_text
from .venues.mirror import mirror_mode

LOG = logging.getLogger(__name__)
INTERVAL_SEC = 60
VENUES = ("binance_demo", "alpaca_paper")


def local_mirrored(db, venue):
    """Local OPEN positions whose entry was filled on this venue, keyed by symbol."""
    return {row["symbol"]: dict(row) for row in records(db, """
        SELECT p.* FROM paper_positions p WHERE p.status='OPEN' AND EXISTS (
            SELECT 1 FROM venue_orders v WHERE v.position_id=p.id AND v.venue=? AND v.role='ENTRY'
              AND v.status IN ('FILLED','PARTIALLY_FILLED'))
    """, (venue,))}


def pending_entries(db, venue):
    """Symbols whose venue entry outcome is still being resolved by client id; not drift yet."""
    return {row[0] for row in db.execute("""
        SELECT p.symbol FROM paper_positions p JOIN venue_orders v ON v.position_id=p.id
        WHERE v.venue=? AND v.role='ENTRY' AND v.status='SUBMITTED' AND v.exchange_order_id IS NULL
    """, (venue,))}


def open_incident(db, now, key, severity, summary, details):
    current = db.execute("SELECT id,severity FROM watchdog_incidents WHERE check_key=? AND status='OPEN'", (key,)).fetchone()
    if current is None:
        ident = db.execute("""
            INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json) VALUES (?,?,?,?,?)
        """, (key, severity, now, summary[:300], json.dumps(details, allow_nan=False))).lastrowid
        audit(db, now, "SYSTEM", "WATCHDOG_OPENED", "watchdog", ident, summary[:300], check_key=key, severity=severity)
        return True
    if severity == "CRITICAL" and current[1] == "WARN":
        db.execute("UPDATE watchdog_incidents SET severity='CRITICAL',summary=?,details_json=? WHERE id=?",
                   (summary[:300], json.dumps(details, allow_nan=False), current[0]))
        audit(db, now, "SYSTEM", "WATCHDOG_ESCALATED", "watchdog", current[0], summary[:300], check_key=key)
        return True
    return False


def resolve_incident(db, now, key, venue):
    for ident, details in db.execute("SELECT id,details_json FROM watchdog_incidents WHERE check_key=? AND status='OPEN'",
                                     (key,)).fetchall():
        if json.loads(details).get("venue") in (None, venue):
            db.execute("UPDATE watchdog_incidents SET status='RESOLVED',resolved_ts_ms=MAX(?,opened_ts_ms) WHERE id=?",
                       (now, ident))
            audit(db, now, "SYSTEM", "WATCHDOG_RESOLVED", "watchdog", ident, f"{key} cleared", check_key=key)


async def reconcile_venue(db, venue, adapter, now, notify=None):
    """One reconciliation pass for one venue. Returns the recorded run as a dict."""
    try:
        positions, orders = await adapter.fetch_open_state()
    except VenueError as error:
        return record_run(db, venue, now, "ERROR", 0, 0, {}, f"Could not read {venue}: {safe_text(error)}", notify)
    local = local_mirrored(db, venue)
    pending = pending_entries(db, venue)
    remote = {p["symbol"]: p for p in positions}
    stops = {o["symbol"] for o in orders if o["kind"] == "STOP"}
    naked, ghosts, missing, repaired, orphans = [], [], [], [], []
    for symbol, position in remote.items():
        if symbol in pending:
            continue  # The mirror resolves this entry by client id before anything else is sent.
        if symbol not in local:
            ghosts.append({"symbol": symbol, "qty": position["qty"]})
        elif symbol not in stops:
            naked.append(symbol)
    for symbol, position in local.items():
        if symbol not in remote:
            missing.append({"symbol": symbol, "position_id": position["id"]})
    for symbol in naked:
        mine = local[symbol]
        close_side = "SELL" if remote[symbol]["qty"] > 0 else "BUY"
        if mine["stop_loss"] is None:
            continue
        count = db.execute("SELECT count(*) FROM venue_orders WHERE position_id=? AND role='STOP'", (mine["id"],)).fetchone()[0]
        cid = f"snt-{mine['id']}-sl-r{count}"
        try:
            placed = await adapter.place_stop(symbol, close_side, abs(remote[symbol]["qty"]), mine["stop_loss"], cid)
        except VenueError as error:
            LOG.warning("naked position repair failed for %s: %s", symbol, safe_text(error))
            continue
        repaired.append({"symbol": symbol, "position_id": mine["id"], "stop": mine["stop_loss"], "order_id": placed.exchange_order_id,
                         "client_order_id": cid, "qty": abs(remote[symbol]["qty"]), "close_side": close_side})
    live_symbols = set(remote)
    for order in orders:
        if order["protective"] and order["symbol"] not in live_symbols:
            try:
                await adapter.cancel_open_orders(order["symbol"], [order["id"]])
                orphans.append(order)
            except VenueError as error:
                LOG.warning("orphan cancel failed for %s: %s", order["symbol"], safe_text(error))
    unrepaired = [s for s in naked if s not in {r["symbol"] for r in repaired}]
    details = {"pending": sorted(pending & set(remote)), "naked": naked, "repaired": repaired, "unrepaired_naked": unrepaired, "ghosts": ghosts,
               "missing": missing, "orphans_cancelled": [{"symbol": o["symbol"], "id": o["id"]} for o in orphans]}
    if ghosts or unrepaired or missing:
        status = "DRIFT_DETECTED"
    elif repaired or orphans:
        status = "REPAIRED"
    else:
        status = "OK"
    parts = [f"{len(local)} local vs {len(remote)} on {venue}"]
    parts += [f"{len(repaired)} naked repaired"] if repaired else []
    parts += [f"{len(unrepaired)} naked unrepaired"] if unrepaired else []
    parts += [f"{len(ghosts)} ghost"] if ghosts else []
    parts += [f"{len(missing)} closed externally"] if missing else []
    parts += [f"{len(orphans)} orphan orders cancelled"] if orphans else []
    return record_run(db, venue, now, status, len(local), len(remote), details, ", ".join(parts), notify)


def record_run(db, venue, now, status, local_count, remote_count, details, summary, notify):
    alerts = []
    with transaction(db):
        for item in details.get("repaired", ()):
            db.execute("""
                INSERT INTO venue_orders(position_id,venue,symbol,market_type,role,side,order_type,client_order_id,
                    exchange_order_id,status,requested_qty,trigger_price,created_ts_ms,updated_ts_ms)
                SELECT ?,?,symbol,market_type,'STOP',?,'STOP_MARKET',?,?,'WORKING',?,?,?,? FROM paper_positions WHERE id=?
            """, (item["position_id"], venue, item["close_side"], item["client_order_id"], item["order_id"], item["qty"],
                  item["stop"], now, now, item["position_id"]))
            audit(db, now, "SYSTEM", "NAKED_POSITION_REPAIRED", "position", item["position_id"],
                  f"Placed the missing stop on {venue}", venue=venue, stop=item["stop"])
        for item in details.get("orphans_cancelled", ()):
            audit(db, now, "SYSTEM", "ORPHAN_ORDER_CANCELLED", "venue", None, f"Cancelled orphan order on {venue}",
                  venue=venue, symbol=item["symbol"], order_id=item["id"])
        for item in details.get("missing", ()):
            audit(db, now, "SYSTEM", "VENUE_POSITION_CLOSED_EXTERNALLY", "position", item["position_id"],
                  f"{item['symbol']} is flat on {venue} but open locally", venue=venue)
        critical = bool(details.get("ghosts") or details.get("unrepaired_naked"))
        if details.get("unrepaired_naked"):
            if open_incident(db, now, "NAKED_POSITION", "CRITICAL", f"Unprotected position on {venue}: "
                             + ", ".join(details["unrepaired_naked"]), {"venue": venue, "symbols": details["unrepaired_naked"]}):
                alerts.append(f"CRITICAL: unprotected position on {venue}")
        elif status != "ERROR":
            resolve_incident(db, now, "NAKED_POSITION", venue)
        if details.get("ghosts") or details.get("missing"):
            severity = "CRITICAL" if details.get("ghosts") else "WARN"
            text = (f"{venue} has positions Sentinel does not: " + ", ".join(g["symbol"] for g in details["ghosts"])
                    if details.get("ghosts") else f"Closed on {venue} but open locally: "
                    + ", ".join(m["symbol"] for m in details["missing"]))
            if open_incident(db, now, "VENUE_DRIFT", severity, text, {"venue": venue, **{k: details[k] for k in ("ghosts", "missing")}}):
                alerts.append(f"{severity}: {text}")
        elif status != "ERROR":
            resolve_incident(db, now, "VENUE_DRIFT", venue)
        current = settings(db, now)
        if critical and current.get("reconcile_auto_pause_on_drift") and current["execution_mode"] != "PAUSED":
            db.execute("UPDATE runtime_settings SET value_json='\"PAUSED\"',updated_ts_ms=?,updated_by='SYSTEM' "
                       "WHERE key='execution_mode'", (now,))
            db.execute("UPDATE paper_risk_state SET soft_pause_reason='VENUE_DRIFT',soft_pause_ts_ms=? WHERE singleton=1",
                       (now,))
            audit(db, now, "SYSTEM", "DESK_PAUSED_VENUE_DRIFT", "settings", None, "Desk paused: venue out of sync",
                  venue=venue, previous_mode=current["execution_mode"])
            alerts.append("Desk paused until you review the venue sync")
        ident = db.execute("""
            INSERT INTO reconciliation_runs(ts_ms,venue,status,local_open_count,venue_open_count,naked_positions_count,
                ghost_positions_count,missing_venue_count,orphaned_orders_cancelled,summary,details_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)
        """, (now, venue, status, local_count, remote_count, len(details.get("unrepaired_naked", ())),
              len(details.get("ghosts", ())), len(details.get("missing", ())), len(details.get("orphans_cancelled", ())),
              summary[:500], json.dumps(details, allow_nan=False, default=str))).lastrowid
    if notify is not None:
        for alert in alerts:
            notify(f"<b>Sentinel venue sync</b>\n{alert}")
    return dict(records(db, "SELECT * FROM reconciliation_runs WHERE id=?", (ident,))[0])


async def reconcile_all(db, adapters, now, notify=None):
    mode, _ = mirror_mode(db)
    if mode != "SHADOW_MIRROR":
        return []
    runs = []
    for venue in VENUES:
        adapter = adapters.get(venue)
        if adapter is not None:
            runs.append(await reconcile_venue(db, venue, adapter, now, notify))
    return runs


def reconciliation_view(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='reconciliation_runs'").fetchone():
        return None
    from .venues.mirror import venue_fidelity

    last = {}
    for venue in VENUES:
        row = next(iter(records(db, "SELECT * FROM reconciliation_runs WHERE venue=? ORDER BY ts_ms DESC,id DESC LIMIT 1",
                                (venue,))), None)
        if row:
            last[venue] = {k: row[k] for k in row.keys() if k != "details_json"}
    recent = [{k: row[k] for k in row.keys() if k != "details_json"}
              for row in records(db, "SELECT * FROM reconciliation_runs ORDER BY ts_ms DESC,id DESC LIMIT 10")]
    mode, _ = mirror_mode(db)
    return {"mode": mode, "last_run_by_venue": last, "recent_runs": recent, "venue_fidelity": venue_fidelity(db),
            "attention": attention_orders(db)}


def attention_orders(db, limit=10):
    """Venue orders on open positions that need a look: unknown outcomes and failed or refused protection."""
    return [dict(row) for row in records(db, """
        SELECT v.id,v.position_id,v.venue,v.symbol,v.role,v.status,v.error_text,v.updated_ts_ms FROM venue_orders v
        JOIN paper_positions p ON p.id=v.position_id
        WHERE p.status='OPEN' AND (
            (v.status='SUBMITTED' AND v.exchange_order_id IS NULL)
            OR (v.status IN ('FAILED','REJECTED') AND v.role IN ('STOP','TAKE_PROFIT') AND NOT EXISTS (
                SELECT 1 FROM venue_orders w WHERE w.position_id=v.position_id AND w.role=v.role AND w.id>v.id
                  AND w.status IN ('WORKING','FILLED'))))
        ORDER BY v.updated_ts_ms DESC,v.id DESC LIMIT ?
    """, (limit,))]
