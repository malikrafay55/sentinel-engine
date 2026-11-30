"""Local system watchdog: SQLite and filesystem checks only, no network calls.

Each check opens one incident when it trips (audited, one Telegram line), and resolves it when the
condition clears. Repeated cycles while it stays tripped write nothing and send nothing.
"""
import asyncio
import json
import logging
import os
import shutil
from html import escape
from pathlib import Path

from .desk import audit
from .models import utc_ms
from .paper import records, transaction

LOG = logging.getLogger(__name__)
MIB = 1024 ** 2
GIB = 1024 ** 3
CORE_ADAPTERS = ("crypto_spot", "crypto_perp", "crypto_mark", "macro", "equity_watchlist", "crypto_movers")
DEFAULTS = {"quote_age_ms": 45_000, "startup_grace_ms": 120_000, "drift_bps": 15.0, "drift_min_trades": 5,
            "wal_bytes": 50 * MIB, "db_bytes": 500 * MIB, "disk_margin_bytes": 2 * GIB, "burst_count": 25,
            "burst_window_ms": 15 * 60_000, "adapter_error_ms": 10 * 60_000, "interval_sec": 60}


STATS_CACHE_MS = 60_000
_stats_cache = {}


def sampled_storage_stats(db_path, now):
    """Storage sizes sampled once a minute for the snapshot, so free-disk jitter does not churn the 2s stream."""
    hit = _stats_cache.get(db_path)
    if hit and 0 <= now - hit[0] < STATS_CACHE_MS:
        return hit[1]
    stats = {**storage_stats(db_path), "sampled_ts_ms": now}
    _stats_cache[db_path] = (now, stats)
    return stats


def storage_stats(db_path):
    path = Path(db_path)
    wal = Path(str(path) + "-wal")
    return {"db_bytes": path.stat().st_size if path.exists() else 0,
            "wal_bytes": wal.stat().st_size if wal.exists() else 0,
            "free_disk_bytes": shutil.disk_usage(path.parent).free}


def database_path(db):
    return next((row[2] for row in db.execute("PRAGMA database_list") if row[1] == "main"), "") or None


def watchdog_view(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='watchdog_incidents'").fetchone():
        return None
    rows = [dict(row) for row in records(db, """
        SELECT * FROM (SELECT * FROM watchdog_incidents WHERE status='OPEN' ORDER BY opened_ts_ms DESC,id DESC)
        UNION ALL
        SELECT * FROM (SELECT * FROM watchdog_incidents WHERE status='RESOLVED' ORDER BY resolved_ts_ms DESC,id DESC LIMIT 15)
    """)]
    for row in rows:
        row["details"] = json.loads(row.pop("details_json"))
    return {"open_count": sum(row["status"] == "OPEN" for row in rows), "incidents": rows}


EXTERNAL_KEYS = frozenset({"VENUE_DRIFT", "NAKED_POSITION", "PRICE_DIVERGENCE"})


class Watchdog:
    def __init__(self, store, sender=None, *, started_ts_ms=None, **limits):
        self.store = store
        self.db = store.db
        self.sender = sender
        self.limits = {**DEFAULTS, **limits}
        self.started = utc_ms() if started_ts_ms is None else started_ts_ms
        self.error_since = {}

    def checks(self, now):
        """The checks that are tripped right now: key -> (severity, summary, details)."""
        db, limit, tripped = self.db, self.limits, {}
        latest = db.execute("SELECT MAX(received_ts_ms) FROM crypto_quotes").fetchone()[0]
        if latest is not None and now - latest > limit["quote_age_ms"]:
            tripped["QUOTE_FREEZE"] = ("CRITICAL", f"No crypto quote for {(now - latest) // 1000}s",
                                       {"latest_quote_ts_ms": latest, "age_ms": now - latest})
        elif latest is None and now - self.started > limit["startup_grace_ms"]:
            tripped["QUOTE_FREEZE"] = ("CRITICAL", "No crypto quotes received since the engine started",
                                       {"latest_quote_ts_ms": None, "started_ts_ms": self.started})
        if any(row[1] == "ref_to_fill_drift_bps" for row in db.execute("PRAGMA table_info(paper_positions)")):
            count, drift = db.execute("""
                SELECT count(*), AVG(ref_to_fill_drift_bps) FROM paper_positions
                WHERE opened_ts_ms>=? AND ref_to_fill_drift_bps IS NOT NULL
            """, (now - 7 * 86_400_000,)).fetchone()
            if count >= limit["drift_min_trades"] and drift > limit["drift_bps"]:
                tripped["HIGH_FILL_DRIFT"] = ("WARN", f"Fills averaged {drift:.1f} bps past the reference over {count} trades",
                                              {"trades": count, "mean_drift_bps": drift, "limit_bps": limit["drift_bps"]})
        stats = storage_stats(self.store.db_path)
        if stats["wal_bytes"] > limit["wal_bytes"]:
            tripped["WAL_BLOAT"] = ("WARN", f"Write-ahead log is {stats['wal_bytes'] / MIB:.0f} MiB; a reader may be "
                                    "blocking checkpoints", {"wal_bytes": stats["wal_bytes"], "limit_bytes": limit["wal_bytes"]})
        floor = getattr(self.store, "minimum_bytes", 5 * GIB)
        disk_low = stats["free_disk_bytes"] < floor + limit["disk_margin_bytes"]
        if disk_low or stats["db_bytes"] > limit["db_bytes"]:
            summary = (f"Free disk is {stats['free_disk_bytes'] / GIB:.2f} GiB, within "
                       f"{limit['disk_margin_bytes'] / GIB:.0f} GiB of the {floor / GIB:.0f} GiB floor" if disk_low
                       else f"Database is {stats['db_bytes'] / MIB:.0f} MiB")
            tripped["DB_GROWTH"] = ("CRITICAL" if disk_low else "WARN", summary,
                                    {**stats, "floor_bytes": floor, "db_limit_bytes": limit["db_bytes"]})
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='trade_proposals'").fetchone():
            burst = db.execute("SELECT count(*) FROM trade_proposals WHERE created_ts_ms>=?",
                               (now - limit["burst_window_ms"],)).fetchone()[0]
            if burst >= limit["burst_count"]:
                tripped["PROPOSAL_BURST"] = ("WARN", f"{burst} trade ideas in 15 minutes; a feed or indicator may be noisy",
                                             {"count": burst, "window_ms": limit["burst_window_ms"]})
        stuck = []
        rows = dict((name, (status, last_ok)) for name, status, last_ok in db.execute(
            f"SELECT adapter_name,status,last_ok_ts_ms FROM feed_health WHERE adapter_name IN ({','.join('?' * len(CORE_ADAPTERS))})",
            CORE_ADAPTERS))
        for name in CORE_ADAPTERS:
            status, last_ok = rows.get(name, (None, None))
            if status != "error":
                self.error_since.pop(name, None)
                continue
            since = self.error_since.setdefault(name, now)
            if last_ok is not None:
                since = max(last_ok, min(since, now))
            if now - since > limit["adapter_error_ms"]:
                stuck.append({"adapter": name, "error_since_ts_ms": since})
        if stuck:
            tripped["DISCONNECTED_ADAPTER"] = ("WARN", "In error for over 10 minutes: "
                                               + ", ".join(item["adapter"] for item in stuck), {"adapters": stuck})
        return tripped

    def cycle(self, now):
        tripped = self.checks(now)
        alerts = []
        with transaction(self.db):
            # Venue and price-sanity incidents belong to reconciliation and the entry guard, not to this cycle.
            open_rows = {row["check_key"]: dict(row) for row in records(
                self.db, "SELECT id,check_key,severity FROM watchdog_incidents WHERE status='OPEN'")
                if row["check_key"] not in EXTERNAL_KEYS}
            for key, (severity, summary, details) in tripped.items():
                current = open_rows.get(key)
                if current is None:
                    ident = self.db.execute("""
                        INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json)
                        VALUES (?,?,?,?,?)
                    """, (key, severity, now, summary[:300], json.dumps(details, allow_nan=False))).lastrowid
                    audit(self.db, now, "SYSTEM", "WATCHDOG_OPENED", "watchdog", ident, summary[:300],
                          check_key=key, severity=severity, **details)
                    alerts.append((severity, summary))
                elif severity == "CRITICAL" and current["severity"] == "WARN":
                    self.db.execute("UPDATE watchdog_incidents SET severity='CRITICAL',summary=?,details_json=? WHERE id=?",
                                    (summary[:300], json.dumps(details, allow_nan=False), current["id"]))
                    audit(self.db, now, "SYSTEM", "WATCHDOG_ESCALATED", "watchdog", current["id"], summary[:300],
                          check_key=key)
                    alerts.append((severity, summary))
            for key, current in open_rows.items():
                if key not in tripped:
                    self.db.execute("UPDATE watchdog_incidents SET status='RESOLVED',resolved_ts_ms=? WHERE id=?",
                                    (now, current["id"]))
                    audit(self.db, now, "SYSTEM", "WATCHDOG_RESOLVED", "watchdog", current["id"], f"{key} cleared",
                          check_key=key)
        if self.sender is not None:
            for severity, summary in alerts:
                self.sender.offer(f"<b>Sentinel watchdog</b>\n{severity}: {escape(summary, quote=False)}")
        return tripped

    async def run(self):
        while True:
            try:
                self.cycle(utc_ms())
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.warning("watchdog cycle skipped after an internal error", exc_info=True)
            await asyncio.sleep(self.limits["interval_sec"])
