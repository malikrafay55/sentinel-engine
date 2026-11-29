import logging
import re
import shutil
import sqlite3
from contextlib import closing
from dataclasses import astuple
from pathlib import Path
from tempfile import TemporaryDirectory

DAY_MS = 86_400_000
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
PRUNE_TARGETS = (
    ("crypto_quotes", "received_ts_ms", "crypto_days"),
    ("macro_quotes", "received_ts_ms", "macro_days"),
    ("news_items", "published_ts_ms", "news_days"),
)
LOG = logging.getLogger(__name__)


class LowDiskError(RuntimeError):
    pass


def require_disk(path, minimum_bytes):
    free = shutil.disk_usage(path).free
    if free < minimum_bytes:
        raise LowDiskError(f"free disk at {path}: {free} bytes, minimum {minimum_bytes}")


def migrate(db, directory=MIGRATIONS):
    scripts = sorted(directory.glob("*.sql"))
    versions = []
    for script in scripts:
        match = re.fullmatch(r"(\d{3})_[a-z0-9_]+\.sql", script.name)
        if match is None:
            raise ValueError(f"invalid migration filename: {script.name}")
        versions.append(int(match[1]))
    if not versions or versions != list(range(1, len(versions) + 1)):
        raise ValueError("migrations must be contiguous starting at 001")
    db.execute("BEGIN IMMEDIATE")
    try:
        db.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE,
                applied_ts_ms INTEGER NOT NULL
            ) STRICT
        """)
        recorded = dict(db.execute("SELECT version, name FROM schema_migrations"))
        if len(recorded) > len(scripts) or any(
            recorded.get(version) != scripts[version - 1].name
            for version in range(1, len(recorded) + 1)
        ):
            raise ValueError("migration history does not match the installed SQL")
        for version, script in list(zip(versions, scripts))[len(recorded):]:
            pending = ""
            for char in script.read_text(encoding="utf-8"):
                pending += char
                if char == ";" and sqlite3.complete_statement(pending):
                    db.execute(pending)
                    pending = ""
            if pending.strip():
                raise ValueError(f"unterminated SQL in {script.name}")
            db.execute("""
                INSERT INTO schema_migrations VALUES (?, ?, CAST(unixepoch('subsec') * 1000 AS INTEGER))
            """, (version, script.name))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def open_db(path, migrations=MIGRATIONS):
    db = sqlite3.connect(path, timeout=5)
    try:
        db.execute("PRAGMA busy_timeout=5000")
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' LIMIT 1").fetchone():
            db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise RuntimeError("SQLite WAL mode is required")
        db.execute("PRAGMA synchronous=NORMAL")
        db.execute("PRAGMA foreign_keys=ON")
        migrate(db, migrations)
        return db
    except BaseException:
        db.close()
        raise


def schema_versions(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='schema_migrations'").fetchone():
        return []
    return [row[0] for row in db.execute("SELECT version FROM schema_migrations ORDER BY version")]


def check_migrations(source=None, migrations=MIGRATIONS):
    """Rehearse pending migrations on a private copy. The source is only read, never written."""
    source = Path(source) if source is not None else None
    fresh = source is None or not source.exists()
    result = {"status": "failed", "source": "fresh" if fresh else str(source), "previous_versions": [],
              "applied_versions": [], "schema_version": None, "integrity": None,
              "foreign_key_errors": None, "error": None}
    with TemporaryDirectory(prefix="sentinel-migration-check-") as temporary:
        copy = Path(temporary) / "rehearsal.db"
        try:
            if not fresh:
                uri = source.resolve(strict=True).as_uri() + "?mode=ro"
                with closing(sqlite3.connect(uri, uri=True, timeout=5)) as src, \
                        closing(sqlite3.connect(copy)) as dst:
                    src.execute("PRAGMA query_only=ON")
                    src.execute("PRAGMA busy_timeout=5000")
                    src.backup(dst)
                    result["previous_versions"] = schema_versions(dst)
            with closing(open_db(copy, migrations)) as db:
                after = schema_versions(db)
                integrity = [row[0] for row in db.execute("PRAGMA integrity_check")]
                foreign = [list(row) for row in db.execute("PRAGMA foreign_key_check")]
        except (sqlite3.Error, ValueError, RuntimeError, OSError) as error:
            result["error"] = f"{type(error).__name__}: {error}"
            return result
    result.update(applied_versions=[v for v in after if v not in result["previous_versions"]],
                  schema_version=after[-1] if after else None, integrity=integrity, foreign_key_errors=foreign)
    if integrity == ["ok"] and not foreign:
        result["status"] = "ok"
    else:
        result["error"] = "integrity or foreign key check failed"
    return result



class Storage:
    def __init__(self, db, db_path, policy, log_path=None):
        self.db = db
        self.db_path = db_path
        self.log_path = log_path
        self.policy = policy
        self.minimum_bytes = policy["minimum_free_gib"] * 1024**3
        self.health_listener = None

    def notify_health(self, name, status, error=None):
        if self.health_listener:
            try:
                self.health_listener(name, status, error)
            except Exception:
                LOG.warning("health notification skipped")

    def check_disk(self, now):
        try:
            require_disk(self.db_path.parent, self.minimum_bytes)
            if self.log_path is not None:
                require_disk(self.log_path.parent, self.minimum_bytes)
        except LowDiskError as error:
            LOG.critical("%s", error)
            try:
                with self.db:
                    self._health("storage", now, "error", error=str(error))
            except sqlite3.Error:
                LOG.error("could not record low-disk event in SQLite")
            self.notify_health("storage", "error", str(error))
            raise

    def _health(self, name, now, status, *, error=None, reconnect=False, rows=0, successful=False):
        self.db.execute("""
            INSERT INTO feed_health VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(adapter_name) DO UPDATE SET
                status = excluded.status,
                last_ok_ts_ms = COALESCE(excluded.last_ok_ts_ms, feed_health.last_ok_ts_ms),
                last_error = COALESCE(excluded.last_error, feed_health.last_error),
                error_count = feed_health.error_count + excluded.error_count,
                reconnect_count = feed_health.reconnect_count + excluded.reconnect_count,
                rows_written = feed_health.rows_written + excluded.rows_written
        """, (name, status, now if status == "ok" or successful else None,
              error[:500] if error else None, int(bool(error)), int(reconnect), rows))

    def health(self, name, now, status, *, error=None, reconnect=False, rows=0, successful=False):
        self.check_disk(now)
        with self.db:
            self._health(name, now, status, error=error, reconnect=reconnect,
                         rows=rows, successful=successful)
        self.notify_health(name, status, error)

    def quote(self, name, now, quote):
        self.check_disk(now)
        with self.db:
            self.db.execute("""
                INSERT INTO crypto_quotes (
                    symbol, venue, market_type, bid, ask, bid_size, ask_size, spread_bps,
                    funding_rate, mark_price, source_ts_ms, received_ts_ms, is_delayed
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, astuple(quote))
            self._health(name, now, "ok", rows=1)
        self.notify_health(name, "ok")

    def poll(self, name, now, rows, errors, complete):
        self.check_disk(now)
        with self.db:
            if name == "macro":
                result = self.db.executemany("""
                    INSERT INTO macro_quotes (
                        symbol, asset_class, source, price, change_pct, source_ts_ms,
                        received_ts_ms, is_delayed, staleness_sec
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, map(astuple, rows))
            elif name == "news":
                earliest = now - self.policy["news_days"] * DAY_MS
                result = self.db.executemany("""
                    INSERT INTO news_items (
                        content_sha256, source, title, url, published_ts_ms,
                        received_ts_ms, tags_json, raw_summary
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(content_sha256) DO NOTHING
                """, (astuple(row) for row in rows if row.published_ts_ms >= earliest))
            else:
                raise ValueError(f"unknown poll adapter: {name}")
            status = "ok" if not errors else ("degraded" if complete else "error")
            self._health(name, now, status, error="; ".join(errors), rows=result.rowcount,
                         successful=complete)
        self.notify_health(name, status, "; ".join(errors) or None)
        return result.rowcount

    def prune(self, now):
        self.check_disk(now)
        with self.db:
            removed = {
                table: self.db.execute(
                    f"DELETE FROM {table} WHERE {column} < ?",
                    (now - self.policy[rule] * DAY_MS,),
                ).rowcount
                for table, column, rule in PRUNE_TARGETS
            }
            removed["radar_scans"] = self.db.execute(
                "DELETE FROM radar_scans WHERE ts_ms < ?", (now - 7 * DAY_MS,)).rowcount
            cutoff = now - 30 * DAY_MS
            removed["llm_triage_cache"] = self.db.execute(
                "DELETE FROM llm_triage_cache WHERE created_ts_ms < ?", (cutoff,)).rowcount
            removed["llm_triage_calls"] = self.db.execute(
                "DELETE FROM llm_triage_calls WHERE ts_ms <= ?", (now - 3_600_000,)).rowcount
            removed["equity_quotes"] = self.db.execute(
                "DELETE FROM equity_quotes WHERE received_ts_ms < ?", (cutoff,)).rowcount
            if self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='reconciliation_runs'").fetchone():
                removed["reconciliation_runs"] = self.db.execute(
                    "DELETE FROM reconciliation_runs WHERE ts_ms < ?", (cutoff,)).rowcount
            removed["paper_periodic_marks"] = self.db.execute("""
                DELETE FROM paper_equity_ledger WHERE event_type='MARK' AND ts_ms < ?
            """, (cutoff,)).rowcount
            removed["regime_snapshots"] = self.db.execute("""
                DELETE FROM regime_snapshots WHERE ts_ms < ? AND NOT EXISTS (
                    SELECT 1 FROM signals WHERE regime_snapshot_id=regime_snapshots.id
                ) AND NOT EXISTS (
                    SELECT 1 FROM trade_proposals WHERE regime_snapshot_id=regime_snapshots.id
                )
            """, (cutoff,)).rowcount
        self.db.execute("PRAGMA incremental_vacuum(256)")
        return removed
