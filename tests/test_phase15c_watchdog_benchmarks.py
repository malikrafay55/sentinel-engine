import json
import sqlite3
from contextlib import closing

import pytest

from sentinel.models import utc_ms
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.watchdog import Watchdog, storage_stats, watchdog_view
from sentinel.web import benchmark_curves, dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import quote, store  # noqa: F401
from test_phase14d_seasons_sim import add_idea

HOUR = 3_600_000


def test_migration_017_adds_watchdog_without_touching_rows(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:16]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json) "
                   "VALUES (1,'SYSTEM','X','settings',NULL,'s','{}')")
        before = db.execute("SELECT * FROM audit_log").fetchall()
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("SELECT * FROM audit_log").fetchall() == before
        insert = ("INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json) "
                  "VALUES ('WAL_BLOAT','WARN',1,'s','{}')")
        db.execute(insert)
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(insert)  # one open incident per check
        for bad in ("('NOPE','WARN',1,'s','{}')", "('WAL_BLOAT','INFO',1,'s','{}')", "('QUOTE_FREEZE','WARN',1,'s','[]')"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute("INSERT INTO watchdog_incidents(check_key,severity,opened_ts_ms,summary,details_json) VALUES " + bad)
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE watchdog_incidents SET status='RESOLVED'")  # needs a resolution time


class Sender:
    def __init__(self):
        self.messages = []

    def offer(self, text):
        self.messages.append(text)
        return True


def incidents(store):
    return store.db.execute("SELECT check_key,severity,status FROM watchdog_incidents ORDER BY id").fetchall()


def events(store):
    return [row[0] for row in store.db.execute(
        "SELECT event_type FROM audit_log WHERE entity_type='watchdog' ORDER BY id")]


def watchdog(store, sender, now, **limits):
    # Disk margins are environment-specific; keep DB_GROWTH out unless a test asks for it.
    return Watchdog(store, sender, started_ts_ms=now, **{"disk_margin_bytes": -10**15, **limits})


def test_quote_freeze_opens_once_and_resolves(store):
    now = utc_ms()
    sender = Sender()
    dog = watchdog(store, sender, now)
    store.quote("crypto_spot", now, quote("BTCUSDT", now, market="spot"))
    assert dog.cycle(now + 10_000) == {}
    for offset in (50_000, 110_000, 170_000):
        tripped = dog.cycle(now + offset)
        assert tripped["QUOTE_FREEZE"][0] == "CRITICAL"
    assert incidents(store) == [("QUOTE_FREEZE", "CRITICAL", "OPEN")]
    assert events(store) == ["WATCHDOG_OPENED"] and len(sender.messages) == 1
    assert sender.messages[0].startswith("<b>Sentinel watchdog</b>\nCRITICAL: No crypto quote for 50s")
    later = now + 200_000
    store.quote("crypto_spot", later, quote("BTCUSDT", later, market="spot"))
    dog.cycle(later + 1000)
    assert incidents(store) == [("QUOTE_FREEZE", "CRITICAL", "RESOLVED")]
    assert events(store) == ["WATCHDOG_OPENED", "WATCHDOG_RESOLVED"] and len(sender.messages) == 1
    view = watchdog_view(store.db)
    assert view["open_count"] == 0 and view["incidents"][0]["resolved_ts_ms"] == later + 1000


def test_no_quotes_after_startup_grace_is_a_freeze(store):
    now = utc_ms()
    dog = watchdog(store, None, now)
    assert "QUOTE_FREEZE" not in dog.cycle(now + 60_000)
    assert dog.cycle(now + 130_000)["QUOTE_FREEZE"][1] == "No crypto quotes received since the engine started"


def test_fill_drift_and_proposal_burst(store):
    now = utc_ms()
    runtime(store, now)
    sender = Sender()
    dog = watchdog(store, sender, now, quote_age_ms=10**12, startup_grace_ms=10**12)
    with store.db:
        for ident in range(1, 6):
            store.db.execute("INSERT INTO signals VALUES (?,1,'f','1',?,'binance','perp','LONG','EXECUTED',"
                             "100,98,104,.5,'f',1,NULL,0)", (ident, f"S{ident}USDT"))
            store.db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
                direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,
                gross_pnl_usd,fees_usd,net_pnl_usd,unrealized_pnl_usd,ref_to_fill_drift_bps)
                VALUES (?,?,'f','1',?,'binance','perp','LONG','CLOSED',1,100,98,104,?,?,100,'SIGNAL_EXIT',0,0,0,0,?)""",
                             (ident, ident, f"S{ident}USDT", now - HOUR, now - HOUR + 1, 20.0 if ident < 5 else 10.0))
        for ident in range(25):
            add_idea(store.db, 100 + ident, created=now - 60_000, symbol=f"B{ident}USDT")
    tripped = dog.cycle(now)
    assert tripped["HIGH_FILL_DRIFT"][2]["mean_drift_bps"] == pytest.approx(18.0)
    assert tripped["PROPOSAL_BURST"][2]["count"] == 25
    dog.cycle(now + 60_000)
    assert sorted(incidents(store)) == [("HIGH_FILL_DRIFT", "WARN", "OPEN"), ("PROPOSAL_BURST", "WARN", "OPEN")]
    assert len(sender.messages) == 2 and events(store).count("WATCHDOG_OPENED") == 2
    with store.db:
        store.db.execute("UPDATE paper_positions SET ref_to_fill_drift_bps=5")
    dog.cycle(now + 16 * 60_000)  # drift fixed and the burst window has passed
    assert {row[2] for row in incidents(store)} == {"RESOLVED"} and events(store).count("WATCHDOG_RESOLVED") == 2


def test_wal_bloat_and_disk_floor(store):
    now = utc_ms()
    dog = watchdog(store, None, now, quote_age_ms=10**12, startup_grace_ms=10**12, wal_bytes=0)
    with store.db:
        store.db.execute("INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json) "
                         "VALUES (1,'SYSTEM','X','settings',NULL,'s','{}')")
    assert storage_stats(store.db_path)["wal_bytes"] > 0
    assert dog.cycle(now)["WAL_BLOAT"][0] == "WARN"
    dog.cycle(now + 1)
    assert incidents(store) == [("WAL_BLOAT", "WARN", "OPEN")]
    store.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    assert storage_stats(store.db_path)["wal_bytes"] == 0
    dog.cycle(now + 2)
    assert incidents(store) == [("WAL_BLOAT", "WARN", "RESOLVED")]
    tight = Watchdog(store, None, started_ts_ms=now, quote_age_ms=10**12, startup_grace_ms=10**12,
                     disk_margin_bytes=10**15)
    assert tight.cycle(now + 3)["DB_GROWTH"][0] == "CRITICAL"


def test_disconnected_adapter_needs_ten_minutes(store):
    now = utc_ms()
    dog = watchdog(store, None, now, quote_age_ms=10**12, startup_grace_ms=10**12)
    store.health("crypto_movers", now, "error", error="451")
    assert "DISCONNECTED_ADAPTER" not in dog.cycle(now + 1000)
    assert "DISCONNECTED_ADAPTER" not in dog.cycle(now + 9 * 60_000)
    assert dog.cycle(now + 11 * 60_000)["DISCONNECTED_ADAPTER"][2]["adapters"][0]["adapter"] == "crypto_movers"
    store.health("crypto_movers", now + 12 * 60_000, "ok")
    dog.cycle(now + 12 * 60_000)
    assert incidents(store) == [("DISCONNECTED_ADAPTER", "WARN", "RESOLVED")]


def test_benchmark_curves_rebase_and_refuse_to_invent_points(store):
    now = utc_ms()
    start = now - now % HOUR - 10 * HOUR
    equity = [{"ts_ms": start + i * HOUR, "equity_usd": 10_000 + 10 * i} for i in range(11)]
    assert benchmark_curves(store.db, equity) == {"btc": [], "spy": [], "shadow_radar": []}
    with store.db:
        for i, price in enumerate((100.0, 102.0, 99.0)):
            open_ts = start + (i + 1) * HOUR - HOUR
            store.db.execute("INSERT INTO ohlcv_bars VALUES ('BTCUSDT','binance','spot','1h',?,?,?,?,?,?,1,1)",
                             (open_ts, open_ts + HOUR, price, price, price, price))
        quote_one = stock_quote("SPY", start + 2 * HOUR, price=600)
        save_equity(store.db, quote_one)
        add_idea(store.db, 1, outcome="TARGET_HIT", created=start)
        store.db.execute("UPDATE proposal_outcomes SET resolved_ts_ms=? WHERE proposal_id=1", (start + 3 * HOUR,))
    curves = benchmark_curves(store.db, equity)
    btc = curves["btc"]
    assert [point["value"] for point in btc] == pytest.approx([10_000, 10_200, 9_900])
    assert btc[0]["ts_ms"] == start + HOUR and btc[0]["raw"] == 100.0
    assert curves["spy"] == [] and curves["shadow_radar"] == []  # one real point each is not a line
    with store.db:
        save_equity(store.db, stock_quote("SPY", start + 5 * HOUR, price=612))
        add_idea(store.db, 2, outcome="STOP_HIT", created=start)
        store.db.execute("UPDATE proposal_outcomes SET resolved_ts_ms=? WHERE proposal_id=2", (start + 6 * HOUR,))
    curves = benchmark_curves(store.db, equity)
    assert [point["value"] for point in curves["spy"]] == pytest.approx([10_000, 10_200])
    cost = .14 / 2
    assert [point["value"] for point in curves["shadow_radar"]] == pytest.approx([10_000, 10_000 * (1 + .01 * (-1 - cost))])
    assert benchmark_curves(store.db, equity[6:])["btc"] == []  # no BTC bars inside the later window


def test_snapshot_carries_watchdog_storage_and_benchmarks(store):
    now = utc_ms()
    runtime(store, now)
    Watchdog(store, None, started_ts_ms=now - 10**6, disk_margin_bytes=-10**15).cycle(now)
    snapshot = dashboard_snapshot(store.db, now + 1)
    assert snapshot["watchdog"]["open_count"] == 1 and snapshot["watchdog"]["incidents"][0]["check_key"] == "QUOTE_FREEZE"
    assert set(snapshot["storage_stats"]) == {"db_bytes", "wal_bytes", "free_disk_bytes", "sampled_ts_ms"}
    assert dashboard_snapshot(store.db, now + 2)["storage_stats"] == snapshot["storage_stats"]  # sampled once a minute
    assert snapshot["storage_stats"]["db_bytes"] > 0
    assert set(snapshot["benchmarks"]) == {"btc", "spy", "shadow_radar"}
    assert json.dumps(snapshot["watchdog"])
