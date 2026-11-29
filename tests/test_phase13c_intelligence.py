import asyncio
import json
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import control
from sentinel.journal import TAGS, auto_readiness, calibration
from sentinel.models import utc_ms
from sentinel.outcomes import outcome_summary
from sentinel.paper import Paper
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, NOW, quote, regime, store, submit  # noqa: F401
from test_phase13b_active_desk import action_headers


def test_migration_011_keeps_rows_ids_and_keys(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:10]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (19,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (12,1,'f','1','NVDA','yahoo_finance','equity_sim','LONG','EXECUTED',100,98,104,.5,'f',19,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (88,12,'f','1','NVDA','yahoo_finance','equity_sim','LONG','OPEN',1,100,98,104,1,0,0)""")
        db.execute("INSERT INTO paper_equity_ledger VALUES (91,1,'OPEN',10000,10000,1,0,88,'f',NULL)")
        db.execute("""INSERT INTO position_close_requests(id,position_id,requested_ts_ms,note,status,close_pct)
            VALUES (51,88,1,'f','CLOSE_REQUESTED',100)""")
        original = {table: db.execute(f"SELECT * FROM {table}").fetchall()
                    for table in ("paper_positions", "paper_equity_ledger", "position_close_requests", "signals")}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        for table, rows in original.items():
            assert [row[:len(rows[0])] for row in db.execute(f"SELECT * FROM {table}")] == rows
        assert db.execute("""SELECT approval_to_fill_ms,ref_to_fill_drift_bps,entry_quote_source,entry_quote_age_ms,
            journal_tags_json,journal_note FROM paper_positions""").fetchone() == (None, None, None, None, "[]", "")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE paper_positions SET journal_tags_json='{}'")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE paper_positions SET entry_quote_source='manual'")


@pytest.mark.parametrize("side,fill_price", [("LONG", 132.31), ("SHORT", 129.69)])
def test_fill_telemetry_records_signed_drift_source_age_and_approval_time(store, side, fill_price):
    now = utc_ms()
    radar = runtime(store, now)
    opening = stock_quote("AMD", now)
    with store.db:
        save_equity(store.db, opening)
    ident = emit(store.db, now, opening, side, "CATALYST", 98)[0]
    control(store.db, now + 1000, "approve", ident, {})
    later = now + 4000
    with store.db:
        save_equity(store.db, stock_quote("AMD", later - 1500, price=fill_price))
    radar.execution_tick(later)
    ref, = store.db.execute("SELECT ref_price FROM trade_proposals").fetchone()
    entry, approval, drift, source, age = store.db.execute("""
        SELECT entry_price,approval_to_fill_ms,ref_to_fill_drift_bps,entry_quote_source,entry_quote_age_ms
        FROM paper_positions""").fetchone()
    sign = 1 if side == "LONG" else -1
    assert ref == 131
    assert drift == pytest.approx(sign * (entry - ref) / ref * 10_000)
    assert drift > 0  # The price moved against both sides before the fill.
    assert (approval, source, age) == (3000, "equity_delayed", 1500)


def test_auto_proposals_have_no_approval_time_and_mover_fills_are_delayed(store):
    now = utc_ms()
    radar = runtime(store, now)
    mover = {"symbol": "LINKUSDT", "price": 10, "day_change_pct": 5, "quote_volume": 1e8,
             "trade_count": 1000, "position_in_range": .9, "received_ts_ms": now - 45_000}
    with store.db:
        store.db.execute("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)", tuple(mover.values()))
    ident = emit(store.db, now, mover, "LONG", "MOVER", high_volume=True)[0]
    control(store.db, now, "approve", ident, {})
    with store.db:
        store.db.execute("UPDATE trade_proposals SET execution_origin='AUTO' WHERE id=?", (ident,))
        store.db.execute("UPDATE runtime_settings SET value_json='\"AUTO\"' WHERE key='execution_mode'")
        store.db.execute("UPDATE runtime_settings SET value_json='0' WHERE key='auto_min_score'")
    radar.execution_tick(now, failed_entry_quotes={"LINKUSDT"})
    assert store.db.execute("""SELECT approval_to_fill_ms,entry_quote_source,entry_quote_age_ms
        FROM paper_positions""").fetchone() == (None, "mover_rest_24hr", 45000)
    quality = dashboard_snapshot(store.db, now)["execution_quality"]
    assert quality["sample_count"] == 1 and quality["low_sample"] is True
    assert quality["delayed_fill_pct"] == 100 and quality["approval_sample_count"] == 0
    assert quality["avg_approval_to_fill_ms"] is None


def add_outcome(db, ident, trigger, score, decision, outcome):
    status, origin = {"APPROVED": ("APPROVED", "MANUAL"), "REJECTED": ("REJECTED", None),
                      "EXPIRED": ("EXPIRED", None), "AUTO": ("FAILED", "AUTO"),
                      "FAILED": ("FAILED", "MANUAL")}[decision]
    db.execute("""
        INSERT INTO trade_proposals(id,created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
            market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,
            ref_price,stop_loss,take_profit,suggested_risk_pct,rationale,gap_pct,gap_warning)
        VALUES (?,1,2,?,?,'crypto','AAAUSDT','binance','perp','LONG',?,0,0,0,?,100,98,104,1,'f',0,0)
    """, (ident, status, origin, trigger, score))
    db.execute("""
        INSERT INTO proposal_outcomes(proposal_id,symbol,market_type,direction,trigger_type,composite_score,ref_price,
            stop_loss,take_profit,created_ts_ms,eval_4h_pct,mfe_pct,mae_pct,hypothetical_outcome,last_checked_ts_ms)
        VALUES (?,'AAAUSDT','perp','LONG',?,?,100,98,104,1,?,?,?,?,2)
    """, (ident, trigger, score, 2.0 if outcome == "TARGET_HIT" else -1.0,
          4.0 if outcome == "TARGET_HIT" else 0.5, -0.5 if outcome == "TARGET_HIT" else -2.0, outcome))


def test_calibration_splits_by_score_trigger_and_decision_and_withholds_small_rates(store):
    with store.db:
        for ident in range(1, 13):
            add_outcome(store.db, ident, "MOVER", 85, "APPROVED", "TARGET_HIT" if ident <= 9 else "STOP_HIT")
        for ident in range(13, 16):
            add_outcome(store.db, ident, "CATALYST", 65, "REJECTED", "STOP_HIT")
        add_outcome(store.db, 16, "MOVER", 95, "EXPIRED", "OPEN")
        add_outcome(store.db, 17, "MOVER", 95, "AUTO", "TARGET_HIT")  # AUTO is excluded like the shadow tracker.
    views = calibration(store.db)
    buckets = {row["bucket"]: row for row in views["by_score_bucket"]}
    assert [row["bucket"] for row in views["by_score_bucket"]] == ["<70", "70-79", "80-89", "90+"]
    assert (buckets["80-89"]["count"], buckets["80-89"]["resolved_count"]) == (12, 12)
    assert buckets["80-89"]["target_hit_pct"] == 75 and buckets["80-89"]["stop_hit_pct"] == 25
    assert buckets["80-89"]["avg_4h_pct"] == pytest.approx((9 * 2 - 3) / 12)
    assert buckets["80-89"]["low_sample"] is True and buckets["80-89"]["rates_withheld"] is False
    assert buckets["<70"]["count"] == 3 and buckets["<70"]["rates_withheld"] is True
    assert buckets["<70"]["stop_hit_pct"] is None and buckets["<70"]["avg_mae_pct"] is None
    assert (buckets["90+"]["count"], buckets["90+"]["resolved_count"]) == (1, 0)
    triggers = {row["trigger_type"]: row["count"] for row in views["by_trigger"]}
    assert triggers == {"CATALYST": 3, "CONFLUENCE": 0, "MOVER": 13, "TECHNICAL": 0, "MANUAL": 0}
    decisions = {row["decision"]: (row["count"], row["resolved_count"]) for row in views["by_decision"]}
    assert decisions == {"APPROVED": (12, 12), "REJECTED": (3, 3), "EXPIRED": (1, 0)}


FEEDS = [{"adapter_name": name, "status": "ok", "last_ok_ts_ms": NOW - 1000} for name in
         ("crypto_spot", "crypto_perp", "crypto_mark", "macro", "equity_watchlist", "crypto_movers")]
GOOD = {"trades_total": 30, "net_pnl_total_usd": 250.0, "profit_factor": 1.4, "losses": 9}


def readiness(score=GOOD, account=None, feeds=FEEDS):
    result = auto_readiness(account or {"drawdown_pct": 3.0, "halted_ts_ms": None}, score, feeds, NOW)
    return result["ready"], {check["key"]: check["passed"] for check in result["checks"]}


def test_auto_readiness_passes_only_when_every_check_passes():
    assert readiness() == (True, dict.fromkeys(
        ("forward_sample", "positive_edge", "drawdown_healthy", "feeds_healthy"), True))
    assert readiness({**GOOD, "trades_total": 29}) == (False, {
        "forward_sample": False, "positive_edge": False, "drawdown_healthy": True, "feeds_healthy": True})
    assert readiness({**GOOD, "net_pnl_total_usd": -5.0})[1]["positive_edge"] is False
    assert readiness({**GOOD, "profit_factor": 1.1})[1]["positive_edge"] is False
    assert readiness({**GOOD, "profit_factor": None, "losses": 0})[1]["positive_edge"] is True
    assert readiness(account={"drawdown_pct": 10.0, "halted_ts_ms": None})[1]["drawdown_healthy"] is False
    assert readiness(account={"drawdown_pct": 1.0, "halted_ts_ms": NOW})[1]["drawdown_healthy"] is False


@pytest.mark.parametrize("change", [
    {"status": "degraded"}, {"status": "error"}, {"last_ok_ts_ms": NOW - 16 * 60_000}, None])
def test_auto_readiness_fails_on_degraded_stale_or_missing_core_feeds(change):
    feeds = [dict(row) for row in FEEDS]
    if change is None:
        feeds.pop()
    else:
        feeds[1].update(change)
    ready, checks = readiness(feeds=feeds)
    assert ready is False and checks["feeds_healthy"] is False


def closed_trade(store, regime):
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime) == "EXECUTED"
    paper.on_quote(quote("BTCUSDT", NOW + 10, bid=90, ask=90.02))
    ident, status = store.db.execute("SELECT id,status FROM paper_positions").fetchone()
    assert status == "CLOSED"
    return ident


def test_journal_http_validates_persists_audits_and_requires_csrf(store, regime, monkeypatch):
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: NOW + 20)
    ident = closed_trade(store, regime)

    async def run():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            url, headers = server.make_url(f"/api/positions/{ident}/journal"), action_headers(server)

            async def call(payload, status, request_headers=headers, path=url):
                async with client.post(path, json=payload, headers=request_headers) as response:
                    assert response.status == status, await response.text()
                    return await response.json() if status != 403 else None

            await call({"tags": ["Clean Setup"]}, 403, request_headers={"Origin": headers["Origin"]})
            await call({"tags": ["Clean Setup"]}, 403, request_headers={"X-Sentinel-Action": "1"})
            await call({"tags": ["Lucky"]}, 400)
            await call({"tags": list(TAGS[:6])}, 400)
            await call({"tags": ["Tight Stop", "Tight Stop"]}, 400)
            await call({"note": "x" * 501}, 400)
            await call({"note": "bad\x00note"}, 400)
            await call({"tags": [], "extra": 1}, 400)
            await call({"note": "fine"}, 404, path=server.make_url("/api/positions/999/journal"))
            saved = await call({"tags": ["Tight Stop", "Clean Setup"], "note": " Stop sat inside the noise. "}, 200)
            assert saved == {"id": ident, "journal_tags": ["Clean Setup", "Tight Stop"],
                             "journal_note": "Stop sat inside the noise."}
            async with client.get(server.make_url("/api/snapshot")) as response:
                trade, = (await response.json())["closed_positions"]
            assert trade["journal_tags"] == ["Clean Setup", "Tight Stop"]
            assert trade["journal_note"] == "Stop sat inside the noise."
            assert {"approval_to_fill_ms", "ref_to_fill_drift_bps", "entry_quote_source",
                    "entry_quote_age_ms", "partials"} <= set(trade)

    asyncio.run(run())
    row = store.db.execute("SELECT journal_tags_json,journal_note FROM paper_positions").fetchone()
    assert row == ('["Clean Setup", "Tight Stop"]', "Stop sat inside the noise.")
    details, = store.db.execute("""SELECT details_json FROM audit_log
        WHERE event_type='POSITION_JOURNAL_UPDATED' AND entity_id=?""", (ident,)).fetchone()
    assert json.loads(details)["before"] == {"tags": [], "note": ""}
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POSITION_JOURNAL_UPDATED'").fetchone() == (1,)


def test_open_trades_cannot_be_journaled(store, regime):
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime) == "EXECUTED"
    ident, = store.db.execute("SELECT id FROM paper_positions").fetchone()
    from sentinel.desk import Conflict, audit
    from sentinel.journal import update_journal
    with pytest.raises(Conflict):
        update_journal(store.db, NOW, ident, {"tags": ["Clean Setup"]}, audit)


def test_failed_manual_approval_is_not_counted_as_an_approved_trade(store):
    with store.db:
        add_outcome(store.db, 1, "MOVER", 85, "APPROVED", "TARGET_HIT")
        add_outcome(store.db, 2, "MOVER", 85, "FAILED", "STOP_HIT")  # approved, but the fill was refused
    decisions = {row["decision"]: row for row in calibration(store.db)["by_decision"]}
    assert decisions["APPROVED"]["count"] == 1
    summary = {(row["trigger_type"], row["decision"]): row["count"] for row in outcome_summary(store.db)}
    assert summary[("MOVER", "APPROVED")] == 1
