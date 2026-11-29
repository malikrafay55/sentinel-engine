import asyncio
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import Conflict, apply_soft_breakers, control, submit_manual
from sentinel.models import utc_ms
from sentinel.paper import DAY_MS, Paper, period_loss_pct, period_starts
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.strategies.base import Idea
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, NOW, quote, regime, store, submit  # noqa: F401
from test_phase12b import mover
from test_phase13b_active_desk import action_headers

NEW_KEYS = {"daily_loss_limit_pct": 3.0, "weekly_loss_limit_pct": 6.0, "max_same_direction_crypto": 2}


def test_migration_012_preserves_rows_settings_and_keys(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:11]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (19,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (12,1,'f','1','ETHUSDT','binance','perp','LONG','EXECUTED',100,98,104,.5,'f',19,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (88,12,'f','1','ETHUSDT','binance','perp','LONG','OPEN',1,100,98,104,1,0,0)""")
        db.execute("INSERT INTO paper_equity_ledger VALUES (91,1,'INIT',10000,10000,0,0,NULL,'f',NULL)")
        db.execute("INSERT INTO paper_risk_state(singleton,peak_equity_usd,halted_ts_ms) VALUES (1,10000,NULL)")
        db.execute("UPDATE runtime_settings SET value_json='\"PAUSED\"',updated_by='USER',updated_ts_ms=5 WHERE key='execution_mode'")
        db.execute("UPDATE runtime_settings SET value_json='7',updated_by='USER' WHERE key='default_leverage'")
        names = ("paper_positions", "paper_equity_ledger", "signals", "runtime_settings", "paper_risk_state")
        before = {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall() for name in names}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        for name, rows in before.items():
            now_rows = db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
            if name == "runtime_settings":
                now_rows = [row for row in now_rows if row[0] not in {*NEW_KEYS, "telegram_commands_enabled", "regime_risk_scaling_enabled", "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades", "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}]
            assert [row[:len(rows[0])] for row in now_rows] == rows, name
        seeded = {key: json.loads(value) for key, value in db.execute(
            "SELECT key,value_json FROM runtime_settings WHERE key IN (?,?,?)", tuple(NEW_KEYS))}
        assert seeded == NEW_KEYS
        assert db.execute("SELECT soft_pause_reason,soft_pause_ts_ms FROM paper_risk_state").fetchone() == (None, None)
        for key, value in (("daily_loss_limit_pct", "26"), ("weekly_loss_limit_pct", "-1"),
                           ("max_same_direction_crypto", "4"), ("max_same_direction_crypto", "2.5")):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute("UPDATE runtime_settings SET value_json=? WHERE key=?", (value, key))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE paper_risk_state SET soft_pause_reason='OTHER'")


def test_period_starts_use_utc_day_and_monday():
    monday = 1_795_392_000_000  # 2026-11-23 00:00 UTC, a Monday
    assert period_starts(monday + 3 * DAY_MS + 5_000) == (monday + 3 * DAY_MS, monday)
    assert period_starts(monday) == (monday, monday)
    assert period_starts(monday - 1) == (monday - DAY_MS, monday - 7 * DAY_MS)


def realize_loss(store, amount, ts):
    with store.db:
        store.db.execute("INSERT OR IGNORE INTO regime_snapshots VALUES (900,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        signal = store.db.execute("""INSERT INTO signals(ts_ms,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,entry_ref_price,stop_loss,take_profit,confidence,rationale,regime_snapshot_id,
            trigger_close_ts_ms) VALUES (?,'fixture','1','XRPUSDT','binance','perp','LONG','EXECUTED',1,.5,2,.5,'f',900,?)
            """, (ts, ts - 1)).lastrowid
        store.db.execute("""INSERT INTO paper_positions(signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,
            gross_pnl_usd,fees_usd,funding_usd,net_pnl_usd,unrealized_pnl_usd)
            VALUES (?,'fixture','1','XRPUSDT','binance','perp','LONG','CLOSED',1,1,.5,2,?,?,.5,'STOP_LOSS',?,0,0,?,0)
            """, (signal, ts, ts, -amount, -amount))


def mode(store):
    return json.loads(store.db.execute("SELECT value_json FROM runtime_settings WHERE key='execution_mode'").fetchone()[0])


def test_daily_breaker_pauses_once_audits_and_clears_on_resume(store):
    day = utc_ms() - utc_ms() % DAY_MS
    radar = runtime(store, day - 3_600_000)  # INIT equity 10,000 before today's boundary.
    realize_loss(store, 290, day + 1000)
    radar.execution_tick(day + 2000)
    assert mode(store) == "MANUAL"  # 2.9% is under the 3% limit.
    realize_loss(store, 20, day + 3000)
    radar.execution_tick(day + 4000)
    assert mode(store) == "PAUSED"
    assert store.db.execute("SELECT soft_pause_reason,soft_pause_ts_ms FROM paper_risk_state").fetchone() == (
        "DAILY_LOSS_LIMIT", day + 4000)
    details, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='SOFT_BREAKER_TRIPPED'").fetchone()
    details = json.loads(details)
    assert details["reason"] == "DAILY_LOSS_LIMIT" and details["loss_pct"] == pytest.approx(3.1)
    assert details["baseline_equity_usd"] == 10000 and details["limit_pct"] == 3.0
    snapshot = dashboard_snapshot(store.db, day + 4500)["account"]
    assert snapshot["daily_loss_pct"] == pytest.approx(3.1) and snapshot["soft_pause_reason"] == "DAILY_LOSS_LIMIT"

    control(store.db, day + 5000, "mode", 0, {"execution_mode": "MANUAL"})
    assert store.db.execute("SELECT soft_pause_reason,soft_pause_ts_ms FROM paper_risk_state").fetchone() == (None, None)
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='SOFT_PAUSE_CLEARED'").fetchone() == (1,)
    radar.execution_tick(day + 6000)
    assert mode(store) == "MANUAL"  # The operator's resume holds for the rest of the UTC day.


def test_weekly_breaker_trips_when_daily_is_disabled(store):
    now = utc_ms()
    day, week = period_starts(now)
    radar = runtime(store, week - 3_600_000)
    control(store.db, now, "mode", 0, {"daily_loss_limit_pct": 0})
    realize_loss(store, 610, max(week + 1000, day + 1000))
    assert period_loss_pct(store.db, now + 5000, radar.paper.account().equity)["weekly_loss_pct"] == pytest.approx(6.1)
    radar.execution_tick(now + 5000)
    assert mode(store) == "PAUSED"
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == ("WEEKLY_LOSS_LIMIT",)


def test_soft_breaker_leaves_manual_pause_alone_and_zero_disables(store):
    day = utc_ms() - utc_ms() % DAY_MS
    radar = runtime(store, day - 3_600_000)
    realize_loss(store, 500, day + 1000)
    control(store.db, day + 1500, "mode", 0, {"daily_loss_limit_pct": 0, "weekly_loss_limit_pct": 0})
    radar.execution_tick(day + 2000)
    assert mode(store) == "MANUAL"
    control(store.db, day + 2500, "mode", 0, {"execution_mode": "PAUSED", "daily_loss_limit_pct": 3})
    assert apply_soft_breakers(store.db, day + 3000, radar.paper.account().equity) is None
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == (None,)


@pytest.mark.parametrize("payload", [{"daily_loss_limit_pct": 26}, {"weekly_loss_limit_pct": -1},
                                     {"daily_loss_limit_pct": True}, {"max_same_direction_crypto": 0},
                                     {"max_same_direction_crypto": 2.0}])
def test_risk_settings_validation(store, payload):
    runtime(store, NOW)
    with pytest.raises(ValueError):
        control(store.db, NOW, "mode", 0, payload)


def open_two_longs(store, regime):
    paper = Paper(store, CONFIG["paper"], NOW)
    for symbol in ("BTCUSDT", "ETHUSDT"):
        assert submit(paper, regime, symbol) == "EXECUTED"
    return paper


def test_same_direction_cap_in_allocation_and_desk(store, regime):
    paper = open_two_longs(store, regime)
    sol = quote("SOLUSDT", NOW)
    assert paper.allocation(sol, Idea("LONG", 100, 95, 110, .5, "f"), NOW) == (None, "MAX_SAME_DIRECTION_CRYPTO")
    assert paper.allocation(sol, Idea("SHORT", 100, 105, 90, .5, "f"), NOW)[1] is None
    control(store.db, NOW, "mode", 0, {"max_same_direction_crypto": 3})
    assert paper.allocation(sol, Idea("LONG", 100, 95, 110, .5, "f"), NOW)[1] is None


def test_same_direction_cap_http_approve_and_manual_order(store, regime, monkeypatch):
    open_two_longs(store, regime)
    now = utc_ms()
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: now)
    long_id = emit(store.db, now, mover("SOLUSDT", now), "LONG", "MOVER", high_volume=True)[0]
    with store.db:
        store.db.execute("UPDATE paper_positions SET opened_ts_ms=?", (now,))
    with store.db:
        save_equity(store.db, stock_quote("NVDA", now))
    stock_id = emit(store.db, now, stock_quote("NVDA", now), "LONG", "CATALYST", 98)[0]

    async def run():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            headers = action_headers(server)

            async def post(path, payload):
                async with client.post(server.make_url(path), json=payload, headers=headers) as response:
                    return response.status, await response.json()

            status, body = await post(f"/api/proposals/{long_id}/approve", {})
            assert status == 409
            assert body["error"] == ("You already have 2 open LONG crypto trades (limit: 2). "
                                     "Close one or raise the limit in Settings.")
            assert (await post(f"/api/proposals/{stock_id}/approve", {}))[0] == 200  # Equities are not capped.

    asyncio.run(run())
    sample = SimpleNamespace(quote=quote("SOLUSDT", now), equity=None)
    order = {"symbol": "SOLUSDT", "market_type": "perp", "direction": "LONG", "stop_loss": 95, "take_profit": 130,
             "sizing_mode": "RISK_PCT", "risk_pct": .5, "leverage": 1, "margin_mode": "CROSS"}
    with pytest.raises(Conflict, match="2 open LONG crypto trades"):
        submit_manual(store.db, now, order, sample, CONFIG["paper"])
    assert submit_manual(store.db, now, {**order, "direction": "SHORT", "stop_loss": 105, "take_profit": 80},
                         sample, CONFIG["paper"])["status"] == "APPROVED"


def test_flatten_all_pauses_queues_closes_once_and_reconciles(store, monkeypatch):
    now = utc_ms()
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: now + 10)
    radar = runtime(store, now)
    ids = []
    for symbol in ("NVDA", "AMD", "MSFT"):
        with store.db:
            save_equity(store.db, stock_quote(symbol, now))
        ident = emit(store.db, now, stock_quote(symbol, now), "LONG", "CATALYST", 98)[0]
        control(store.db, now + 1, "approve", ident, {})
        ids.append(ident)
    radar.execution_tick(now + 2)
    positions = [row[0] for row in store.db.execute("SELECT id FROM paper_positions WHERE status='OPEN' ORDER BY id")]
    assert len(positions) == 3
    control(store.db, now + 3, "close", positions[0], {})

    async def run():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            url, headers = server.make_url("/api/desk/flatten-all"), action_headers(server)
            for bad in ({"Origin": headers["Origin"]}, {"X-Sentinel-Action": "1"}):
                async with client.post(url, json={}, headers=bad) as response:
                    assert response.status == 403
            async with client.post(url, json={"extra": 1}, headers=headers) as response:
                assert response.status == 400
            async with client.post(url, json={"note": "fixture"}, headers=headers) as response:
                assert response.status == 202
                return await response.json()

    result = asyncio.run(run())
    assert result == {"execution_mode": "PAUSED", "queued_position_ids": positions[1:], "already_queued_count": 1}
    assert mode(store) == "PAUSED"
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == ("FLATTEN_ALL",)
    assert store.db.execute("""SELECT position_id,close_pct FROM position_close_requests
        WHERE status='CLOSE_REQUESTED' ORDER BY position_id""").fetchall() == [(p, 100) for p in positions]
    audit, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='FLATTEN_ALL_REQUESTED'").fetchone()
    assert json.loads(audit)["queued_position_ids"] == positions[1:]
    later = now + 2000
    for symbol in ("NVDA", "AMD", "MSFT"):
        with store.db:
            save_equity(store.db, stock_quote(symbol, later, price=133))
    radar.execution_tick(later + 1)
    assert store.db.execute("SELECT count(*) FROM paper_positions WHERE status='OPEN'").fetchone() == (0,)
    net, = store.db.execute("SELECT TOTAL(net_pnl_usd) FROM paper_positions").fetchone()
    assert abs(radar.paper.account().equity - (10000 + net)) <= 1e-6
    assert mode(store) == "PAUSED"
    control(store.db, later + 5, "mode", 0, {"execution_mode": "MANUAL"})
    assert store.db.execute("SELECT soft_pause_reason FROM paper_risk_state").fetchone() == (None,)


def test_snapshot_reports_exposure(store, regime):
    open_two_longs(store, regime)
    exposure = dashboard_snapshot(store.db, NOW)["portfolio_exposure"]
    assert exposure["open_crypto_longs"] == 2 and exposure["open_crypto_shorts"] == 0
    assert exposure["short_notional_usd"] == 0
    assert exposure["net_notional_usd"] == exposure["gross_notional_usd"] == exposure["long_notional_usd"] > 0


def test_replay_paper_ignores_the_desk_direction_cap(store, regime):
    from sentinel.backtest import ReplayPaper
    open_two_longs(store, regime)
    replay = ReplayPaper(store, CONFIG["paper"], NOW)
    assert replay.allocation(quote("SOLUSDT", NOW), Idea("LONG", 100, 95, 110, .5, "f"), NOW)[1] is None
