import asyncio
import json
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.attribution import compute_attribution
from sentinel.models import utc_ms
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.telemetry import evaluate_post_exit
from sentinel.web import create_app
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, store  # noqa: F401
from test_phase14d_seasons_sim import open_stock

HOUR = 3_600_000
SLIP = CONFIG["paper"]["slippage_bps"] / 10_000


def test_migration_018_adds_telemetry_without_row_loss(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:17]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (4,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (7,1,'f','1','ETHUSDT','binance','perp','LONG','EXECUTED',100,98,104,.5,'f',4,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (31,7,'f','1','ETHUSDT','binance','perp','LONG','OPEN',1,100,98,104,5000,0,0)""")
        before = {name: db.execute(f"SELECT * FROM {name}").fetchall() for name in ("paper_positions", "signals")}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert {name: db.execute(f"SELECT * FROM {name}").fetchall() for name in before} == before
        base = ("INSERT INTO trade_telemetry(position_id,season_id,symbol,asset_class,market_type,direction,trigger_type,"
                "utc_hour_entry,day_of_week_entry,stop_distance_pct,planned_1r_usd) VALUES ")
        for bad in ("(99,1,'X','crypto','perp','LONG','MOVER',1,1,2,100)",  # unknown position
                    "(31,1,'X','crypto','perp','LONG','MOVER',24,1,2,100)", "(31,1,'X','crypto','perp','LONG','MOVER',1,1,0,100)",
                    "(31,1,'X','crypto','perp','LONG','MOVER',1,1,2,0)"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(base + bad)
        db.execute(base + "(31,1,'X','crypto','perp','LONG','MOVER',1,1,2,100)")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE trade_telemetry SET closed_ts_ms=5")  # an exit needs its reason


def tick(store, radar, now, price):
    with store.db:
        save_equity(store.db, stock_quote("NVDA", now, price=price))
    radar.execution_tick(now + 1)


def telemetry(store, pid):
    cursor = store.db.execute("SELECT * FROM trade_telemetry WHERE position_id=?", (pid,))
    return dict(zip([c[0] for c in cursor.description], cursor.fetchone()))


def test_full_lifecycle_path_exit_and_stop_hunt(store):
    now = utc_ms()
    radar = runtime(store, now)
    pid = open_stock(store, radar, "NVDA", now)
    position = dict(zip([c[0] for c in store.db.execute("SELECT * FROM paper_positions WHERE id=?", (pid,)).description],
                        store.db.execute("SELECT * FROM paper_positions WHERE id=?", (pid,)).fetchone()))
    entry, stop, qty = position["entry_price"], position["stop_loss"], position["qty"]
    t = telemetry(store, pid)
    risk_unit = entry - stop * (1 - SLIP)  # stocks pay no fee
    assert t["planned_1r_usd"] == pytest.approx(qty * risk_unit) and t["planned_1r_usd"] == pytest.approx(100.0)
    assert t["trigger_type"] == "CATALYST" and t["macro_state_entry"] == "RISK_ON" and t["stop_distance_pct"] == pytest.approx(
        (entry - stop) / entry * 100)
    assert t["proposal_id"] is not None and t["entry_quote_source"] == "equity_delayed" and t["sizing_mode"] == "RISK_PCT"
    assert json.loads(t["indicator_contributions_json"])["news_catalysts"] > 0
    assert t["entry_drift_bps"] == pytest.approx((entry / 131 - 1) * 10_000)

    tick(store, radar, now + 10, 134.0)  # favourable
    bid = 134.0 * (1 - 3 / 10_000)
    t = telemetry(store, pid)
    assert t["mfe_pct"] == pytest.approx((bid - entry) / entry * 100)
    assert t["mfe_r"] == pytest.approx((bid - entry) * qty / t["planned_1r_usd"]) and t["mfe_ts_ms"] is not None
    tick(store, radar, now + 20, 129.5)  # adverse
    low = 129.5 * (1 - 3 / 10_000)
    t = telemetry(store, pid)
    assert t["mae_r"] == pytest.approx((low - entry) * qty / t["planned_1r_usd"]) and t["regime_flipped_during_trade"] == 0
    with store.db:
        store.db.execute("INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,vix_level,recent_macro_news_count,details_json) "
                         "VALUES (?,'RISK_OFF','HIGH',30,0,'{}')", (now + 25,))
    tick(store, radar, now + 30, 130.0)
    assert telemetry(store, pid)["regime_flipped_during_trade"] == 1

    tick(store, radar, now + 40, 128.0)  # stop-out
    closed = dict(zip([c[0] for c in store.db.execute("SELECT * FROM paper_positions WHERE id=?", (pid,)).description],
                      store.db.execute("SELECT * FROM paper_positions WHERE id=?", (pid,)).fetchone()))
    assert closed["status"] == "CLOSED" and closed["exit_reason"] == "STOP_LOSS"
    t = telemetry(store, pid)
    one_r = t["planned_1r_usd"]
    assert t["realized_r"] == pytest.approx(closed["net_pnl_usd"] / one_r)
    assert t["gross_r"] == pytest.approx(closed["gross_pnl_usd"] / one_r) and t["cost_r"] == pytest.approx(0)
    assert t["gross_r"] - t["cost_r"] == pytest.approx(t["realized_r"])
    assert t["exit_efficiency_pct"] == pytest.approx(max(-100, min(100, t["realized_r"] / t["mfe_r"] * 100)))
    assert (t["exit_reason"], t["macro_state_exit"], t["vol_state_exit"]) == ("STOP_LOSS", "RISK_OFF", "HIGH")
    assert t["hold_duration_sec"] == max(0, (closed["closed_ts_ms"] - closed["opened_ts_ms"]) // 1000)
    exit_price, close_ts = closed["exit_price"], closed["closed_ts_ms"]

    later = close_ts + HOUR + 500
    with store.db:
        save_equity(store.db, stock_quote("NVDA", later, price=131.0))
    assert evaluate_post_exit(store.db, {}, later + 500) == [(pid, 1)]
    t = telemetry(store, pid)
    assert t["post_exit_1h_pct"] == pytest.approx((131.0 / exit_price - 1) * 100) and t["stopped_before_reversal"] is None
    late = close_ts + 4 * HOUR + 500
    with store.db:
        save_equity(store.db, stock_quote("NVDA", late, price=133.5))
    assert evaluate_post_exit(store.db, {}, late + 500) == [(pid, 4)]
    t = telemetry(store, pid)
    assert t["post_exit_4h_pct"] == pytest.approx((133.5 / exit_price - 1) * 100)
    assert t["post_exit_4h_pct"] >= 1.5 * t["stop_distance_pct"] and t["stopped_before_reversal"] == 1
    assert evaluate_post_exit(store.db, {}, late + 60_000) == []  # done


def seed_rows(db, now):
    rows = []
    with db:
        for i in range(40):
            db.execute("INSERT INTO signals VALUES (?,100,'f','1',?,'binance','perp','LONG','EXECUTED',100,98,104,.5,'f',(SELECT MAX(id) FROM regime_snapshots),NULL,?)",
                       (1000 + i, f"S{i}USDT", i))
            db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
                direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,
                gross_pnl_usd,fees_usd,net_pnl_usd,unrealized_pnl_usd) VALUES (?,?,'f','1',?,'binance','perp','LONG','CLOSED',
                1,100,98,104,?,?,100,'SIGNAL_EXIT',0,0,0,0)""", (1000 + i, 1000 + i, f"S{i}USDT", now - HOUR, now))
            us = i < 20
            clean = i % 2 == 0
            row = {"position_id": 1000 + i, "hour": 14 if us else 3, "drift": 2.0 if clean else 20.0,
                   "trigger": "MOVER" if i % 4 < 2 else "CATALYST",
                   "r": (1.0 if us else -.5) + (.2 if clean else -.2)}
            stop_hunt = 1 if i >= 36 else 0 if i >= 30 else None
            db.execute("""INSERT INTO trade_telemetry(position_id,season_id,symbol,asset_class,market_type,direction,trigger_type,
                composite_score,utc_hour_entry,day_of_week_entry,entry_drift_bps,stop_distance_pct,planned_1r_usd,leverage,
                mfe_r,mae_r,cost_r,realized_r,gross_r,closed_ts_ms,exit_reason,hold_duration_sec,stopped_before_reversal,
                regime_flipped_during_trade,exit_efficiency_pct)
                VALUES (?,1,?,'crypto','perp','LONG',?,85,?,2,?,2.0,100,1,1.5,-.5,.05,?,?,?,?,600,?,?,50)""",
                       (row["position_id"], f"S{i}USDT", row["trigger"], row["hour"], row["drift"], row["r"], row["r"] + .05,
                        now, "STOP_LOSS" if i >= 30 else "TAKE_PROFIT", stop_hunt, int(i % 5 == 0)))
            rows.append(row)
    return rows


def test_attribution_math_drivers_and_endpoint(store):
    now = utc_ms()
    runtime(store, now)
    rows = seed_rows(store.db, now)
    result = compute_attribution(store.db)
    overall = sum(row["r"] for row in rows) / 40
    assert result["overall"]["trades"] == 40 and result["overall"]["avg_net_r"] == pytest.approx(overall)

    def bucket(dimension, name):
        return next(item for item in result["factors"][dimension]["buckets"] if item["bucket"] == name)

    def expected(select):
        values = [row["r"] for row in rows if select(row)]
        return sum(values) / len(values) - overall, len(values)

    us = bucket("utc_session", "US Open 13–17")
    lift, n = expected(lambda row: row["hour"] == 14)
    assert (us["edge_lift_r"], us["trades"], us["confidence"]) == (pytest.approx(lift), n, "MODERATE")
    asia = bucket("utc_session", "Asia 00–08")
    assert asia["edge_lift_r"] == pytest.approx(expected(lambda row: row["hour"] == 3)[0])
    clean = bucket("entry_drift_bucket", "Clean (0–5 bps)")
    chased = bucket("entry_drift_bucket", "Chased (>12 bps)")
    assert clean["edge_lift_r"] == pytest.approx(.2) and chased["edge_lift_r"] == pytest.approx(-.2)
    assert clean["win_rate_pct"] == pytest.approx(100 * sum(r["r"] > 0 for r in rows if r["drift"] == 2) / 20)
    mover = bucket("trigger_type", "MOVER")
    assert mover["trades"] == 20 and mover["profit_factor"] == pytest.approx(
        sum(r["r"] for r in rows if r["trigger"] == "MOVER" and r["r"] > 0)
        / -sum(r["r"] for r in rows if r["trigger"] == "MOVER" and r["r"] < 0))
    assert bucket("leverage_bucket", "1x")["trades"] == 40 and bucket("funding_crowding", "Neutral / Non-Perp")["trades"] == 40
    assert result["top_helped"][0]["bucket"] == "US Open 13–17" and result["top_hurt"][0]["bucket"] == "Asia 00–08"
    assert result["top_helped"][1]["bucket"] == "Clean (0–5 bps)"
    assert result["top_helped"][1]["sentence"] == (f"Clean entries (0–5 bps drift) averaged {clean['avg_net_r']:+.2f}R across "
                                                   f"20 trades (+0.20R vs all trades)")
    assert all(item["edge_lift_r"] > 0 for item in result["top_helped"]) and len(result["top_hurt"]) <= 5
    diagnostics = result["diagnostics"]
    assert diagnostics["stop_outs_evaluated"] == 10 and diagnostics["stop_hunt_rate_pct"] == pytest.approx(40.0)
    assert diagnostics["avg_exit_efficiency_pct"] == pytest.approx(50.0)
    flipped = [r["r"] for i, r in enumerate(rows) if i % 5 == 0]
    stable = [r["r"] for i, r in enumerate(rows) if i % 5]
    assert diagnostics["regime_flip_impact_r"]["difference_r"] == pytest.approx(
        sum(flipped) / len(flipped) - sum(stable) / len(stable))

    async def fetch():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            out = []
            for query in ("all", "season", "nope"):
                async with client.get(server.make_url(f"/api/analytics/attribution?scope={query}")) as response:
                    out.append((response.status, await response.json()))
            return out
    (ok, body), (season_status, season_body), (bad, _) = asyncio.run(fetch())
    assert ok == 200 and body["overall"]["trades"] == 40 and body["scope"] == "all"
    assert body["top_helped"][0]["bucket"] == "US Open 13–17"
    assert season_status == 200 and season_body["overall"]["trades"] == 40 and bad == 400
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type LIKE 'ANALYTICS%'").fetchone() == (0,)
