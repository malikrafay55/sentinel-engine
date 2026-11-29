import asyncio
import json
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import Conflict, control, start_new_season
from sentinel.models import utc_ms
from sentinel.outcomes import simulate_calibration
from sentinel.paper import Paper, active_season
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app, dashboard_snapshot, journal_trades
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, store  # noqa: F401
from test_phase13b_active_desk import action_headers


def test_migration_013_backfills_season_one_and_keeps_history(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:12]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (4,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (7,1,'f','1','ETHUSDT','binance','perp','LONG','EXECUTED',100,98,104,.5,'f',4,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (31,7,'f','1','ETHUSDT','binance','perp','LONG','OPEN',1,100,98,104,5000,0,0)""")
        db.execute("INSERT INTO paper_equity_ledger VALUES (40,4321,'INIT',2500,2500,0,0,NULL,'f',NULL)")
        db.execute("INSERT INTO paper_equity_ledger VALUES (41,5000,'OPEN',2500,2500,1,0,31,'f',NULL)")
        before = {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
                  for name in ("paper_positions", "paper_equity_ledger", "signals")}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        for name, rows in before.items():
            now_rows = db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
            assert [row[:len(rows[0])] for row in now_rows] == rows, name
        assert db.execute("SELECT id,season_number,name,started_ts_ms,starting_balance_usd,ended_ts_ms FROM paper_seasons"
                          ).fetchall() == [(1, 1, "Season 1", 4321, 2500.0, None)]
        assert db.execute("SELECT DISTINCT season_id FROM paper_positions").fetchall() == [(1,)]
        assert db.execute("SELECT DISTINCT season_id FROM paper_equity_ledger").fetchall() == [(1,)]
        index, = db.execute("SELECT sql FROM sqlite_schema WHERE name='paper_init_idx'").fetchone()
        assert "season_id, event_type" in index
        with pytest.raises(sqlite3.IntegrityError, match="unknown paper season"):
            db.execute("UPDATE paper_positions SET season_id=9")
        with pytest.raises(sqlite3.IntegrityError, match="permanent history"):
            db.execute("DELETE FROM paper_seasons")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO paper_seasons(season_number,name,started_ts_ms,starting_balance_usd) VALUES (2,'x',1,1)")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,open_positions_count,"
                       "drawdown_pct) VALUES (9,'INIT',1,1,0,0)")


def open_stock(store, radar, symbol, now):
    with store.db:
        save_equity(store.db, stock_quote(symbol, now))
    ident = emit(store.db, now, stock_quote(symbol, now), "LONG", "CATALYST", 98)[0]
    control(store.db, now + 1, "approve", ident, {})
    radar.execution_tick(now + 2)
    return store.db.execute("SELECT id FROM paper_positions WHERE symbol=? AND status='OPEN'", (symbol,)).fetchone()[0]


def close_stock(store, radar, position, symbol, now, price):
    control(store.db, now, "close", position, {})
    with store.db:
        save_equity(store.db, stock_quote(symbol, now + 1, price=price))
    radar.execution_tick(now + 2)
    assert store.db.execute("SELECT status FROM paper_positions WHERE id=?", (position,)).fetchone() == ("CLOSED",)


SEASON_TWO = {"name": "Season 2 (Post-14C)", "starting_balance_usd": 5000.0, "note": "fresh start"}


def post(server_db, requests, headers=True):
    async def run():
        async with TestServer(create_app(server_db, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            out = []
            for method, path, payload in requests:
                kwargs = {"headers": action_headers(server) if headers else {}}
                if method == "POST":
                    kwargs["json"] = payload
                async with client.request(method, server.make_url(path), **kwargs) as response:
                    body = await response.json() if response.content_type == "application/json" else await response.text()
                    out.append((response.status, body))
            return out
    return asyncio.run(run())


def test_new_season_blocks_while_anything_is_live(store):
    now = utc_ms()
    radar = runtime(store, now)
    position = open_stock(store, radar, "NVDA", now)
    (status, body), = post(store.db_path, [("POST", "/api/seasons/reset", SEASON_TWO)])
    assert status == 409 and "open paper trade" in body["error"]
    control(store.db, now + 5, "close", position, {})
    with pytest.raises(Conflict, match="open paper trade"):
        start_new_season(store.db, now + 6, SEASON_TWO)
    with store.db:
        save_equity(store.db, stock_quote("NVDA", now + 7, price=131))
    radar.execution_tick(now + 8)
    later = utc_ms()
    with store.db:
        save_equity(store.db, stock_quote("AMD", later))
    pending = emit(store.db, later, stock_quote("AMD", later), "LONG", "CATALYST", 98)[0]
    control(store.db, later + 1, "approve", pending, {})
    with pytest.raises(Conflict, match="approved order"):
        start_new_season(store.db, later + 2, SEASON_TWO)
    assert active_season(store.db)["season_number"] == 1


@pytest.mark.parametrize("payload", [{"name": "", "starting_balance_usd": 1000}, {"name": "x" * 81, "starting_balance_usd": 1000},
                                     {"name": "S2", "starting_balance_usd": 99.9}, {"name": "S2", "starting_balance_usd": 2e7},
                                     {"name": "S2", "starting_balance_usd": True}, {"name": "S2", "starting_balance_usd": 1000, "x": 1},
                                     {"name": "S2", "starting_balance_usd": 1000, "note": "n" * 501}])
def test_new_season_validates_input(store, payload):
    runtime(store, utc_ms())
    with pytest.raises(ValueError):
        start_new_season(store.db, utc_ms(), payload)


def test_new_season_archives_resets_and_scopes_the_account(store):
    now = utc_ms()
    radar = runtime(store, now)
    first = open_stock(store, radar, "NVDA", now)
    close_stock(store, radar, first, "NVDA", now + 10, 125)
    season_one_net, = store.db.execute("SELECT net_pnl_usd FROM paper_positions WHERE id=?", (first,)).fetchone()
    equity_one = radar.paper.account().equity
    with store.db:  # A latched drawdown breaker, a soft pause and AUTO must all reset.
        store.db.execute("UPDATE paper_risk_state SET halted_ts_ms=?,max_drawdown_pct=17,soft_pause_reason='DAILY_LOSS_LIMIT',"
                         "soft_pause_ts_ms=?", (now, now))
        store.db.execute("UPDATE runtime_settings SET value_json='\"AUTO\"' WHERE key='execution_mode'")

    assert post(store.db_path, [("POST", "/api/seasons/reset", SEASON_TWO)], headers=False)[0][0] == 403
    (status, body), = post(store.db_path, [("POST", "/api/seasons/reset", SEASON_TWO)])
    assert status == 201
    archived, active = body["archived_season"], body["active_season"]
    assert archived["season_number"] == 1 and archived["ended_ts_ms"] is not None
    assert archived["trades_closed"] == 1 and archived["net_pnl_usd"] == pytest.approx(season_one_net, abs=1e-9)
    assert archived["ending_equity_usd"] == pytest.approx(equity_one) and archived["max_drawdown_pct"] == 17
    assert archived["win_rate_pct"] == (100.0 if season_one_net > 0 else 0.0)
    assert (active["season_number"], active["name"], active["starting_balance_usd"], active["ended_ts_ms"]) == (
        2, "Season 2 (Post-14C)", 5000.0, None)
    assert store.db.execute("SELECT peak_equity_usd,halted_ts_ms,max_drawdown_pct,soft_pause_reason,soft_pause_ts_ms "
                            "FROM paper_risk_state").fetchone() == (5000.0, None, 0.0, None, None)
    assert store.db.execute("SELECT balance_usd,equity_usd,season_id FROM paper_equity_ledger WHERE event_type='INIT' "
                            "ORDER BY id").fetchall() == [(10000.0, 10000.0, 1), (5000.0, 5000.0, active["id"])]
    assert json.loads(store.db.execute("SELECT value_json FROM runtime_settings WHERE key='execution_mode'").fetchone()[0]) == "MANUAL"
    audit, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='SEASON_STARTED'").fetchone()
    assert json.loads(audit)["previous_execution_mode"] == "AUTO"

    account = radar.paper.account()
    assert (account.balance, account.equity, account.count) == (5000.0, 5000.0, 0)
    assert store.db.execute("SELECT count(*) FROM paper_positions WHERE id=? AND season_id=1", (first,)).fetchone() == (1,)
    snapshot = dashboard_snapshot(store.db, now + 50)
    assert snapshot["closed_positions"] == [] and snapshot["active_season"]["id"] == active["id"]
    assert [season["season_number"] for season in snapshot["seasons"]] == [2, 1]
    assert snapshot["account"]["starting_balance_usd"] == 5000.0 and snapshot["account"]["scorecard"]["trades_total"] == 0
    assert [point["equity_usd"] for point in snapshot["equity_curve"]] == [5000.0]

    responses = post(store.db_path, [("GET", "/api/journal/trades?scope=all", None),
                                     ("GET", "/api/journal/trades?scope=season", None),
                                     ("GET", "/api/journal/trades?scope=season&season_id=1", None),
                                     ("GET", "/api/journal/trades?scope=season&season_id=99", None),
                                     ("GET", "/api/journal/trades?scope=forever", None)])
    assert [status for status, _ in responses] == [200, 200, 200, 404, 400]
    assert [trade["id"] for trade in responses[0][1]["trades"]] == [first]
    assert responses[1][1]["trades"] == [] and [t["id"] for t in responses[2][1]["trades"]] == [first]

    # An engine restart keeps Season 2's own balance even though config still says 10,000.
    restarted = Paper(store, CONFIG["paper"], now + 60)
    assert restarted.account().equity == 5000.0

    second = open_stock(store, radar, "AMD", now + 100)
    close_stock(store, radar, second, "AMD", now + 200, 128)
    assert store.db.execute("SELECT season_id FROM paper_positions WHERE id=?", (second,)).fetchone() == (active["id"],)
    assert store.db.execute("SELECT DISTINCT season_id FROM paper_equity_ledger WHERE ts_ms>?", (now + 40,)).fetchall() == [
        (active["id"],)]
    net, = store.db.execute("SELECT TOTAL(net_pnl_usd) FROM paper_positions WHERE season_id=?", (active["id"],)).fetchone()
    assert abs(radar.paper.account().equity - (5000 + net)) < 1e-6
    assert len(journal_trades(store.db, "all")["trades"]) == 2


def add_idea(db, ident, *, trigger="MOVER", score=80, outcome="TARGET_HIT", symbol="AAAUSDT", asset="crypto",
             direction="LONG", gap=0, event=0, ai=None, created=None, eval_24h=None, stop=98.0, target=104.0):
    created = utc_ms() - 3_600_000 if created is None else created
    db.execute("""
        INSERT INTO trade_proposals(id,created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
            market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,
            ref_price,stop_loss,take_profit,suggested_risk_pct,rationale,gap_pct,gap_warning,event_risk_warning,
            ai_verdict_json)
        VALUES (?,?,?,'REJECTED',NULL,?,?,'binance','perp',?,?,0,0,0,?,100,?,?,1,'f',0,?,?,?)
    """, (ident, created, created + 1, asset, symbol, direction, trigger, score, stop, target, gap, event, ai))
    db.execute("""
        INSERT INTO proposal_outcomes(proposal_id,symbol,market_type,direction,trigger_type,composite_score,ref_price,
            stop_loss,take_profit,created_ts_ms,eval_24h_pct,mfe_pct,mae_pct,hypothetical_outcome)
        VALUES (?,?,'perp',?,?,?,100,?,?,?,?,1.5,-0.5,?)
    """, (ident, symbol, direction, trigger, score, stop, target, created, eval_24h, outcome))


def test_simulator_math_filters_baseline_and_streaks(store):
    base = utc_ms() - 10 * 3_600_000
    with store.db:
        # 2% stop and 4% target: target = +2R, stop = -1R; 14 bps costs 0.07R per idea.
        add_idea(store.db, 1, score=90, outcome="TARGET_HIT", created=base)
        add_idea(store.db, 2, score=90, outcome="STOP_HIT", created=base + 1)
        add_idea(store.db, 3, score=90, outcome="STOP_HIT", created=base + 2)
        add_idea(store.db, 4, score=90, outcome="EXPIRED_FLAT", eval_24h=1.0, created=base + 3)
        add_idea(store.db, 5, score=60, outcome="TARGET_HIT", created=base + 4)
        add_idea(store.db, 6, score=95, outcome="TARGET_HIT", gap=1, created=base + 5)
        add_idea(store.db, 7, score=95, outcome="TARGET_HIT", event=1, created=base + 6)
        add_idea(store.db, 8, score=95, outcome="TARGET_HIT", symbol="BADUSDT", created=base + 7)
        add_idea(store.db, 9, score=95, outcome="OPEN", created=base + 8)
        add_idea(store.db, 10, score=95, outcome="STOP_HIT", trigger="CATALYST", asset="equity", symbol="NVDA",
                 created=base + 9)
        add_idea(store.db, 11, score=95, outcome="STOP_HIT", stop=100.0, created=base + 10)  # corrupted bracket
        add_idea(store.db, 12, score=95, outcome="TARGET_HIT", ai='{"verdict":"ok"}', created=base + 11)
    now = utc_ms()
    result = simulate_calibration(store.db, {"min_score": 80, "triggers": ["MOVER"], "exclude_gap_warning": True,
                                             "exclude_event_risk": True, "exclude_symbols": ["BADUSDT"]}, now)
    # Kept: 1,2,3,4 (MOVER, >=80), 9 (open), 11 (invalid), 12. Dropped: 5 score, 6 gap, 7 event, 8 symbol, 10 trigger.
    assert (result["matched_total"], result["resolved_count"], result["still_open_count"],
            result["invalid_bracket_count"]) == (7, 5, 1, 1)
    assert (result["target_hits"], result["stop_hits"], result["expired_flat"]) == (2, 2, 1)
    cost = .14 / 2
    expected = [2 - cost, -1 - cost, -1 - cost, .5 - cost, 2 - cost]
    assert result["total_net_r"] == pytest.approx(sum(expected))
    assert result["avg_net_r"] == pytest.approx(sum(expected) / 5)
    assert result["hypothetical_return_pct"] == pytest.approx(sum(expected) * 1.0)
    assert result["target_hit_rate_pct"] == pytest.approx(40.0) and result["max_consecutive_losses"] == 2
    assert result["low_sample"] is True and result["avg_mfe_pct"] == pytest.approx(1.5)
    assert result["baseline"]["matched_total"] == 12 and result["baseline"]["resolved_count"] == 10
    assert result["delta_vs_baseline"]["avg_net_r"] == pytest.approx(result["avg_net_r"] - result["baseline"]["avg_net_r"])
    assert set(result["by_trigger"]) == {"MOVER"}

    ai_only = simulate_calibration(store.db, {"require_ai_verdict": True}, now)
    assert ai_only["matched_total"] == 1 and ai_only["target_hits"] == 1
    costly = simulate_calibration(store.db, {"min_score": 80, "triggers": ["MOVER"], "cost_bps_roundtrip": 0,
                                             "risk_per_trade_pct": .5}, now)
    assert costly["hypothetical_return_pct"] == pytest.approx(costly["total_net_r"] * .5)
    stocks = simulate_calibration(store.db, {"asset_classes": ["equity"], "directions": ["LONG"]}, now)
    assert stocks["matched_total"] == 1 and stocks["stop_hits"] == 1
    recent = simulate_calibration(store.db, {"lookback_days": 1}, now + 2 * 86_400_000)
    assert recent["matched_total"] == 0 and recent["baseline"]["matched_total"] == 0


def test_simulator_large_sample_clears_low_sample(store):
    with store.db:
        for ident in range(1, 31):
            add_idea(store.db, ident, outcome="TARGET_HIT" if ident % 3 else "STOP_HIT")
    assert simulate_calibration(store.db, {}, utc_ms())["low_sample"] is False


@pytest.mark.parametrize("payload", [{"min_score": 101}, {"min_score": "80"}, {"triggers": ["NEWS"]},
                                     {"triggers": "MOVER"}, {"asset_classes": ["fx"]}, {"directions": ["UP"]},
                                     {"exclude_gap_warning": 1}, {"lookback_days": 0}, {"lookback_days": 400},
                                     {"exclude_symbols": ["btcusdt"]}, {"exclude_symbols": [f"S{i}" for i in range(51)]},
                                     {"risk_per_trade_pct": 3}, {"cost_bps_roundtrip": -1}, {"unknown": 1},
                                     {"triggers": ["MOVER", "MOVER"]}])
def test_simulator_rejects_bad_filters_over_http(store, payload):
    runtime(store, utc_ms())
    (status, body), = post(store.db_path, [("POST", "/api/calibration/simulate", payload)])
    assert status == 400 and "error" in body


def test_simulator_http_needs_csrf_and_never_writes(store):
    runtime(store, utc_ms())
    with store.db:
        add_idea(store.db, 1)
    changes = store.db.total_changes
    (denied, _), = post(store.db_path, [("POST", "/api/calibration/simulate", {})], headers=False)
    (status, body), = post(store.db_path, [("POST", "/api/calibration/simulate", {"min_score": 50})])
    assert denied == 403 and status == 200 and body["resolved_count"] == 1
    assert store.db.total_changes == changes
