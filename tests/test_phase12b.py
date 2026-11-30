import asyncio
import json
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import audit, control, settings
from sentinel.models import utc_ms
from sentinel.outcomes import HOUR, evaluate_outcomes, missing_perp_horizons
from sentinel.paper import Paper
from sentinel.radar import emit
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app, dashboard_snapshot

from test_hitl_radar import quote as equity_quote, runtime
from test_paper import BOUNDARY, CONFIG, NOW, quote, reconciliation, regime, store, submit  # noqa: F401


def test_v4_rebuild_preserves_ids_constraints_and_audit(tmp_path):
    v4 = tmp_path / "v4"
    v4.mkdir()
    for script in sorted(MIGRATIONS.glob("00[1-4]_*.sql")):
        (v4 / script.name).write_bytes(script.read_bytes())
    db_path = tmp_path / "migration.db"
    now = utc_ms()
    with closing(open_db(db_path, v4)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (12,?,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')", (now,))
        db.execute("""INSERT INTO signals VALUES
            (17,?,'fixture','v1','LINKUSDT','binance','perp','LONG','EXECUTED',100,99,110,.5,'fixture',12,NULL,?)""",
            (now, now-1))
        db.execute("""INSERT INTO paper_positions VALUES
            (23,17,'fixture','v1','LINKUSDT','binance','perp','LONG','OPEN',2,100,99,110,?,
             NULL,NULL,NULL,0,.1,0,0,-.2)""", (now,))
        db.execute("""INSERT INTO paper_equity_ledger VALUES
            (31,?,'OPEN',10000,9999.8,1,0,23,'existing',NULL)""", (now,))
        db.execute("""INSERT INTO trade_proposals VALUES
            (42,?,?,'EXECUTED','MANUAL','crypto','LINKUSDT','binance','perp','LONG','MOVER',
             0,85,65,80,100,0,0,99,110,1,NULL,NULL,'existing',12,?,'existing',23)""", (now, now+10000, now))
        db.execute("INSERT INTO position_close_requests VALUES (19,23,?,'existing','CLOSE_REQUESTED',NULL)", (now,))
        audit(db, now, "SYSTEM", "FIXTURE", "position", 23, "existing")
        names = ("signals", "paper_positions", "paper_equity_ledger", "trade_proposals", "position_close_requests",
                 "audit_log", "runtime_settings")
        before = {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall() for name in names}
    with closing(open_db(db_path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        for name, old in before.items():
            new = db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
            if name == "runtime_settings":
                new = [row for row in new if row[0] not in {"margin_mode", "default_leverage", "daily_loss_limit_pct",
                                                            "weekly_loss_limit_pct", "max_same_direction_crypto",
                                                            "telegram_commands_enabled", "regime_risk_scaling_enabled",
                                                            "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades", "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}]
            assert [row[:len(old[0])] for row in new] == old, name
        assert db.execute("SELECT margin_mode,leverage,margin_used_usd,liquidation_price FROM paper_positions").fetchone() == (
            "CROSS",1,200,None)
        assert settings(db, now)["default_leverage"] == 1 and settings(db, now)["margin_mode"] == "CROSS"
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.execute("UPDATE audit_log SET summary='altered'")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO position_close_requests VALUES (20,23,?,'dup','CLOSE_REQUESTED',NULL,100)", (now,))
        db.rollback()
        db.execute("""UPDATE paper_positions SET status='CLOSED', closed_ts_ms=?, exit_price=100,
                      exit_reason='LIQUIDATION', unrealized_pnl_usd=0 WHERE id=23""", (now,))
        assert db.execute("SELECT summary FROM audit_log WHERE event_type='POSITION_CLOSED'").fetchone() == ("LIQUIDATION",)


def mover(symbol, now, move=8, location=.9):
    return dict(symbol=symbol, price=100, day_change_pct=move, quote_volume=1e8,
                trade_count=1000, position_in_range=location, received_ts_ms=now)


def test_manual_perp_margin_defaults_and_five_x_approval(store):
    now = utc_ms()
    radar = runtime(store, now)
    p = mover("DOGEUSDT", now)
    ident = emit(store.db, now, p, "LONG", "MOVER", high_volume=True)[0]
    current = control(store.db, now, "mode", 0, {"default_leverage": 5, "margin_mode": "ISOLATED"})
    assert current["execution_mode"] == "MANUAL"
    selected = control(store.db, now+1, "approve", ident, {"stop_loss": 99.96, "take_profit":105})
    assert (selected["leverage"], selected["margin_mode"]) == (5, "ISOLATED")
    radar.runtime.quotes["DOGEUSDT","perp"] = quote("DOGEUSDT", now+2)
    radar.execution_tick(now+3)
    qty, entry, margin, lever, mode, liq = store.db.execute(
        "SELECT qty,entry_price,margin_used_usd,leverage,margin_mode,liquidation_price FROM paper_positions"
    ).fetchone()
    assert (lever,mode) == (5,"ISOLATED") and qty*entry > 10_000
    assert margin == pytest.approx(qty*entry/5)
    assert liq == pytest.approx(entry*.805)
    reconciliation(radar.paper)


@pytest.mark.parametrize("market", ["spot", "equity_sim"])
def test_non_perp_leverage_above_one_http_400(store, market):
    async def scenario():
        now=utc_ms()
        runtime(store, now)
        ident = emit(store.db, now, equity_quote("AMD", now), "LONG", "CATALYST", 98)[0]
        with store.db:
            store.db.execute("UPDATE trade_proposals SET market_type=? WHERE id=?", (market, ident))
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            async with client.post(server.make_url(f"/api/proposals/{ident}/approve"),
                                   json={"leverage":5, "margin_mode":"ISOLATED"},
                                   headers={"X-Sentinel-Action":"1"}) as response:
                assert response.status == 400
                assert "perpetual" in (await response.json())["error"]
    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["CROSS", "ISOLATED"])
def test_liquidation_has_priority_on_gap_through_stop(store, mode):
    now = utc_ms()
    radar = runtime(store, now)
    item = mover("DOGEUSDT", now)
    ident = emit(store.db, now, item, "SHORT", "MOVER", high_volume=True)[0]
    control(store.db, now, "approve", ident, {"leverage":5,"margin_mode":mode})
    radar.runtime.quotes["DOGEUSDT","perp"] = quote("DOGEUSDT", now+1)
    radar.execution_tick(now+2)
    liq, margin = store.db.execute("SELECT liquidation_price,margin_used_usd FROM paper_positions").fetchone()
    assert radar.paper.on_quote(quote("DOGEUSDT", now+3, bid=liq+3, ask=liq+4), manual=True) == "LIQUIDATION"
    exit_reason, net = store.db.execute("SELECT exit_reason,net_pnl_usd FROM paper_positions").fetchone()
    assert exit_reason == "LIQUIDATION"
    if mode == "ISOLATED":
        assert net == pytest.approx(-margin)
    reconciliation(radar.paper)


def test_scan_ranking_retention_and_rejection_cooldown(store):
    now = utc_ms()
    radar = runtime(store, now)
    movers = [mover(f"COIN{i}USDT", now, move=4+i/4, location=.3+i/20) for i in range(10)]
    with store.db:
        store.db.executemany("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)",
                             [tuple(row.values()) for row in movers])
        store.db.execute("INSERT INTO radar_scans VALUES (100,?,NULL,0,0,'{}')", (now-7*24*HOUR-1,))
    radar.scans(now)
    emitted = store.db.execute("SELECT symbol FROM trade_proposals ORDER BY id").fetchall()
    assert emitted == [(row["symbol"],) for row in reversed(movers[-5:])]
    assert store.db.execute("SELECT checked_count,candidates_count FROM radar_scans WHERE id>100").fetchone() == (10,10)
    assert not store.db.execute("SELECT id FROM audit_log WHERE event_type='TECHNICAL_SCAN'").fetchall()
    assert store.prune(now)["radar_scans"] == 1
    sym, = emitted[0]
    ident, = store.db.execute("SELECT id FROM trade_proposals WHERE symbol=?", (sym,)).fetchone()
    control(store.db, now+1, "reject", ident, {})
    row = next(row for row in movers if row["symbol"] == sym)
    assert emit(store.db, now+12*HOUR, row, "LONG", "MOVER", high_volume=True) is None
    assert emit(store.db, now+12*HOUR+1, row, "LONG", "MOVER", high_volume=True) is not None
    assert store.db.execute("SELECT count(*) FROM proposal_outcomes").fetchone() == (6,)


def test_non_core_poller_books_funding_and_stop(store, monkeypatch):
    radar = runtime(store, NOW)
    radar.config["crypto"] = {"symbols":["BTCUSDT","ETHUSDT","SOLUSDT"]}
    calls = []
    receipt = BOUNDARY - 500
    async def read(session, url, *, params, timeout):
        assert params == {"symbol":"DOGEUSDT"}
        calls.append(url)
        info = {"symbol":"DOGEUSDT","time":receipt-5}
        if url.endswith("/premiumIndex"):
            info.update(markPrice="100", lastFundingRate="0.001", nextFundingTime=BOUNDARY if receipt < BOUNDARY else BOUNDARY+8*HOUR)
        else:
            info.update(bidPrice="89" if receipt > BOUNDARY else "100", bidQty="100",
                        askPrice="90" if receipt > BOUNDARY else "100.01", askQty="100")
        return json.dumps(info),receipt
    monkeypatch.setattr("sentinel.radar_feeds.read_body", read)
    async def scenario():
        nonlocal receipt
        await radar.poll_open_perps()
        assert calls == []
        regime = type("Regime", (), {"id":store.db.execute("SELECT id FROM regime_snapshots").fetchone()[0]})()
        assert submit(radar.paper, regime, "DOGEUSDT") == "EXECUTED"
        await radar.poll_open_perps()
        receipt = BOUNDARY + 500
        await radar.poll_open_perps()
    asyncio.run(scenario())
    assert len(calls) == 4
    assert store.db.execute("SELECT funding_boundary_ms FROM paper_equity_ledger WHERE event_type='FUNDING'").fetchall() == [(BOUNDARY,)]
    assert store.db.execute("SELECT exit_reason FROM paper_positions").fetchone() == ("STOP_LOSS",)
    assert store.db.execute("SELECT status,rows_written FROM feed_health WHERE adapter_name='open_perp_tracker'").fetchone() == ("ok",2)


def test_shadow_observes_horizons_and_separates_decisions(store):
    now = utc_ms()
    runtime(store, now)
    ids = {}
    for symbol in ["AAAUSDT","BBBUSDT","CCCUSDT"]:
        ids[symbol] = emit(store.db, now, mover(symbol, now), "LONG", "MOVER", high_volume=True)[0]
    brackets = store.db.execute("SELECT stop_loss,take_profit FROM proposal_outcomes WHERE proposal_id=?", (ids["AAAUSDT"],)).fetchone()
    control(store.db, now, "approve", ids["AAAUSDT"], {"stop_loss": 99.9})
    control(store.db, now, "reject", ids["BBBUSDT"], {})
    with store.db:
        store.db.execute("UPDATE trade_proposals SET status='EXPIRED' WHERE id=?", (ids["CCCUSDT"],))
    for offset, values in [(60_000,(99,99,100)), (HOUR,(104,97,100)),(4*HOUR,(106,96,101)),(24*HOUR,(105,98,101))]:
        ts = now+offset+20
        prices = {(symbol,"perp"):quote(symbol,ts,bid=px,ask=px) for symbol,px in zip(ids,values)}
        evaluate_outcomes(store.db, prices, ts+20)
    rows = store.db.execute("""SELECT stop_loss,take_profit,eval_1h_price,eval_4h_price,eval_24h_price,
                               mfe_pct,mae_pct,hypothetical_outcome FROM proposal_outcomes ORDER BY proposal_id""").fetchall()
    assert rows[0][:2] == brackets
    assert rows[0][2:7] == pytest.approx((104,106,105,6,-1))
    assert [row[-1] for row in rows] == ["TARGET_HIT","STOP_HIT","EXPIRED_FLAT"]
    metrics = {row["decision"]:row for row in dashboard_snapshot(store.db,now+24*HOUR)["outcome_summary"]}
    assert metrics["APPROVED"]["target_hit_pct"] == 100
    assert metrics["REJECTED"]["stop_hit_pct"] == 100
    assert metrics["EXPIRED"]["resolved_count"] == 1


def test_shadow_leaves_missing_horizon_and_prices_unobserved(store):
    now = utc_ms()
    ident = emit(store.db, now, mover("AAAUSDT", now), "LONG", "MOVER", high_volume=True)[0]
    with store.db:
        store.db.execute("UPDATE trade_proposals SET status='EXPIRED' WHERE id=?", (ident,))
    evaluate_outcomes(store.db, {}, now+24*HOUR)
    summary, = dashboard_snapshot(store.db, now+24*HOUR)["outcome_summary"]
    assert summary["count"] == 1 and summary["resolved_count"] == 0 and summary["target_hit_pct"] is None
    assert store.db.execute("SELECT eval_1h_price,eval_24h_price,last_checked_ts_ms FROM proposal_outcomes").fetchone() == (
        None,None,None)


def test_shadow_fetches_only_needed_dropped_perps_in_one_batch(store, monkeypatch):
    from sentinel.radar_feeds import PRICE_URL, fetch_perp_prices

    created = utc_ms()
    now = created + HOUR + 20
    runtime(store, created)
    for symbol in ("AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT"):
        emit(store.db, created, mover(symbol, created), "LONG", "MOVER", high_volume=True)
    live = {("CCCUSDT", "perp"): quote("CCCUSDT", now, bid=102, ask=102)}
    calls = []

    async def read_body(session, url):
        calls.append(url)
        return b"""[
            {"symbol":"AAAUSDT","price":"101","time":%d},
            {"symbol":"BBBUSDT","price":"104","time":%d},
            {"symbol":"CCCUSDT","price":"150","time":%d},
            {"symbol":"DDDUSDT","price":"106","time":%d}
        ]""" % (now, now, now, now - 150_000), now

    monkeypatch.setattr("sentinel.radar_feeds.read_body", read_body)
    assert not missing_perp_horizons(store.db, {}, created)
    due = missing_perp_horizons(store.db, live, now)
    assert due == {"AAAUSDT", "BBBUSDT", "DDDUSDT"}
    stamp, fallback = asyncio.run(fetch_perp_prices(None, due))
    evaluate_outcomes(store.db, live, stamp, fallback)
    assert calls == [PRICE_URL]
    assert store.db.execute("SELECT symbol,eval_1h_price FROM proposal_outcomes ORDER BY symbol").fetchall() == [
        ("AAAUSDT", 101), ("BBBUSDT", 104), ("CCCUSDT", 102), ("DDDUSDT", None),
    ]
    assert missing_perp_horizons(store.db, live, now) == {"DDDUSDT"}
