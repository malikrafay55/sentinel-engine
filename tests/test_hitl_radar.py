import asyncio
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
import feedparser
import pytest

from sentinel.desk import Conflict, control, settings
from sentinel.models import utc_ms
from sentinel.paper import Paper
from sentinel.polling import conditional_feed
from sentinel.radar import Radar, catalyst, emit
from sentinel.radar_feeds import DEFAULT_MOVER_EXCLUSIONS, coin_perpetuals, parse_movers, save_equity
from sentinel.sec import Directory, filing_entry, ticker_directory
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app
from test_paper import CONFIG, store  # noqa: F401


def quote(symbol, now, gap=0, price=131):
    return {"symbol": symbol, "source": "yahoo_finance", "market_state": "REGULAR", "price": price,
            "prev_close": 100, "gap_pct": gap, "day_change_pct": 31, "volume": 3e6, "avg_volume": 1e6,
            "source_ts_ms": now, "received_ts_ms": now, "is_delayed": 1, "staleness_sec": 0,
            "position_in_range": .9}


def runtime(store, now):
    store.db.execute("""
        INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,vix_level,recent_macro_news_count,details_json)
        VALUES (?,'RISK_ON','NORMAL',18,0,'{}')
    """, (now,))
    store.db.commit()
    return Radar(None, store, SimpleNamespace(paper=Paper(store, CONFIG["paper"], now), quotes={}), {"radar": {}})


def test_migration_preserves_v3_positions_and_ledger(tmp_path):
    old = tmp_path / "old"
    old.mkdir()
    for file in sorted(MIGRATIONS.glob("*.sql"))[:3]:
        (old / file.name).write_bytes(file.read_bytes())
    path = tmp_path / "prior.db"
    now = utc_ms()
    with closing(open_db(path, old)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (1,?,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')", (now,))
        db.execute("""INSERT INTO signals VALUES
            (9,?,'legacy','v1.0.0','ETHUSDT','binance','perp','SHORT','EXECUTED',100,105,90,.6,'fixture',1,NULL,?)""",
            (now, now-1))
        db.execute("""
            INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (8,9,'legacy','v1.0.0','ETHUSDT','binance','perp','SHORT','OPEN',1,100,105,90,?,.05,0)
        """, (now,))
        db.execute("""INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,
            open_positions_count,drawdown_pct,position_id) VALUES (?,'OPEN',10000,10000,1,0,8)""", (now,))
    with closing(open_db(path)) as db:
        assert db.execute("SELECT id,signal_id FROM paper_positions").fetchall() == [(8,9)]
        assert db.execute("SELECT position_id FROM paper_equity_ledger").fetchall() == [(8,)]
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert settings(db, now) == {"execution_mode":"MANUAL", "auto_min_score":75,
            "auto_allow_gap_chase":False, "auto_max_daily_trades":5, "auto_trades_today":0,
            "margin_mode":"CROSS", "default_leverage":1, "daily_loss_limit_pct":3.0,
            "weekly_loss_limit_pct":6.0, "max_same_direction_crypto":2, "telegram_commands_enabled":False,
            "regime_risk_scaling_enabled":True, "risk_off_scale_factor":0.5,
            "auto_self_improve_enabled":False, "learning_apply_mode":"ADVISORY", "learning_cycle_trades":15,
            "graduation_target_trades":200, "venue_mirror_mode":"SIM_ONLY", "max_depth_slippage_bps":35.0,
            "max_venue_divergence_pct":0.75, "reconcile_auto_pause_on_drift":True}
        control(db, now, "mode", 0, {"execution_mode":"PAUSED"})
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.execute("DELETE FROM audit_log")


def test_nvda_reinstatement_gap_guard_and_execution(store):
    now = utc_ms()
    radar = runtime(store, now)
    control(store.db, now, "mode", 0, {"execution_mode":"AUTO"})
    title = "Nvidia reinstated its CEO"
    assert Directory().resolve(title) == "NVDA"
    direction, score = catalyst(title)
    a = emit(store.db, now, quote("NVDA", now, gap=31), direction, "CONFLUENCE", score)
    assert a[1] == "PENDING" and a[2] >= 75 and a[3]
    later = now + 4 * 3600_000
    with store.db:
        save_equity(store.db, quote("NVDA", later))
    b = emit(store.db, later, quote("NVDA", later), direction, "CONFLUENCE", score)
    assert b[1] == "APPROVED" and not b[3]
    radar.execution_tick(later + 1)
    assert store.db.execute("SELECT status,execution_origin FROM trade_proposals ORDER BY id").fetchall() == [
        ("EXPIRED", None), ("EXECUTED", "AUTO")]
    assert settings(store.db, later)["auto_trades_today"] == 1
    assert store.db.execute("SELECT market_type,fees_usd FROM paper_positions").fetchone() == ("equity_sim", 0)


def test_daily_auto_cap_and_failed_risk(store):
    now = utc_ms()
    radar = runtime(store, now)
    control(store.db, now, "mode", 0, {"execution_mode":"AUTO","auto_max_daily_trades":1})
    for symbol in ("AMD", "NVDA"):
        with store.db:
            save_equity(store.db, quote(symbol, now))
    first = emit(store.db, now, quote("AMD", now), "LONG", "CONFLUENCE", 98)
    radar.execution_tick(now+1)
    assert first[1] == "APPROVED"
    assert emit(store.db, now, quote("NVDA", now), "LONG", "CONFLUENCE", 98)[1] == "PENDING"
    second = emit(store.db, now+1, quote("AMD", now), "SHORT", "CATALYST", 98)
    with pytest.raises(Conflict, match="open position already exists for AMD"):
        control(store.db, now+2, "approve", second[0], {})


def test_executor_rechecks_symbol_after_control_approval(store):
    now = utc_ms()
    radar = runtime(store, now)
    item = quote("AMD", now)
    with store.db:
        save_equity(store.db, item)
    first = emit(store.db, now, item, "LONG", "CONFLUENCE", 98)[0]
    control(store.db, now+1, "approve", first, {})
    second = emit(store.db, now+1, item, "SHORT", "CATALYST", 98)
    control(store.db, now+2, "approve", second[0], {})
    radar.execution_tick(now+3)
    assert store.db.execute("SELECT status,decision_note FROM trade_proposals WHERE id=?", (second[0],)).fetchone() == (
        "FAILED", "SYMBOL_ALREADY_OPEN")


def test_sec_atom_and_disk_cache_resolve_noncore(tmp_path):
    payload = {"0":{"cik_str":1321655,"ticker":"PLTR","title":"PALANTIR TECHNOLOGIES INC"}}
    cached = tmp_path / "tickers.json"
    cached.write_text(json.dumps(payload), encoding="utf-8")
    directory = asyncio.run(ticker_directory(None, cached, None, utc_ms()/1000))
    atom = b"""<feed xmlns="http://www.w3.org/2005/Atom"><entry>
      <title>8-K - PALANTIR TECHNOLOGIES INC (0001321655) (Filer)</title>
      <link href="https://www.sec.gov/Archives/edgar/data/1321655/filing-index.html"/>
      <updated>2026-11-24T14:00:00Z</updated><summary>Current report</summary>
      </entry></feed>"""
    filing = filing_entry(feedparser.parse(atom).entries[0])
    assert directory.resolve(filing.text, filing.cik) == "PLTR"
    assert directory.resolve("Palantir Technologies raises guidance") == "PLTR"


def test_conditional_get_and_mover_parser():
    async def run():
        rss = "<rss version='2.0'><channel><title>News</title><item><title>Catalyst</title></item></channel></rss>"
        date = "Tue, 24 Nov 2026 10:00:00 GMT"
        async def feed(request):
            if request.headers.get("If-None-Match") == '"one"':
                assert request.headers["If-Modified-Since"] == date
                return web.Response(status=304)
            return web.Response(text=rss, headers={"ETag":'"one"', "Last-Modified":date})
        app = web.Application()
        app.router.add_get("/", feed)
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            first, tags = await conditional_feed(session, server.make_url("/"), {})
            assert len(first) == 1
            assert await conditional_feed(session, server.make_url("/"), tags) == (None, tags)
    asyncio.run(run())
    record = {"lastPrice":"100","priceChangePercent":"5","quoteVolume":"100000","count":123,
              "highPrice":"111","lowPrice":"90"}
    rows = parse_movers([{**record,"symbol":s} for s in ("ETHUSDT","USDCUSDT","BTCUSDT_261225")], utc_ms())
    assert [r[0] for r in rows] == ["ETHUSDT"]


def test_movers_filter_configured_tickers_leverage_suffixes_and_tradfi_perps():
    base = {"lastPrice":"100", "priceChangePercent":"5", "quoteVolume":"100000",
            "count":123, "highPrice":"111", "lowPrice":"90"}
    contracts = ("BTCUSDT", "ETHUSDT", "SOXLUSDT", "BTCUPUSDT", "BTCDOWNUSDT",
                 "ETHBULLUSDT", "ETHBEARUSDT", "MUUSDT", "SNDKUSDT", "BNBUSDT")
    info = {"symbols": [
        {"symbol":symbol, "contractType":"PERPETUAL", "underlyingType":"COIN",
         "quoteAsset":"USDT", "status":"TRADING"} for symbol in contracts
    ]}
    for item in info["symbols"]:
        if item["symbol"] in {"MUUSDT","SNDKUSDT"}:
            item.update(contractType="TRADIFI_PERPETUAL", underlyingType="EQUITY")
    tickers = [{**base, "symbol":symbol} for symbol in contracts]
    assert "SOXLUSDT" not in {row[0] for row in parse_movers(tickers, utc_ms())}
    eligible = coin_perpetuals(info)
    rows = parse_movers(tickers, utc_ms(), DEFAULT_MOVER_EXCLUSIONS | {"BNBUSDT"}, eligible)
    assert [row[0] for row in rows] == ["BTCUSDT","ETHUSDT"]


def test_mover_loop_persists_core_delta_outside_shortlist_on_exchange_refresh(store, monkeypatch):
    from sentinel.radar_feeds import EXCHANGE_INFO, MOVER_URL, mover_loop

    now = utc_ms()
    symbols = [f"COIN{i}USDT" for i in range(30)] + ["BTCUSDT"]
    exchange = {"symbols": [
        {"symbol": symbol, "contractType": "PERPETUAL", "underlyingType": "COIN",
         "quoteAsset": "USDT", "status": "TRADING"} for symbol in symbols
    ]}
    tickers = [
        {"symbol": symbol, "lastPrice": "100", "priceChangePercent": "-1.5", "quoteVolume": "10000",
         "count": 10, "highPrice": "110", "lowPrice": "90"} for symbol in symbols
    ]
    tickers[-1]["quoteVolume"] = "100"

    async def read_body(session, url):
        return json.dumps({MOVER_URL: tickers, EXCHANGE_INFO: exchange}[url]).encode(), now

    async def one_cycle(seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr("sentinel.radar_feeds.read_body", read_body)
    monkeypatch.setattr("sentinel.radar_feeds.asyncio.sleep", one_cycle)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(mover_loop(None, store))
    assert store.db.execute("SELECT count(*) FROM radar_crypto_movers").fetchone() == (30,)
    assert store.db.execute("SELECT count(*) FROM radar_crypto_movers WHERE symbol='BTCUSDT'").fetchone() == (0,)
    assert store.db.execute("SELECT symbol,day_change_pct FROM core_perp_deltas").fetchall() == [("BTCUSDT", -1.5)]


def test_http_controls_csrf_transitions_and_reconciliation(store):
    async def run():
        now = utc_ms()
        radar = runtime(store, now)
        with store.db:
            save_equity(store.db, quote("NVDA", now))
        approved = emit(store.db, now, quote("NVDA", now), "LONG", "CATALYST", 98)[0]
        rejected = emit(store.db, now, quote("MSFT", now), "LONG", "CATALYST", 98)[0]
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            async def post(path, payload, headers):
                async with client.post(server.make_url(path), json=payload, headers=headers) as resp:
                    body = await resp.json() if resp.content_type == "application/json" else await resp.text()
                    return resp.status, body
            header = {"X-Sentinel-Action":"1"}
            assert (await post("/api/settings/mode", {"execution_mode":"AUTO"}, {}))[0] == 403
            assert (await post("/api/settings/mode", {"execution_mode":"AUTO"}, {**header,"Origin":"http://evil.invalid"}))[0] == 403
            assert (await post("/api/settings/mode", {"execution_mode":"MANUAL"}, header))[0] == 200
            assert (await post(f"/api/proposals/{approved}/approve", {"risk_pct":.5}, header))[0] == 200
            assert (await post(f"/api/proposals/{approved}/approve", {}, header))[0] == 409
            assert (await post(f"/api/proposals/{rejected}/reject", {"note":"fixture"}, header))[0] == 200
            radar.execution_tick(utc_ms())
            pos, = store.db.execute("SELECT id FROM paper_positions").fetchone()
            assert (await post(f"/api/positions/{pos}/close", {}, header))[0] == 202
            assert (await post(f"/api/positions/{pos}/close", {}, header))[0] == 409
            radar.execution_tick(utc_ms())
        assert store.db.execute("SELECT status FROM position_close_requests").fetchone() == ("CLOSED",)
        net, = store.db.execute("SELECT net_pnl_usd FROM paper_positions").fetchone()
        assert abs(radar.paper.account().equity - (10000 + net)) <= 1e-6
    asyncio.run(run())


@pytest.mark.parametrize("exit_price,reason", [(115, "TAKE_PROFIT"), (142, "STOP_LOSS")])
def test_equity_sim_short_marks_and_closes(store, exit_price, reason):
    now = utc_ms()
    radar = runtime(store, now)
    opening = quote("AMD", now)
    with store.db:
        save_equity(store.db, opening)
    ident = emit(store.db, now, opening, "SHORT", "CATALYST", 98)[0]
    control(store.db, now+1, "approve", ident, {})
    radar.execution_tick(now+2)
    assert store.db.execute("SELECT direction,status FROM paper_positions").fetchone() == ("SHORT", "OPEN")
    with store.db:
        save_equity(store.db, quote("AMD", now+3, price=130))
    radar.execution_tick(now+4)
    marked, = store.db.execute("SELECT unrealized_pnl_usd FROM paper_positions").fetchone()
    assert marked > 0 and radar.paper.account().equity == pytest.approx(10000+marked, abs=1e-6, rel=0)
    with store.db:
        save_equity(store.db, quote("AMD", now+5, price=exit_price))
    radar.execution_tick(now+6)
    status, result, net = store.db.execute("SELECT status,exit_reason,net_pnl_usd FROM paper_positions").fetchone()
    assert (status, result) == ("CLOSED", reason)
    assert radar.paper.account().equity == pytest.approx(10000+net, abs=1e-6, rel=0)


@pytest.mark.parametrize("mode", ["MANUAL", "PAUSED"])
def test_stale_manual_approval_fails_even_if_paused(store, mode):
    now = utc_ms()
    radar = runtime(store, now)
    with store.db:
        save_equity(store.db, quote("AMD", now))
    ident = emit(store.db, now, quote("AMD", now), "LONG", "CATALYST", 98)[0]
    control(store.db, now, "approve", ident, {})
    control(store.db, now+1, "mode", 0, {"execution_mode": mode})
    radar.execution_tick(now+61_000)
    assert store.db.execute("SELECT status,decision_note FROM trade_proposals").fetchone() == (
        "FAILED", "APPROVAL_EXPIRED_STALE")
    details, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_FAILED'").fetchone()
    assert json.loads(details) == {"origin": "MANUAL", "approval_age_ms": 61000}
    assert not store.db.execute("SELECT 1 FROM paper_positions").fetchall()


def test_mover_execution_records_delayed_quote_provenance(store):
    now = utc_ms()
    radar = runtime(store, now)
    mover = {"symbol": "LINKUSDT", "price": 10, "day_change_pct": 5, "quote_volume": 1e8,
             "trade_count": 1000, "position_in_range": .9, "received_ts_ms": now-45_000}
    with store.db:
        store.db.execute("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)", tuple(mover.values()))
    ident = emit(store.db, now, mover, "LONG", "MOVER", high_volume=True)[0]
    control(store.db, now, "approve", ident, {})
    radar.execution_tick(now, failed_entry_quotes={"LINKUSDT"})
    assert store.db.execute("SELECT status FROM trade_proposals").fetchone() == ("EXECUTED",)
    details, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_EXECUTED'").fetchone()
    assert json.loads(details) == {"origin": "MANUAL", "position_id": 1, "is_delayed": 1,
                                  "quote_source": "mover_rest_24hr", "quote_age_ms": 45000, "source_age_ms": 45000,
                                  "margin_mode": "CROSS", "leverage": 1, "margin_used_usd":
                                  store.db.execute("SELECT margin_used_usd FROM paper_positions").fetchone()[0],
                                  "liquidation_price": None}


@pytest.mark.parametrize("blocker,reason", [
    ("halted", "paper drawdown circuit breaker is latched"),
    ("symbol", "open position already exists for AMD"),
    ("capacity", "maximum open paper positions reached"),
    ("expiry", "proposal expires in under 5 seconds"),
    ("closed", "equity market is closed"),
    ("paused", "execution is paused"),
])
def test_http_approval_prechecks(store, blocker, reason):
    async def run():
        now = utc_ms()
        radar = runtime(store, now)
        symbol = "NVDA" if blocker == "capacity" else "AMD"
        item = quote(symbol, now)
        with store.db:
            save_equity(store.db, {**item, "market_state": "CLOSED"} if blocker == "closed" else item)
            if blocker == "capacity":
                save_equity(store.db, quote("AMD", now))
        if blocker in {"symbol", "capacity"}:
            first = emit(store.db, now, quote("AMD", now), "LONG", "CATALYST", 98)[0]
            control(store.db, now, "approve", first, {})
            radar.execution_tick(now+1)
        ident = emit(store.db, now, item, "SHORT", "CATALYST", 98)[0]
        with store.db:
            if blocker == "halted":
                store.db.execute("UPDATE paper_risk_state SET halted_ts_ms=?", (now,))
            if blocker == "expiry":
                store.db.execute("UPDATE trade_proposals SET expires_ts_ms=? WHERE id=?", (now+4000, ident))
        if blocker == "paused":
            control(store.db, now, "mode", 0, {"execution_mode": "PAUSED"})
        limits = {**CONFIG["paper"], "max_open_positions": 1 if blocker == "capacity" else 3}
        async with TestServer(create_app(store.db_path, paper_config=limits)) as server, aiohttp.ClientSession() as client:
            async with client.post(server.make_url(f"/api/proposals/{ident}/approve"),
                                   json={}, headers={"X-Sentinel-Action": "1"}) as response:
                assert response.status == 409
                assert (await response.json())["error"] == reason
        assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (ident,)).fetchone() == ("PENDING",)
    asyncio.run(run())


def test_http_approval_uses_configured_risk_limit(store):
    async def run():
        now = utc_ms()
        runtime(store, now)
        item = quote("AMD", now)
        with store.db:
            save_equity(store.db, item)
        ident = emit(store.db, now, item, "LONG", "CATALYST", 98)[0]
        limits = {**CONFIG["paper"], "max_risk_pct": .25}
        async with TestServer(create_app(store.db_path, paper_config=limits)) as server, aiohttp.ClientSession() as client:
            url = server.make_url(f"/api/proposals/{ident}/approve")
            headers = {"X-Sentinel-Action": "1"}
            async with client.post(url, json={"risk_pct": .5}, headers=headers) as response:
                assert response.status == 400
            async with client.post(url, json={}, headers=headers) as response:
                assert response.status == 200
                assert (await response.json())["suggested_risk_pct"] == .25
    asyncio.run(run())
