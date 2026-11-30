import asyncio
import json
import sqlite3
import statistics
from contextlib import closing

import pytest

from sentinel.desk import control
from sentinel.market_intel import HOUR, compute_market_intel, correlations, pearson, sector_pulse
from sentinel.models import utc_ms
from sentinel.radar import emit
from sentinel.radar_feeds import (crowding_tag, funding_intervals, funding_scanner, parse_funding, save_equity,
                                  scan_funding)
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import dashboard_snapshot
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import store  # noqa: F401


def test_migration_016_keeps_settings_and_adds_funding_table(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:15]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("UPDATE runtime_settings SET value_json='true' WHERE key='telegram_commands_enabled'")
        before = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        after = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
        assert [row for row in after if row[0] not in {"regime_risk_scaling_enabled", "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades", "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}] == before
        assert dict(db.execute("SELECT key,value_json FROM runtime_settings WHERE key IN "
                               "('regime_risk_scaling_enabled','risk_off_scale_factor')").fetchall()) == {
            "regime_risk_scaling_enabled": "true", "risk_off_scale_factor": "0.5"}
        for bad in ("'1.5'", "'0.1'", "'\"x\"'"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(f"UPDATE runtime_settings SET value_json={bad} WHERE key='risk_off_scale_factor'")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO perp_funding_snapshots VALUES ('BTCUSDT',0,1,0,0,8,0,1,1)")


PREMIUM = [
    {"symbol": "BTCUSDT", "markPrice": "100.50", "indexPrice": "100.00", "lastFundingRate": "0.00060",
     "nextFundingTime": 1795950000000, "time": 1},
    {"symbol": "ETHUSDT", "markPrice": "99.80", "indexPrice": "100.00", "lastFundingRate": "-0.00070",
     "nextFundingTime": 1795950000000, "time": 1},
    {"symbol": "SOLUSDT", "markPrice": "50", "indexPrice": "50", "lastFundingRate": "0.00010",
     "nextFundingTime": 1795950000000, "time": 1},
    {"symbol": "DOGEUSDT", "markPrice": "0.2", "indexPrice": "0.2", "lastFundingRate": "0.00030",
     "nextFundingTime": 1795950000000, "time": 1},
    {"symbol": "XYZUSDT", "markPrice": "1", "indexPrice": "1", "lastFundingRate": "0.01",
     "nextFundingTime": 1, "time": 1},  # not scanned
]


def test_funding_parser_basis_annualizing_and_crowding_tags():
    intervals = funding_intervals([{"symbol": "DOGEUSDT", "fundingIntervalHours": 4}, {"symbol": "BAD", "fundingIntervalHours": 0}])
    assert intervals == {"DOGEUSDT": 4}
    rows = {row[0]: row for row in parse_funding(PREMIUM, {"BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"}, 7, intervals)}
    assert set(rows) == {"BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"}
    symbol, mark, index, basis, rate, hours, apr, next_funding, received = rows["BTCUSDT"]
    assert basis == pytest.approx(50.0) and rate == .0006 and hours == 8
    assert apr == pytest.approx(.0006 * 3 * 365 * 100) and (next_funding, received) == (1795950000000, 7)
    assert rows["ETHUSDT"][3] == pytest.approx(-20.0)
    assert rows["DOGEUSDT"][6] == pytest.approx(.0003 * 6 * 365 * 100)  # 4-hour schedule
    assert crowding_tag(.0006) == "CROWDED_LONG" and crowding_tag(-.0007) == "CROWDED_SHORT"
    assert crowding_tag(.0001) is None
    assert crowding_tag(.0003, 4) == "CROWDED_LONG"  # 6 bps per 8 hours on a 4h schedule
    with pytest.raises(ValueError):
        parse_funding({"code": -1}, {"BTCUSDT"}, 7)


def test_scanner_stores_serves_fresh_rows_and_degrades_quietly(store, monkeypatch):
    now = utc_ms()
    runtime(store, now)

    async def body(session, url, **kwargs):
        return json.dumps(PREMIUM).encode(), now
    monkeypatch.setattr("sentinel.radar_feeds.read_body", body)
    asyncio.run(scan_funding(None, store, {"BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"}, {"DOGEUSDT": 4}))
    served = funding_scanner(store.db, now + 1000)
    assert [row["symbol"] for row in served][:2] == ["ETHUSDT", "BTCUSDT"]  # by |8h funding|
    tags = {row["symbol"]: row["extreme_tag"] for row in served}
    assert tags == {"ETHUSDT": "CROWDED_SHORT", "BTCUSDT": "CROWDED_LONG", "DOGEUSDT": "CROWDED_LONG", "SOLUSDT": None}
    assert next(row for row in served if row["symbol"] == "DOGEUSDT")["funding_8h_bps"] == pytest.approx(6.0)
    assert funding_scanner(store.db, now + 181_000) == []  # stale rows are not served
    snapshot = dashboard_snapshot(store.db, now + 2000)
    assert len(snapshot["funding_scanner"]) == 4 and "market_intel" in snapshot

    async def broken(session, url, **kwargs):
        raise ValueError("Service unavailable from a restricted location")
    monkeypatch.setattr("sentinel.radar_feeds.read_body", broken)
    asyncio.run(scan_funding(None, store, {"BTCUSDT"}, {}))
    assert store.db.execute("SELECT status FROM feed_health WHERE adapter_name='funding_scanner'").fetchone() == ("error",)
    assert store.db.execute("SELECT count(*) FROM perp_funding_snapshots").fetchone() == (4,)  # last good scan kept


def test_sector_pulse_groups_latest_quotes(store):
    now = utc_ms()
    with store.db:
        for symbol, change in (("NVDA", 3.0), ("AMD", -1.0), ("AVGO", 1.0), ("SPY", .5), ("XOM", -2.0)):
            quote = stock_quote(symbol, now - 5000)
            quote["day_change_pct"] = change - 9  # older row is ignored
            save_equity(store.db, quote)
            quote = stock_quote(symbol, now)
            quote["day_change_pct"] = change
            save_equity(store.db, quote)
    sectors = {row["sector"]: row for row in sector_pulse(store.db)}
    assert set(sectors) == {"Semis & AI", "Broad Indices", "Energy & Metals"}  # empty groups omitted
    semis = sectors["Semis & AI"]
    assert semis["avg_day_change_pct"] == pytest.approx(1.0) and semis["symbol_count"] == 3
    assert (semis["leader_symbol"], semis["laggard_symbol"]) == ("NVDA", "AMD")


def seed_hours(db, now, btc, gold, spy=None):
    base = now - now % HOUR - len(btc) * HOUR
    with db:
        for i, price in enumerate(btc):
            open_ts = base + i * HOUR
            db.execute("INSERT INTO ohlcv_bars VALUES ('BTCUSDT','binance','perp','1h',?,?,?,?,?,?,1,1)",
                       (open_ts, open_ts + HOUR, price, price, price, price))
        for i, price in enumerate(gold):
            ts = base + i * HOUR + 30 * 60_000  # mid-hour sample lands in the same bucket as the bar close
            db.execute("INSERT INTO macro_quotes(symbol,asset_class,source,price,change_pct,source_ts_ms,received_ts_ms,"
                       "is_delayed,staleness_sec) VALUES ('GC=F','commodity','yahoo',?,0,?,?,1,0)", (price, ts, ts))
    return base


def test_pearson_math_and_no_fabricated_correlations(store):
    now = utc_ms()
    btc = [100, 101, 100.5, 102, 101, 103, 102.5, 104, 103, 105, 104.2]
    gold = [50, 50.2, 50.3, 50.1, 50.6, 50.4, 50.9, 50.7, 51.2, 50.8, 51.5]
    seed_hours(store.db, now, btc, gold)
    pairs = {row["label"]: row for row in correlations(store.db, now)}
    # Bar closes sit at the hour boundary, so a bar opened at hour h lands in bucket h.
    rb = [btc[i] / btc[i - 1] - 1 for i in range(1, len(btc))]
    rg = [gold[i] / gold[i - 1] - 1 for i in range(1, len(gold))]
    pair = pairs["BTC–Gold"]
    assert pair["samples"] == 10 and pair["r"] == pytest.approx(statistics.correlation(rb, rg))
    assert pair["summary"].startswith(f"BTC–Gold: {pair['r']:+.2f} (")
    for label, row in pairs.items():
        if label != "BTC–Gold":
            assert row["r"] is None and row["note"].startswith("Insufficient samples")  # nothing made up
    assert pearson([1, 2, 3], [2, 4, 6]) == pytest.approx(1.0) and pearson([1, 1, 1], [1, 2, 3]) is None


def test_seven_aligned_pairs_return_null(store):
    now = utc_ms()
    seed_hours(store.db, now, [100, 101, 99, 102, 100, 103, 101, 104], [50, 51, 49, 52, 50, 53, 51, 54])
    pair = next(row for row in correlations(store.db, now) if row["label"] == "BTC–Gold")
    assert pair["samples"] == 7 and pair["r"] is None and pair["summary"] == "BTC–Gold: Insufficient samples (7 of 8 aligned hours)"
    intel = compute_market_intel(store.db, now)
    assert intel["min_pairs"] == 8 and intel["window_days"] == 7


def regime(db, now, macro, vol):
    with db:
        db.execute("INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,vix_level,recent_macro_news_count,details_json) "
                   "VALUES (?,?,?,18,0,'{}')", (now, macro, vol))


def proposal_risk(store, now, symbol):
    with store.db:
        save_equity(store.db, stock_quote(symbol, now))
    ident = emit(store.db, now, stock_quote(symbol, now), "LONG", "CATALYST", 98)[0]
    return store.db.execute("SELECT suggested_risk_pct,rationale FROM trade_proposals WHERE id=?", (ident,)).fetchone()


def test_regime_playbook_scales_suggested_risk(store):
    now = utc_ms()
    runtime(store, now)  # RISK_ON / NORMAL
    risk, rationale = proposal_risk(store, now, "NVDA")
    assert risk == 1.0 and "Regime sizing" not in rationale
    regime(store.db, now + 1, "RISK_OFF", "NORMAL")
    risk, rationale = proposal_risk(store, now + 2, "AMD")
    assert risk == .5 and "Regime sizing active (0.5x in Risk-Off)" in rationale
    regime(store.db, now + 3, "RISK_ON", "HIGH")
    control(store.db, now + 3, "mode", 0, {"risk_off_scale_factor": .25})
    risk, rationale = proposal_risk(store, now + 4, "MSFT")
    assert risk == .25 and "0.25x in High Volatility" in rationale
    playbook = dashboard_snapshot(store.db, now + 5)["market_intel"]["active_playbook"]
    assert playbook["active"] is True and playbook["factor"] == .25
    control(store.db, now + 6, "mode", 0, {"regime_risk_scaling_enabled": False})
    risk, rationale = proposal_risk(store, now + 7, "AAPL")
    assert risk == 1.0 and "Regime sizing" not in rationale
    control(store.db, now + 8, "mode", 0, {"regime_risk_scaling_enabled": True})
    regime(store.db, now + 9, "RISK_ON", "NORMAL")
    assert proposal_risk(store, now + 10, "AMZN")[0] == 1.0
    for bad in ({"risk_off_scale_factor": .2}, {"risk_off_scale_factor": "0.5"}, {"regime_risk_scaling_enabled": 1}):
        with pytest.raises(ValueError):
            control(store.db, now + 11, "mode", 0, bad)
