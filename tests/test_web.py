import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing

import aiohttp
from aiohttp.test_utils import TestServer
import pytest
from yarl import URL

from sentinel.desk import audit, control
from sentinel.models import utc_ms
from sentinel.paper import Paper
from sentinel.radar_feeds import save_core_perp_deltas, save_equity
from sentinel.regime import classify
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app, dashboard_snapshot, equity_curve, read_only
from test_hitl_radar import quote as equity_quote
from test_paper import CONFIG, NOW, quote, store, submit  # noqa: F401

SCHEMA = {
    "server_ts_ms", "account", "regime", "market_tape", "open_positions", "closed_positions",
    "signals", "equity_curve", "news", "feed_health",
    "settings", "equity_tape", "crypto_movers", "proposals", "audit_log", "paper_limits",
    "outcome_summary", "last_scan", "proposal_mover_quotes", "integrations", "indicators", "macro_calendar",
    "calibration", "execution_quality", "auto_readiness", "portfolio_exposure", "active_season", "seasons", "price_alerts", "working_orders", "funding_scanner", "market_intel", "watchdog", "storage_stats", "benchmarks", "learning", "graduation", "reconciliation", "auto_activity",
}
ACCOUNT = {
    "starting_balance_usd", "balance_usd", "equity_usd", "peak_equity_usd", "drawdown_pct",
    "max_drawdown_pct", "halted_ts_ms", "scorecard", "maintenance_margin_usd", "margin_ratio_pct",
    "daily_loss_pct", "weekly_loss_pct", "soft_pause_reason", "soft_pause_ts_ms", "reserved_order_margin_usd",
}
SCORE = {"trades_24h", "trades_total", "win_rate_pct", "profit_factor", "net_pnl_24h_usd", "net_pnl_total_usd"}


def test_equity_curve_spans_days_and_keeps_last_persisted_mark_per_hour(store):
    start = NOW - NOW % 3_600_000
    insert = """INSERT INTO paper_equity_ledger
        (ts_ms,event_type,balance_usd,equity_usd,open_positions_count,drawdown_pct)
        VALUES (?, ?, 10000, ?, 0, 0)"""
    with store.db:
        store.db.execute(insert, (start - 1, "INIT", 10000))
        store.db.executemany(insert, [
            (start + i * 3_600_000 + offset, "MARK", equity)
            for i in range(725) for offset, equity in ((1, 9900), (2, 9980), (2, 9975))
        ])
        store.db.execute(insert, (start + 4, "CLOSE", 9999))
    curve = equity_curve(store.db, start + 725 * 3_600_000)
    assert len(curve) == 720
    assert [(p["event_type"], p["equity_usd"]) for p in curve[:2]] == [("INIT", 10000), ("CLOSE", 9999)]
    assert all(p["equity_usd"] == 9975 and p["ts_ms"] % 3_600_000 == 2 for p in curve[2:])
    assert curve[-1]["ts_ms"] - curve[2]["ts_ms"] == 717 * 3_600_000


def test_equity_curve_does_not_drop_discrete_events_to_keep_hourly_marks(store):
    with store.db:
        store.db.executemany("""
            INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,open_positions_count,drawdown_pct)
            VALUES (?,?,10000,10000,0,0)
        """, [(NOW + i, "OPEN") for i in range(721)] + [(NOW + 999, "MARK")])
    curve = equity_curve(store.db)
    assert len(curve) == 721 and all(point["event_type"] == "OPEN" for point in curve)


def test_empty_schema_and_endpoints_do_not_change_database_hash(store):
    db = store.db
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = hashlib.sha256(store.db_path.read_bytes()).hexdigest()

    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            async with session.get(server.make_url("/api/snapshot")) as r:
                value = await r.json()
                assert r.status == 200 and r.content_type == "application/json"
                assert r.headers["Cache-Control"] == "no-cache"
                assert set(value) == SCHEMA and set(value["account"]) == ACCOUNT
                assert set(value["account"]["scorecard"]) == SCORE | {"wins", "losses"}
                assert value["account"]["equity_usd"] is None
                assert isinstance(value["server_ts_ms"], int)
                assert value["regime"] is None and value["market_tape"] == {"crypto": [], "macro": []}
                assert all(value[key] == [] for key in (
                    "open_positions", "closed_positions", "signals", "equity_curve", "news", "feed_health"))
            async with session.get(server.make_url("/api/health")) as r:
                body = await r.json()
                assert r.status == 200 and r.content_type == "application/json"
                assert body == {"db_readable": True, "server_ts_ms": body["server_ts_ms"], "status": "ok"}

    asyncio.run(scenario())
    assert read_only(store.db_path, lambda db: db.execute("PRAGMA busy_timeout").fetchone()[0]) == 5000
    assert read_only(store.db_path, lambda db: db.execute("PRAGMA query_only").fetchone()[0]) == 1
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        read_only(store.db_path, lambda db: db.execute("DELETE FROM feed_health"))
    def clear_pragma(db):
        db.execute("PRAGMA query_only=OFF")
        db.execute("CREATE TABLE forbidden(id INTEGER)")
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        read_only(store.db_path, clear_pragma)
    assert hashlib.sha256(store.db_path.read_bytes()).hexdigest() == before


def test_populated_frozen_schema_and_latest_tape(store, monkeypatch):
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: NOW + 100)
    db = store.db
    regime = classify(store, NOW, CONFIG["regime"], [])
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime, now=NOW) == "EXECUTED"
    assert submit(paper, regime, symbol="ETHUSDT", now=NOW + 10) == "EXECUTED"
    paper.on_quote(quote("BTCUSDT", NOW + 20, bid=115, ask=115.1))
    store.quote("crypto_perp", NOW, quote("BTCUSDT", NOW))
    store.quote("crypto_spot", NOW + 1, quote("BTCUSDT", NOW + 1, "spot"))
    store.quote("crypto_perp", NOW + 10, quote("BTCUSDT", NOW + 10, bid=99, ask=101))
    with db:
        db.execute("""
            INSERT INTO macro_quotes VALUES (NULL,'^GSPC','index','older',6000,1,?,?,1,1)
        """, (NOW - 1000, NOW))
        db.execute("""
            INSERT INTO macro_quotes VALUES (NULL,'^GSPC','index','newer',6010,1.2,?,?,1,1.02)
        """, (NOW - 1000, NOW + 20))
        db.execute("""
            INSERT INTO news_items VALUES (NULL,?,'test','Headline','https://test.invalid',?,?, '["fed"]','')
        """, ("0" * 64, NOW, NOW + 2))

    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            async with session.get(server.make_url("/api/snapshot")) as r:
                payload = await r.json()
        assert set(payload) == SCHEMA and set(payload["account"]) == ACCOUNT
        assert set(payload["account"]["scorecard"]) == SCORE | {"wins", "losses"}
        score = payload["account"]["scorecard"]
        assert score["trades_24h"] == score["trades_total"] == 1
        assert score["win_rate_pct"] == 100 and score["profit_factor"] is None
        assert score["net_pnl_24h_usd"] > 0
        assert payload["regime"]["details"]["equity_context_stale"]
        opened = dict(store.db.execute("SELECT position_id,equity_usd FROM paper_equity_ledger WHERE event_type='OPEN'"))
        assert payload["open_positions"][0]["status"] == "OPEN"
        assert payload["closed_positions"][0]["status"] == "CLOSED"
        for position in payload["open_positions"] + payload["closed_positions"]:
            assert position["equity_at_open_usd"] == opened[position["id"]]
        assert [signal["symbol"] for signal in payload["signals"]] == ["ETHUSDT", "BTCUSDT"]
        assert [entry["event_type"] for entry in payload["equity_curve"]] == ["INIT", "OPEN", "OPEN", "CLOSE"]
        perp, spot = payload["market_tape"]["crypto"]
        assert (perp["bid"], perp["ask"], perp["market_type"], spot["market_type"]) == (99, 101, "perp", "spot")
        assert payload["market_tape"]["macro"][0]["source"] == "newer"
        assert payload["news"][0]["tags"] == ["fed"]
        assert {item["adapter_name"] for item in payload["feed_health"]} == {"crypto_perp", "crypto_spot"}

    asyncio.run(scenario())


def test_etags_match_weak_strong_list_and_wildcard_and_ignore_clock(store):
    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            for route in ("/api/snapshot", "/api/health"):
                path = server.make_url(route)
                async with session.get(path) as r:
                    assert r.status == 200
                    weak = r.headers["ETag"]
                    if route == "/api/snapshot":
                        snapshot_tag = weak
                    assert weak.startswith('W/"')
                    await r.read()
                for tag in (weak, weak[2:], '"unrelated", ' + weak, "*"):
                    async with session.get(path, headers={"If-None-Match": tag}) as r:
                        assert r.status == 304 and r.headers["ETag"] == weak
                        assert r.headers["Cache-Control"] == "no-cache" and await r.read() == b""
                async with session.get(path, headers={"If-None-Match": '"unrelated"'}) as r:
                    assert r.status == 200
            store.health("new", NOW, "ok")
            async with session.get(server.make_url("/api/snapshot"),
                                   headers={"If-None-Match": snapshot_tag}) as r:
                assert r.status == 200 and (await r.json())["feed_health"][0]["adapter_name"] == "new"
                assert r.headers["ETag"] != snapshot_tag

    asyncio.run(scenario())


def test_stream_changed_only_heartbeats_reconnect_and_client_cap(store):
    async def packet(response):
        return await asyncio.wait_for(response.content.readuntil(b"\n\n"), 2)

    def heartbeat(frame):
        event, data, *_ = frame.splitlines()
        assert event == b"event: heartbeat"
        assert isinstance(json.loads(data.removeprefix(b"data: "))["server_ts_ms"], int)

    async def scenario():
        app = create_app(store.db_path, poll_sec=0.025, heartbeat_sec=0.16, max_clients=1)
        async with TestServer(app, handler_cancellation=True) as server, aiohttp.ClientSession() as session:
            uri = server.make_url("/api/stream")
            async with session.get(uri) as first:
                assert first.status == 200 and first.content_type == "text/event-stream"
                assert first.headers["Cache-Control"] == "no-cache"
                first_frame = await packet(first)
                assert b"event: snapshot\n" in first_frame
                assert set(json.loads(first_frame.split(b"data: ")[1])) == SCHEMA
                async with session.get(uri) as full:
                    assert full.status == 503
                heartbeat(await packet(first))
                heartbeat(await packet(first))
                # The SSE connection stays open while the WAL writer commits.
                store.health("stream-update", NOW, "ok")
                updated = await packet(first)
                assert updated.startswith(b"id: ") and b"stream-update" in updated
                event_id = updated.splitlines()[0][4:].decode()
            async with asyncio.timeout(2):
                while True:
                    replacement = await session.get(uri, headers={"Last-Event-ID": event_id})
                    if replacement.status == 200:
                        break
                    assert replacement.status == 503
                    replacement.close()
                    await asyncio.sleep(0.02)
            async with replacement:
                heartbeat(await packet(replacement))

    asyncio.run(scenario())


def test_static_assets_reject_traversal_hidden_and_outside_symlink(store, tmp_path):
    root = tmp_path / "web"
    root.mkdir()
    (root / "index.html").write_text("<h1>Sentinel placeholder</h1>")
    (root / "asset.css").write_text("body{}")
    (root / ".env").write_text("hidden")
    outside = tmp_path / ".env"
    outside.write_text("outside")
    (root / "outside.txt").symlink_to(outside)
    (root / "asset.css.gz").symlink_to(outside)

    async def scenario():
        async with TestServer(create_app(store.db_path, root)) as server, aiohttp.ClientSession() as session:
            async with session.get(server.make_url("/")) as r:
                assert r.status == 200 and "Sentinel placeholder" in await r.text()
                assert r.headers["Cache-Control"] == "no-cache"
            for path in (".env", "%2e%2e/.env", "%2e%2e%2f.env", "outside.txt", "asset.css",
                         "no-such-file", "api/no-such-route"):
                url = URL(str(server.make_url("/")) + path, encoded=True)
                async with session.get(url) as r:
                    assert r.status in {403, 404}
                    assert "outside" not in await r.text()
            (root / "asset.css.gz").unlink()
            async with session.get(server.make_url("/asset.css")) as r:
                assert r.status == 200 and await r.text() == "body{}"

    asyncio.run(scenario())


def test_missing_database_is_unavailable_without_creating_it(tmp_path):
    missing = tmp_path / "absent.db"

    async def scenario():
        async with TestServer(create_app(missing)) as server, aiohttp.ClientSession() as session:
            for route in ("/api/health", "/api/snapshot"):
                async with session.get(server.make_url(route)) as r:
                    assert r.status == 503 and r.content_type == "application/json"
                    assert (await r.json())["db_readable"] is False

    asyncio.run(scenario())
    assert not missing.exists()


def test_dashboard_route_aliases_share_validators_and_stream_capacity(store):
    async def scenario():
        app = create_app(store.db_path, max_clients=1)
        async with TestServer(app, handler_cancellation=True) as server, aiohttp.ClientSession() as session:
            async with session.get(server.make_url("/api/state")) as response:
                assert response.status == 200 and set(await response.json()) == SCHEMA
                validator = response.headers["ETag"]
            async with session.get(server.make_url("/api/snapshot"),
                                   headers={"If-None-Match": validator}) as response:
                assert response.status == 304
            async with session.get(server.make_url("/stream")) as stream:
                assert stream.status == 200
                frame = await asyncio.wait_for(stream.content.readuntil(b"\n\n"), 2)
                assert b"event: snapshot\n" in frame
                async with session.get(server.make_url("/api/stream")) as full:
                    assert full.status == 503

    asyncio.run(scenario())


def test_equity_age_keeps_etag_and_pending_close_survives_audit_window(store):
    now = utc_ms()
    regime = classify(store, now, CONFIG["regime"], [])
    paper = Paper(store, CONFIG["paper"], now)
    assert submit(paper, regime, now=now) == "EXECUTED"
    position, = store.db.execute("SELECT id FROM paper_positions").fetchone()
    with store.db:
        save_equity(store.db, equity_quote("AMD", now))
    control(store.db, now, "close", position, {})
    with store.db:
        for _ in range(101):
            audit(store.db, now, "SYSTEM", "TECHNICAL_SCAN", "radar", None, "Fixture event")

    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            url = server.make_url("/api/snapshot")
            async with session.get(url) as response:
                tag = response.headers["ETag"]
                body = await response.json()
                assert body["open_positions"][0]["close_requested"] is True
                assert body["equity_tape"][0]["staleness_sec"] == 0
                assert any(row["event_type"] == "CLOSE_REQUESTED" for row in body["audit_log"])
            await asyncio.sleep(.06)
            async with session.get(url, headers={"If-None-Match": tag}) as response:
                assert response.status == 304
    asyncio.run(scenario())


def test_legacy_v3_snapshot_keeps_phase4a_contract(tmp_path):
    migrations = tmp_path / "legacy"
    migrations.mkdir()
    for migration in sorted(MIGRATIONS.glob("00[1-3]_*.sql")):
        (migrations / migration.name).write_bytes(migration.read_bytes())
    with closing(open_db(tmp_path / "legacy.db", migrations)) as db:
        payload = dashboard_snapshot(db, NOW, CONFIG["paper"])
        assert set(payload) == SCHEMA - {
            "settings", "equity_tape", "crypto_movers", "proposals", "audit_log", "paper_limits",
    "outcome_summary", "last_scan", "proposal_mover_quotes", "integrations", "indicators", "macro_calendar",
            "calibration", "execution_quality", "auto_readiness", "portfolio_exposure", "active_season", "seasons", "price_alerts", "working_orders", "funding_scanner", "market_intel", "watchdog", "storage_stats", "benchmarks", "learning", "graduation", "reconciliation", "auto_activity",
        }


def test_snapshot_core_deltas_watchlist_and_audit_filter(store, monkeypatch):
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: NOW)
    deltas = {"BTCUSDT": 1.3, "ETHUSDT": -2.4, "SOLUSDT": 0.0}
    for symbol in deltas:
        store.quote("crypto_perp", NOW, quote(symbol, NOW))
        store.quote("crypto_spot", NOW, quote(symbol, NOW, "spot"))
    with store.db:
        save_equity(store.db, equity_quote("NVDA", NOW))
        save_equity(store.db, equity_quote("IBM", NOW - 15 * 86_400_000))
        save_core_perp_deltas(store.db, [
            {"symbol": symbol, "priceChangePercent": str(delta)} for symbol, delta in deltas.items()
        ], NOW)
        audit(store.db, NOW, "USER", "PROPOSAL_REJECTED", "proposal", 42, "Operator decision")
        for _ in range(101):
            audit(store.db, NOW, "SYSTEM", "TECHNICAL_SCAN", "radar", None, "Legacy scan")

    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            async with session.get(server.make_url("/api/snapshot")) as response:
                assert response.status == 200
                return await response.json()

    snapshot = asyncio.run(scenario())
    assert len(snapshot["market_tape"]["crypto"]) == 6
    assert all(item["day_change_pct"] == deltas[item["symbol"]] for item in snapshot["market_tape"]["crypto"])
    assert snapshot["crypto_movers"] == []
    assert {row["symbol"]: row["is_watchlist"] for row in snapshot["equity_tape"]} == {"IBM": False, "NVDA": True}
    assert [row["event_type"] for row in snapshot["audit_log"]] == ["PROPOSAL_REJECTED"]
    assert store.db.execute("SELECT COUNT(*) FROM audit_log").fetchone() == (102,)


def test_equity_curve_keeps_quarter_hours_only_in_recent_day(store):
    hour = 3_600_000
    quarter = hour // 4
    now = NOW - NOW % hour
    recent = [now - hour + i * quarter for i in range(4)]
    old = [now - 25 * hour + i * quarter for i in range(4)]
    with store.db:
        store.db.executemany("""
            INSERT INTO paper_equity_ledger
                (ts_ms,event_type,balance_usd,equity_usd,open_positions_count,drawdown_pct)
            VALUES (?,'MARK',10000,10000,0,0)
        """, [(ts + offset,) for ts in old + recent for offset in (10, 20)])
    assert [row["ts_ms"] for row in equity_curve(store.db, now)] == [ts + 20 for ts in [old[-1], *recent]]
