import argparse
import asyncio
import hashlib
import json
import logging
import sqlite3
import time
from pathlib import Path
from contextlib import closing
from logging.handlers import RotatingFileHandler

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
import pytest
import yaml

from sentinel.__main__ import BoundedLogFormatter, clock_delta_ms, configure_logs, duration, validate
from sentinel.crypto import Binance, CryptoCollector, normalize_mark, normalize_quote
from sentinel.models import MacroQuote, NewsItem
from sentinel.polling import keyword_tags, normalize_macro, normalize_news
from sentinel.storage import DAY_MS, LowDiskError, Storage, migrate, open_db

NOW = 1_795_000_000_000
POLICY = {"minimum_free_gib": 5, "crypto_days": 7, "macro_days": 30, "news_days": 30}
BOOK = {"s": "BTCUSDT", "b": "99", "a": "101", "B": "0.5", "A": "2.0"}
MARK = {"s": "BTCUSDT", "p": "100.02", "r": "-0.00003", "E": NOW - 50}


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr("sentinel.storage.require_disk", lambda *args: None)
    path = tmp_path / "test.db"
    with closing(open_db(path)) as db:
        yield Storage(db, path, POLICY)


def test_migrations_are_idempotent_and_use_required_pragmas(tmp_path):
    path = tmp_path / "database.db"
    for _ in range(2):
        with closing(open_db(path)) as db:
            expected = {
                "journal_mode": "wal", "synchronous": 1, "foreign_keys": 1,
                "busy_timeout": 5000, "auto_vacuum": 2,
            }
            for name, value in expected.items():
                assert db.execute(f"PRAGMA {name}").fetchone() == (value,)
            assert db.execute("SELECT version, name FROM schema_migrations").fetchall() == [
                (1, "001_init_ingestion.sql"), (2, "002_paper_trading.sql"),
                (3, "003_operational.sql"), (4, "004_hitl_radar.sql"),
                (5, "005_phase12b_intelligence_leverage.sql"), (6, "006_integrations_indicators.sql"),
                (7, "007_core_perp_deltas.sql"), (8, "008_phase13a_catalyst_intelligence.sql"),
                (9, "009_phase13b_active_desk.sql"),
                (10, "010_hourly_funding_boundaries.sql"),
                (11, "011_phase13c_journal_telemetry.sql"),
                (12, "012_phase14b_portfolio_risk.sql"),
                (13, "013_phase14d_seasons.sql"),
                (14, "014_phase14e_alerts_telegram.sql"),
                (15, "015_phase15a_conditional_orders.sql"),
                (16, "016_phase15b_playbooks_market_intel.sql"),
                (17, "017_phase15c_watchdog.sql"),
                (18, "018_phase16a_causal_telemetry.sql"),
                (19, "019_phase16b_self_learning.sql"),
                (20, "020_phase17_execution_realism.sql"), (21, "021_paper_performance_baseline.sql"),
                (22, "022_raise_auto_daily_cap.sql"),
            ]
            tables = db.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall()
            assert set(tables) == {(name,) for name in (
                "crypto_quotes", "macro_quotes", "news_items", "feed_health", "schema_migrations",
                "ohlcv_bars", "regime_snapshots", "signals", "paper_positions",
                "paper_equity_ledger", "paper_risk_state",
                "runtime_settings", "equity_quotes", "trade_proposals", "audit_log",
                "radar_crypto_movers", "position_close_requests", "radar_scans", "proposal_outcomes",
                "integrations", "signal_indicators", "core_perp_deltas", "llm_triage_cache", "llm_triage_calls", "position_partials",
                "funding_schedule", "paper_seasons", "price_alerts", "pending_orders", "perp_funding_snapshots", "watchdog_incidents", "trade_telemetry", "policy_revisions", "setup_bucket_rules", "exchange_filters", "venue_orders", "reconciliation_runs", "paper_performance_baseline",
            )}


def test_failed_migration_rolls_back(tmp_path, store):
    (tmp_path / "001_init_ingestion.sql").write_text("SELECT 1;")
    (tmp_path / "002_paper_trading.sql").write_text("SELECT 1;")
    (tmp_path / "003_operational.sql").write_text("SELECT 1;")
    (tmp_path / "004_hitl_radar.sql").write_text("SELECT 1;")
    (tmp_path / "005_phase12b_intelligence_leverage.sql").write_text("SELECT 1;")
    (tmp_path / "006_integrations_indicators.sql").write_text("SELECT 1;")
    (tmp_path / "007_core_perp_deltas.sql").write_text("SELECT 1;")
    (tmp_path / "008_phase13a_catalyst_intelligence.sql").write_text("SELECT 1;")
    (tmp_path / "009_phase13b_active_desk.sql").write_text("SELECT 1;")
    (tmp_path / "010_hourly_funding_boundaries.sql").write_text("SELECT 1;")
    (tmp_path / "011_phase13c_journal_telemetry.sql").write_text("SELECT 1;")
    (tmp_path / "012_phase14b_portfolio_risk.sql").write_text("SELECT 1;")
    (tmp_path / "013_phase14d_seasons.sql").write_text("SELECT 1;")
    (tmp_path / "014_phase14e_alerts_telegram.sql").write_text("SELECT 1;")
    (tmp_path / "015_phase15a_conditional_orders.sql").write_text("SELECT 1;")
    (tmp_path / "016_phase15b_playbooks_market_intel.sql").write_text("SELECT 1;")
    (tmp_path / "017_phase15c_watchdog.sql").write_text("SELECT 1;")
    (tmp_path / "018_phase16a_causal_telemetry.sql").write_text("SELECT 1;")
    (tmp_path / "019_phase16b_self_learning.sql").write_text("SELECT 1;")
    (tmp_path / "020_phase17_execution_realism.sql").write_text("SELECT 1;")
    (tmp_path / "021_paper_performance_baseline.sql").write_text("SELECT 1;")
    (tmp_path / "022_raise_auto_daily_cap.sql").write_text("SELECT 1;")
    (tmp_path / "023_broken.sql").write_text("CREATE TABLE partial(id INT); BROKEN SQL;")
    with pytest.raises(sqlite3.OperationalError):
        migrate(store.db, tmp_path)
    assert store.db.execute("SELECT count(*) FROM schema_migrations").fetchone() == (22,)
    assert store.db.execute("SELECT name FROM sqlite_schema WHERE name='partial'").fetchone() is None


def test_bbo_exchange_and_receipt_timestamps():
    spot = normalize_quote(BOOK, "spot", NOW)
    perp = normalize_quote({**BOOK, "E": NOW - 22}, "perp", NOW, normalize_mark(MARK))
    assert (spot.source_ts_ms, spot.received_ts_ms, spot.is_delayed) == (None, NOW, 0)
    assert (spot.spread_bps, spot.bid_size, spot.ask_size) == (200, 0.5, 2)
    assert spot.funding_rate is None and spot.mark_price is None
    assert (perp.source_ts_ms, perp.received_ts_ms, perp.is_delayed) == (NOW - 22, NOW, 0)
    assert (perp.funding_rate, perp.mark_price) == (-0.00003, 100.02)


@pytest.mark.parametrize("bad", [{"b": "102"}, {"a": "NaN"}, {"A": "0"}, {"E": "missing"}])
def test_invalid_bbo_is_rejected(bad):
    with pytest.raises(ValueError):
        normalize_quote({**BOOK, "E": NOW - 5, **bad}, "perp", NOW)


def test_macro_is_always_delayed_and_keeps_signed_age():
    meta = {"symbol": "^GSPC", "regularMarketPrice": 5100, "previousClose": 5000,
            "regularMarketTime": NOW // 1000 - 900}
    payload = {"chart": {"result": [{"meta": meta}]}}
    delayed = normalize_macro(payload, "^GSPC", "index", NOW)
    assert (delayed.is_delayed, delayed.staleness_sec, delayed.change_pct) == (1, 900.0, 2.0)
    assert normalize_macro(payload, "^GSPC", "index", NOW - 902_000).staleness_sec == -2.0


def test_news_normalization_tags_and_deduplication(store):
    entry = {
        "title": "Fed: rates, oil &amp; stocks",
        "link": "https://example.org/news",
        "published_parsed": time.gmtime(NOW // 1000 - 55),
        "summary": "<b>A summary</b>",
    }
    duplicate = {**entry, "title": "fed: rates, OIL & stocks", "summary": " A summary ",
                 "link": "https://example.net/duplicate"}
    first = normalize_news(entry, "a", NOW)
    second = normalize_news(duplicate, "b", NOW + 200)
    expected = hashlib.sha256(b'["fed: rates, oil & stocks", "a summary"]').hexdigest()
    assert first.content_sha256 == second.content_sha256 == expected
    assert json.loads(first.tags_json) == ["fed", "oil", "equities"]
    assert store.poll("news", NOW + 300, [first, second], [], True) == 1
    assert store.poll("news", NOW + 400, [second], [], True) == 0
    assert store.db.execute("SELECT rows_written FROM feed_health WHERE adapter_name='news'").fetchone() == (1,)
    with pytest.raises(ValueError):
        normalize_news({**entry, "published_parsed": None}, "a", NOW)


def test_keyword_tags_use_whole_words_and_fixed_order():
    assert keyword_tags("Oil and Bitcoin as the Fed discusses inflation and sanctions on stocks") == [
        "macro", "fed", "oil", "equities", "crypto", "geopolitics",
    ]
    assert keyword_tags("Boiler startup threshold funding") == []


def test_prune_respects_age_and_boundary(store):
    before_crypto = NOW - 7 * DAY_MS
    before_other = NOW - 30 * DAY_MS
    for timestamp in (before_crypto - 1, before_crypto):
        store.quote("crypto_spot", timestamp, normalize_quote(BOOK, "spot", timestamp))
    for timestamp in (before_other - 1, before_other):
        store.poll("macro", timestamp, [MacroQuote("VIX", "vol", "yahoo_finance", 20, 0,
                                                   timestamp, timestamp, 1, 0)], [], True)
        news = NewsItem(hashlib.sha256(str(timestamp).encode()).hexdigest(), "feed", "title",
                        "https://example.org/news", timestamp, NOW, "[]", "")
        store.poll("news", timestamp, [news], [], True)
    assert store.prune(NOW) == {"crypto_quotes": 1, "macro_quotes": 1, "news_items": 1,
                               "paper_periodic_marks": 0, "regime_snapshots": 0, "equity_quotes": 0, "reconciliation_runs": 0, "radar_scans": 0,
                               "llm_triage_cache": 0, "llm_triage_calls": 0}
    assert not any(store.prune(NOW).values())
    stale = NewsItem("0" * 64, "feed", "old", "https://example.org/old",
                     before_other - 1, NOW, "[]", "")
    assert store.poll("news", NOW, [stale], [], True) == 0


def test_low_disk_aborts_without_writing_quote(store, monkeypatch):
    def fail(*args):
        raise LowDiskError("no space")
    monkeypatch.setattr("sentinel.storage.require_disk", fail)
    with pytest.raises(LowDiskError, match="no space"):
        store.quote("crypto_spot", NOW, normalize_quote(BOOK, "spot", NOW))
    assert store.db.execute("SELECT count(*) FROM crypto_quotes").fetchone() == (0,)
    assert store.db.execute("SELECT status, error_count FROM feed_health").fetchone() == ("error", 1)


def test_clock_delta_and_storage_configuration_limits():
    assert clock_delta_ms((NOW, 5_000), (NOW + 7_001, 10_000)) == 2001
    assert clock_delta_ms((NOW, 5_000), (NOW + 2_999, 10_000)) == -2001
    with pytest.raises(ValueError, match="50 MiB"):
        configure_logs(None, 11, 4)
    for invalid in ("NaN", "-1", "inf"):
        with pytest.raises(argparse.ArgumentTypeError):
            duration(invalid)


def test_socket_reconnect_records_failure_and_recovers(store, monkeypatch):
    attempts = 0
    observed = []

    class Observer:
        def on_quote(self, quote):
            observed.append(quote)

        def on_disconnect(self, role):
            assert role == "spot"

    async def route(request):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise web.HTTPServiceUnavailable()
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_json({"stream": "btcusdt@bookTicker", "data": BOOK})
        await ws.send_json({"stream": "btcusdt@bookTicker", "data": BOOK})
        async for _ in ws:
            pass
        return ws

    async def scenario():
        app = web.Application()
        app.router.add_get("/", route)
        monkeypatch.setattr("sentinel.crypto.random.uniform", lambda *args: 0.01)
        config = {"symbols": ["BTCUSDT"], "idle_timeout_sec": 3, "write_interval_sec": 1,
                  "mark_ttl_sec": 10, "reconnect_max_sec": 30}
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            collector = CryptoCollector(session, store, config, Binance(config), Observer())
            worker = asyncio.create_task(collector.channel("spot", server.make_url("/")))
            try:
                async with asyncio.timeout(3):
                    while len(observed) < 2:
                        await asyncio.sleep(0.01)
                assert store.db.execute("""
                    SELECT status, error_count, reconnect_count, rows_written, last_error
                    FROM feed_health WHERE adapter_name='crypto_spot'
                """).fetchone()[:4] == ("ok", 1, 1, 1)
                err = store.db.execute("SELECT last_error FROM feed_health").fetchone()[0]
                assert "503" in err
            finally:
                worker.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await worker
        assert attempts == 2

    asyncio.run(scenario())


def test_log_rotation_counts_encoded_bytes_and_bounds_long_messages(tmp_path):
    path = tmp_path / "ingestion.log"
    formatter = BoundedLogFormatter("%(message)s")
    record = logging.LogRecord("test", logging.WARNING, __file__, 1, "é" * 10_000, (), None)
    assert len(formatter.format(record).encode("ascii")) == 4095
    with closing(RotatingFileHandler(path, maxBytes=5000, backupCount=4, encoding="ascii")) as handler:
        handler.setFormatter(formatter)
        for _ in range(10):
            handler.handle(record)
    files = sorted(tmp_path.iterdir())
    assert len(files) == 5
    assert all(file.stat().st_size == 4096 for file in files)


def test_mark_stream_drops_large_future_skew_and_throttles_health(store, monkeypatch):
    async def scenario():
        invalid_arrived = asyncio.Event()
        release_valid = asyncio.Event()
        observed = asyncio.Event()

        class Observer:
            def on_mark(self, symbol, mark, received):
                assert (symbol, mark.source_ts_ms, received) == ("BTCUSDT", NOW+50, NOW)
                observed.set()

        async def route(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            for _ in range(2):
                await ws.send_json({"data": {**MARK, "e": "markPriceUpdate", "E": NOW+5000}})
            invalid_arrived.set()
            await release_valid.wait()
            await ws.send_json({"data": {**MARK, "e": "markPriceUpdate", "E": NOW+50}})
            async for _ in ws:
                pass
            return ws

        app = web.Application()
        app.router.add_get("/", route)
        monkeypatch.setattr("sentinel.crypto.utc_ms", lambda: NOW)
        config = {"symbols": ["BTCUSDT"], "idle_timeout_sec": 3, "mark_ttl_sec": 10, "reconnect_max_sec": 30}
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            collector = CryptoCollector(session, store, config, Binance(config), Observer())
            task = asyncio.create_task(collector.channel("mark", server.make_url("/")))
            try:
                async with asyncio.timeout(2):
                    await invalid_arrived.wait()
                    while not (health := store.db.execute(
                        "SELECT status,error_count,last_error FROM feed_health WHERE adapter_name='crypto_mark'"
                    ).fetchone()):
                        await asyncio.sleep(.01)
                    assert health == ("degraded", 1, "dropped future-skew mark (+5000 ms)")
                    assert not collector.marks and not observed.is_set()
                    release_valid.set()
                    await observed.wait()
                assert collector.marks["BTCUSDT"][1].source_ts_ms == NOW+50
                assert store.db.execute(
                    "SELECT status,error_count FROM feed_health WHERE adapter_name='crypto_mark'"
                ).fetchone() == ("ok", 1)
            finally:
                release_valid.set()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

    asyncio.run(scenario())


@pytest.mark.parametrize(("key", "value"), [
    ("radar", None), ("radar", {"enabled": "false"}),
    ("web", []), ("web", {"host": "0.0.0.0"}), ("web", {"port": "8787"}),
    ("web", {"port": 8788}), ("auto_execute_v1", 1),
    ("mover_exclude_symbols", "BTCUSDT"), ("mover_exclude_symbols", ["btcUSDT"]),
])
def test_operational_config_validation(key, value):
    path = Path(__file__).resolve().parents[1] / "config.yaml"
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    validate(config, enable_paper=True)
    config[key] = value
    with pytest.raises(ValueError, match=key):
        validate(config, enable_paper=True)
