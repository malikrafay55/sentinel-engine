import asyncio
import logging
import sqlite3
from datetime import datetime
from pathlib import Path

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
import pytest

from sentinel.__main__ import start_notifications
from sentinel.crypto import Mark
from sentinel.models import MacroQuote
from sentinel.paper import Paper
from sentinel.regime import classify
from sentinel.status import read_db, scorecard, snapshot
from sentinel.storage import DAY_MS
from sentinel.telegram import (
    Credentials, HealthAlerts, Telegram, claim_day, format_close, format_lifecycle, format_open,
    format_scorecard, format_signal, initial_state, read_alerts, scorecard_slot, send_test,
)
from test_paper import BOUNDARY, CONFIG, NOW, quote, store, submit  # noqa: F401

FAKE = Credentials("123:mock-secret", "-1001234")


def test_delivery_rate_limit_and_exponential_backoff(caplog):
    times = []
    payloads = []

    async def route(request):
        times.append(asyncio.get_running_loop().time())
        payloads.append(await request.json())
        if len(times) == 1:
            return web.json_response({"ok": False, "parameters": {"retry_after": 0.04}}, status=429)
        if len(times) == 2:
            return web.Response(text="temporary upstream failure", status=500)
        return web.json_response({"ok": True, "result": {"message_id": 10}})

    async def scenario():
        app = web.Application()
        app.router.add_post("/bot123:mock-secret/sendMessage", route)
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            telegram = Telegram(FAKE, api=str(server.make_url("/")), spacing=0.01, backoff=0.015)
            assert await telegram.send(session, "<b>test</b>")
            assert await telegram.send(session, "<b>another</b>")

    asyncio.run(scenario())
    assert len(payloads) == 4
    assert all(item["chat_id"] == "-1001234" and item["parse_mode"] == "HTML" for item in payloads)
    assert times[1] - times[0] >= 0.036
    assert times[2] - times[1] >= 0.026
    assert times[3] - times[2] >= 0.008
    assert "HTTP 429" in caplog.text and "HTTP 500" in caplog.text
    assert "mock-secret" not in caplog.text


def test_unresponsive_sender_and_full_queue_do_not_delay_paper_stop(store, caplog, monkeypatch):
    monkeypatch.setattr("sentinel.telegram.ATTEMPT_TIMEOUT", 0.08)
    monkeypatch.setattr("sentinel.telegram.ATTEMPTS", 2)

    async def scenario():
        hit, release = asyncio.Event(), asyncio.Event()

        async def unresponsive(request):
            hit.set()
            await release.wait()
            return web.json_response({"ok": True})

        app = web.Application()
        app.router.add_post("/bot123:mock-secret/sendMessage", unresponsive)
        async with TestServer(app) as server:
            strategy_regime = classify(store, NOW, CONFIG["regime"], [])
            paper = Paper(store, CONFIG["paper"], NOW)
            assert submit(paper, strategy_regime) == "EXECUTED"
            telegram = Telegram(FAKE, api=str(server.make_url("/")), spacing=0,
                                backoff=0.001, queue_limit=1)
            sender = asyncio.create_task(telegram.run())
            try:
                assert telegram.offer("<b>blocked</b>")
                await asyncio.wait_for(hit.wait(), 1)
                assert telegram.offer("queued")
                assert telegram.offer("drop") is False
                paper.on_quote(quote("BTCUSDT", NOW + 10, bid=90, ask=90.01))
                assert paper.account().count == 0 and not release.is_set()
                assert store.db.execute("SELECT exit_reason FROM paper_positions").fetchone() == ("STOP_LOSS",)
                await asyncio.wait_for(telegram.queue.join(), 2)
            finally:
                release.set()
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

    asyncio.run(scenario())
    assert "transport failure" in caplog.text and "queue full" in caplog.text
    assert "mock-secret" not in caplog.text


def test_missing_credentials_disable_cleanly(store, caplog, monkeypatch):
    for variable in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"):
        monkeypatch.delenv(variable, raising=False)
    assert Credentials.from_env() is None
    assert start_notifications(store) is None and store.health_listener is None
    assert Telegram(None).offer("ignored") is False
    assert asyncio.run(send_test()) == 1
    assert "Telegram disabled" in caplog.text


def test_health_transition_cooldown_coalesces_and_recovers():
    messages = []

    def offer(text):
        messages.append(text)
        return True

    health = HealthAlerts(offer, {"news": "ok", "macro": "ok"}, cooldown=900)
    health.observe("news", "error", "timed out <upstream>", 1)
    health.observe("news", "error", "same status", 2)
    health.observe("news", "degraded", "retry", 3)
    health.observe("news", "ok", None, 4)
    health.observe("macro", "error", "separate adapter", 4)
    health.flush(899)
    assert len(messages) == 2 and "&lt;upstream&gt;" in messages[0]
    health.flush(901)
    health.observe("news", "ok", None, 902)
    health.flush(1000)
    assert len(messages) == 3 and "error → ok" in messages[-1]


def test_daily_schedule_once_across_restart(tmp_path):
    day = 172800000
    assert scorecard_slot(day + 299_999) is None
    assert scorecard_slot(day + 300_000) == scorecard_slot(day + 350_000) == day + 300_000
    assert scorecard_slot(day + 1_200_000) is None
    marker = tmp_path / "scorecard-day"
    assert claim_day(marker, "2026-11-23")
    assert not claim_day(marker, "2026-11-23")
    assert not claim_day(marker, "2026-11-22")
    assert claim_day(marker, "2026-11-24")


def test_scorecard_math_and_alerts_after_open_and_close_between_reads(store):
    old = NOW - 2 * DAY_MS
    paper = Paper(store, CONFIG["paper"], old)
    regime = classify(store, old, CONFIG["regime"], [])
    beginning = initial_state(store.db)
    assert beginning[1:] == (0, 0)
    cases = [
        ("BTCUSDT", old, 90),
        ("ETHUSDT", NOW - 400, 130),
        ("SOLUSDT", NOW - 200, 90),
    ]
    for symbol, at, bid in cases:
        assert submit(paper, regime, now=at, symbol=symbol) == "EXECUTED"
        paper.on_quote(quote(symbol, at + 10, bid=bid, ask=bid + 0.02))
    assert submit(paper, regime, now=NOW, symbol="XRPUSDT") == "EXECUTED"
    with store.db:
        store.db.execute("UPDATE signals SET rationale='fast > slow & bullish' WHERE id=1")
    store.health("macro", NOW, "ok")
    result = scorecard(store.db, NOW + 10)
    net = [row[0] for row in store.db.execute("SELECT net_pnl_usd FROM paper_positions WHERE status='CLOSED' ORDER BY id")]
    current, total = result["last_24h"], result["cumulative"]
    assert current["trades"] == 2 and total["trades"] == 3
    assert current["win_rate_pct"] == 50 and total["win_rate_pct"] == pytest.approx(100 / 3)
    assert current["profit_factor"] == pytest.approx(net[1] / -net[2])
    assert total["profit_factor"] == pytest.approx(net[1] / -(net[0] + net[2]))
    assert total["net_pnl_usd"] == pytest.approx(sum(net))
    assert result["account"]["max_drawdown_pct"] > 0
    assert result["account"]["equity_usd"] == pytest.approx(paper.account().equity)
    assert result["open_positions"][0]["symbol"] == "XRPUSDT"
    score = format_scorecard(result)
    for item in ("24h: 2 closed", "Cumulative: 3 closed", "Peak drawdown", "#4 XRPUSDT", "macro ok"):
        assert item in score
    assert "Sentinel started / resumed" in format_lifecycle("started / resumed", result)
    signals, events, _ = read_alerts(store.db, 0, 0)
    opened, closed = events[:2]
    assert "fast &gt; slow &amp; bullish" in format_signal(signals[0])
    assert "Signal EMITTED" in format_signal(signals[0])
    assert "Reason: SIZE_LIMIT" in format_signal({
        **dict(signals[0]), "status": "REJECTED_RISK", "rejection_reason": "SIZE_LIMIT"})
    assert "Paper open #1" in format_open(opened)
    assert f"Fee ${float(opened['event_note']):,.2f}" in format_open(opened)
    assert float(opened["event_note"]) < closed["fees_usd"]
    assert "STOP_LOSS" in format_close(closed) and "%" in format_close(closed)


def test_retention_keeps_trade_events_signals_and_fk_snapshots(store):
    boundary = BOUNDARY - 40 * DAY_MS
    old = boundary - 1000
    following = boundary + 200
    before = BOUNDARY - 30 * DAY_MS
    p = Paper(store, CONFIG["paper"], old)
    linked = classify(store, old, CONFIG["regime"], [])
    unlinked = classify(store, old + 1, CONFIG["regime"], [])
    assert submit(p, linked, now=old) == "EXECUTED"
    p.on_mark("BTCUSDT", Mark(0.001, 100, boundary - 11), boundary - 10)
    p.fund(boundary)
    p.on_quote(quote("BTCUSDT", following, bid=91, ask=91.1))
    p.mark_account(before - 1)
    p.mark_account(before)
    current = classify(store, before, CONFIG["regime"], [])
    peak_drawdown = snapshot(store.db)["account"]["max_drawdown_pct"]
    removed = store.prune(BOUNDARY)
    assert (removed["paper_periodic_marks"], removed["regime_snapshots"]) == (1, 1)
    assert store.db.execute("SELECT event_type FROM paper_equity_ledger ORDER BY id").fetchall() == [
        ("INIT",), ("OPEN",), ("FUNDING",), ("CLOSE",), ("MARK",)]
    ids = {row[0] for row in store.db.execute("SELECT id FROM regime_snapshots")}
    assert ids == {linked.id, current.id} and unlinked.id not in ids
    assert store.db.execute("SELECT count(*) FROM signals").fetchone() == (1,)
    assert store.db.execute("SELECT count(*) FROM paper_positions").fetchone() == (1,)
    assert store.db.execute("PRAGMA foreign_key_check").fetchall() == []
    assert snapshot(store.db)["account"]["max_drawdown_pct"] == peak_drawdown > 0


def test_regime_persists_on_state_change_and_only_every_60s_otherwise(store):
    at = int(datetime.fromisoformat("2026-11-23T16:00:00+00:00").timestamp() * 1000)
    cfg = CONFIG["regime"]
    first = classify(store, at, cfg, [])
    assert first.macro_state == "NEUTRAL"
    assert classify(store, at + 15_000, cfg, [], first) == first
    refreshed = classify(store, at + 60_000, cfg, [], first)
    assert refreshed.id != first.id
    later = at + 60_100
    store.poll("macro", later, [
        MacroQuote("^GSPC", "index", "fixture", 6000, 1.5, later - 1000, later, 1, 1),
        MacroQuote("^VIX", "vol", "fixture", 20, 0, later - 1000, later, 1, 1),
    ], [], True)
    changed = classify(store, later, cfg, [], refreshed)
    assert changed.id != refreshed.id and changed.macro_state == "RISK_ON"


def test_status_reads_committed_wal_and_refuses_writes(store):
    Paper(store, CONFIG["paper"], NOW)
    assert Path(str(store.db_path) + "-wal").is_file()
    result = read_db(store.db_path, snapshot)
    assert result["account"]["equity_usd"] == 10000 and result["open_positions"] == []
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        read_db(store.db_path, lambda db: db.execute("DELETE FROM paper_equity_ledger"))
    assert store.db.execute("SELECT count(*) FROM paper_equity_ledger").fetchone() == (1,)
