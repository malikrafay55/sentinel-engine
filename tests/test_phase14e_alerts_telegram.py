import asyncio
import json
import logging
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel import telegram_ops
from sentinel.desk import Conflict, cancel_alert, control, create_alert
from sentinel.journal import update_journal
from sentinel.desk import audit
from sentinel.models import utc_ms
from sentinel.radar import emit
from sentinel.radar_feeds import save_equity
from sentinel.storage import MIGRATIONS, open_db
from sentinel.telegram import Credentials, Telegram
from sentinel.telegram_ops import CommandPoller
from sentinel.web import create_app
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, quote, store  # noqa: F401
from test_phase13b_active_desk import action_headers
from test_phase14d_seasons_sim import add_idea, close_stock, open_stock

TOKEN, CHAT = "123456:SECRETtoken_value", "4242"


def test_migration_014_keeps_settings_and_adds_alerts(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:13]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("UPDATE runtime_settings SET value_json='\"PAUSED\"',updated_by='USER' WHERE key='execution_mode'")
        db.execute("UPDATE runtime_settings SET value_json='1.5' WHERE key='daily_loss_limit_pct'")
        before = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        after = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
        assert [row for row in after if row[0] not in {"telegram_commands_enabled", "regime_risk_scaling_enabled",
                                                       "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades", "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}] == before
        assert db.execute("SELECT value_json FROM runtime_settings WHERE key='telegram_commands_enabled'").fetchone() == (
            "false",)
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE runtime_settings SET value_json='1' WHERE key='telegram_commands_enabled'")
        for bad in ("('NVDA','equity_sim','UP',1,'',1)", "('NVDA','equity_sim','ABOVE',0,'',1)",
                    "('NVDA','forex','ABOVE',1,'',1)"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(f"INSERT INTO price_alerts(symbol,market_type,condition,target_price,note,created_ts_ms) VALUES {bad}")
        db.execute("INSERT INTO price_alerts(symbol,market_type,condition,target_price,created_ts_ms) VALUES ('X','spot','ABOVE',1,5)")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE price_alerts SET status='TRIGGERED'")  # needs a time and price


def http(db_path, requests, *, headers=True):
    async def run():
        async with TestServer(create_app(db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            out = []
            for method, path, payload in requests:
                kwargs = {"headers": action_headers(server) if headers else {}}
                if payload is not None:
                    kwargs["json"] = payload
                async with client.request(method, server.make_url(path), **kwargs) as response:
                    body = (await response.json() if response.content_type == "application/json"
                            else await response.text())
                    out.append((response.status, body, dict(response.headers)))
            return out
    return asyncio.run(run())


ABOVE = {"symbol": "NVDA", "market_type": "equity_sim", "condition": "ABOVE", "target_price": 140, "note": "breakout"}
BELOW = {"symbol": "BTCUSDT", "market_type": "perp", "condition": "BELOW", "target_price": 99.5}


def test_alert_http_create_validate_cap_and_cancel(store):
    runtime(store, utc_ms())
    results = http(store.db_path, [("POST", "/api/alerts", ABOVE), ("POST", "/api/alerts", BELOW),
                                   ("POST", "/api/alerts", {**ABOVE, "symbol": "../etc"}),
                                   ("POST", "/api/alerts", {**ABOVE, "condition": "CROSS"}),
                                   ("POST", "/api/alerts", {**ABOVE, "target_price": -1}),
                                   ("POST", "/api/alerts", {**ABOVE, "note": "x" * 201}),
                                   ("POST", "/api/alerts", {**ABOVE, "extra": 1})])
    assert [status for status, _, _ in results] == [201, 201, 400, 400, 400, 400, 400]
    first = results[0][1]
    assert (first["status"], first["condition"], first["target_price"], first["note"]) == ("ACTIVE", "ABOVE", 140.0, "breakout")
    assert http(store.db_path, [("POST", "/api/alerts", ABOVE)], headers=False)[0][0] == 403
    now = utc_ms()
    for index in range(48):
        create_alert(store.db, now, {**BELOW, "target_price": 50 + index})
    (status, body, _), = http(store.db_path, [("POST", "/api/alerts", ABOVE)])
    assert status == 409 and "50 active alerts" in body["error"]
    results = http(store.db_path, [("POST", f"/api/alerts/{first['id']}/cancel", {}),
                                   ("POST", f"/api/alerts/{first['id']}/cancel", {}),
                                   ("POST", "/api/alerts/99999/cancel", {}),
                                   ("GET", "/api/snapshot", None)])
    assert [status for status, _, _ in results] == [200, 409, 404, 200]
    assert results[0][1]["status"] == "CANCELLED" and results[0][1]["cancelled_ts_ms"] is not None
    snapshot = results[3][1]
    assert len([row for row in snapshot["price_alerts"] if row["status"] == "ACTIVE"]) == 49
    assert [row["id"] for row in snapshot["price_alerts"] if row["status"] != "ACTIVE"] == [first["id"]]
    events = [row[0] for row in store.db.execute("SELECT event_type FROM audit_log WHERE entity_type='price_alert'")]
    assert events.count("PRICE_ALERT_CREATED") == 50 and events.count("PRICE_ALERT_CANCELLED") == 1


class Sender:
    def __init__(self):
        self.messages = []

    def offer(self, text):
        self.messages.append(text)
        return True


def test_radar_triggers_alerts_on_crossing_and_notifies(store):
    now = utc_ms()
    radar = runtime(store, now)
    radar.sender = Sender()
    assert radar.check_price_alerts(now) == []  # Nothing active: no work.
    above = create_alert(store.db, now, ABOVE)["id"]
    below = create_alert(store.db, now, BELOW)["id"]
    with store.db:
        save_equity(store.db, stock_quote("NVDA", now, price=139))
    store.quote("crypto_perp", now, quote("BTCUSDT", now, bid=99.9, ask=100.0))
    assert radar.check_price_alerts(now + 1) == []
    later = now + 2000
    with store.db:
        save_equity(store.db, stock_quote("NVDA", later, price=140.5))
    store.quote("crypto_perp", later, quote("BTCUSDT", later, bid=99.3, ask=99.4))
    assert sorted(radar.check_price_alerts(later + 10)) == sorted([above, below])
    rows = dict(store.db.execute("SELECT id,status FROM price_alerts").fetchall())
    assert rows == {above: "TRIGGERED", below: "TRIGGERED"}
    price, = store.db.execute("SELECT triggered_price FROM price_alerts WHERE id=?", (above,)).fetchone()
    assert price == 140.5
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='PRICE_ALERT_TRIGGERED'").fetchone() == (2,)
    assert any("NVDA crossed above $140.00 (now $140.50)" in text and "breakout" in text for text in radar.sender.messages)
    assert all(text.startswith("<b>Price Alert Triggered</b>") for text in radar.sender.messages)
    assert radar.check_price_alerts(later + 20) == []  # Fires once.
    with pytest.raises(Conflict):
        cancel_alert(store.db, later + 30, above)


def update(chat, text, *, ident=1, age=0):
    return {"update_id": ident, "message": {"message_id": ident, "chat": {"id": int(chat), "type": "private"},
                                            "date": utc_ms() // 1000 - age, "text": text}}


def poller_for(store):
    sender = Telegram(Credentials.from_values(TOKEN, CHAT))
    poller = CommandPoller(store, sender, paper_config=CONFIG["paper"])
    return poller, sender


def replies(sender):
    out = []
    while not sender.queue.empty():
        out.append(sender.queue.get_nowait())
    return out


def run_poll(poller, updates):
    calls = []

    async def fetch(session, credentials):
        calls.append(credentials.chat)
        if isinstance(updates, Exception):
            raise updates
        return updates

    poller.fetch = fetch
    delay = asyncio.run(poller.poll_once(None))
    return delay, calls


def mode(store):
    return json.loads(store.db.execute("SELECT value_json FROM runtime_settings WHERE key='execution_mode'").fetchone()[0])


def test_commands_stay_idle_until_enabled_and_need_a_numeric_chat(store):
    runtime(store, utc_ms())
    poller, sender = poller_for(store)
    assert run_poll(poller, [update(CHAT, "/status")]) == (15, [])
    assert poller.state == "disabled"
    control(store.db, utc_ms(), "mode", 0, {"telegram_commands_enabled": True})
    poller.sender = Telegram(Credentials.from_values(TOKEN, "@mychannel"))
    assert run_poll(poller, [update(CHAT, "/status")]) == (15, [])
    assert poller.state == "unconfigured"
    assert store.db.execute("SELECT count(*) FROM feed_health WHERE adapter_name='telegram_commands'").fetchone() == (0,)


def test_unauthorized_and_dangerous_commands_change_nothing(store):
    now = utc_ms()
    radar = runtime(store, now)
    with store.db:
        save_equity(store.db, stock_quote("NVDA", now))
    pending = emit(store.db, now, stock_quote("NVDA", now), "LONG", "CATALYST", 98)[0]
    control(store.db, now, "mode", 0, {"telegram_commands_enabled": True})
    poller, sender = poller_for(store)
    audits = store.db.execute("SELECT count(*) FROM audit_log").fetchone()
    delay, calls = run_poll(poller, [update(999, "/pause", ident=10), update(999, "/status", ident=11),
                                     update(CHAT, "/approve 1", ident=12), update(CHAT, "/auto", ident=13),
                                     update(CHAT, "/pause", ident=14, age=600)])
    assert delay == 0 and calls == [CHAT] and poller.offset == 15
    sent = replies(sender)
    assert len(sent) == 2 and all(text.startswith("Unknown command.") for text in sent)
    assert mode(store) == "MANUAL"
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (pending,)).fetchone() == ("PENDING",)
    assert store.db.execute("SELECT count(*) FROM audit_log").fetchone() == audits
    radar.execution_tick(now + 5)
    assert store.db.execute("SELECT count(*) FROM paper_positions").fetchone() == (0,)


def test_authorized_read_commands_and_pause(store):
    now = utc_ms()
    radar = runtime(store, now)
    position = open_stock(store, radar, "NVDA", now)
    with store.db:
        save_equity(store.db, stock_quote("AMD", now))
    emit(store.db, now, stock_quote("AMD", now), "LONG", "CATALYST", 98)
    create_alert(store.db, now, {**ABOVE, "symbol": "AMD"})
    control(store.db, now, "mode", 0, {"telegram_commands_enabled": True})
    poller, sender = poller_for(store)
    commands = ["/help", "/status", "/open", "/pending", "/scorecard", "/alerts@SentinelBot"]
    run_poll(poller, [update(CHAT, command, ident=i + 1) for i, command in enumerate(commands)])
    help_text, status, open_text, pending, score, alerts = replies(sender)
    assert "/pause" in help_text and "stay on the desk only" in help_text
    assert "Mode: MANUAL" in status and "Open trades: 1" in status and "Loss today" in status
    assert "NVDA LONG 1x" in open_text and "stop" in open_text and "P&amp;L" in open_text
    assert "AMD LONG, score" in pending and "approve on the desk" in pending
    assert "Auto-trade readiness: " in score and "Season: 0 closed" in score
    assert "AMD above 140" in alerts
    run_poll(poller, [update(CHAT, "/pause", ident=20)])
    reply, = replies(sender)
    assert reply == "Desk switched to PAUSED. Open stops and liquidation monitoring remain active."
    assert mode(store) == "PAUSED"
    details, = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='TELEGRAM_COMMAND'").fetchone()
    assert json.loads(details)["source"] == "telegram"
    run_poll(poller, [update(CHAT, "/pause", ident=21)])
    assert replies(sender)[0].startswith("The desk is already paused")
    close_stock(store, radar, position, "NVDA", now + 100, 133)  # Exits still run while paused.


def test_conflict_and_errors_back_off_without_leaking_the_token(store, caplog):
    runtime(store, utc_ms())
    control(store.db, utc_ms(), "mode", 0, {"telegram_commands_enabled": True})
    poller, _ = poller_for(store)
    caplog.set_level(logging.DEBUG)
    assert run_poll(poller, telegram_ops.PollConflict("busy"))[0] == 60
    assert store.db.execute("SELECT status,last_error FROM feed_health WHERE adapter_name='telegram_commands'").fetchone() == (
        "degraded", "conflict: busy")
    assert run_poll(poller, aiohttp.ClientConnectionError("down"))[0] == 15
    assert run_poll(poller, [])[0] == 0
    assert store.db.execute("SELECT status FROM feed_health WHERE adapter_name='telegram_commands'").fetchone() == ("ok",)
    assert TOKEN not in caplog.text and "SECRET" not in json.dumps(
        store.db.execute("SELECT * FROM feed_health").fetchall())


def test_real_fetch_builds_the_long_poll_request(store):
    runtime(store, utc_ms())
    poller, _ = poller_for(store)
    poller.offset = 77
    seen = {}

    class Response:
        status = 409

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class Session:
        def get(self, url, params, allow_redirects, timeout):
            seen.update(url=url, params=params, timeout=timeout.total)
            return Response()

    with pytest.raises(telegram_ops.PollConflict):
        asyncio.run(poller.fetch(Session(), Credentials.from_values(TOKEN, CHAT)))
    assert seen["url"].endswith(f"/bot{TOKEN}/getUpdates") and seen["timeout"] == 35
    assert seen["params"] == {"timeout": "25", "allowed_updates": '["message"]', "offset": "77"}


def test_weekly_review_export(store, monkeypatch):
    now = utc_ms()
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: now + 60_000)
    radar = runtime(store, now)
    position = open_stock(store, radar, "NVDA", now)
    close_stock(store, radar, position, "NVDA", now + 10, 125)
    with store.db:
        update_journal(store.db, now + 20, position, {"tags": ["Chased Entry"], "note": "Entered | after the gap"}, audit)
        for ident in range(1, 13):
            add_idea(store.db, 500 + ident, trigger="MOVER", outcome="TARGET_HIT" if ident % 2 else "STOP_HIT")
    results = http(store.db_path, [("GET", "/api/export/weekly-review?days=7", None),
                                   ("GET", "/api/export/weekly-review?days=0", None),
                                   ("GET", "/api/export/weekly-review?days=abc", None)])
    (status, body, headers), bad, worse = results
    assert status == 200 and headers["Content-Type"] == "text/markdown; charset=utf-8"
    assert 'attachment; filename="sentinel-weekly-review-' in headers["Content-Disposition"]
    for expected in ("# Sentinel Weekly Desk Review", "## 1. Season overview", "Season 1", "Closed trades | 1",
                     "## 2. Execution quality", "By signal type:", "| Mover | 12 | 12 | 50.0% | 50.0% | low sample |",
                     "## 4. Auto-trade readiness", "Chased Entry", "Entered \\| after the gap",
                     "## 6. Risk and system events", "1 of 1 trades have a saved review."):
        assert expected in body, expected
    assert bad[0] == 400 and worse[0] == 400
