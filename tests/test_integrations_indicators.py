import asyncio
import json
import socket
import stat
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.integrations import (PublicResolver, active_symbols, edit_integration, public_feed,
                                   secrets_path, seed_defaults)
from sentinel.models import utc_ms
from sentinel.radar import emit
from sentinel.signal_rules import indicator_change, seed_indicators
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app

from test_hitl_radar import runtime
from test_paper import CONFIG, store  # noqa: F401
from test_phase12b import mover


def test_v5_rows_preserved(tmp_path):
    migrations = tmp_path / "v5"
    migrations.mkdir()
    for sql in sorted(MIGRATIONS.glob("*.sql"))[:5]:
        (migrations / sql.name).write_bytes(sql.read_bytes())
    path = tmp_path / "migration.db"
    now = utc_ms()
    with closing(open_db(path, migrations)) as db, db:
        db.execute("INSERT INTO radar_scans VALUES (55,?,NULL,1,1,'{}')", (now,))
        db.execute("INSERT INTO audit_log VALUES(87,?,'USER','TEST','fixture',NULL,'fixture','{}')", (now,))
        tables = ("audit_log", "radar_scans", "runtime_settings", "trade_proposals", "paper_positions")
        before = {table: db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall() for table in tables}
    with closing(open_db(path)) as db:
        assert db.execute("SELECT MAX(version) FROM schema_migrations").fetchone() == (21,)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        added = {"daily_loss_limit_pct", "weekly_loss_limit_pct", "max_same_direction_crypto", "telegram_commands_enabled",
                 "regime_risk_scaling_enabled", "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades", "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}
        for table, expected in before.items():
            rows = db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
            if table == "runtime_settings":
                rows = [row for row in rows if row[0] not in added]
            assert rows == expected


@pytest.mark.parametrize("kind", ["rss_feed", "webhook"])
@pytest.mark.parametrize("url", ["http://127.0.0.1", "http://169.254.169.254", "file:///etc/hosts",
                                  "http://172.16.3.4", "http://192.168.10.1", "http://10.0.0.1",
                                  "http://[::1]", "http://[fc00::1337]", "http://metadata.google.internal"])
def test_disallowed_endpoint_never_saved(store, kind, url):
    with pytest.raises(ValueError, match="public HTTP"):
        edit_integration(store.db, secrets_path(store.db_path), "add", None,
                         {"kind": kind, "name": "Fixture", "config": {"url": url}})
    assert store.db.execute("SELECT count(*) FROM integrations WHERE kind<>'llm_provider'").fetchone() == (0,)
    assert not secrets_path(store.db_path).exists()


def test_resolver_rejects_mixed_or_rebound_dns(monkeypatch):
    records = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, 443))
               for ip in ("8.8.8.8", "10.1.2.3")]
    monkeypatch.setattr("sentinel.integrations.socket.getaddrinfo", lambda *args: records)
    with pytest.raises(OSError, match="public HTTP"):
        asyncio.run(PublicResolver().resolve("example.org", 443))


@pytest.mark.parametrize("location", ["http://127.0.0.1/", "http://0177.0.0.1/",
                                     "http://127.1/", "http://0x7f.0.0.1/", "http://168.63.129.16/"])
def test_private_redirect_never_reaches_connector(location):
    class Redirect:
        status = 302
        headers = {"Location": location}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    class Session:
        def get(self, url, **kwargs):
            assert str(url) == "https://example.org/feed"
            assert kwargs["allow_redirects"] is False
            return Redirect()

    with pytest.raises(ValueError, match="public HTTP"):
        asyncio.run(public_feed(Session(), "https://example.org/feed"))


def test_management_crud_secrets_tests_and_csrf(store, monkeypatch):
    now = utc_ms()
    seed_defaults(store.db, CONFIG, now)
    monkeypatch.setattr("sentinel.integrations.socket.getaddrinfo", lambda *args:
                        [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("8.8.8.8",443))])
    used = []
    async def test_adapter(row, credentials, config):
        used.append((row["kind"], credentials))
        return "ok", "Mock connection verified."
    monkeypatch.setattr("sentinel.web.test_connection", test_adapter)
    raw = "999999:secret_bot_token_7890"
    url = "https://example.org/hook?token=private_endpoint_secret"
    contact = "private-owner@example.org"

    async def scenario():
        async with TestServer(create_app(store.db_path,integration_config=CONFIG)) as server, aiohttp.ClientSession() as client:
            headers = {"X-Sentinel-Action":"1","Origin":str(server.make_url("")).rstrip("/")}
            responses = []
            async def post(path, data, required=200):
                async with client.post(server.make_url(path), headers=headers, json=data) as response:
                    reply = await response.json()
                    assert response.status == required, reply
                    responses.append(reply)
                    return reply
            async def read():
                async with client.get(server.make_url("/api/snapshot")) as response:
                    payload = await response.json()
                    responses.append(payload)
                    return payload
            async with client.post(server.make_url("/api/integrations"),json={"kind":"rss_feed","name":"Fixt"}) as response:
                assert response.status == 403
            cases = [
                ("rss_feed","Test Feed",{"url":url}),
                ("webhook","Test Hook",{"url":url}),
                ("equity_watchlist","Test Watch",{"symbol":"PLTR"}),
                ("mover_exclude","Test Mute",{"symbol":"XYZUSDT"}),
            ]
            for kind,name,config in cases:
                row = await post("/api/integrations",{"kind":kind,"name":name,"config":config},201)
                path = "/api/integrations/" + str(row["id"]) + "/"
                assert (await post(path+"update",{"enabled":False}))["enabled"] is False
                await post(path+"update",{"enabled":True,"name":name+" 2"})
                assert (await post(path+"test",{}))["status"] == "ok"
                assert (await post(path+"delete",{}))["deleted"] is True
            snapshot = await read()
            by_kind = {row["kind"]:row for row in snapshot["integrations"]}
            for kind, secret in [("telegram",{"token":raw,"chat_id":"-123456789"}),
                                 ("sec_edgar",{"contact_email":contact})]:
                path = "/api/integrations/" + str(by_kind[kind]["id"]) + "/"
                row = await post(path+"update",{"secret":secret})
                assert row["secret_configured"] and row["secret_preview"].startswith("••••")
                await post(path+"update",{"secret":{},"enabled":False})
                assert (await post(path+"test",{}))["status"] == "ok"
                await post(path+"delete",{},409)
            file = secrets_path(store.db_path)
            assert stat.S_IMODE(file.stat().st_mode) == 0o600
            assert raw in file.read_text() and contact in file.read_text()
            audited = json.dumps(await read()) + json.dumps(responses)
            assert all(value not in audited for value in (raw, url, "private_endpoint_secret", contact, "-123456789"))
            telegram_path = "/api/integrations/" + str(by_kind["telegram"]["id"]) + "/"
            assert not (await post(telegram_path+"update",{"clear_secret":True}))["secret_configured"]
            assert raw not in file.read_text()
    asyncio.run(scenario())
    assert {kind for kind,_ in used} == {"rss_feed","webhook","equity_watchlist","mover_exclude","telegram","sec_edgar"}


def test_enabled_lists_and_weight_changes_are_live(store):
    now = utc_ms()
    radar = runtime(store, now)
    seed_defaults(store.db, CONFIG, now)
    seed_indicators(store.db, now)
    values = [mover("LINKUSDT",now,move=8,location=.70),
              mover("ATOMUSDT",now,move=8,location=.70), mover("BNBUSDT",now,move=8,location=.70)]
    first = emit(store.db,now,values[0],"LONG","MOVER",high_volume=2)
    indicator_change(store.db,"update","volume_surge",{"enabled":False,"weight":79})
    second = emit(store.db,now+1,values[1],"LONG","MOVER",high_volume=2)
    assert first[2] != second[2]
    audit = json.loads(store.db.execute("""
        SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_CREATED' ORDER BY id DESC LIMIT 1
    """).fetchone()[0])
    assert "volume_surge" not in {step["key"] for step in audit["indicator_breakdown"]}
    assert sum(step["points"] for step in audit["indicator_breakdown"]) == pytest.approx(second[2],abs=.01)
    indicator_change(store.db,"reset",None,{})
    assert emit(store.db,now+2,values[2],"LONG","MOVER",high_volume=2)[2] == first[2]
    path = secrets_path(store.db_path)
    item = edit_integration(store.db,path,"add",None,{"name":"Test Stock","kind":"equity_watchlist","config":{"symbol":"PLTR"}})
    assert "PLTR" in radar.watchlist()
    edit_integration(store.db,path,"update",item["id"],{"enabled":False})
    assert "PLTR" not in radar.watchlist()


def test_indicator_http_update_reset_and_origin_guard(store):
    seed_indicators(store.db, utc_ms())
    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            path = server.make_url("/api/indicators/price_velocity/update")
            header = {"X-Sentinel-Action":"1"}
            async with client.post(path,json={"weight":50},headers=header) as response:
                assert response.status == 403
            header["Origin"] = str(server.make_url("")).rstrip("/")
            async with client.post(path,json={"params":{"min_move_pct":101}},headers=header) as response:
                assert response.status == 400
            async with client.post(path,json={"weight":50,"enabled":False,"params":{"min_move_pct":8}},headers=header) as response:
                updated = await response.json()
                assert response.status == 200 and (updated["weight"],updated["enabled"]) == (50,False)
            async with client.post(server.make_url("/api/indicators/reset"),json={},headers=header) as response:
                defaults = {row["key"]:row for row in (await response.json())["indicators"]}
                assert (defaults["price_velocity"]["weight"],defaults["price_velocity"]["enabled"]) == (26,True)
    asyncio.run(scenario())


def test_telegram_rotation_discards_old_queued_messages():
    from sentinel.telegram import Credentials, Telegram

    old = Credentials("100:older", "-111")
    newer = Credentials("200:newer", "-222")
    current = [old]
    sender = Telegram(old, credential_loader=lambda: current[0])
    assert sender.offer("scheduled before rotation") is True
    current[0] = newer
    assert sender.refresh_credentials(force=True) is True
    assert sender.credentials == newer and sender.queue.empty()
    assert sender.offer("scheduled after rotation") is True
    assert sender.queue.get_nowait() == "scheduled after rotation"


def test_old_points_only_render_when_audit_matches_recorded_score():
    from sentinel.signal_rules import recorded_breakdown

    old = {"components":{"momentum":15,"alignment":18,"volume":12,"range_quality":24,"macro":85,"catalyst":0}}
    expected = .75 * 69 + .25 * 85
    points = recorded_breakdown(old, expected)
    assert sum(step["points"] for step in points) == pytest.approx(expected, abs=.01)
    assert recorded_breakdown(old, expected - 4) == []
    assert recorded_breakdown({}, expected) == []
