import asyncio
import json
from contextlib import closing
from datetime import datetime

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from sentinel.calendar import calendar_status
from sentinel.desk import control
from sentinel.integrations import edit_integration, llm_endpoint, secrets_path
from sentinel.llm_triage import CatalystTriage, parse_verdict
from sentinel.models import NewsItem
from sentinel.radar import emit
from sentinel.sec import filing_entry, filing_index_items, parse_8k_items
from sentinel.signal_rules import indicator_change
from sentinel.storage import DAY_MS, MIGRATIONS, open_db
from sentinel.web import create_app
from test_hitl_radar import quote, runtime
from test_paper import store  # noqa: F401

VERDICT = {
    "is_primary_breaking": True, "is_negated_or_rumor": False, "directional_bias": "SHORT",
    "materiality_score": 74, "priced_in_risk": "MEDIUM", "thesis": "The announcement changes near-term expectations.",
}


def timestamp(text):
    return int(datetime.fromisoformat(text + "+00:00").timestamp() * 1000)


NOW = timestamp("2026-12-02T20:00:00")
INDEX = "https://www.sec.gov/Archives/edgar/data/123456/000000000026000001/0000000000-26-000001-index.htm"


def test_migration_preserves_v7_integrations_proposal_ids_and_foreign_keys(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:7]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO integrations VALUES (42,'webhook','Existing hook',0,'{}','secret-ref','ok',4,'fixture',1,2)")
        db.execute("INSERT INTO regime_snapshots VALUES (19,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("""
            INSERT INTO trade_proposals(id,created_ts_ms,expires_ts_ms,status,asset_class,symbol,venue,
                market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,
                ref_price,stop_loss,take_profit,suggested_risk_pct,rationale,regime_snapshot_id,gap_pct,gap_warning)
            VALUES (71,1,2,'PENDING','equity','AAPL','yahoo_finance','equity_sim','LONG','CATALYST',
                88,75,50,77,100,98,104,1,'fixture',19,0,0)
        """)
        db.execute("""
            INSERT INTO proposal_outcomes(proposal_id,symbol,market_type,direction,trigger_type,
                composite_score,ref_price,stop_loss,take_profit,created_ts_ms)
            VALUES (71,'AAPL','equity_sim','LONG','CATALYST',77,100,98,104,1)
        """)
        integration = db.execute("SELECT * FROM integrations").fetchone()
        proposal = db.execute("SELECT * FROM trade_proposals").fetchone()
        outcome = db.execute("SELECT * FROM proposal_outcomes").fetchone()
    with closing(open_db(path)) as db:
        assert db.execute("SELECT * FROM integrations WHERE id=42").fetchone() == integration
        assert db.execute("SELECT * FROM trade_proposals WHERE id=71").fetchone() == (*proposal, 0, None, None, None)
        assert db.execute("SELECT * FROM proposal_outcomes WHERE proposal_id=71").fetchone() == outcome
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("SELECT enabled,secret_key FROM integrations WHERE kind='llm_provider'").fetchone() == (
            0, "llm_api_key",
        )


def fixture_radar(store, monkeypatch):
    monkeypatch.setattr("sentinel.radar.utc_ms", lambda: NOW)
    radar = runtime(store, NOW)

    async def equity(symbol, *, dynamic):
        return quote(symbol, NOW)

    monkeypatch.setattr(radar, "equity", equity)
    return radar


def article(store, index, title, summary="", url="https://example.com/news"):
    item = NewsItem(f"{index:064d}", "Fixture", title, url, NOW, NOW, "[]", summary)
    store.poll("news", NOW, [item], [], True)
    return item


def test_structured_sec_items_order_priority_and_standalone_exhibit(store, monkeypatch):
    items = parse_8k_items("Item 5.02; item 2.02; Item 4.02; Item 1.03; Item 1.05; Item 5.02; Item 9.01")
    assert [(row["code"],row["bias"],row["score"]) for row in items] == [
        ("5.02",None,86), ("2.02",None,88), ("4.02","SHORT",95),
        ("1.03","SHORT",96), ("1.05","SHORT",86), ("9.01",None,0),
    ]
    radar = fixture_radar(store, monkeypatch)
    for index, (symbol, summary) in enumerate([
        ("NVDA", "Item 5.02; Item 4.02; Item 9.01"), ("AAPL", "Item 9.01; earnings beat"),
    ]):
        title = "8-K - $" + symbol + " (0000123456)"
        entry = {"title": title, "summary": summary, "link": INDEX}
        assert filing_entry(entry).cik == 123456
        asyncio.run(radar.headline(article(store,index,title,summary,INDEX), entry, True))
    symbol, direction, score, codes, rationale = store.db.execute("""
        SELECT symbol,direction,catalyst_score,sec_item_codes,rationale FROM trade_proposals
    """).fetchone()
    assert (symbol,direction,score,codes) == ("NVDA","SHORT",95,"5.02,4.02,9.01")
    assert rationale.startswith("SEC 8-K Item 4.02 (Accounting Restatement)")


def test_sec_index_fallback_reads_only_matching_official_index(monkeypatch):
    calls = []

    async def fetch(session, url, **kwargs):
        calls.append((str(url), kwargs["allow_redirects"]))
        return b"<div>Item 5.02: Executive Change</div>", NOW

    monkeypatch.setattr("sentinel.sec.read_body", fetch)
    assert not asyncio.run(filing_index_items(None, INDEX, 12345, {}))
    assert not asyncio.run(filing_index_items(None, INDEX.replace("www.sec.gov", "example.com"), 123456, {}))
    assert [row["code"] for row in asyncio.run(filing_index_items(None, INDEX, 123456, {}))] == ["5.02"]
    assert calls == [(INDEX, False)]


def enable_local(store, cap=20, base_url="http://127.0.0.1:9000/v1", secret=None):
    ident, = store.db.execute("SELECT id FROM integrations WHERE kind='llm_provider'").fetchone()
    return edit_integration(store.db, secrets_path(store.db_path), "update", ident, {
        "enabled": True, "config": {"base_url": base_url, "model": "fixture", "allow_local_gateway": True,
                                    "max_calls_per_hour": cap}, "secret": secret,
    })["id"]


@pytest.mark.parametrize(("flags", "suppressed"), [
    ({"is_primary_breaking": False}, True), ({"is_negated_or_rumor": True}, True),
    ({"materiality_score": 44}, True), ({}, False),
])
def test_ai_screening_suppression_and_blending(store, monkeypatch, flags, suppressed):
    radar = fixture_radar(store, monkeypatch)
    enable_local(store)
    calls = []

    async def provider(config, credentials, messages, **kwargs):
        calls.append(messages)
        return json.dumps({**VERDICT, **flags})

    monkeypatch.setattr("sentinel.llm_triage.completion", provider)
    for index, title in enumerate(("NVDA today", "Unknown issuer beats estimates", "Nvidia earnings beat")):
        asyncio.run(radar.headline(article(store,index,title), {}, False))
    assert len(calls) == 1 and "NVDA" in calls[0][-1]["content"]
    changes = store.db.execute("SELECT direction,catalyst_score,ai_verdict_json FROM trade_proposals").fetchall()
    filtered = store.db.execute("SELECT details_json FROM audit_log WHERE event_type='CATALYST_FILTERED_BY_AI'").fetchall()
    if suppressed:
        assert not changes and json.loads(filtered[0][0])["thesis"] == VERDICT["thesis"]
    else:
        assert not filtered and changes[0][:2] == ("SHORT", 86.0)
        assert json.loads(changes[0][2]) == VERDICT


def test_ai_cache_hourly_cap_and_expiry(store, monkeypatch):
    enable_local(store, cap=1)
    current = [NOW]
    monkeypatch.setattr("sentinel.llm_triage.utc_ms", lambda: current[0])
    calls = []

    async def provider(config, credentials, messages, **kwargs):
        calls.append(messages)
        return json.dumps(VERDICT)

    monkeypatch.setattr("sentinel.llm_triage.completion", provider)

    async def scenario():
        triage = CatalystTriage(store.db, secrets_path(store.db_path))
        assert await triage.classify("a", "NVDA", "breaking headline") == VERDICT
        assert await triage.classify("a", "NVDA", "breaking headline") == VERDICT
        assert await triage.classify("b", "NVDA", "new headline") is None
        restarted = CatalystTriage(store.db, secrets_path(store.db_path))
        assert await restarted.classify("b", "NVDA", "new headline") is None
        current[0] += 3_600_000
        assert await restarted.classify("b", "NVDA", "new headline") == VERDICT

    asyncio.run(scenario())
    assert len(calls) == 2
    assert store.prune(NOW + 31 * DAY_MS)["llm_triage_cache"] == 2


@pytest.mark.parametrize("failure", ["timeout", "500", "invalid"])
def test_provider_failures_use_deterministic_path(store, monkeypatch, failure):
    radar = fixture_radar(store, monkeypatch)

    async def provider(request):
        assert (await request.json())["max_tokens"] == 220
        if failure == "500":
            return web.json_response({"error": "local test"}, status=500)
        return web.json_response({"choices": [{"message": {"content": "invalid"}}]})

    async def scenario():
        if failure == "timeout":
            async def times_out(*args, **kwargs):
                raise TimeoutError
            monkeypatch.setattr("sentinel.llm_triage.completion", times_out)
        app = web.Application()
        app.router.add_post("/v1/chat/completions", provider)
        async with TestServer(app) as server:
            enable_local(store, base_url=str(server.make_url("/v1")))
            await radar.headline(article(store,1,"Nvidia earnings beat"), {}, False)

    asyncio.run(scenario())
    assert store.db.execute("SELECT direction,catalyst_score,ai_verdict_json FROM trade_proposals").fetchone() == (
        "LONG", 98, None,
    )


@pytest.mark.parametrize("host", ["10.0.0.1","172.16.0.1","192.168.0.1","169.254.169.254","[fc00::1]"])
def test_private_and_metadata_endpoints_are_always_blocked(host):
    for allow_local in (True, False):
        with pytest.raises(ValueError):
            llm_endpoint(f"http://{host}/v1", allow_local)


@pytest.mark.parametrize("host", ["127.0.0.1","localhost","[::1]"])
def test_explicit_loopback_only(host):
    with pytest.raises(ValueError):
        llm_endpoint(f"http://{host}/v1", False)
    assert str(llm_endpoint(f"http://{host}/v1", True)).endswith("/v1/chat/completions")


def test_provider_connection_and_snapshot_never_echo_key(store):
    fake_key = "fixture-key-never-echo"
    seen = []

    async def provider(request):
        seen.append((request.headers.get("Authorization"), (await request.json())["max_tokens"]))
        return web.json_response({"choices": [{"message": {"content": fake_key}}]})

    async def scenario():
        app = web.Application()
        app.router.add_post("/v1/chat/completions", provider)
        async with TestServer(app) as endpoint, TestServer(create_app(store.db_path)) as api, aiohttp.ClientSession() as client:
            ident = enable_local(store, base_url=str(endpoint.make_url("/v1")), secret=fake_key)
            path = api.make_url(f"/api/integrations/{ident}/test")
            headers = {"Origin": str(api.make_url("/").origin()), "X-Sentinel-Action": "1"}
            async with client.post(path, json={}, headers=headers) as response:
                assert response.status == 200
                body = await response.text()
                assert json.loads(body)["status"] == "ok" and fake_key not in body
            async with client.get(api.make_url("/api/snapshot")) as response:
                assert fake_key not in await response.text()

    asyncio.run(scenario())
    assert seen == [(f"Bearer {fake_key}", 1)]
    assert store.db.execute("SELECT id FROM audit_log WHERE details_json LIKE ?", (f"%{fake_key}%",)).fetchall() == []
    with pytest.raises(ValueError):
        parse_verdict(json.dumps({**VERDICT, "thesis": fake_key}), fake_key)


@pytest.mark.parametrize(("time", "category"), [
    ("2026-12-04T13:30:00","NFP"), ("2026-12-09T19:00:00","FOMC"),
    ("2026-12-10T13:30:00","CPI"), ("2027-03-05T13:30:00","NFP"),
    ("2027-03-10T13:30:00","CPI"), ("2027-03-17T18:00:00","FOMC"),
    ("2027-04-02T12:30:00","NFP"), ("2027-04-13T12:30:00","CPI"),
    ("2027-11-05T12:30:00","NFP"), ("2027-11-10T13:30:00","CPI"),
    ("2027-11-17T19:00:00","FOMC"), ("2027-09-09T16:00:00","EIA"),
])
def test_calendar_release_utc_across_dst(time, category):
    stamp = timestamp(time)
    calendar = calendar_status(stamp - 30 * 60_000)
    assert calendar["active_event"]["ts_ms"] == stamp
    assert calendar["active_event"]["category"] == category
    assert len(calendar["upcoming"]) == 5


def test_event_guard_blocks_new_and_queued_auto_and_allows_manual_review(store):
    release = timestamp("2026-12-09T19:00:00")
    first = release - 31 * 60_000
    inside = release - 30 * 60_000
    radar = runtime(store, first)
    control(store.db, first, "mode", 0, {"execution_mode": "AUTO", "auto_min_score": 50})
    before = emit(store.db, first, quote("NVDA", first), "LONG", "CATALYST", 98)
    during = emit(store.db, inside, quote("AAPL", inside), "LONG", "CATALYST", 98)
    assert before[1] == "APPROVED" and during[1] == "PENDING"
    radar.execution_tick(inside)
    decisions = store.db.execute("SELECT status,execution_origin,event_risk_warning FROM trade_proposals ORDER BY id").fetchall()
    assert decisions == [("PENDING", None, 1), ("PENDING", None, 1)]
    assert "FOMC Rate Decision" in store.db.execute("SELECT rationale FROM trade_proposals WHERE id=?", (during[0],)).fetchone()[0]
    assert store.db.execute("SELECT count(*) FROM paper_positions").fetchone() == (0,)
    indicator_change(store.db, "update", "macro_event_guard", {"params": {"block_auto": False}})
    assert emit(store.db, inside, quote("AMD", inside), "LONG", "CATALYST", 98)[1] == "APPROVED"
    shifted = calendar_status(timestamp("2027-04-01T15:00:00"), holidays=["2027-03-31"])["active_event"]
    assert shifted["category"] == "EIA"
