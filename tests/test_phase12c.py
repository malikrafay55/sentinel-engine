import asyncio
import json
from dataclasses import replace
from datetime import datetime

import aiohttp
from aiohttp.test_utils import TestServer
import pytest

from sentinel.crypto import Mark
from sentinel.desk import control, proposal
from sentinel.models import utc_ms
from sentinel.paper import MAINTENANCE_MARGIN_RATE, STOP_LIQUIDATION_ERROR, Paper, transaction
from sentinel.radar import emit, stop_width, technical_points
from sentinel.radar_feeds import NY, equity_quote, save_equity
from sentinel.web import create_app, dashboard_snapshot

from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, quote, reconciliation, store  # noqa: F401
from test_phase12b import mover


@pytest.mark.parametrize("side,healthy,exhausted", [("LONG",.70,.99),("SHORT",.30,.01)])
def test_mover_scoring_penalizes_exhaustion(side, healthy, exhausted):
    change = 12 if side == "LONG" else -12
    strong = technical_points(mover("LINKUSDT",0,move=change,location=healthy), side, 1.8)
    weak = technical_points(mover("LINKUSDT",0,move=change,location=exhausted), side, 1.8)
    assert (strong["range_quality"],weak["range_quality"]) == (24,8)
    assert strong["momentum"] == 26 and strong["volume"] == pytest.approx(21.6)
    assert technical_points(mover("LINKUSDT",0,move=change), side, .9)["volume"] == 6


@pytest.mark.parametrize("extended_volume,expected_volume,points", [(50,50,7),(None,None,12)])
def test_premarket_volume_or_neutral_score(extended_volume, expected_volume, points):
    def at(day, hour, minute):
        return int(datetime(2026, 11, day,hour,minute,tzinfo=NY).timestamp())
    prior, pre, quote_seconds = at(24,15,55), at(25,8,0), at(25,8,5)
    meta = {"symbol":"AMD", "regularMarketTime":prior, "regularMarketPrice":100,
            "currentTradingPeriod":{"regular":{"start":at(25,9,30),"end":at(25,16,0)},
                                    "pre":{"start":at(25,4,0),"end":at(25,9,30)}}}
    payload = {"chart":{"result":[{"meta":meta,"timestamp":[prior,pre],
                 "indicators":{"quote":[{"open":[100,104],"close":[100,105],"volume":[100,extended_volume]}]}}]}}
    item = equity_quote(payload,"AMD",quote_seconds*1000)
    assert item["market_state"] == "PRE" and item["volume"] == expected_volume
    assert technical_points(item,"LONG")["volume"] == points


def test_real_atr_and_noncore_range_define_brackets(store):
    hour = 3_600_000
    now = 500_000*hour
    runtime(store, now)
    with store.db:
        store.db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", [
            ("BTCUSDT","binance","perp","1h",start,start+hour-1,100,101,99,100,1,1)
            for start in range(now-15*hour,now,hour)
        ])
    assert stop_width(store.db,mover("BTCUSDT",now),now) == (.03,"atr_1h")
    width, origin = stop_width(store.db,mover("DOGEUSDT",now),now,.12)
    assert width == pytest.approx(.042) and origin == "mover_24h_range"
    ident = emit(store.db,now,mover("DOGEUSDT",now),"LONG","MOVER",range_pct=.12)[0]
    p = proposal(store.db,ident)
    assert p["stop_loss"] == pytest.approx(95.8) and p["take_profit"] == pytest.approx(108.4)
    detail = json.loads(store.db.execute("SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_CREATED'").fetchone()[0])
    assert set(detail["components"]) == {"momentum","alignment","volume","range_quality","macro","catalyst"}



def test_equity_brackets_use_sampled_session_true_range(store):
    now = int(datetime(2026, 11, 25, 14, 30, tzinfo=NY).timestamp() * 1000)
    item = stock_quote("AMD", now, price=103)
    with store.db:
        save_equity(store.db, stock_quote("AMD", now - 60_000, price=102))
        save_equity(store.db, item)
    width, origin = stop_width(store.db, item, now)
    assert width == pytest.approx(1.5 * 3 / 103) and origin == "equity_quote_range"


def test_opposite_pending_idea_is_superseded_and_logged(store):
    now = utc_ms()
    runtime(store,now)
    first = emit(store.db,now,mover("DOGEUSDT",now),"LONG","MOVER")[0]
    second = emit(store.db,now+1,mover("DOGEUSDT",now,move=-8),"SHORT","MOVER")[0]
    assert proposal(store.db,first)["decision_note"] == "Superseded by newer opposite-direction setup"
    assert proposal(store.db,first)["status"] == "EXPIRED" and proposal(store.db,second)["status"] == "PENDING"
    assert store.db.execute("SELECT entity_id FROM audit_log WHERE event_type='PROPOSAL_EXPIRED'").fetchall() == [(first,)]


def test_earlier_approval_executes_after_newer_same_symbol_position_closes(store):
    now = utc_ms()
    radar = runtime(store,now)
    symbol = "DOGEUSDT"
    old = emit(store.db,now,mover(symbol,now),"LONG","MOVER")[0]
    control(store.db,now+1,"approve",old,{})
    new = emit(store.db,now+2,mover(symbol,now,move=-8),"SHORT","MOVER")[0]
    control(store.db,now+3,"approve",new,{})
    radar.runtime.quotes[symbol,"perp"] = replace(quote(symbol,now+4),source_ts_ms=now+4)
    with transaction(store.db):
        radar.execute(proposal(store.db,new),now+5)
    assert proposal(store.db,new)["status"] == "EXECUTED"
    assert radar.paper.on_quote(quote(symbol,now+6),manual=True) == "SIGNAL_EXIT"
    radar.runtime.quotes[symbol,"perp"] = replace(quote(symbol,now+8),source_ts_ms=now+8)
    radar.execution_tick(now+9)
    assert proposal(store.db,old)["status"] == "EXECUTED"
    assert len(set(r[0] for r in store.db.execute("SELECT trigger_close_ts_ms FROM signals"))) == 2


@pytest.mark.parametrize("provider_fails", [False,True])
def test_noncore_entry_prefers_real_order_book_and_falls_back_only_after_failure(store,monkeypatch,provider_fails):
    now = utc_ms()
    radar = runtime(store,now)
    radar.config["crypto"] = {"symbols":["BTCUSDT","ETHUSDT","SOLUSDT"]}
    symbol = "DOGEUSDT"
    item = mover(symbol,now)
    with store.db:
        store.db.execute("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)",tuple(item.values()))
    ident = emit(store.db,now,item,"LONG","MOVER")[0]
    control(store.db,now+1,"approve",ident,{})
    radar.execution_tick(now+2)
    assert proposal(store.db,ident)["status"] == "APPROVED"
    calls=[]
    async def read(session,url,**kwargs):
        calls.append((url,kwargs["params"]["symbol"]))
        if provider_fails:
            raise OSError("test response unavailable")
        data = {"symbol":symbol,"time":now+2}
        if url.endswith("premiumIndex"):
            data.update(markPrice="100.2",lastFundingRate="0.001")
        else:
            data.update(bidPrice="99.9",askPrice="100",bidQty="2",askQty="3")
        return json.dumps(data),now+3
    monkeypatch.setattr("sentinel.radar_feeds.read_body",read)
    failures = asyncio.run(radar.prepare_entry_quotes(now+2))
    assert len(calls)==2
    radar.execution_tick(now+4,failed_entry_quotes=failures)
    assert proposal(store.db,ident)["status"] == "EXECUTED"
    qty, = store.db.execute("SELECT qty FROM paper_positions").fetchone()
    detail = json.loads(store.db.execute("SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_EXECUTED'").fetchone()[0])
    if provider_fails:
        assert qty > 3 and detail["quote_source"] == "mover_rest_24hr" and detail["is_delayed"] == 1
    else:
        assert qty == 3 and detail["quote_source"] == "live_bbo" and detail["is_delayed"] == 0
        assert store.db.execute("SELECT mark_price,funding_rate,bid_size,ask_size FROM crypto_quotes").fetchone() == (100.2,.001,2,3)


def open_leveraged(store,now):
    radar=runtime(store,now)
    symbol="DOGEUSDT"
    ident=emit(store.db,now,mover(symbol,now),"LONG","MOVER")[0]
    control(store.db,now,"approve",ident,{"leverage":5,"margin_mode":"ISOLATED"})
    radar.runtime.quotes[symbol,"perp"]=quote(symbol,now+1)
    radar.execution_tick(now+2)
    liq,=store.db.execute("SELECT liquidation_price FROM paper_positions").fetchone()
    return radar,symbol,liq


@pytest.mark.parametrize("cached", [True,False])
def test_mark_can_trigger_liquidation_and_a_pending_breach_survives_restart(store,cached):
    now=utc_ms()
    radar,symbol,liq=open_leveraged(store,now)
    event=now+300 if cached else now+5000
    if cached:
        radar.paper.on_quote(quote(symbol,event-1,bid=98.1,ask=98.2))
    result=radar.paper.on_mark(symbol,Mark(.001,liq-.5,event),event)
    if not cached:
        assert result is None
        restarted=Paper(store,CONFIG["paper"],event+1)
        result=restarted.on_quote(quote(symbol,event+2,bid=82,ask=82.01))
    assert result == "LIQUIDATION"
    assert store.db.execute("SELECT exit_reason FROM paper_positions").fetchone() == ("LIQUIDATION",)
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='LIQUIDATION_TRIGGERED'").fetchone() == (1,)


def test_healthy_mark_cannot_liquidate_a_book_wick_and_margin_ratio_uses_mark(store):
    now=utc_ms()
    radar,symbol,liq=open_leveraged(store,now)
    current=replace(quote(symbol,now+3),mark_price=105)
    store.quote("test",now+3,current)
    account=dashboard_snapshot(store.db,now+3)["account"]
    qty,=store.db.execute("SELECT qty FROM paper_positions").fetchone()
    assert account["maintenance_margin_usd"] == pytest.approx(qty*105*MAINTENANCE_MARGIN_RATE)
    assert account["margin_ratio_pct"] == pytest.approx(100*account["maintenance_margin_usd"]/account["equity_usd"])
    wick=replace(quote(symbol,now+4,bid=liq-1,ask=liq-.9),mark_price=100)
    assert radar.paper.on_quote(wick) == "STOP_LOSS"
    reconciliation(radar.paper)


def test_http_approval_rejects_unsafe_stop_and_accepts_margin_sizing(store):
    async def scenario():
        now=utc_ms()
        radar=runtime(store,now)
        symbol="DOGEUSDT"
        ident=emit(store.db,now,mover(symbol,now),"LONG","MOVER")[0]
        opts={"leverage":5,"margin_mode":"ISOLATED"}
        async with TestServer(create_app(store.db_path,paper_config=CONFIG["paper"])) as server, aiohttp.ClientSession() as client:
            url=server.make_url(f"/api/proposals/{ident}/approve")
            headers={"X-Sentinel-Action":"1"}
            for invalid,message in [
                ({**opts,"leverage":100,"stop_loss":98},STOP_LIQUIDATION_ERROR),
                ({**opts,"margin_usd":500,"risk_pct":1},"Choose Risk % or Margin $, not both"),
                ({**opts,"margin_usd":9},"margin_usd out of bounds"),
                ({**opts,"margin_usd":10001},"margin_usd out of bounds"),
            ]:
                async with client.post(url,headers=headers,json=invalid) as response:
                    assert response.status == 400 and (await response.json())["error"] == message
            async with client.post(url,headers=headers,json={**opts,"margin_usd":500}) as response:
                assert response.status == 200
        at=utc_ms()
        radar.runtime.quotes[symbol,"perp"]=quote(symbol,at)
        radar.execution_tick(at+1)
        margin,qty,price=store.db.execute("SELECT margin_used_usd,qty,entry_price FROM paper_positions").fetchone()
        assert margin == pytest.approx(500) and qty*price == pytest.approx(2500)
        details=json.loads(store.db.execute("SELECT details_json FROM audit_log WHERE event_type='PROPOSAL_EXECUTED'").fetchone()[0])
        assert (details["sizing_mode"],details["requested_margin_usd"]) == ("MARGIN_USD",500)
    asyncio.run(scenario())
