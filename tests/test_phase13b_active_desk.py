import asyncio
import math
import sqlite3
from contextlib import closing

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import control
from sentinel.paper import Paper
from sentinel.radar_feeds import save_equity
from sentinel.status import snapshot as paper_snapshot
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app
from test_hitl_radar import quote as stock_quote, runtime
from test_paper import CONFIG, NOW, quote, regime, store, submit  # noqa: F401


def test_migration_preserves_parent_child_keys_and_existing_values(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:8]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (19,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (12,1,'fixture','1','NVDA','yahoo_finance','equity_sim','LONG','EXECUTED',100,98,104,.5,'fixture',19,NULL,0)")
        db.execute("""
            INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
                direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (88,12,'fixture','1','NVDA','yahoo_finance','equity_sim','LONG','OPEN',1,100,98,104,1,0,0)
        """)
        db.execute("INSERT INTO paper_equity_ledger VALUES (91,1,'OPEN',10000,10000,1,0,88,'fixture',NULL)")
        db.execute("INSERT INTO position_close_requests VALUES (51,88,1,'fixture','CLOSE_REQUESTED',NULL)")
        db.execute("""
            INSERT INTO trade_proposals(id,created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
                market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,
                ref_price,stop_loss,take_profit,suggested_risk_pct,rationale,regime_snapshot_id,gap_pct,gap_warning,
                position_id,sec_item_codes)
            VALUES (71,1,2,'EXECUTED','MANUAL','equity','NVDA','yahoo_finance','equity_sim','LONG','CATALYST',
                88,75,50,77,100,98,104,1,'fixture',19,0,0,88,'5.02')
        """)
        db.execute("""
            INSERT INTO proposal_outcomes(proposal_id,symbol,market_type,direction,trigger_type,
                composite_score,ref_price,stop_loss,take_profit,created_ts_ms)
            VALUES (71,'NVDA','equity_sim','LONG','CATALYST',77,100,98,104,1)
        """)
        names = ("paper_positions","paper_equity_ledger","trade_proposals","proposal_outcomes","position_close_requests")
        original = {table: db.execute(f"SELECT * FROM {table}").fetchone() for table in names}
        indexes = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='index'")}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        for table, row in original.items():
            assert db.execute(f"SELECT * FROM {table}").fetchone()[:len(row)] == row
        assert indexes <= {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='index'")}
        assert db.execute("SELECT close_pct FROM position_close_requests").fetchone() == (100,)
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("INSERT INTO position_partials VALUES (1,99,1,50,1,1,0,0,0,0)")


def manual_order(symbol="BTCUSDT", market="perp", **changes):
    return {"symbol":symbol,"market_type":market,"direction":"LONG","stop_loss":95,"take_profit":130,
            "sizing_mode":"RISK_PCT","risk_pct":.5,"leverage":5 if market=="perp" else 1,
            "margin_mode":"ISOLATED" if market=="perp" else "CROSS","trailing_stop_pct":1,**changes}


def action_headers(server):
    return {"Origin": str(server.make_url("/").origin()), "X-Sentinel-Action": "1"}


def save_book(store, now, bid=99.98, ask=100):
    sample = quote("BTCUSDT", now, bid=bid, ask=ask)
    store.quote("crypto_perp", now, sample)
    return sample


def test_discretionary_post_fills_isolated_perp_and_dynamic_equity(store, monkeypatch):
    clock = [NOW]
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: clock[0])
    radar = runtime(store, NOW)
    save_book(store, NOW)
    requests = []

    async def fetch_equity(session, urls, symbol):
        requests.append(symbol)
        return stock_quote(symbol, clock[0], price=100)

    monkeypatch.setattr("sentinel.web.fetch_equity", fetch_equity)

    async def run():
        app = create_app(store.db_path, paper_config=CONFIG["paper"], integration_config=CONFIG)
        async with TestServer(app) as server, aiohttp.ClientSession() as client:
            path = server.make_url("/api/orders/manual")
            headers = action_headers(server)
            async with client.post(path,json=manual_order(),headers={"X-Sentinel-Action":"1"}) as response:
                assert response.status == 403
            async with client.get(server.make_url("/api/quote?symbol=NVDA&market_type=equity_sim"),
                                  headers={"Origin":"https://unrelated.invalid"}) as response:
                assert response.status == 403
            async with client.get(server.make_url("/api/quote?symbol=NVDA&market_type=equity_sim")) as response:
                assert response.status == 200
                assert (await response.json())["market_state"] == "REGULAR"
            assert store.db.execute("SELECT count(*) FROM equity_quotes WHERE symbol='NVDA'").fetchone() == (0,)
            async with client.post(path,json=manual_order(),headers=headers) as response:
                order = await response.json()
                assert response.status == 201, order
                assert (order["execution_origin"],order["trigger_type"],order["status"]) == ("DISCRETIONARY","MANUAL","APPROVED")
            clock[0] += 500
            radar.execution_tick(clock[0])
            async with client.post(path,json=manual_order(),headers=headers) as response:
                assert response.status == 409 and "already exists" in (await response.json())["error"]
            equity_order = manual_order("NVDA","equity_sim",sizing_mode="MARGIN_USD",margin_usd=200)
            equity_order.pop("risk_pct")
            async with client.post(path,json=equity_order,headers=headers) as response:
                assert response.status == 201, await response.text()
            clock[0] += 500
            radar.execution_tick(clock[0])

    asyncio.run(run())
    positions = store.db.execute("SELECT symbol,market_type,leverage,margin_mode,trailing_stop_pct,margin_used_usd FROM paper_positions ORDER BY id").fetchall()
    assert positions[0][:5] == ("BTCUSDT","perp",5,"ISOLATED",1)
    assert positions[1][:5] == ("NVDA","equity_sim",1,"CROSS",1)
    assert positions[1][-1] == pytest.approx(200,abs=1e-6)
    assert store.db.execute("SELECT status FROM trade_proposals ORDER BY id").fetchall() == [("EXECUTED",),("EXECUTED",)]
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='MANUAL_ORDER_SUBMITTED'").fetchone() == (2,)
    assert requests == ["NVDA","NVDA"]


def test_discretionary_guards_and_position_modify_http(store, monkeypatch):
    clock = [NOW]
    monkeypatch.setattr("sentinel.web.utc_ms", lambda: clock[0])
    radar = runtime(store, NOW)
    save_book(store, NOW)

    async def run():
        async with TestServer(create_app(store.db_path,paper_config=CONFIG["paper"])) as server, aiohttp.ClientSession() as client:
            headers=action_headers(server)
            async def call(url, payload, status, expected=None, request_headers=headers):
                async with client.post(server.make_url(url),json=payload,headers=request_headers) as response:
                    assert response.status == status, await response.text()
                    if expected:
                        assert expected.lower() in (await response.json())["error"].lower()

            path="/api/orders/manual"
            control(store.db,NOW,"mode",0,{"execution_mode":"PAUSED"})
            await call(path,manual_order(),409,"paused")
            control(store.db,NOW,"mode",0,{"execution_mode":"MANUAL"})
            with store.db:
                store.db.execute("UPDATE paper_risk_state SET halted_ts_ms=?", (NOW,))
            await call(path,manual_order(),409,"breaker")
            with store.db:
                store.db.execute("UPDATE paper_risk_state SET halted_ts_ms=NULL")
            await call(path,manual_order(stop_loss=60),400,"liquidation")
            await call(path,manual_order(market="spot",direction="SHORT",leverage=1),400,"Long only")
            with store.db:
                save_equity(store.db, {**stock_quote("NVDA", NOW, price=100), "market_state":"CLOSED"})
            await call(path,manual_order("NVDA","equity_sim"),409,"closed")
            await call(path,manual_order(),201)
            radar.execution_tick(NOW + 1)
            ident, = store.db.execute("SELECT id FROM paper_positions").fetchone()
            url=f"/api/positions/{ident}/modify"
            await call(url,{"stop_loss":96},403,request_headers={"X-Sentinel-Action":"1"})
            await call(url,{"move_to_breakeven":True},409,"price must be in profit")
            await call(url,{"stop_loss":70},400,"liquidation")
            await call(url,{"stop_loss":96,"take_profit":140,"trailing_stop_pct":2,"note":"fixture"},200)
            assert store.db.execute("SELECT stop_loss,take_profit,trailing_stop_pct FROM paper_positions").fetchone() == (96,140,2)
            clock[0] += 500
            save_book(store,clock[0],104,104.02)
            await call(url,{"move_to_breakeven":True},200)
            entry,stop=store.db.execute("SELECT entry_price,stop_loss FROM paper_positions").fetchone()
            fee=CONFIG["paper"]["taker_fee_bps"]["perp"]/10000
            slip=CONFIG["paper"]["slippage_bps"]/10000
            assert stop == pytest.approx(entry*(1+2*fee+slip),abs=1e-6)
            assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POSITION_MODIFIED'").fetchone() == (2,)

    asyncio.run(run())


@pytest.mark.parametrize("side",["LONG","SHORT"])
def test_trailing_stop_ratchets_and_has_own_exit_reason(store, regime, side):
    paper=Paper(store,CONFIG["paper"],NOW)
    assert submit(paper,regime,side=side,target=140 if side=="LONG" else 60)=="EXECUTED"
    save_book(store,NOW)
    ident,=store.db.execute("SELECT id FROM paper_positions").fetchone()
    control(store.db,NOW,"modify",ident,{"trailing_stop_pct":2},paper_config=CONFIG["paper"])
    best, pullback, cross = (110,109,106) if side=="LONG" else (90,91,94)
    def tick(price, offset):
        return paper.on_quote(quote("BTCUSDT",NOW+offset,bid=price,ask=price))
    assert tick(best,100) is None
    desired=best*(.98 if side=="LONG" else 1.02)
    assert store.db.execute("SELECT stop_loss,peak_favorable_price FROM paper_positions").fetchone()==pytest.approx((desired,best))
    assert tick(pullback,200) is None
    assert store.db.execute("SELECT stop_loss FROM paper_positions").fetchone()[0]==pytest.approx(desired)
    assert tick(cross,300)=="TRAILING_STOP"
    assert store.db.execute("SELECT exit_reason FROM paper_positions").fetchone()==("TRAILING_STOP",)


def test_partial_then_full_close_reconciles_balance_equity_and_margin(store):
    radar = runtime(store, NOW)
    paper = radar.paper
    from sentinel.desk import OrderQuote, submit_manual

    sample=save_book(store,NOW)
    order=manual_order(trailing_stop_pct=None)
    submit_manual(store.db,NOW,order,OrderQuote(sample),CONFIG["paper"])
    radar.execution_tick(NOW+1)
    with store.db:
        store.db.execute("UPDATE paper_positions SET funding_usd=2.3,unrealized_pnl_usd=unrealized_pnl_usd+2.3")
    ident,initial_qty,entry,entry_fees,margin,initial_unrealized=store.db.execute("""
        SELECT id,qty,entry_price,fees_usd,margin_used_usd,unrealized_pnl_usd FROM paper_positions
    """).fetchone()
    assert paper.account().balance==paper.starting
    assert paper.account().equity==pytest.approx(paper.starting+initial_unrealized,abs=1e-6)
    for pct,bid,now in ((50,104,NOW+100),(100,105,NOW+200)):
        control(store.db,now,"close",ident,{"close_pct":pct})
        with pytest.raises(ValueError,match="already queued"):
            control(store.db,now,"close",ident,{"close_pct":pct})
        radar.runtime.quotes["BTCUSDT","perp"]=quote("BTCUSDT",now+1,bid=bid,ask=bid+.02)
        radar.execution_tick(now+1)
        exit_fill=bid*(1-paper.slip)
        expected_leg=math.fsum(((exit_fill-entry)*initial_qty/2,1.15,-entry_fees/2,
                               -exit_fill*initial_qty/2*paper.fee("perp")))
        status,qty,available,partial,net=store.db.execute("""
            SELECT status,qty,margin_used_usd,realized_partial_pnl_usd,net_pnl_usd FROM paper_positions
        """).fetchone()
        balance,equity=store.db.execute("SELECT balance_usd,equity_usd FROM paper_equity_ledger ORDER BY id DESC LIMIT 1").fetchone()
        if pct==50:
            assert status=="OPEN"
            assert (qty,available,partial)==pytest.approx((initial_qty/2,margin/2,expected_leg),abs=1e-6)
            assert store.db.execute("SELECT qty_closed,funding_realized_usd,net_pnl_usd FROM position_partials").fetchone()==pytest.approx(
                (initial_qty/2,1.15,expected_leg),abs=1e-6)
            assert (balance,equity)==pytest.approx((paper.starting+expected_leg,paper.starting+2*expected_leg),abs=1e-6)
        else:
            assert status=="CLOSED" and net==pytest.approx(partial+expected_leg,abs=1e-6)
            assert (balance,equity)==pytest.approx((paper.starting+net,paper.starting+net),abs=1e-6)
        state=paper.account()
        assert (state.balance,state.equity)==pytest.approx((balance,equity),abs=1e-6)
        assert paper_snapshot(store.db)["account"]["equity_usd"]==pytest.approx(equity,abs=1e-6)
    assert store.db.execute("SELECT event_type FROM paper_equity_ledger ORDER BY id").fetchall()==[
        ("INIT",),("OPEN",),("PARTIAL_CLOSE",),("CLOSE",),
    ]
    assert store.db.execute("SELECT close_pct,result FROM position_close_requests ORDER BY id").fetchall()==[
        (50,"PARTIAL_CLOSE"),(100,"SIGNAL_EXIT"),
    ]
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POSITION_PARTIAL_CLOSED'").fetchone()==(1,)
