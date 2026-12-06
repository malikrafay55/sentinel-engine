import asyncio
import sqlite3

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.desk import Conflict
from sentinel.models import utc_ms
from sentinel.performance import freeze_baseline, performance_view, summarize
from sentinel.web import create_app
from test_hitl_radar import runtime
from test_paper import store  # noqa: F401
from test_phase13b_active_desk import action_headers
from test_phase16b_self_learning import HOUR, add_trade


def paper_trade(db, ident, closed, origin, net=10):
    add_trade(db, ident, r=net/100, closed=closed)
    db.execute("UPDATE trade_telemetry SET execution_origin=?,simulated_depth_slippage_bps=4 WHERE position_id=?",
               (origin, ident))
    db.execute("UPDATE paper_positions SET gross_pnl_usd=?,fees_usd=3,funding_usd=1,net_pnl_usd=? WHERE id=?",
               (net+2, net, ident))


def test_costs_and_coverage_by_origin(store):
    now = utc_ms()
    runtime(store, now)
    with store.db:
        for i in range(30):
            paper_trade(store.db, 500+i, now-50+i, "AUTO", -20 if i == 29 else 10)
        paper_trade(store.db, 600, now-1, "MANUAL")
        paper_trade(store.db, 601, now-1, "DISCRETIONARY")
    auto, manual = summarize(store.db, now)["segments"]
    assert (auto["origin"], auto["count"], manual["origin"], manual["count"]) == ("AUTO", 30, "MANUAL", 1)
    assert manual["metrics"] is None
    assert auto["metrics"] == {
        "gross_usd": 330, "fees_usd": 90, "funding_usd": 30, "net_usd": 270,
        "closed_trade_drawdown_usd": 20, "avg_depth_slippage_bps": 4,
        "depth_slippage_count": 30, "avg_net_r": pytest.approx(.09), "measured_r_count": 30,
    }


def test_freeze_is_immutable_and_prospective_is_entry_based(store):
    now = utc_ms()
    runtime(store, now)
    with pytest.raises(Conflict):
        freeze_baseline(store.db, now, {})
    with store.db:
        paper_trade(store.db, 500, now-1, "AUTO")
    frozen = freeze_baseline(store.db, now, {})["baseline"]
    with store.db:
        paper_trade(store.db, 501, now+1, "AUTO")
        paper_trade(store.db, 502, now+HOUR+1, "MANUAL")
    view = performance_view(store.db, now+HOUR+2)
    assert view["baseline"] == frozen
    assert [(s["origin"], s["count"]) for s in view["prospective"]["segments"]] == [("MANUAL", 1)]
    with pytest.raises(Conflict):
        freeze_baseline(store.db, now+1, {})
    with pytest.raises(sqlite3.IntegrityError):
        store.db.execute("DELETE FROM paper_performance_baseline")


def test_performance_endpoint_and_same_origin_freeze(store):
    now = utc_ms()
    runtime(store, now)
    with store.db:
        paper_trade(store.db, 500, now-1, "AUTO")

    async def exercise():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as client:
            report = server.make_url("/api/journal/performance")
            freeze = server.make_url("/api/journal/performance/freeze")
            async with client.get(report) as response:
                assert response.status == 200 and (await response.json())["observed"]["segments"][0]["count"] == 1
            async with client.post(freeze, json={}) as response:
                assert response.status == 403
            async with client.post(freeze, json={}, headers=action_headers(server)) as response:
                assert response.status == 200 and (await response.json())["baseline"]
    asyncio.run(exercise())
