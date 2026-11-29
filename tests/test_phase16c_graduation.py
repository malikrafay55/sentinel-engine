import asyncio
import json

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.graduation import evaluate_graduation
from sentinel.learner import ensure_baseline_revision
from sentinel.models import utc_ms
from sentinel.paper import transaction
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import runtime
from test_paper import CONFIG, store  # noqa: F401

DAY = 86_400_000


def seed(db, now, n=200, *, days=30, moods=("RISK_ON", "RISK_OFF"), pnl=None, drift=3.0, liquidation_at=None,
         source="live_bbo"):
    """n closed perp trades spread evenly over `days`; default 3 wins (+$30, +1.5R) per 2 losses (-$20, -1R)."""
    start = now - days * DAY
    with db:
        for i in range(n):
            win = i % 5 < 3
            net = pnl(i) if pnl else (30.0 if win else -20.0)
            r = net / 20.0
            closed = start + int(i * days * DAY / max(1, n - 1))
            reason = "LIQUIDATION" if i == liquidation_at else ("TAKE_PROFIT" if net > 0 else "STOP_LOSS")
            ident = 10_000 + i
            db.execute("INSERT INTO signals VALUES (?,1000,'f','1',?,'binance','perp','LONG','EXECUTED',100,98,104,.5,'f',"
                       "(SELECT MAX(id) FROM regime_snapshots),NULL,?)", (ident, f"G{i}USDT", i))
            db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
                direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,
                gross_pnl_usd,fees_usd,funding_usd,net_pnl_usd,unrealized_pnl_usd,ref_to_fill_drift_bps,entry_quote_source)
                VALUES (?,?,'f','1',?,'binance','perp','LONG','CLOSED',1,100,98,104,?,?,100,?,?,1,0,?,0,?,?)""",
                       (ident, ident, f"G{i}USDT", closed - 3_600_000, closed, reason, net + 1, net, drift, source))
            db.execute("""INSERT INTO trade_telemetry(position_id,season_id,symbol,asset_class,market_type,direction,
                trigger_type,composite_score,macro_state_entry,utc_hour_entry,day_of_week_entry,entry_drift_bps,
                stop_distance_pct,planned_1r_usd,closed_ts_ms,exit_reason,realized_r,gross_r,cost_r,mfe_r,mae_r)
                VALUES (?,1,?,'crypto','perp','LONG',?,82,?,?,2,?,2.0,20,?,?,?,?,.05,1.2,-.4)""",
                       (ident, f"G{i}USDT", "MOVER" if i % 2 else "CATALYST", moods[i % len(moods)], (i * 5) % 24, drift,
                        closed, reason, r, r + .05))


def gates(result):
    return {item["key"]: item["passed"] for item in result["gates"]}


def test_well_distributed_profitable_run_passes_all_eight(store):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now)
    result = evaluate_graduation(store.db, now)
    assert result["status"] == "READY_FOR_LIVE_REVIEW" and result["passed_count"] == 8, result["gates"]
    assert result["trades"] == 200 and result["progress_pct"] == 100 and result["min_150_reached"]
    assert result["avg_net_r"] == pytest.approx((3 * 1.5 - 2) / 5)
    assert result["profit_factor"] == pytest.approx((120 * 30) / (80 * 20))
    assert [q["trades"] for q in result["quartiles"]] == [50, 50, 50, 50]
    assert all(q["profitable"] for q in result["quartiles"])
    assert result["quartiles"][0]["net_pnl_usd"] == pytest.approx(30 * 30 - 20 * 20)
    assert dashboard_snapshot(store.db, now)["graduation"]["status"] == "READY_FOR_LIVE_REVIEW"


def test_hundred_trades_is_still_proving(store):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now, n=100)
    result = evaluate_graduation(store.db, now)
    assert result["status"] == "PROVING_IN_PROGRESS" and not gates(result)["sample_volume"]
    assert result["progress_pct"] == 50 and not result["min_150_reached"]
    assert not gates(result)["positive_expectancy"] and not gates(result)["profit_factor"]  # needs 150+


def test_front_loaded_profits_fail_quartile_consistency(store):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now, pnl=lambda i: 100.0 if i < 50 else -20.0)
    result = evaluate_graduation(store.db, now)
    assert result["status"] == "FAILED_CRITERIA" and result["passed_count"] == 7
    assert not gates(result)["quartile_consistency"]
    assert [q["profitable"] for q in result["quartiles"]] == [True, False, False, False]


@pytest.mark.parametrize("kwargs", [{"days": 5}, {"moods": ("RISK_ON",)}])
def test_narrow_runs_fail_breadth(store, kwargs):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now, **kwargs)
    result = evaluate_graduation(store.db, now)
    assert not gates(result)["regime_and_time_breadth"] and result["status"] == "FAILED_CRITERIA"
    assert sum(gates(result).values()) == 7


@pytest.mark.parametrize("kwargs,gate", [({"liquidation_at": 120}, "risk_and_drawdown"),
                                         ({"drift": 14.0}, "execution_fidelity"),
                                         ({"source": "mover_rest_24hr"}, "execution_fidelity")])
def test_specific_gate_failures(store, kwargs, gate):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now, **kwargs)
    result = evaluate_graduation(store.db, now)
    failed = [key for key, ok in gates(result).items() if not ok]
    assert failed == [gate] and result["status"] == "FAILED_CRITERIA"


def test_recent_rollback_fails_learning_stability(store):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now)
    with transaction(store.db):
        base = ensure_baseline_revision(store.db, now)
        store.db.execute("""INSERT INTO policy_revisions(version_number,created_ts_ms,status,origin,parent_revision_id,
            params_json,diff_json,validation_json,summary,activated_ts_ms,deactivated_ts_ms)
            VALUES (2,?,'ROLLED_BACK','LEARNER',?,'{}','{}','{}','losing learner revision',?,?)""",
                         (now - DAY, base, now - DAY, now - DAY // 2))
    result = evaluate_graduation(store.db, now)
    assert [key for key, ok in gates(result).items() if not ok] == ["learning_stability"]
    with store.db:  # A rollback before the last 30 trades does not count.
        store.db.execute("UPDATE policy_revisions SET deactivated_ts_ms=? WHERE version_number=2", (now - 20 * DAY,))
    assert evaluate_graduation(store.db, now)["status"] == "READY_FOR_LIVE_REVIEW"


def test_proving_ground_dossier_exports(store):
    now = utc_ms()
    runtime(store, now)
    seed(store.db, now)
    with transaction(store.db):
        ensure_baseline_revision(store.db, now)
        store.db.execute("INSERT INTO setup_bucket_rules(bucket_key,action,size_multiplier,updated_ts_ms,reason) "
                         "VALUES ('MOVER|crypto|LONG|RISK_ON','PROBE_HALF',.5,?, 'test')", (now,))

    async def fetch():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, \
                aiohttp.ClientSession() as client:
            out = []
            for fmt in ("md", "json", "pdf"):
                async with client.get(server.make_url(f"/api/export/proving-ground?format={fmt}")) as response:
                    out.append((response.status, response.headers.get("Content-Type"),
                                response.headers.get("Content-Disposition"), await response.text()))
            return out
    (md_status, md_type, md_name, md), (js_status, js_type, js_name, js), (bad, *_) = asyncio.run(fetch())
    assert md_status == 200 and md_type == "text/markdown; charset=utf-8"
    assert md_name == 'attachment; filename="sentinel-proving-ground-season1.md"'
    for section in ("# Sentinel Proving-Ground Dossier: Season 1", "**Ready for live review**: 8 of 8 gates passed",
                    "Quartile consistency:", "| Q1 | #1–#50 |", "## 2. Factor attribution", "What helped:",
                    "### Session", "## 3. Self-learning audit trail", "| v1 | Baseline | Active |",
                    "MOVER|crypto|LONG|RISK_ON".replace("|", "\\|"), "## 4. Execution quality and cost drag"):
        assert section in md, section
    assert js_status == 200 and js_type == "application/json; charset=utf-8" and js_name.endswith('season1.json"')
    body = json.loads(js)
    assert body["graduation"]["passed_count"] == 8 and len(body["graduation"]["quartiles"]) == 4
    assert body["attribution"]["overall"]["trades"] == 200 and len(body["attribution"]["factors"]) == 9
    assert body["learning"]["revisions"][0]["origin"] == "BASELINE" and body["learning"]["buckets"][0]["action"] == "PROBE_HALF"
    assert body["execution"]["closed_trades"] == 200 and body["execution"]["cost_drag_pct_of_gross"] == pytest.approx(
        100 * 200 / (120 * 31 + 80 * -19))
    assert bad == 400
