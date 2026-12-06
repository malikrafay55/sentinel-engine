import asyncio
import json
import sqlite3
from contextlib import closing
from urllib.parse import quote as urlquote

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel import learner
from sentinel.desk import control
from sentinel.learner import (activate_revision, active_revision, bucket_rule, check_policy_rollback,
                              ensure_baseline_revision, run_learning_cycle, update_bucket_rules)
from sentinel.models import utc_ms
from sentinel.paper import transaction
from sentinel.radar import emit
from sentinel.signal_rules import indicators, score_breakdown
from sentinel.storage import MIGRATIONS, open_db
from sentinel.web import create_app, dashboard_snapshot
from test_hitl_radar import runtime
from test_paper import CONFIG, store  # noqa: F401
from test_phase12b import mover
from test_phase13b_active_desk import action_headers

VALIDATED = {"accepted": True, "evaluation_criteria": learner.EVALUATION_CRITERIA,
             "rollback_criteria": learner.ROLLBACK_CRITERIA}

HOUR = 3_600_000
KEY = "MOVER|crypto|SHORT|RISK_ON"


def test_migration_019_widens_auto_cap_and_adds_learning_tables(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:18]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("UPDATE runtime_settings SET value_json='4' WHERE key='auto_max_daily_trades'")
        before = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
    new = {"auto_self_improve_enabled": "false", "learning_apply_mode": '"ADVISORY"', "learning_cycle_trades": "15",
           "graduation_target_trades": "200"}
    with closing(open_db(path)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        after = db.execute("SELECT * FROM runtime_settings ORDER BY key").fetchall()
        later = {"venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct", "reconcile_auto_pause_on_drift"}
        assert [row for row in after if row[0] not in new and row[0] not in later] == before
        assert {row[0]: row[1] for row in after if row[0] in new} == new
        db.execute("UPDATE runtime_settings SET value_json='15' WHERE key='auto_max_daily_trades'")
        for key, value in (("auto_max_daily_trades", "16"), ("learning_apply_mode", '"YOLO"'), ("learning_cycle_trades", "9"),
                           ("graduation_target_trades", "501")):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute("UPDATE runtime_settings SET value_json=? WHERE key=?", (value, key))
        insert = ("INSERT INTO policy_revisions(version_number,created_ts_ms,status,origin,params_json,diff_json,"
                  "validation_json,summary,activated_ts_ms) VALUES (?,1,'ACTIVE','BASELINE','{}','{}','{}','s',1)")
        db.execute(insert, (1,))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(insert, (2,))  # one active revision
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("UPDATE policy_revisions SET params_json='{\"x\":1}'")
        with pytest.raises(sqlite3.IntegrityError, match="permanent"):
            db.execute("DELETE FROM policy_revisions")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO setup_bucket_rules(bucket_key,action,updated_ts_ms) VALUES ('a|b','SUPPRESSED',1)")


def test_current_auto_cap_can_save_35_and_rejects_36(store):
    now = utc_ms()
    assert control(store.db, now, "mode", 0, {"auto_max_daily_trades": 35})["auto_max_daily_trades"] == 35
    with pytest.raises(ValueError, match="integer from 0 to 35"):
        control(store.db, now + 1, "mode", 0, {"auto_max_daily_trades": 36})
    with pytest.raises(sqlite3.IntegrityError):
        store.db.execute("UPDATE runtime_settings SET value_json='36' WHERE key='auto_max_daily_trades'")
    assert store.db.execute("SELECT value_json FROM runtime_settings WHERE key='auto_max_daily_trades'").fetchone() == ("35",)


def add_trade(db, ident, *, r, closed, trigger="MOVER", asset="crypto", direction="SHORT", macro="RISK_ON",
              contributions=None, composite=80.0, revision=None, exit_reason="TAKE_PROFIT", reversed_=None, mae=-.5, mfe=1.0):
    db.execute("INSERT INTO signals VALUES (?,100,'f','1',?,'binance','perp',?,'EXECUTED',100,98,104,.5,'f',"
               "(SELECT MAX(id) FROM regime_snapshots),NULL,?)", (ident, f"T{ident}USDT", direction, ident % 90))
    db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,direction,
        status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,gross_pnl_usd,fees_usd,
        net_pnl_usd,unrealized_pnl_usd) VALUES (?,?,'f','1',?,'binance','perp',?,'CLOSED',1,100,98,104,?,?,100,?,0,0,0,0)""",
               (ident, ident, f"T{ident}USDT", direction, closed - HOUR, closed, exit_reason))
    db.execute("""INSERT INTO trade_telemetry(position_id,season_id,symbol,asset_class,market_type,direction,trigger_type,
        composite_score,macro_state_entry,utc_hour_entry,day_of_week_entry,stop_distance_pct,planned_1r_usd,
        indicator_contributions_json,policy_revision_id,mfe_r,mae_r,closed_ts_ms,exit_reason,realized_r,gross_r,cost_r,
        stopped_before_reversal) VALUES (?,1,?,?, 'perp',?,?,?,?,12,2,2.0,100,?,?,?,?,?,?,?,?,0,?)""",
               (ident, f"T{ident}USDT", asset, direction, trigger, composite, macro, json.dumps(contributions or {}),
                revision, mfe, mae, closed, exit_reason, r, r, reversed_))


def emit_mover(store, now, symbol):
    ident = emit(store.db, now, mover(symbol, now), "SHORT", "MOVER", high_volume=True)[0]
    return store.db.execute("SELECT status,suggested_risk_pct,rationale FROM trade_proposals WHERE id=?", (ident,)).fetchone()


def test_bucket_gating_probe_suppress_shadow_and_reset(store):
    now = utc_ms()
    runtime(store, now)
    control(store.db, now, "mode", 0, {"execution_mode": "AUTO", "auto_min_score": 0, "auto_max_daily_trades": 15})
    with store.db:
        for i in range(10):
            add_trade(store.db, 100 + i, r=-1.0, closed=now - 20 * HOUR + i)
    with transaction(store.db):
        rules = update_bucket_rules(store.db, now)
    assert rules[KEY]["action"] == "PROBE_HALF" and rules[KEY]["shrunk_avg_r"] == pytest.approx(-10 / 25)
    status, risk, rationale = emit_mover(store, now, "AAAUSDT")
    assert status == "APPROVED" and risk == .5 and "half size" in rationale
    with store.db:
        for i in range(10, 16):
            add_trade(store.db, 100 + i, r=-1.0, closed=now - 20 * HOUR + i)
    with transaction(store.db):
        update_bucket_rules(store.db, now + 1)
    rule = bucket_rule(store.db, KEY, now)
    assert (rule["action"], rule["size_multiplier"], rule["suppress_until_ts_ms"]) == ("SUPPRESSED", 0.0, now + 1 + 7 * 86_400_000)
    status, risk, rationale = emit_mover(store, now + 2, "BBBUSDT")
    assert status == "PENDING" and "Auto-skipped by learned bucket guard" in rationale
    shadow = store.db.execute("SELECT count(*) FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id "
                              "WHERE p.symbol='BBBUSDT'").fetchone()
    assert shadow == (1,)  # still tracked in shadow so the setup can recover
    control(store.db, now + 3, "mode", 0, {"execution_mode": "MANUAL"})
    assert emit_mover(store, now + 3, "CCCUSDT")[2].find("learned") == -1  # guard only steers AUTO

    async def reset():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, aiohttp.ClientSession() as client:
            url = server.make_url("/api/learning/buckets/" + urlquote(KEY, safe="") + "/reset")
            async with client.post(url, json={}) as denied, client.post(url, json={}, headers=action_headers(server)) as ok:
                first = (denied.status, ok.status, await ok.json())
            async with client.post(url, json={}, headers=action_headers(server)) as again:
                return first + (again.status,)
    denied, ok, body, again = asyncio.run(reset())
    assert (denied, ok, again) == (403, 200, 409) and body["action"] == "NORMAL" and body["size_multiplier"] == 1.0
    control(store.db, now + 4, "mode", 0, {"execution_mode": "AUTO"})
    status, risk, _ = emit_mover(store, now + 4, "DDDUSDT")
    assert status == "APPROVED" and risk == 1.0


def contributions_for(rules, volume):
    fractions = {"price_velocity": .8, "trend_alignment": .8, "range_anti_exhaustion": .8, "volume_surge": volume}
    score, breakdown = score_breakdown(rules, fractions, 85, 0, "news_catalysts")
    return score, {item["key"]: item["points"] for item in breakdown}


def seed_learnable(store, now, *, noisy=False):
    rules = indicators(store.db)
    high, high_points = contributions_for(rules, .95)
    low, low_points = contributions_for(rules, .2)
    with store.db:
        for i in range(40):
            winner = i % 2 == 0
            if noisy:
                r = ((i * 37) % 11 - 5) / 5
                add_trade(store.db, 500 + i, r=r, closed=now - (40 - i) * HOUR, direction="LONG", composite=high,
                          contributions=high_points)
            elif winner:
                add_trade(store.db, 500 + i, r=1.2, closed=now - (40 - i) * HOUR, direction="LONG", composite=high,
                          contributions=high_points)
            else:
                add_trade(store.db, 500 + i, r=-1.0, closed=now - (40 - i) * HOUR, direction="SHORT", composite=low,
                          contributions=low_points)
    return high, low


def test_learning_cycle_bounded_holdout_advisory_and_auto_apply(store):
    now = utc_ms()
    runtime(store, now)
    high, low = seed_learnable(store, now)
    floor = int(low)
    assert floor >= 63 and low < floor + 2 <= high - 3  # losers sit just above the current threshold
    control(store.db, now, "mode", 0, {"auto_min_score": floor})
    volume_before = indicators(store.db)["volume_surge"]["weight"]
    assert run_learning_cycle(store.db, now) is None  # self-improve is off and nothing is forced
    result = run_learning_cycle(store.db, now, force=True)
    assert result["status"] == "PROPOSED", result
    diff = result["diff"]
    assert diff["indicator_weights"]["volume_surge"] == {"from": volume_before, "to": volume_before + 3}
    # The heavier volume weight alone re-scores the losers below the threshold, so the score floor may stay.
    assert abs(diff.get("auto_min_score", {"from": floor, "to": floor})["to"] - floor) <= 2
    assert diff["bucket_rules"] == {KEY: {"from": "NORMAL", "to": "PROBE_HALF"}}
    assert all(abs(change["to"] - change["from"]) <= 3 for change in diff["indicator_weights"].values())
    validation = result["validation"]
    assert (validation["train_trades"], validation["holdout_trades"]) == (28, 12)
    assert validation["train_window"][1] < validation["holdout_window"][0]  # strictly chronological, no look-ahead
    assert validation["candidate_holdout"]["avg_net_r"] >= validation["current_holdout"]["avg_net_r"] + .02
    assert validation["candidate_holdout"]["avg_net_r"] == pytest.approx(1.2)
    # Advisory: nothing live changed yet.
    assert indicators(store.db)["volume_surge"]["weight"] == volume_before
    assert active_revision(store.db)["origin"] == "BASELINE"
    proposed = store.db.execute("SELECT status,origin,parent_revision_id FROM policy_revisions WHERE id=?",
                                (result["revision_id"],)).fetchone()
    assert proposed == ("PROPOSED", "LEARNER", active_revision(store.db)["id"])
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POLICY_PROPOSED'").fetchone() == (1,)

    control(store.db, now + 1, "mode", 0, {"learning_apply_mode": "AUTO_APPLY"})
    applied = run_learning_cycle(store.db, now + 2, force=True)
    assert applied["status"] == "ACTIVATED"
    assert indicators(store.db)["volume_surge"]["weight"] == volume_before + 3
    active = active_revision(store.db)
    assert active["id"] == applied["revision_id"] and active["origin"] == "LEARNER"
    assert json.loads(store.db.execute("SELECT value_json FROM runtime_settings WHERE key='auto_min_score'").fetchone()[0]) == \
        active["params"]["auto_min_score"]
    assert bucket_rule(store.db, KEY, now)["action"] == "PROBE_HALF"
    assert store.db.execute("SELECT count(*) FROM setup_bucket_rules").fetchone()[0] >= 1
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POLICY_ACTIVATED'").fetchone() == (1,)
    learning = dashboard_snapshot(store.db, now + 3)["learning"]
    assert learning["active_revision"]["id"] == active["id"] and learning["trades_since_cycle"] == 0
    assert [row["version_number"] for row in learning["revisions"]] == [3, 2, 1]
    # The same trades cannot ratchet weights again: they are re-scored with the weights they were taken under.
    assert run_learning_cycle(store.db, now + 4, force=True)["status"] == "NO_CHANGE"


def test_noisy_data_makes_no_change(store):
    now = utc_ms()
    runtime(store, now)
    high, _ = seed_learnable(store, now, noisy=True)
    control(store.db, now, "mode", 0, {"auto_min_score": int(high) - 1})
    result = run_learning_cycle(store.db, now, force=True)
    assert result["status"] == "NO_CHANGE"
    details = json.loads(store.db.execute(
        "SELECT details_json FROM audit_log WHERE event_type='LEARNING_CYCLE_NO_CHANGE'").fetchone()[0])
    assert details["validation"]["train_trades"] == 28 and details["validation"]["accepted"] is False
    assert store.db.execute("SELECT count(*) FROM policy_revisions WHERE origin='LEARNER'").fetchone() == (0,)


def test_learning_needs_fifteen_trades(store):
    now = utc_ms()
    runtime(store, now)
    with store.db:
        for i in range(14):
            add_trade(store.db, 700 + i, r=1.0, closed=now - i)
    result = run_learning_cycle(store.db, now, force=True)
    assert result["status"] == "NO_CHANGE" and "at least 15" in result["reason"]


def test_automatic_rollback_restores_parent(store):
    now = utc_ms()
    runtime(store, now)
    with transaction(store.db):
        base = ensure_baseline_revision(store.db, now)
    parent = active_revision(store.db)
    weights = dict(parent["params"]["indicator_weights"])
    learned = {**parent["params"], "indicator_weights": {**weights, "volume_surge": weights["volume_surge"] + 3},
               "auto_min_score": parent["params"]["auto_min_score"] + 2}
    with transaction(store.db):
        child = learner._insert_revision(store.db, now, status="PROPOSED", origin="LEARNER", parent=base, sample=40,
                                         params=learned, diff={}, validation=VALIDATED, summary="test learner revision")
    activate_revision(store.db, child, now + 1)
    assert indicators(store.db)["volume_surge"]["weight"] == weights["volume_surge"] + 3
    with store.db:
        for i in range(15):
            add_trade(store.db, 800 + i, r=.5, closed=now - 30 * HOUR + i, revision=base)
        for i in range(14):
            add_trade(store.db, 900 + i, r=-.2, closed=now + 10 + i, revision=child)
    messages = []
    with transaction(store.db):
        assert check_policy_rollback(store.db, now + 100, messages.append) is None  # 14 trades: not yet
    with store.db:
        add_trade(store.db, 914, r=-.2, closed=now + 30, revision=child)
    with transaction(store.db):
        restored = check_policy_rollback(store.db, now + 200, messages.append)
    assert restored is not None
    statuses = dict(store.db.execute("SELECT id,status FROM policy_revisions").fetchall())
    assert statuses[child] == "ROLLED_BACK" and statuses[restored] == "ACTIVE"
    active = active_revision(store.db)
    assert active["origin"] == "ROLLBACK" and active["params"] == parent["params"] and active["parent_revision_id"] == base
    assert indicators(store.db)["volume_surge"]["weight"] == weights["volume_surge"]
    assert json.loads(store.db.execute("SELECT value_json FROM runtime_settings WHERE key='auto_min_score'").fetchone()[0]) == \
        parent["params"]["auto_min_score"]
    assert store.db.execute("SELECT count(*) FROM audit_log WHERE event_type='POLICY_ROLLED_BACK'").fetchone() == (1,)
    assert len(messages) == 1 and "rolled back" in messages[0]
    with transaction(store.db):
        assert check_policy_rollback(store.db, now + 300, messages.append) is None  # a rollback revision is final


def test_deep_loss_rolls_back_early_and_http_controls(store):
    now = utc_ms()
    runtime(store, now)
    with transaction(store.db):
        base = ensure_baseline_revision(store.db, now)
        child = learner._insert_revision(store.db, now, status="PROPOSED", origin="LEARNER", parent=base, sample=40,
                                         params=active_revision(store.db)["params"], diff={}, validation=VALIDATED, summary="x")
        other = learner._insert_revision(store.db, now, status="PROPOSED", origin="LEARNER", parent=base, sample=40,
                                         params=active_revision(store.db)["params"], diff={}, validation={}, summary="y")

    async def calls():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"])) as server, aiohttp.ClientSession() as client:
            out = []
            for path, headers in ((f"/api/learning/revisions/{child}/activate", False),
                                  (f"/api/learning/revisions/{child}/activate", True),
                                  (f"/api/learning/revisions/{child}/activate", True),
                                  (f"/api/learning/revisions/{other}/activate", True),
                                  (f"/api/learning/revisions/{other}/reject", True),
                                  (f"/api/learning/revisions/{other}/reject", True),
                                  ("/api/learning/revisions/999/activate", True), ("/api/learning/run", True)):
                async with client.post(server.make_url(path), json={},
                                       headers=action_headers(server) if headers else {}) as response:
                    out.append(response.status)
            return out
    assert asyncio.run(calls()) == [403, 200, 409, 409, 200, 409, 404, 200]
    with store.db:
        for i in range(5):
            add_trade(store.db, 950 + i, r=-1.0, closed=now + 10 + i, revision=child)
    with transaction(store.db):
        assert check_policy_rollback(store.db, now + 100) is not None  # -5R is past the -4.5R floor after 5 trades


def test_min_score_nudge_and_exact_rescoring(store):
    now = utc_ms()
    runtime(store, now)
    with store.db:
        for i in range(40):
            winner = i % 2 == 0
            add_trade(store.db, 600 + i, r=1.0 if winner else -1.0, closed=now - (40 - i) * HOUR,
                      direction="LONG" if winner else "SHORT", composite=80.0 if winner else 66.0)
    control(store.db, now, "mode", 0, {"auto_min_score": 65})
    result = run_learning_cycle(store.db, now, force=True)
    assert result["status"] == "PROPOSED" and result["diff"]["auto_min_score"] == {"from": 65, "to": 67}
    assert "indicator_weights" not in result["diff"]

    rules = indicators(store.db)
    score, points = contributions_for(rules, .2)
    old = {key: rule["weight"] for key, rule in rules.items() if rule["enabled"] and rule["weight"] > 0}
    new = {**old, "volume_surge": old["volume_surge"] + 3, "price_velocity": old["price_velocity"] - 3}
    scenario = {key: {**rule, "weight": new.get(key, rule["weight"])} for key, rule in rules.items()}
    expected = score_breakdown(scenario, {"price_velocity": .8, "trend_alignment": .8, "range_anti_exhaustion": .8,
                                          "volume_surge": .2}, 85, 0, "news_catalysts")[0]
    row = {"contributions": points, "composite_score": score}
    assert learner.rescore(row, old, new, rules) == pytest.approx(expected, abs=.01)
    assert learner.rescore(row, old, dict(old), rules) == score
