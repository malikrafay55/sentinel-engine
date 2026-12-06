"""AUTO decision explanations: deterministic fixtures for each outcome the Desk and Journal show."""
import json

import pytest

from sentinel.auto_explain import decision, explain_event, reason_text
from sentinel.desk import control
from sentinel.models import utc_ms
from sentinel.radar import emit
from sentinel.sanity import SanityResult
from sentinel.web import dashboard_snapshot
from test_hitl_radar import runtime
from test_paper import CONFIG, quote, store  # noqa: F401
from test_phase12b import mover


def auto(store, now, **extra):
    control(store.db, now, "mode", 0, {"execution_mode": "AUTO", **extra})


def proposal_score(store, now):
    """Score a mover gets in this fixture, read from a throwaway MANUAL emit."""
    ident, _, score, _ = emit(store.db, now, mover("LTCUSDT", now), "LONG", "MOVER", high_volume=True)
    store.db.execute("DELETE FROM proposal_outcomes WHERE proposal_id=?", (ident,))
    store.db.execute("UPDATE trade_proposals SET status='EXPIRED',decided_ts_ms=? WHERE id=?", (now, ident))
    store.db.commit()
    return score


def emit_auto(store, symbol, now):
    return emit(store.db, now, mover(symbol, now), "LONG", "MOVER", high_volume=True)


def execute(radar, symbol, now, *, sanity=None, quote_fresh=True, failed_quotes=()):
    if quote_fresh:
        radar.runtime.quotes[symbol, "perp"] = quote(symbol, now)
    if sanity is not None:
        radar.sanity_checks[symbol] = (now, sanity)
    radar.execution_tick(now + 1, failed_entry_quotes=set(failed_quotes))


def snapshot_for(store, now, ident):
    snap = dashboard_snapshot(store.db, now, CONFIG["paper"], secret_file=store.db_path.with_name("secrets.json"))
    row = next(p for p in snap["proposals"] if p["id"] == ident)
    events = [e for e in snap["audit_log"] if e["entity_type"] == "proposal" and e["entity_id"] == ident]
    return snap, row, events


def test_below_minimum_score_waits_with_recorded_scores(store):
    now = utc_ms()
    runtime(store, now)
    score = proposal_score(store, now)
    minimum = min(100, int(score) + 5)
    auto(store, now, auto_min_score=minimum)
    ident, status, *_ = emit_auto(store, "DOGEUSDT", now + 1)
    assert status == "PENDING"
    snap, row, events = snapshot_for(store, now + 2, ident)
    found = row["auto_decision"]
    assert (found["outcome"], found["code"]) == ("WAITED", "BELOW_MIN_SCORE")
    assert found["text"] == f"Score below the AUTO minimum ({round(score, 2):g} vs {minimum:g})"
    created = next(e for e in events if e["event_type"] == "PROPOSAL_CREATED")
    assert created["explain"] == found["text"]
    assert [c["key"] for c in found["checks"] if not c["passed"]] == ["min_score"]
    assert snap["auto_activity"]["recent"][0]["proposal_id"] == ident


def test_daily_cap_hit_waits_and_names_usage(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50, auto_max_daily_trades=1)
    first = emit_auto(store, "DOGEUSDT", now)[0]
    execute(radar, "DOGEUSDT", now + 1)
    assert store.db.execute("SELECT status FROM trade_proposals WHERE id=?", (first,)).fetchone() == ("EXECUTED",)
    second, status, *_ = emit_auto(store, "XRPUSDT", now + 5)
    assert status == "PENDING"
    snap, row, events = snapshot_for(store, now + 6, second)
    assert (row["auto_decision"]["code"], row["auto_decision"]["text"]) == ("DAILY_CAP", "Daily AUTO cap reached (1 of 1 used)")
    activity = snap["auto_activity"]
    assert (activity["used_today"], activity["daily_cap"]) == (1, 1)
    assert activity["last_fill"]["proposal_id"] == first


def test_successful_auto_fill_links_proposal_and_position(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50)
    ident, status, *_ = emit_auto(store, "DOGEUSDT", now)
    assert status == "APPROVED"
    snap, row, _ = snapshot_for(store, now + 1, ident)
    assert row["auto_decision"]["outcome"] == "QUEUED"
    execute(radar, "DOGEUSDT", now + 2)
    position = store.db.execute("SELECT id FROM paper_positions WHERE symbol='DOGEUSDT'").fetchone()[0]
    snap, row, events = snapshot_for(store, now + 4, ident)
    found = row["auto_decision"]
    assert (found["outcome"], found["position_id"], found["text"]) == ("FILLED", position, "Filled automatically")
    assert snap["auto_activity"]["last_fill"] == {"proposal_id": ident, "symbol": "DOGEUSDT", "direction": "LONG",
                                                  "position_id": position, "ts_ms": now + 3}
    assert next(e for e in events if e["event_type"] == "PROPOSAL_CREATED")["explain"] == "Passed AUTO checks"
    assert snap["auto_activity"]["used_today"] == 1


def test_risk_gate_failure_uses_same_reason_in_detail_and_timeline(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50, max_same_direction_crypto=1)
    emit_auto(store, "DOGEUSDT", now)
    execute(radar, "DOGEUSDT", now + 1)
    ident = emit_auto(store, "XRPUSDT", now + 5)[0]
    execute(radar, "XRPUSDT", now + 6)
    assert store.db.execute("SELECT status,decision_note FROM trade_proposals WHERE id=?", (ident,)).fetchone() == (
        "FAILED", "MAX_SAME_DIRECTION_CRYPTO")
    _, row, events = snapshot_for(store, now + 8, ident)
    text = "Risk gate: same-direction crypto cap"
    assert (row["auto_decision"]["outcome"], row["auto_decision"]["text"]) == ("FAILED", text)
    assert next(e for e in events if e["event_type"] == "PROPOSAL_FAILED")["explain"] == text


def test_stale_quote_failure(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50)
    ident = emit_auto(store, "DOGEUSDT", now)[0]
    # The live quote fetch failed and no mover quote from the last two minutes exists.
    execute(radar, "DOGEUSDT", now + 1, quote_fresh=False, failed_quotes={"DOGEUSDT"})
    _, row, events = snapshot_for(store, now + 3, ident)
    assert (row["auto_decision"]["code"], row["auto_decision"]["text"]) == (
        "NO_FRESH_EXECUTABLE_QUOTE", "No fresh executable quote")
    assert next(e for e in events if e["event_type"] == "PROPOSAL_FAILED")["explain"] == "No fresh executable quote"


def test_price_divergence_failure(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50)
    ident = emit_auto(store, "DOGEUSDT", now)[0]
    execute(radar, "DOGEUSDT", now + 1, sanity=SanityResult("DIVERGED", "OKX", 98.6, 1.40))
    _, row, events = snapshot_for(store, now + 3, ident)
    assert (row["auto_decision"]["outcome"], row["auto_decision"]["text"]) == ("FAILED", "Venues disagreed on price")
    assert next(e for e in events if e["event_type"] == "PROPOSAL_FAILED")["explain"] == "Venues disagreed on price"


def test_requeue_records_the_specific_guard(store):
    now = utc_ms()
    radar = runtime(store, now)
    auto(store, now, auto_min_score=50)
    ident = emit_auto(store, "DOGEUSDT", now)[0]
    control(store.db, now + 1, "mode", 0, {"execution_mode": "MANUAL"})
    execute(radar, "DOGEUSDT", now + 2)
    details = json.loads(store.db.execute(
        "SELECT details_json FROM audit_log WHERE entity_id=? AND event_type='PROPOSAL_REQUEUED'", (ident,)).fetchone()[0])
    assert details == {"reason": "MODE_CHANGED"}
    _, row, events = snapshot_for(store, now + 4, ident)
    assert (row["auto_decision"]["outcome"], row["auto_decision"]["text"]) == ("WAITED", "Desk left AUTO before execution")
    assert next(e for e in events if e["event_type"] == "PROPOSAL_REQUEUED")["explain"] == "Desk left AUTO before execution"


def test_unrecorded_state_stays_unknown_and_manual_rows_are_not_auto():
    proposal = {"id": 1, "symbol": "X", "direction": "LONG", "composite_score": 80, "created_ts_ms": 1,
                "status": "PENDING", "execution_origin": None, "decision_note": None, "decided_ts_ms": None}
    legacy = [{"ts_ms": 1, "event_type": "PROPOSAL_CREATED", "summary": "X LONG PENDING", "details": {"mode": "AUTO"}}]
    found = decision(proposal, legacy)
    assert (found["outcome"], found["text"], found["checks"]) == ("UNKNOWN", "Not recorded", None)
    assert explain_event(legacy[0]) == "AUTO checks not recorded"
    manual = [{"ts_ms": 1, "event_type": "PROPOSAL_CREATED", "summary": "", "details": {"mode": "MANUAL"}}]
    assert decision(proposal, manual) is None
    assert decision(proposal, []) is None
    assert reason_text("SOMETHING_NEW") == "Recorded reason SOMETHING_NEW"


def test_entry_blocks_are_separate_from_mode_and_readiness(store):
    now = utc_ms()
    runtime(store, now)
    control(store.db, now, "mode", 0, {"execution_mode": "PAUSED"})
    snap = dashboard_snapshot(store.db, now + 1, CONFIG["paper"], secret_file=store.db_path.with_name("secrets.json"))
    activity = snap["auto_activity"]
    assert activity["mode"] == "PAUSED"
    assert [b["key"] for b in activity["entry_blocks"]] == ["paused"]
    assert snap["auto_readiness"]["advisory"] is True
    assert activity["recent"] == [] and activity["last_fill"] is None


@pytest.mark.parametrize("code", ["NO_FRESH_EXECUTABLE_QUOTE", "PRICE_VENUE_DIVERGENCE", "MAX_SAME_DIRECTION_CRYPTO",
                                  "DAILY_CAP", "BELOW_MIN_SCORE", "EXCESSIVE_BOOK_SLIPPAGE"])
def test_known_codes_have_plain_text(code):
    assert not reason_text(code).startswith("Recorded reason")
