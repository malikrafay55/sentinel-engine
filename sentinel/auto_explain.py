"""Explain what AUTO evaluated, from proposal, execution and audit records only.

Nothing here changes state. A proposal whose AUTO checks were never recorded (created before this
was added, or created while the desk was not in AUTO) is reported as unknown rather than guessed.
"""
import json

DAY_MS = 86_400_000

# Order matters: the first failed check is the reason a proposal waited.
GATE_ORDER = ("min_score", "learned_guard", "event_window", "gap_chase", "daily_cap")

REASONS = {
    # Routing checks when the proposal was created, or re-checked before execution.
    "BELOW_MIN_SCORE": ("waited", "Score below the AUTO minimum"),
    "DAILY_CAP": ("waited", "Daily AUTO cap reached"),
    "EVENT_WINDOW": ("waited", "Major economic event window blocks AUTO"),
    "GAP_CHASE": ("waited", "Gap too large and gap chasing is off"),
    "LEARNED_GUARD": ("waited", "Learned setup guard skipped this setup"),
    "MODE_CHANGED": ("waited", "Desk left AUTO before execution"),
    # Execution results.
    "NO_FRESH_EXECUTABLE_QUOTE": ("failed", "No fresh executable quote"),
    "STALE_OR_PRE_CLOSE_QUOTE": ("failed", "Quote was stale at execution"),
    "PRICE_VENUE_DIVERGENCE": ("failed", "Venues disagreed on price"),
    "DRAWDOWN_CIRCUIT_BREAKER": ("failed", "Risk gate: drawdown circuit breaker"),
    "EXECUTION_PAUSED": ("failed", "Risk gate: entries paused"),
    "MAX_OPEN_POSITIONS": ("failed", "Risk gate: maximum open positions"),
    "MAX_SAME_DIRECTION_CRYPTO": ("failed", "Risk gate: same-direction crypto cap"),
    "NONPOSITIVE_EQUITY": ("failed", "Risk gate: no equity left"),
    "INSUFFICIENT_BOOK_DEPTH": ("failed", "Risk gate: order book too thin"),
    "EXCESSIVE_BOOK_SLIPPAGE": ("failed", "Risk gate: order book slippage too high"),
    "SYMBOL_ALREADY_OPEN": ("failed", "A trade on this symbol is already open"),
    "REGIME_UNAVAILABLE": ("failed", "No market regime reading"),
    "SIGNAL_ALREADY_PROCESSED": ("failed", "Signal was already processed"),
    "Review window expired": ("expired", "Review window expired before it could run"),
}

GATE_CODES = {"min_score": "BELOW_MIN_SCORE", "learned_guard": "LEARNED_GUARD", "event_window": "EVENT_WINDOW",
              "gap_chase": "GAP_CHASE", "daily_cap": "DAILY_CAP"}


def auto_gates(*, score, minimum, guard, event, block_auto, gap_warning, gap_pct, allow_gap, used, cap):
    """The checks emit() applies in AUTO, as recorded on PROPOSAL_CREATED."""
    suppressed = bool(guard and guard["action"] == "SUPPRESSED")
    checks = [
        {"key": "min_score", "passed": score >= minimum, "value": round(score, 2), "limit": minimum},
        {"key": "learned_guard", "passed": not suppressed, "value": guard["bucket_key"] if suppressed else None},
        {"key": "event_window", "passed": not (event and block_auto), "value": event["name"] if event else None},
        {"key": "gap_chase", "passed": not gap_warning or allow_gap, "value": round(gap_pct, 2)},
        {"key": "daily_cap", "passed": used < cap, "value": used, "limit": cap},
    ]
    failed = next((check["key"] for check in checks if not check["passed"]), None)
    return {"checks": checks, "blocked_by": failed}


def requeue_code(*, blocked_event, mode, score, minimum, gap_warning, allow_gap, used, cap):
    if blocked_event:
        return "EVENT_WINDOW"
    if mode != "AUTO":
        return "MODE_CHANGED"
    if score < minimum:
        return "BELOW_MIN_SCORE"
    if gap_warning and not allow_gap:
        return "GAP_CHASE"
    if used >= cap:
        return "DAILY_CAP"
    return None


def reason_text(code, detail=None):
    base = REASONS.get(code, (None, None))[1]
    if base is None:
        return f"Recorded reason {code}" if code else "Not recorded"
    if detail:
        return f"{base} ({detail})"
    return base


def _gate_detail(check):
    key, value, limit = check["key"], check.get("value"), check.get("limit")
    if key == "min_score":
        return f"{value:g} vs {limit:g}"
    if key == "daily_cap":
        return f"{value} of {limit} used"
    if key == "gap_chase":
        return f"{value:+.2f}%"
    return value


def _events(db, ident):
    out = []
    for ts, event, summary, details in db.execute("""
        SELECT ts_ms,event_type,summary,details_json FROM audit_log
        WHERE entity_type='proposal' AND entity_id=? ORDER BY id
    """, (ident,)):
        out.append({"ts_ms": ts, "event_type": event, "summary": summary, "details": json.loads(details)})
    return out


def decision(proposal, events):
    """What happened to one proposal under AUTO, or None when it was not evaluated under AUTO."""
    created = next((e for e in events if e["event_type"] == "PROPOSAL_CREATED"), None)
    if created is None or created["details"].get("mode") != "AUTO":
        return None
    gates = created["details"].get("auto_gates")
    base = {"proposal_id": proposal["id"], "symbol": proposal["symbol"], "direction": proposal["direction"],
            "score": proposal["composite_score"], "created_ts_ms": proposal["created_ts_ms"],
            "position_id": proposal.get("position_id"), "checks": gates["checks"] if gates else None}
    status, origin, note = proposal["status"], proposal.get("execution_origin"), proposal.get("decision_note")
    requeue = next((e for e in reversed(events) if e["event_type"] == "PROPOSAL_REQUEUED"), None)
    if status == "EXECUTED" and origin == "AUTO":
        return {**base, "outcome": "FILLED", "code": "FILLED", "text": "Filled automatically",
                "ts_ms": proposal["decided_ts_ms"]}
    if status == "FAILED" and origin == "AUTO":
        return {**base, "outcome": "FAILED", "code": note, "text": reason_text(note), "ts_ms": proposal["decided_ts_ms"]}
    if status == "APPROVED" and origin == "AUTO":
        return {**base, "outcome": "QUEUED", "code": "QUEUED", "text": "Approved, waiting for an executable quote",
                "ts_ms": proposal["decided_ts_ms"]}
    if requeue is not None and requeue["details"].get("reason"):
        code = requeue["details"]["reason"]
        out = {**base, "outcome": "WAITED", "code": code, "text": reason_text(code), "ts_ms": requeue["ts_ms"]}
    elif gates and gates["blocked_by"]:
        check = next(c for c in gates["checks"] if c["key"] == gates["blocked_by"])
        code = GATE_CODES[check["key"]]
        out = {**base, "outcome": "WAITED", "code": code, "text": reason_text(code, _gate_detail(check)),
               "ts_ms": created["ts_ms"]}
    else:
        # Either recorded before AUTO checks were stored, or requeued without a recorded reason.
        out = {**base, "outcome": "UNKNOWN", "code": None, "text": "Not recorded", "ts_ms": created["ts_ms"]}
    if status in {"EXPIRED", "REJECTED", "EXECUTED", "FAILED"}:
        out["final_status"] = status
    return out


def explain_event(event):
    """Plain reason for a proposal timeline event, using the same text as the decision view."""
    kind, details = event["event_type"], event.get("details") or {}
    if kind == "PROPOSAL_FAILED":
        return reason_text(event["summary"])
    if kind == "PROPOSAL_REQUEUED" and details.get("reason"):
        return reason_text(details["reason"])
    if kind == "PROPOSAL_CREATED" and details.get("mode") == "AUTO":
        gates = details.get("auto_gates")
        if not gates:
            return "AUTO checks not recorded"
        if not gates["blocked_by"]:
            return "Passed AUTO checks"
        check = next(c for c in gates["checks"] if c["key"] == gates["blocked_by"])
        return reason_text(GATE_CODES[check["key"]], _gate_detail(check))
    return None


def auto_activity(db, now, settings, proposals, *, halted=False, soft_pause=None, event=None, block_auto=False):
    """Desk and Journal view: saved mode, runtime entry blocks, today's usage, last fill and recent decisions."""
    blocks = []
    mode = settings.get("execution_mode")
    if mode == "PAUSED":
        blocks.append({"key": "paused", "text": "Desk is paused. New entries wait."})
    if halted:
        blocks.append({"key": "halted", "text": "Drawdown circuit breaker is latched."})
    if soft_pause:
        blocks.append({"key": "soft_pause", "text": f"Entries auto-paused: {soft_pause}."})
    if event and block_auto:
        blocks.append({"key": "event_window", "text": f"Economic event window: {event['name']}. AUTO entries wait."})
    used = db.execute("""
        SELECT count(*) FROM trade_proposals WHERE execution_origin='AUTO' AND status='EXECUTED' AND decided_ts_ms>=?
    """, (now - now % DAY_MS,)).fetchone()[0]
    last = db.execute("""
        SELECT id,symbol,direction,position_id,decided_ts_ms FROM trade_proposals
        WHERE execution_origin='AUTO' AND status='EXECUTED' ORDER BY decided_ts_ms DESC,id DESC LIMIT 1
    """).fetchone()
    decisions = {}
    for proposal in proposals:
        found = decision(proposal, _events(db, proposal["id"]))
        if found is not None:
            decisions[proposal["id"]] = found
    recent = sorted(decisions.values(), key=lambda row: (row["created_ts_ms"], row["proposal_id"]), reverse=True)[:8]
    return {
        "mode": mode,
        "entry_blocks": blocks,
        "used_today": used,
        "daily_cap": settings.get("auto_max_daily_trades"),
        "min_score": settings.get("auto_min_score"),
        "last_fill": None if last is None else {"proposal_id": last[0], "symbol": last[1], "direction": last[2],
                                                "position_id": last[3], "ts_ms": last[4]},
        "recent": recent,
    }, decisions
