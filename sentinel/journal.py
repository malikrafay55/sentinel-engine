"""Execution telemetry, signal calibration, AUTO readiness and the trade journal.

Everything here is advisory. Nothing in this module changes execution settings.
"""
import json
import math

from .desk import Conflict
from .paper import records

TAGS = ("Clean Setup", "Good Discipline", "News Shock", "Chased Entry", "Tight Stop",
        "Early Exit", "Held Too Long", "Liquidation Lesson")
MAX_TAGS = 5
MAX_NOTE = 500
LOW_SAMPLE = 30      # Below this, every metric is labelled low sample.
MIN_RATE_SAMPLE = 10  # Below this, hit rates are withheld and only counts are shown.
READY_TRADES = 30
READY_PROFIT_FACTOR = 1.15
READY_MAX_DRAWDOWN_PCT = 10.0
CORE_ADAPTERS = ("crypto_spot", "crypto_perp", "crypto_mark", "macro", "equity_watchlist", "crypto_movers")
FEED_STALE_MS = 15 * 60_000
TRIGGERS = ("CATALYST", "CONFLUENCE", "MOVER", "TECHNICAL", "MANUAL")
SCORE_BUCKETS = (("<70", None, 70), ("70-79", 70, 80), ("80-89", 80, 90), ("90+", 90, None))
DECISIONS = ("APPROVED", "REJECTED", "EXPIRED")
LIVE_SOURCE = "live_bbo"


def has_journal(db):
    return any(row[1] == "journal_tags_json" for row in db.execute("PRAGMA table_info(paper_positions)"))


def fill_telemetry(row, entry_price, meta, now):
    """Telemetry for a proposal that just filled. `row` is the proposal as read before the fill."""
    sign = 1 if row["direction"] == "LONG" else -1
    approval = None
    if row["execution_origin"] in {"MANUAL", "DISCRETIONARY"} and row["decided_ts_ms"] is not None:
        approval = max(0, now - row["decided_ts_ms"])
    return {
        "approval_to_fill_ms": approval,
        "ref_to_fill_drift_bps": sign * (entry_price - row["ref_price"]) / row["ref_price"] * 10_000,
        "entry_quote_source": meta["quote_source"] if meta else None,
        "entry_quote_age_ms": max(0, meta["quote_age_ms"]) if meta and meta.get("quote_age_ms") is not None else None,
    }


def record_fill_telemetry(db, position_id, telemetry):
    db.execute("""
        UPDATE paper_positions SET approval_to_fill_ms=?,ref_to_fill_drift_bps=?,
            entry_quote_source=?,entry_quote_age_ms=? WHERE id=?
    """, (telemetry["approval_to_fill_ms"], telemetry["ref_to_fill_drift_bps"],
          telemetry["entry_quote_source"], telemetry["entry_quote_age_ms"], position_id))


def _mean(values):
    values = [value for value in values if value is not None]
    return (math.fsum(values) / len(values) if values else None), len(values)


def execution_quality(db, starting_balance, season_id=None):
    scope, params = ("", ()) if season_id is None else (" AND season_id=?", (season_id,))
    measured = records(db, f"""
        SELECT approval_to_fill_ms,ref_to_fill_drift_bps,entry_quote_source,entry_quote_age_ms
        FROM paper_positions WHERE entry_quote_source IS NOT NULL{scope}
    """, params)
    approval, approval_n = _mean(row["approval_to_fill_ms"] for row in measured)
    drift, drift_n = _mean(row["ref_to_fill_drift_bps"] for row in measured)
    age, age_n = _mean(row["entry_quote_age_ms"] for row in measured)
    fees, funding = db.execute(f"SELECT TOTAL(fees_usd),TOTAL(funding_usd) FROM paper_positions WHERE 1{scope}",
                               params).fetchone()
    count = len(measured)
    return {
        "sample_count": count, "low_sample": count < LOW_SAMPLE,
        "avg_approval_to_fill_ms": approval, "approval_sample_count": approval_n,
        "avg_drift_bps": drift, "drift_sample_count": drift_n,
        "avg_quote_age_ms": age, "quote_age_sample_count": age_n,
        "delayed_fill_pct": 100 * sum(row["entry_quote_source"] != LIVE_SOURCE for row in measured) / count
        if count else None,
        "total_fees_usd": fees, "total_funding_usd": funding,
        # Fees are a cost; received funding offsets it. Positive drag means the account paid.
        "fee_funding_drag_pct": 100 * (fees - funding) / starting_balance if starting_balance else None,
        "drift_is_simulated": True,
    }


CLASSIFIED = """
    WITH classified AS (
        SELECT o.*, CASE
            -- Only approvals that went through; a FAILED approval never became a trade.
            WHEN p.execution_origin='MANUAL' AND p.status IN ('APPROVED','EXECUTED') THEN 'APPROVED'
            WHEN p.status='REJECTED' THEN 'REJECTED'
            WHEN p.status='EXPIRED' THEN 'EXPIRED'
        END AS decision
        FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id
        WHERE p.execution_origin IS NOT 'AUTO'
    )
    SELECT trigger_type,composite_score,decision,hypothetical_outcome,eval_4h_pct,eval_24h_ts_ms,
           mfe_pct,mae_pct,last_checked_ts_ms
    FROM classified WHERE decision IS NOT NULL
"""


def _group(rows):
    resolved = [row for row in rows if row["hypothetical_outcome"] in {"TARGET_HIT", "STOP_HIT"}
                or row["eval_24h_ts_ms"] is not None]
    checked = [row for row in rows if row["last_checked_ts_ms"] is not None]
    rates = len(resolved) >= MIN_RATE_SAMPLE

    def share(outcome):
        return 100 * sum(row["hypothetical_outcome"] == outcome for row in resolved) / len(resolved) if rates else None

    return {
        "count": len(rows), "resolved_count": len(resolved),
        "low_sample": len(resolved) < LOW_SAMPLE, "rates_withheld": not rates,
        "target_hit_pct": share("TARGET_HIT"), "stop_hit_pct": share("STOP_HIT"),
        "avg_4h_pct": _mean(row["eval_4h_pct"] for row in rows)[0] if rates else None,
        "avg_mfe_pct": _mean(row["mfe_pct"] for row in checked)[0] if rates else None,
        "avg_mae_pct": _mean(row["mae_pct"] for row in checked)[0] if rates else None,
    }


def bucket(score):
    return next(label for label, low, high in SCORE_BUCKETS
                if (low is None or score >= low) and (high is None or score < high))


def calibration(db):
    rows = records(db, CLASSIFIED)
    return {
        "by_trigger": [{"trigger_type": key, **_group([r for r in rows if r["trigger_type"] == key])}
                       for key in TRIGGERS],
        "by_score_bucket": [{"bucket": label, **_group([r for r in rows if bucket(r["composite_score"]) == label])}
                            for label, _, _ in SCORE_BUCKETS],
        "by_decision": [{"decision": key, **_group([r for r in rows if r["decision"] == key])} for key in DECISIONS],
        "low_sample_threshold": LOW_SAMPLE, "rate_threshold": MIN_RATE_SAMPLE,
    }


def auto_readiness(account, scorecard, feed_health, now):
    """Advisory checklist for AUTO. It never blocks the operator and never changes settings."""
    trades = scorecard.get("trades_total") or 0
    net = scorecard.get("net_pnl_total_usd") or 0
    factor = scorecard.get("profit_factor")
    no_losses = trades > 0 and not scorecard.get("losses") and net > 0
    edge = trades >= READY_TRADES and net > 0 and (
        (factor is not None and factor >= READY_PROFIT_FACTOR) or no_losses)
    drawdown = account.get("drawdown_pct")
    halted = account.get("halted_ts_ms")
    health = {row["adapter_name"]: row for row in feed_health}
    unhealthy = []
    for name in CORE_ADAPTERS:
        row = health.get(name)
        if row is None:
            unhealthy.append(f"{name} has not reported")
        elif row["status"] != "ok":
            unhealthy.append(f"{name} is {row['status']}")
        elif row["last_ok_ts_ms"] is None or now - row["last_ok_ts_ms"] > FEED_STALE_MS:
            unhealthy.append(f"{name} has had no good update for 15 minutes")
    factor_text = "no losses yet" if factor is None else f"profit factor {factor:.2f}"
    checks = [
        {"key": "forward_sample", "label": "Closed paper trades", "passed": trades >= READY_TRADES,
         "detail": f"{trades} of {READY_TRADES} closed trades"},
        {"key": "positive_edge", "label": "Positive edge", "passed": edge,
         "detail": (f"Net {net:+,.2f} USD, {factor_text}" if trades >= READY_TRADES
                    else f"Needs {READY_TRADES} closed trades first. So far net {net:+,.2f} USD, {factor_text}")},
        {"key": "drawdown_healthy", "label": "Drawdown", "passed": halted is None and drawdown is not None
         and drawdown < READY_MAX_DRAWDOWN_PCT,
         "detail": "Circuit breaker latched" if halted is not None else
         ("No drawdown reading" if drawdown is None else f"{drawdown:.2f}% (limit under {READY_MAX_DRAWDOWN_PCT:.0f}%)")},
        {"key": "feeds_healthy", "label": "Core data feeds", "passed": not unhealthy,
         "detail": "; ".join(unhealthy) if unhealthy else "All core feeds updated in the last 15 minutes"},
    ]
    return {"ready": all(check["passed"] for check in checks), "checks": checks, "advisory": True}


def _tags(value):
    if not isinstance(value, list) or len(value) > MAX_TAGS:
        raise ValueError(f"tags must be a list of at most {MAX_TAGS} items")
    if any(not isinstance(tag, str) or tag not in TAGS for tag in value):
        raise ValueError("unknown journal tag")
    if len(set(value)) != len(value):
        raise ValueError("duplicate journal tag")
    return [tag for tag in TAGS if tag in value]


def _note(value):
    if not isinstance(value, str) or len(value) > MAX_NOTE or "\x00" in value:
        raise ValueError(f"note must be text of at most {MAX_NOTE} characters")
    return value.strip()


def update_journal(db, now, ident, payload, audit):
    if type(payload) is not dict or not payload or set(payload) - {"tags", "note"}:
        raise ValueError("JSON object must contain tags and/or note only")
    row = db.execute("SELECT status,journal_tags_json,journal_note FROM paper_positions WHERE id=?",
                     (ident,)).fetchone()
    if row is None:
        raise KeyError("position not found")
    if row[0] != "CLOSED":
        raise Conflict("only closed trades can be journaled")
    before = {"tags": json.loads(row[1]), "note": row[2]}
    after = {"tags": _tags(payload["tags"]) if "tags" in payload else before["tags"],
             "note": _note(payload["note"]) if "note" in payload else before["note"]}
    db.execute("UPDATE paper_positions SET journal_tags_json=?,journal_note=? WHERE id=?",
               (json.dumps(after["tags"]), after["note"], ident))
    audit(db, now, "USER", "POSITION_JOURNAL_UPDATED", "position", ident, "Trade journal updated",
          before=before, after=after)
    return {"id": ident, "journal_tags": after["tags"], "journal_note": after["note"]}
