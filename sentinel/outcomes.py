"""Observe proposal outcomes without using fills or changing trading settings."""
import math
import re

from .paper import records, transaction

HOUR = 3_600_000
HORIZONS = (1, 4, 24)


def observed_prices(db, runtime_quotes, now):
    prices = {}
    for row in records(db, """
        SELECT symbol,price,received_ts_ms FROM radar_crypto_movers
        WHERE received_ts_ms BETWEEN ? AND ?
    """, (now - 120_000, now)):
        prices[row["symbol"], "perp"] = row["price"], row["received_ts_ms"]
    for row in records(db, """
        SELECT symbol,price,source_ts_ms FROM equity_quotes q
        WHERE q.received_ts_ms BETWEEN ? AND ? AND q.market_state<>'CLOSED'
          AND q.source_ts_ms BETWEEN ? AND ?
          AND q.id=(SELECT id FROM equity_quotes WHERE symbol=q.symbol
                    ORDER BY received_ts_ms DESC,id DESC LIMIT 1)
    """, (now - 360_000, now, now - 1_200_000, now)):
        prices[row["symbol"], "equity_sim"] = row["price"], row["source_ts_ms"]
    for key, quote in runtime_quotes.items():
        source = quote.source_ts_ms if quote.source_ts_ms is not None else quote.received_ts_ms
        if (not quote.is_delayed and 0 <= now - quote.received_ts_ms <= 15_000
                and 0 <= now - source <= 15_000):
            prices[key] = (quote.bid + quote.ask) / 2, source
    return prices


def pending_outcomes(db, now):
    return records(db, """
        SELECT * FROM proposal_outcomes WHERE created_ts_ms BETWEEN ? AND ?
            AND (hypothetical_outcome='OPEN' OR eval_1h_ts_ms IS NULL
                 OR eval_4h_ts_ms IS NULL OR eval_24h_ts_ms IS NULL)
    """, (now - 25 * HOUR, now))

def missing_perp_horizons(db, runtime_quotes, now):
    due = {
        row["symbol"] for row in pending_outcomes(db, now)
        if row["market_type"] == "perp" and any(
            row[f"eval_{hours}h_ts_ms"] is None and
            0 <= now - (row["created_ts_ms"] + hours * HOUR) <= HOUR
            for hours in HORIZONS
        )
    }
    if not due:
        return set()
    prices = observed_prices(db, runtime_quotes, now)
    return {symbol for symbol in due if (symbol, "perp") not in prices}


def evaluate_outcomes(db, runtime_quotes, now, fallback_prices=None):
    with transaction(db):
        pending = pending_outcomes(db, now)
        if not pending:
            return
        prices = {**(fallback_prices or {}), **observed_prices(db, runtime_quotes, now)}
        for row in pending:
            sample = prices.get((row["symbol"], row["market_type"]))
            created = row["created_ts_ms"]
            updates = {}
            if sample and sample[1] > max(created, row["last_checked_ts_ms"] or 0):
                price, observed = sample
                sign = 1 if row["direction"] == "LONG" else -1
                move = 100 * sign * (price / row["ref_price"] - 1)
                updates["last_checked_ts_ms"] = observed
                if observed <= created + 24 * HOUR:
                    updates.update(mfe_pct=max(row["mfe_pct"], move), mae_pct=min(row["mae_pct"], move))
                    if row["hypothetical_outcome"] == "OPEN":
                        if sign * (price - row["stop_loss"]) <= 0:
                            updates.update(hypothetical_outcome="STOP_HIT", resolved_ts_ms=observed)
                        elif sign * (price - row["take_profit"]) >= 0:
                            updates.update(hypothetical_outcome="TARGET_HIT", resolved_ts_ms=observed)
                for hours in HORIZONS:
                    field = f"eval_{hours}h"
                    # An observation must be near the horizon, and can only populate it once.
                    if row[field + "_ts_ms"] is None and 0 <= observed - (created + hours * HOUR) <= HOUR:
                        updates.update({field + "_price": price, field + "_pct": move, field + "_ts_ms": observed})
            if (row["hypothetical_outcome"] == "OPEN" and "hypothetical_outcome" not in updates
                    and now >= created + 24 * HOUR):
                updates.update(hypothetical_outcome="EXPIRED_FLAT", resolved_ts_ms=created + 24 * HOUR)
            if updates:
                # Column names are literals or generated from the fixed HORIZONS tuple.
                assignment = ", ".join(f"{key}=?" for key in updates)
                db.execute(f"UPDATE proposal_outcomes SET {assignment} WHERE proposal_id=?",
                           (*updates.values(), row["proposal_id"]))


def outcome_summary(db):
    return [dict(row) for row in records(db, """
        WITH classified AS (
            SELECT o.*, CASE
                WHEN p.execution_origin='MANUAL' AND p.status IN ('APPROVED','EXECUTED') THEN 'APPROVED'
                WHEN p.status='REJECTED' THEN 'REJECTED'
                WHEN p.status='EXPIRED' THEN 'EXPIRED'
            END AS decision
            FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id
            WHERE p.execution_origin IS NOT 'AUTO'
        )
        SELECT trigger_type,decision,COUNT(*) AS count,
            COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                             OR eval_24h_ts_ms IS NOT NULL) AS resolved_count,
            100.0*COUNT(*) FILTER (WHERE hypothetical_outcome='TARGET_HIT') /
                COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                                 OR eval_24h_ts_ms IS NOT NULL) AS target_hit_pct,
            100.0*COUNT(*) FILTER (WHERE hypothetical_outcome='STOP_HIT') /
                COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                                 OR eval_24h_ts_ms IS NOT NULL) AS stop_hit_pct,
            AVG(eval_4h_pct) AS avg_4h_pct,
            AVG(mfe_pct) FILTER (WHERE last_checked_ts_ms IS NOT NULL) AS avg_mfe_pct,
            AVG(mae_pct) FILTER (WHERE last_checked_ts_ms IS NOT NULL) AS avg_mae_pct
        FROM classified WHERE decision IS NOT NULL
        GROUP BY trigger_type,decision ORDER BY trigger_type,decision
    """)]


# What-if calibration: replay past proposal outcomes under different filters. Read only.
SIM_TRIGGERS = ("CATALYST", "CONFLUENCE", "MOVER", "TECHNICAL", "MANUAL")
SIM_ASSETS = ("crypto", "equity", "commodity")
SIM_DIRECTIONS = ("LONG", "SHORT")
SIM_SYMBOL = re.compile(r"[A-Z0-9^.=_-]{1,20}")
SIM_LOW_SAMPLE = 30
SIM_DEFAULTS = {"min_score": 0.0, "triggers": [], "asset_classes": [], "directions": [], "exclude_gap_warning": False,
                "exclude_event_risk": False, "require_ai_verdict": False, "lookback_days": None,
                "exclude_symbols": [], "risk_per_trade_pct": 1.0, "cost_bps_roundtrip": 14.0}
DAY = 86_400_000


def _number(payload, key, low, high):
    value = payload[key]
    if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
        raise ValueError(f"{key} must be a number from {low:g} to {high:g}")
    return float(value)


def _subset(payload, key, allowed, limit=None):
    value = payload[key]
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value) or len(set(value)) != len(value):
        raise ValueError(f"{key} must be a list of distinct strings")
    if allowed is not None and set(value) - set(allowed):
        raise ValueError(f"{key} may only contain {', '.join(allowed)}")
    if limit is not None and len(value) > limit:
        raise ValueError(f"{key} may hold at most {limit} entries")
    return value


def simulation_filters(payload):
    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object.")
    unknown = set(payload) - set(SIM_DEFAULTS)
    if unknown:
        raise ValueError("Unknown filter: " + ", ".join(sorted(unknown)))
    filters = {**SIM_DEFAULTS, **payload}
    out = {"min_score": _number(filters, "min_score", 0, 100),
           "risk_per_trade_pct": _number(filters, "risk_per_trade_pct", .1, 2),
           "cost_bps_roundtrip": _number(filters, "cost_bps_roundtrip", 0, 100),
           "triggers": _subset(filters, "triggers", SIM_TRIGGERS),
           "asset_classes": _subset(filters, "asset_classes", SIM_ASSETS),
           "directions": _subset(filters, "directions", SIM_DIRECTIONS),
           "exclude_symbols": _subset(filters, "exclude_symbols", None, 50)}
    if any(not SIM_SYMBOL.fullmatch(symbol) for symbol in out["exclude_symbols"]):
        raise ValueError("exclude_symbols must be uppercase symbols")
    for key in ("exclude_gap_warning", "exclude_event_risk", "require_ai_verdict"):
        if type(filters[key]) is not bool:
            raise ValueError(f"{key} must be true or false")
        out[key] = filters[key]
    lookback = filters["lookback_days"]
    if lookback is not None and (type(lookback) is not int or not 1 <= lookback <= 365):
        raise ValueError("lookback_days must be an integer from 1 to 365, or null for all history")
    out["lookback_days"] = lookback
    return out


def _net_r(row, cost_bps):
    risk = abs(row["ref_price"] - row["stop_loss"])
    if row["ref_price"] <= 0 or risk <= 0:
        return None
    stop_pct = risk / row["ref_price"] * 100
    cost_r = (cost_bps / 100) / stop_pct
    outcome = row["hypothetical_outcome"]
    gross = (abs(row["take_profit"] - row["ref_price"]) / risk if outcome == "TARGET_HIT" else
             -1.0 if outcome == "STOP_HIT" else (row["eval_24h_pct"] or 0.0) / stop_pct)
    return gross - cost_r


def _summary(cohort, risk_pct, cost_bps):
    resolved = [row for row in cohort if row["hypothetical_outcome"] != "OPEN"]
    scored = [(row, _net_r(row, cost_bps)) for row in resolved]
    valid = [(row, value) for row, value in scored if value is not None]
    count = len(valid)
    streak = worst = 0
    for _, value in valid:
        streak = streak + 1 if value < 0 else 0
        worst = max(worst, streak)
    hits = sum(row["hypothetical_outcome"] == "TARGET_HIT" for row, _ in valid)
    total = math.fsum(value for _, value in valid)

    def mean(key):
        values = [row[key] for row, _ in valid if row[key] is not None]
        return math.fsum(values) / len(values) if values else None

    return {
        "matched_total": len(cohort), "resolved_count": count, "still_open_count": len(cohort) - len(resolved),
        "invalid_bracket_count": len(resolved) - count,
        "target_hits": hits, "stop_hits": sum(row["hypothetical_outcome"] == "STOP_HIT" for row, _ in valid),
        "expired_flat": sum(row["hypothetical_outcome"] == "EXPIRED_FLAT" for row, _ in valid),
        "target_hit_rate_pct": 100 * hits / count if count else None,
        "avg_net_r": total / count if count else None, "total_net_r": total,
        "hypothetical_return_pct": total * risk_pct, "max_consecutive_losses": worst,
        "avg_mfe_pct": mean("mfe_pct"), "avg_mae_pct": mean("mae_pct"), "low_sample": count < SIM_LOW_SAMPLE,
    }


def simulate_calibration(db, filters, now):
    filters = simulation_filters(filters)
    since = None if filters["lookback_days"] is None else now - filters["lookback_days"] * DAY
    window = records(db, """
        SELECT o.proposal_id,o.symbol,o.direction,o.trigger_type,o.composite_score,o.ref_price,o.stop_loss,
               o.take_profit,o.created_ts_ms,o.eval_24h_pct,o.mfe_pct,o.mae_pct,o.hypothetical_outcome,
               p.asset_class,p.gap_warning,p.event_risk_warning,p.ai_verdict_json IS NOT NULL AS has_ai_verdict
        FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id
        WHERE (? IS NULL OR o.created_ts_ms>=?) AND o.created_ts_ms<=?
        ORDER BY o.created_ts_ms,o.proposal_id
    """, (since, since, now))
    window = [dict(row) for row in window]
    excluded = set(filters["exclude_symbols"])

    def keep(row):
        return (row["composite_score"] >= filters["min_score"]
                and (not filters["triggers"] or row["trigger_type"] in filters["triggers"])
                and (not filters["asset_classes"] or row["asset_class"] in filters["asset_classes"])
                and (not filters["directions"] or row["direction"] in filters["directions"])
                and not (filters["exclude_gap_warning"] and row["gap_warning"])
                and not (filters["exclude_event_risk"] and row["event_risk_warning"])
                and not (filters["require_ai_verdict"] and not row["has_ai_verdict"])
                and row["symbol"] not in excluded)

    cohort = [row for row in window if keep(row)]
    risk, cost = filters["risk_per_trade_pct"], filters["cost_bps_roundtrip"]
    result = _summary(cohort, risk, cost)
    baseline = _summary(window, risk, cost)
    by_trigger = {}
    for trigger in sorted({row["trigger_type"] for row in cohort}):
        part = _summary([row for row in cohort if row["trigger_type"] == trigger], risk, cost)
        by_trigger[trigger] = {key: part[key] for key in ("matched_total", "resolved_count", "target_hit_rate_pct",
                                                          "avg_net_r", "total_net_r", "low_sample")}

    def delta(key):
        return None if result[key] is None or baseline[key] is None else result[key] - baseline[key]

    return {**result, "filters": filters, "baseline": baseline, "by_trigger": by_trigger,
            "delta_vs_baseline": {key: delta(key) for key in ("target_hit_rate_pct", "avg_net_r",
                                                              "hypothetical_return_pct")},
            "generated_ts_ms": now,
            "method": "Hypothetical outcomes of past ideas, not fills: target = +target R, stop = -1R, "
                      "otherwise the 24h move in R, each less the round-trip cost in R."}
