"""Causal factor attribution over closed trade telemetry. Read only."""
import math

from .paper import active_season, records

DIMENSIONS = ("trigger_type", "score_bucket", "macro_state_entry", "vol_state_entry", "utc_session",
              "funding_crowding", "entry_drift_bucket", "stop_width_bucket", "leverage_bucket")
DIMENSION_LABELS = {"trigger_type": "Signal type", "score_bucket": "Score", "macro_state_entry": "Market mood at entry",
                    "vol_state_entry": "Volatility at entry", "utc_session": "Session", "funding_crowding": "Funding crowding",
                    "entry_drift_bucket": "Entry drift", "stop_width_bucket": "Stop width", "leverage_bucket": "Leverage"}
CROWDED_8H = 0.0005
MIN_LIFT_R = 0.05  # Smaller differences are noise, not drivers.


def score_bucket(score):
    if score is None:
        return None
    return "<70" if score < 70 else "70–79" if score < 80 else "80–89" if score < 90 else "90+"


def utc_session(hour):
    return ("Asia 00–08" if hour < 8 else "Europe 08–13" if hour < 13 else "US Open 13–17" if hour < 17
            else "US Afternoon 17–21" if hour < 21 else "Off-Hours 21–00")


def funding_crowding(row):
    rate = row["funding_rate_entry"]
    if row["market_type"] != "perp" or rate is None or abs(rate) < CROWDED_8H:
        return "Neutral / Non-Perp"
    crowd_long = rate > 0
    return "Crowded With Trade" if crowd_long == (row["direction"] == "LONG") else "Crowded Against Trade"


def drift_bucket(drift):
    if drift is None:
        return None
    return ("Favorable (<0 bps)" if drift < 0 else "Clean (0–5 bps)" if drift <= 5 else "Moderate (5–12 bps)"
            if drift <= 12 else "Chased (>12 bps)")


def stop_bucket(pct):
    return "Tight (<1.5%)" if pct < 1.5 else "Normal (1.5–3.0%)" if pct <= 3 else "Wide (>3.0%)"


def leverage_bucket(leverage):
    return "1x" if leverage <= 1 else "2x–5x" if leverage <= 5 else "6x–10x" if leverage <= 10 else ">10x"


def bucket_of(row, dimension):
    if dimension == "score_bucket":
        return score_bucket(row["composite_score"])
    if dimension == "utc_session":
        return utc_session(row["utc_hour_entry"])
    if dimension == "funding_crowding":
        return funding_crowding(row)
    if dimension == "entry_drift_bucket":
        return drift_bucket(row["entry_drift_bps"])
    if dimension == "stop_width_bucket":
        return stop_bucket(row["stop_distance_pct"])
    if dimension == "leverage_bucket":
        return leverage_bucket(row["leverage"])
    return row[dimension]


def confidence(n):
    return "LOW" if n < 10 else "MODERATE" if n < 30 else "HIGH"


def mean(values):
    values = [value for value in values if value is not None]
    return math.fsum(values) / len(values) if values else None


def stats(rows, overall):
    r = [row["realized_r"] for row in rows]
    gains, losses = math.fsum(x for x in r if x > 0), -math.fsum(x for x in r if x < 0)
    avg = mean(r)
    return {"trades": len(rows), "win_rate_pct": 100 * sum(x > 0 for x in r) / len(rows),
            "avg_net_r": avg, "total_net_r": math.fsum(r), "profit_factor": gains / losses if losses > 0 else None,
            "avg_mfe_r": mean(row["mfe_r"] for row in rows), "avg_mae_r": mean(row["mae_r"] for row in rows),
            "avg_cost_r": mean(row["cost_r"] for row in rows),
            "avg_hold_min": mean(row["hold_duration_sec"] / 60 for row in rows if row["hold_duration_sec"] is not None),
            "edge_lift_r": None if avg is None or overall is None else avg - overall, "confidence": confidence(len(rows))}


def sentence(dimension, bucket, item):
    head, _, inner = str(bucket).partition(" (")
    inner = inner.rstrip(")")
    name = {"trigger_type": f"{str(bucket).title()} ideas", "score_bucket": f"Scores {bucket}",
            "macro_state_entry": f"Entries in {str(bucket).replace('_', '-').title()} markets",
            "vol_state_entry": f"Entries in {str(bucket).lower()} volatility", "utc_session": f"{bucket} session entries",
            "funding_crowding": f"{bucket} entries", "entry_drift_bucket": f"{head} entries ({inner} drift)",
            "stop_width_bucket": f"{head} stops ({inner})", "leverage_bucket": f"{bucket} leverage"}[dimension]
    return (f"{name} averaged {item['avg_net_r']:+.2f}R across {item['trades']} trades "
            f"({item['edge_lift_r']:+.2f}R vs all trades)")


def compute_attribution(db, *, season_id=None, min_bucket_n=5):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='trade_telemetry'").fetchone():
        return None
    rows = [dict(row) for row in records(db, f"""
        SELECT * FROM trade_telemetry WHERE closed_ts_ms IS NOT NULL AND realized_r IS NOT NULL
        {"AND season_id=?" if season_id is not None else ""} ORDER BY closed_ts_ms, position_id
    """, (season_id,) if season_id is not None else ())]
    overall_avg = mean(row["realized_r"] for row in rows)
    result = {"season_id": season_id, "min_bucket_n": min_bucket_n,
              "overall": stats(rows, overall_avg) if rows else {"trades": 0}, "factors": {}}
    ranked = []
    for dimension in DIMENSIONS:
        groups = {}
        for row in rows:
            bucket = bucket_of(row, dimension)
            if bucket is not None:
                groups.setdefault(bucket, []).append(row)
        items = []
        for bucket, members in sorted(groups.items(), key=lambda pair: str(pair[0])):
            item = {"bucket": bucket, **stats(members, overall_avg)}
            items.append(item)
            if item["trades"] >= min_bucket_n and item["edge_lift_r"] is not None and abs(item["edge_lift_r"]) >= MIN_LIFT_R:
                ranked.append((dimension, bucket, item))
        result["factors"][dimension] = {"label": DIMENSION_LABELS[dimension], "buckets": items}

    def driver(entry):
        dimension, bucket, item = entry
        return {"dimension": dimension, "dimension_label": DIMENSION_LABELS[dimension], "bucket": bucket,
                "trades": item["trades"], "avg_net_r": item["avg_net_r"], "edge_lift_r": item["edge_lift_r"],
                "confidence": item["confidence"], "sentence": sentence(dimension, bucket, item)}

    helped = sorted((e for e in ranked if e[2]["edge_lift_r"] > 0),
                    key=lambda e: (-e[2]["edge_lift_r"] * min(e[2]["trades"], 30), e[0], str(e[1])))
    hurt = sorted((e for e in ranked if e[2]["edge_lift_r"] < 0),
                  key=lambda e: (e[2]["edge_lift_r"] * min(e[2]["trades"], 30), e[0], str(e[1])))
    result["top_helped"] = [driver(e) for e in helped[:5]]
    result["top_hurt"] = [driver(e) for e in hurt[:5]]

    stops = [row for row in rows if row["exit_reason"] in ("STOP_LOSS", "TRAILING_STOP")
             and row["stopped_before_reversal"] is not None]
    flipped = [row["realized_r"] for row in rows if row["regime_flipped_during_trade"]]
    stable = [row["realized_r"] for row in rows if not row["regime_flipped_during_trade"]]
    result["diagnostics"] = {
        "stop_outs_evaluated": len(stops),
        "stop_hunt_rate_pct": 100 * sum(row["stopped_before_reversal"] for row in stops) / len(stops) if stops else None,
        "avg_exit_efficiency_pct": mean(row["exit_efficiency_pct"] for row in rows),
        "regime_flip_impact_r": {"flipped_avg_r": mean(flipped), "stable_avg_r": mean(stable),
                                 "flipped_trades": len(flipped), "stable_trades": len(stable),
                                 "difference_r": None if not flipped or not stable else mean(flipped) - mean(stable)},
    }
    return result


def attribution_view(db, scope):
    if scope not in {"season", "all"}:
        raise ValueError("scope must be season or all")
    season = active_season(db) if scope == "season" else None
    result = compute_attribution(db, season_id=season["id"] if season else None)
    if result is None:
        raise ValueError("This database has no trade telemetry yet. Restart the engine to migrate it.")
    result["scope"] = scope
    return result
