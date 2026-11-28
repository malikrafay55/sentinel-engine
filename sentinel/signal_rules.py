import json
import math

from .integrations import audit_management
from .models import utc_ms
from .paper import records, transaction

# Parameter bounds keep runtime arithmetic finite and thresholds meaningful.
CATALOG = {
    "price_velocity": ("momentum", "24h Price Move Strength",
        "Rewards larger price moves in the proposed direction.", 26,
        {"min_move_pct": (4.0, 0, 100), "equity_min_move_pct": (2.0, 0, 100)}),
    "trend_alignment": ("momentum", "Direction Alignment",
        "Rewards ideas that follow the direction of the day's move.", 18, {}),
    "volume_surge": ("volume", "Unusual Volume Surge",
        "Rewards high trading volume and can filter out low-volume movers.", 24,
        {"min_volume_ratio": (1.0, 0, 10)}),
    "range_anti_exhaustion": ("momentum", "Anti-Exhaustion Range Filter",
        "Rewards continuation away from the day's extremes.", 24,
        {"exhaustion_cutoff": (.94, .60, 1)}),
    "atr_volatility_stops": ("volatility", "ATR-Based Stop & Target Sizing",
        "Sets the distance to the stop using observed price swings and the target ratio.", 0,
        {"atr_mult": (1.5, .1, 10), "reward_risk": (2.0, .25, 10)}),
    "macro_regime": ("macro", "Market Mood Alignment",
        "Uses SPX, VIX, oil and DXY to favor the current market mood.", 25,
        {"vix_caution": (28, 1, 100)}),
    "news_catalysts": ("catalyst", "Breaking News Keyword Catalysts",
        "Recognizes meaningful news and weights the resulting idea.", 50,
        {"min_catalyst_score": (60, 0, 100)}),
    "sec_8k_filings": ("catalyst", "SEC Form 8-K Corporate Filings",
        "Lets timely SEC filings contribute to stock ideas.", 50, {}),
    "gap_chase_guard": ("risk_guard", "Overnight Gap-Chase Warning",
        "Flags stock ideas after a large gap from the previous close.", 0,
        {"gap_warn_pct": (5.0, 0, 100)}),
    "macro_event_guard": ("risk_guard", "Major Economic Event Guard",
        "Flags ideas near economic releases and can pause automatic paper entries.", 0,
        {"window_minutes": (30, 1, 120), "block_auto": (True, None, None)}),
    "rejection_cooldown": ("risk_guard", "Rejected Idea Cooldown",
        "Waits before showing another rejected idea for the same symbol and direction.", 0,
        {"cooldown_hours": (12, 0, 168)}),
}
TECHNICAL_KEYS = ("price_velocity", "trend_alignment", "volume_surge", "range_anti_exhaustion")


def defaults(key):
    category, label, description, weight, parameters = CATALOG[key]
    return {"key": key, "category": category, "label": label, "description": description,
            "enabled": True, "weight": weight, "params": {name: p[0] for name, p in parameters.items()}}


def default_rules():
    return {key: defaults(key) for key in CATALOG}


def seed_indicators(db, now):
    with transaction(db):
        db.executemany("""
            INSERT OR IGNORE INTO signal_indicators(key,category,label,description,weight,params_json,updated_ts_ms,updated_by)
            VALUES (?,?,?,?,?,?,?,'SYSTEM')
        """, [(key, row["category"], row["label"], row["description"], row["weight"], json.dumps(row["params"]), now)
              for key, row in default_rules().items()])


def indicators(db):
    result = default_rules()
    for row in records(db, "SELECT * FROM signal_indicators ORDER BY category,key"):
        if row["key"] in result:
            value = dict(row)
            value["enabled"] = bool(value["enabled"])
            value["params"] = json.loads(value.pop("params_json"))
            result[value["key"]] = value
    return result


def indicator_views(db):
    return sorted(indicators(db).values(), key=lambda row: (row["category"], row["key"]))


def indicator_change(db, op, key, payload):
    now = utc_ms()
    with transaction(db):
        if op == "reset":
            if payload != {}:
                raise ValueError("Expected an empty request.")
            db.executemany("""
                UPDATE signal_indicators SET enabled=1,weight=?,params_json=?,updated_ts_ms=?,updated_by='USER'
                WHERE key=?
            """, [(row["weight"], json.dumps(row["params"]), now, name) for name, row in default_rules().items()])
            audit_management(db, now, "INDICATORS_RESET", "indicator", None, "Signal indicators reset", {})
            return {"indicators": indicator_views(db)}
        if key not in CATALOG or key not in indicators(db):
            raise KeyError("Indicator not found")
        current = indicators(db)[key]
        if type(payload) is not dict or set(payload) - {"enabled", "weight", "params"}:
            raise ValueError("Unexpected indicator fields.")
        enabled = payload.get("enabled", current["enabled"])
        weight = payload.get("weight", current["weight"])
        changes = payload.get("params", {})
        parameters = CATALOG[key][4]
        if (type(enabled) is not bool or type(weight) not in (int,float) or not 0 <= weight <= 100
                or type(changes) is not dict or set(changes) - parameters.keys()):
            raise ValueError("Invalid indicator setting.")
        if CATALOG[key][3] == 0 and weight != 0:
            raise ValueError("This rule uses thresholds instead of score weights.")
        for name, value in changes.items():
            default, lower, upper = parameters[name]
            if type(default) is bool:
                if type(value) is not bool:
                    raise ValueError("This indicator option must be true or false.")
                continue
            if name == "window_minutes" and type(value) is not int:
                raise ValueError("The event window must be a whole number of minutes.")
            if type(value) not in (int,float) or not lower <= value <= upper or not math.isfinite(value):
                raise ValueError("Indicator threshold is outside its supported range.")
        params = {**current["params"], **changes}
        db.execute("""
            UPDATE signal_indicators SET enabled=?,weight=?,params_json=?,updated_ts_ms=?,updated_by='USER'
            WHERE key=?
        """, (int(enabled), weight, json.dumps(params, allow_nan=False), now, key))
        audit_management(db, now, "INDICATOR_UPDATED", "indicator", None, "Signal indicator updated",
                         {"key": key, "enabled": enabled, "weight": weight, "params": params})
        return indicators(db)[key]


def score_breakdown(rules, technical_fractions, macro, catalyst, catalyst_key):
    weighted = {key: technical_fractions.get(key, 0) * rules[key]["weight"] for key in TECHNICAL_KEYS
                if rules[key]["enabled"] and rules[key]["weight"] > 0}
    technical_weight = sum(rules[key]["weight"] for key in weighted)
    present = bool(catalyst)
    use_catalyst = present and rules[catalyst_key]["enabled"] and rules[catalyst_key]["weight"] > 0
    groups = {}
    if technical_weight:
        groups["technical"] = 35 if use_catalyst else 75
    if rules["macro_regime"]["enabled"] and rules["macro_regime"]["weight"] > 0:
        groups["macro_regime"] = rules["macro_regime"]["weight"] * (.6 if use_catalyst else 1)
    if use_catalyst:
        groups[catalyst_key] = rules[catalyst_key]["weight"]
    denom = sum(groups.values())
    points = {}
    if denom:
        if technical_weight:
            for key, value in weighted.items():
                points[key] = .92 * value * groups["technical"] / technical_weight * 100 / denom
        if "macro_regime" in groups:
            points["macro_regime"] = macro * groups["macro_regime"] / denom
        if use_catalyst:
            points[catalyst_key] = catalyst * groups[catalyst_key] / denom
    breakdown = [{"key": key, "label": row["label"], "points": round(points.get(key, 0), 4),
                  "weight": row["weight"], "params": row["params"]}
                 for key, row in rules.items() if row["enabled"] and (key in points or row["weight"] == 0)]
    return round(min(100, max(0, sum(points.values()))), 2), breakdown


def recorded_breakdown(details, expected_score):
    if "indicator_breakdown" in details:
        return details["indicator_breakdown"]
    # Phase 12C recorded these raw points before indicator weights were editable.
    components = details.get("components")
    keys = ("momentum", "alignment", "volume", "range_quality", "macro", "catalyst")
    if not isinstance(components, dict) or any(type(components.get(k)) not in (int,float) for k in keys):
        return []
    fractions = {key: components[raw] / cap for key, raw, cap in
                 zip(TECHNICAL_KEYS, keys[:4], (26,18,24,24), strict=True)}
    score, points = score_breakdown(default_rules(), fractions, components["macro"],
                                    components["catalyst"], "news_catalysts")
    return points if abs(score - expected_score) <= .01 else []
