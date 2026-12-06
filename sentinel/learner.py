"""Bounded self-improvement for the paper AUTO engine.

Every change is small (weights +/-3, min score +/-2, ATR stop +/-0.1), is learned on the oldest 70% of recent
closed trades only, must beat the current policy on the newest 30% it never saw, is stored as an immutable
revision, and rolls back automatically when live results under it fall clearly behind its parent.
"""
import copy
import json
import math

from .desk import Conflict, audit, settings
from .outcomes import SIM_DEFAULTS, _net_r
from .paper import desk_setting, records, transaction
from .signal_rules import CATALOG, TECHNICAL_KEYS, indicators, score_breakdown

PRIOR_WEIGHT = 15.0
SHADOW_WEIGHT = 0.35
SUPPRESS_N, SUPPRESS_R, SUPPRESS_MS = 15, -0.15, 7 * 86_400_000
PROBE_N, PROBE_R = 8, 0.08
TRAIN_SHARE = 0.7
MIN_TRADES = 15
WINDOW = 200
WEIGHT_STEP, WEIGHT_BOUNDS, LIFT = 3, (5, 45), 0.15
SCORE_STEP, SCORE_BOUNDS, KEEP_SHARE = 2, (65, 92), 0.40
ATR_STEP, ATR_BOUNDS = 0.1, (1.0, 2.5)
HOLDOUT_MIN, HOLDOUT_EDGE, STREAK_SLACK = 5, 0.02, 1
ROLLBACK_N, ROLLBACK_GAP, ROLLBACK_FLOOR = 15, 0.35, -4.5
EVALUATION_CRITERIA = {"minimum_trades": HOLDOUT_MIN, "minimum_edge_r": HOLDOUT_EDGE,
                       "allowed_extra_consecutive_losses": STREAK_SLACK}
ROLLBACK_CRITERIA = {"comparison_trades": ROLLBACK_N, "mean_shortfall_r": ROLLBACK_GAP,
                     "total_loss_floor_r": ROLLBACK_FLOOR}
RADAR_TRIGGERS = ("CATALYST", "CONFLUENCE", "MOVER", "TECHNICAL")


def has_learning(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='policy_revisions'").fetchone())


def bucket_key(trigger, asset, direction, macro):
    return f"{trigger}|{asset}|{direction}|{macro or 'UNKNOWN'}"


def current_params(db, now):
    rules = indicators(db)
    return {"indicator_weights": {key: rule["weight"] for key, rule in sorted(rules.items())
                                  if rule["enabled"] and rule["weight"] > 0},
            "auto_min_score": settings(db, now)["auto_min_score"],
            "stop_atr_mult": rules["atr_volatility_stops"]["params"]["atr_mult"],
            "bucket_rules": {}}


def revision_view(row):
    value = dict(row)
    for key in ("params_json", "diff_json", "validation_json"):
        value[key[:-5]] = json.loads(value.pop(key))
    return value


def active_revision(db):
    row = next(iter(records(db, "SELECT * FROM policy_revisions WHERE status='ACTIVE'")), None)
    return revision_view(row) if row else None


def revision(db, ident):
    row = next(iter(records(db, "SELECT * FROM policy_revisions WHERE id=?", (ident,))), None)
    if row is None:
        raise KeyError("Unknown policy revision.")
    return revision_view(row)


def _insert_revision(db, now, *, status, origin, parent, sample, params, diff, validation, summary):
    version = db.execute("SELECT COALESCE(MAX(version_number),0)+1 FROM policy_revisions").fetchone()[0]
    return db.execute("""
        INSERT INTO policy_revisions(version_number,created_ts_ms,status,origin,parent_revision_id,sample_trades,
            params_json,diff_json,validation_json,summary,activated_ts_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?)
    """, (version, now, status, origin, parent, sample, json.dumps(params, allow_nan=False, sort_keys=True),
          json.dumps(diff, allow_nan=False, sort_keys=True), json.dumps(validation, allow_nan=False, sort_keys=True),
          summary[:1000], now if status == "ACTIVE" else None)).lastrowid


def ensure_baseline_revision(db, now):
    """Snapshot today's parameters as version 1 the first time. Caller holds the transaction."""
    if db.execute("SELECT 1 FROM policy_revisions LIMIT 1").fetchone():
        return None
    params = current_params(db, now)
    params["bucket_rules"] = {row["bucket_key"]: _rule_view(row) for row in records(db, "SELECT * FROM setup_bucket_rules")}
    ident = _insert_revision(db, now, status="ACTIVE", origin="BASELINE", parent=None, sample=0, params=params, diff={},
                             validation={}, summary="Baseline: the parameters in use when learning was first enabled.")
    audit(db, now, "SYSTEM", "POLICY_BASELINE", "policy", ident, "Baseline policy recorded", version=1)
    return ident


# Data -------------------------------------------------------------------------------------------------------------
def telemetry_rows(db, limit=WINDOW, *, revision_id=None, since=None):
    clauses, params = ["closed_ts_ms IS NOT NULL", "realized_r IS NOT NULL", "trigger_type<>'STRATEGY'"], []
    if revision_id is not None:
        clauses.append("policy_revision_id=?")
        params.append(revision_id)
    if since is not None:
        clauses.append("closed_ts_ms>?")
        params.append(since)
    rows = [dict(row) for row in records(db, f"""
        SELECT * FROM (SELECT * FROM trade_telemetry WHERE {' AND '.join(clauses)}
                       ORDER BY closed_ts_ms DESC, position_id DESC LIMIT ?) ORDER BY closed_ts_ms, position_id
    """, (*params, limit))]
    for row in rows:
        row["contributions"] = json.loads(row["indicator_contributions_json"] or "{}")
        row["bucket"] = bucket_key(row["trigger_type"], row["asset_class"], row["direction"], row["macro_state_entry"])
    return rows


def shadow_rows(db, until):
    """Resolved outcomes of ideas that were never filled, with the market mood they were created in."""
    out = []
    for row in records(db, """
        SELECT o.ref_price,o.stop_loss,o.take_profit,o.hypothetical_outcome,o.eval_24h_pct,o.resolved_ts_ms,
               p.trigger_type,p.asset_class,p.direction,r.macro_state
        FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id
        LEFT JOIN regime_snapshots r ON r.id=p.regime_snapshot_id
        WHERE p.status<>'EXECUTED' AND o.hypothetical_outcome<>'OPEN' AND o.resolved_ts_ms<=?
    """, (until,)):
        value = _net_r(row, SIM_DEFAULTS["cost_bps_roundtrip"])
        if value is not None:
            out.append({"bucket": bucket_key(row["trigger_type"], row["asset_class"], row["direction"], row["macro_state"]),
                        "r": value})
    return out


# Empirical-Bayes buckets -----------------------------------------------------------------------------------------
def compute_bucket_rules(trades, shadows, now):
    groups = {}
    for row in trades:
        groups.setdefault(row["bucket"], ([], []))[0].append(row["realized_r"])
    for row in shadows:
        groups.setdefault(row["bucket"], ([], []))[1].append(row["r"])
    rules = {}
    for key, (executed, shadow) in sorted(groups.items()):
        shadow_weight = SHADOW_WEIGHT * len(shadow)
        # Shadow evidence may at most match the weight of real fills in the same bucket.
        scale = min(1.0, len(executed) / shadow_weight) if shadow_weight else 0.0
        weighted_n = len(executed) + shadow_weight * scale
        weighted_sum = math.fsum(executed) + SHADOW_WEIGHT * scale * math.fsum(shadow)
        raw = weighted_sum / weighted_n if weighted_n else 0.0
        shrunk = weighted_sum / (weighted_n + PRIOR_WEIGHT)
        if weighted_n >= SUPPRESS_N and shrunk <= SUPPRESS_R:
            action, mult, until = "SUPPRESSED", 0.0, now + SUPPRESS_MS
            reason = f"Shrunk expectancy {shrunk:+.2f}R over {weighted_n:.1f} weighted trades; auto-skipped for 7 days"
        elif weighted_n >= PROBE_N and shrunk < PROBE_R:
            action, mult, until = "PROBE_HALF", 0.5, None
            reason = f"Shrunk expectancy {shrunk:+.2f}R over {weighted_n:.1f} weighted trades; half size while it proves itself"
        else:
            action, mult, until = "NORMAL", 1.0, None
            reason = "Not enough evidence to change sizing" if weighted_n < PROBE_N else f"Shrunk expectancy {shrunk:+.2f}R"
        rules[key] = {"sample_executed": len(executed), "sample_shadow": len(shadow), "weighted_n": weighted_n,
                      "raw_avg_r": raw, "shrunk_avg_r": shrunk, "action": action, "size_multiplier": mult,
                      "suppress_until_ts_ms": until, "reason": reason}
    return rules


def _rule_view(row):
    return {key: row[key] for key in ("sample_executed", "sample_shadow", "raw_avg_r", "shrunk_avg_r", "action",
                                      "size_multiplier", "suppress_until_ts_ms", "reason")}


def write_bucket_rules(db, rules, now):
    db.execute("DELETE FROM setup_bucket_rules")
    db.executemany("""
        INSERT INTO setup_bucket_rules(bucket_key,sample_executed,sample_shadow,raw_avg_r,shrunk_avg_r,action,
            size_multiplier,suppress_until_ts_ms,updated_ts_ms,reason) VALUES (?,?,?,?,?,?,?,?,?,?)
    """, [(key, r["sample_executed"], r["sample_shadow"], r["raw_avg_r"], r["shrunk_avg_r"], r["action"],
           r["size_multiplier"], r["suppress_until_ts_ms"], now, r["reason"]) for key, r in rules.items()])


def update_bucket_rules(db, now):
    """Recompute bucket memory from every closed trade and unfilled idea. Caller holds the transaction."""
    rules = compute_bucket_rules(telemetry_rows(db, 10**9), shadow_rows(db, now), now)
    write_bucket_rules(db, rules, now)
    return rules


def bucket_rule(db, key, now):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='setup_bucket_rules'").fetchone():
        return None
    row = next(iter(records(db, "SELECT * FROM setup_bucket_rules WHERE bucket_key=?", (key,))), None)
    return dict(row) if row else None


def reset_bucket(db, now, key):
    with transaction(db):
        row = bucket_rule(db, key, now)
        if row is None:
            raise KeyError("Unknown setup bucket.")
        if row["action"] == "NORMAL":
            raise Conflict("This setup is already at normal size.")
        db.execute("""
            UPDATE setup_bucket_rules SET action='NORMAL',size_multiplier=1.0,suppress_until_ts_ms=NULL,updated_ts_ms=?,
                reason='Reset to normal by you' WHERE bucket_key=?
        """, (now, key))
        audit(db, now, "USER", "SETUP_BUCKET_RESET", "policy", None, f"{key} reset to normal",
              bucket_key=key, previous_action=row["action"])
        return bucket_rule(db, key, now)


# Scoring under a candidate policy --------------------------------------------------------------------------------
def rescore(row, old_weights, new_weights, rules):
    """The composite score this trade would have had under new weights, rebuilt from its recorded points."""
    contributions, composite = row["contributions"], row["composite_score"]
    if not contributions or composite is None or old_weights == new_weights:
        return composite
    try:
        tech = [k for k in TECHNICAL_KEYS if k in contributions and old_weights.get(k, 0) > 0]
        cats = [k for k, v in contributions.items() if k not in TECHNICAL_KEYS and k != "macro_regime"
                and old_weights.get(k, 0) > 0 and v > 0]
        use_cat = bool(cats)
        cat_key = cats[0] if cats else "news_catalysts"
        tech_w = math.fsum(old_weights[k] for k in tech)
        groups_t = (35 if use_cat else 75) if tech_w else 0
        macro_g = old_weights.get("macro_regime", 0) * (.6 if use_cat else 1) if "macro_regime" in contributions else 0
        cat_g = old_weights[cat_key] if use_cat else 0
        denom = groups_t + macro_g + cat_g
        if not denom:
            return composite
        fractions = {k: contributions[k] * tech_w * denom / (.92 * old_weights[k] * groups_t * 100) for k in tech}
        macro = contributions["macro_regime"] * denom / macro_g if macro_g else 0
        catalyst = contributions[cat_key] * denom / cat_g if use_cat else 0
        scenario = copy.deepcopy(rules)
        for key, rule in scenario.items():
            if key in new_weights:
                rule["weight"] = new_weights[key]
        return score_breakdown(scenario, fractions, macro, catalyst, cat_key)[0]
    except (KeyError, ZeroDivisionError, TypeError):
        return composite


def eligible(row, params, base_weights, rules):
    """Whether AUTO would have taken this trade under a policy: min score and bucket suppression.

    base_weights maps a revision id to the weights its trades were scored with (None: before any revision).
    """
    if row["trigger_type"] in RADAR_TRIGGERS and row["composite_score"] is not None:
        entry_weights = base_weights.get(row.get("policy_revision_id"), base_weights[None])
        if rescore(row, entry_weights, params["indicator_weights"], rules) < params["auto_min_score"]:
            return False
    rule = params.get("bucket_rules", {}).get(row["bucket"])
    return not (rule and rule["action"] == "SUPPRESSED")


def metrics(rows):
    values = [row["realized_r"] for row in rows]
    streak = worst = 0
    for value in values:
        streak = streak + 1 if value < 0 else 0
        worst = max(worst, streak)
    return {"trades": len(values), "avg_net_r": math.fsum(values) / len(values) if values else None,
            "total_net_r": math.fsum(values), "max_consecutive_losses": worst}


def mean(values):
    values = list(values)
    return math.fsum(values) / len(values) if values else None


# Learning cycle ----------------------------------------------------------------------------------------------------
def propose(train, current, base_weights, rules, shadows, now):
    candidate = copy.deepcopy(current)
    notes = []
    for key, weight in sorted(current["indicator_weights"].items()):
        points = [(row["contributions"][key], row["realized_r"]) for row in train if key in row["contributions"]]
        if len(points) < 6:
            continue
        points.sort(key=lambda item: item[0])
        half = len(points) // 2
        low, high = mean(r for _, r in points[:half]), mean(r for _, r in points[-half:])
        lift = high - low
        step = WEIGHT_STEP if lift >= LIFT else -WEIGHT_STEP if lift <= -LIFT else 0
        if step:
            lo, hi = min(WEIGHT_BOUNDS[0], weight), max(WEIGHT_BOUNDS[1], weight)
            new = max(lo, min(hi, weight + step))
            if new != weight:
                candidate["indicator_weights"][key] = new
                notes.append(f"{CATALOG[key][1] if key in CATALOG else key} weight {weight:g} to {new:g} "
                             f"(high-score half {lift:+.2f}R vs low half)")
    current_min = current["auto_min_score"]
    options = sorted({max(SCORE_BOUNDS[0], min(SCORE_BOUNDS[1], current_min + d)) for d in (-SCORE_STEP, 0, SCORE_STEP)})
    best, best_total = current_min, None
    for option in options:
        trial = {**candidate, "auto_min_score": option}
        kept = [row for row in train if eligible(row, trial, base_weights, rules)]
        if len(kept) < KEEP_SHARE * len(train):
            continue
        total = math.fsum(row["realized_r"] for row in kept)
        if best_total is None or total > best_total + 1e-12 or (abs(total - best_total) <= 1e-12 and option == current_min):
            best, best_total = option, total
    if best != current_min:
        candidate["auto_min_score"] = best
        notes.append(f"Auto min score {current_min} to {best}")
    stops = [row for row in train if row["exit_reason"] in ("STOP_LOSS", "TRAILING_STOP")
             and row["stopped_before_reversal"] is not None]
    winners = [row for row in train if row["realized_r"] > 0]
    mult = current["stop_atr_mult"]
    if len(stops) >= 8 and mean(row["stopped_before_reversal"] for row in stops) >= .45:
        new = round(min(ATR_BOUNDS[1], max(ATR_BOUNDS[0], mult + ATR_STEP)), 2)
        if new != mult:
            candidate["stop_atr_mult"] = new
            notes.append(f"ATR stop {mult:g}x to {new:g}x (stops often reversed after exit)")
    elif len(winners) >= 8 and abs(mean(row["mae_r"] for row in winners)) < .35 and mean(row["mfe_r"] for row in winners) >= 1.0:
        new = round(min(ATR_BOUNDS[1], max(ATR_BOUNDS[0], mult - ATR_STEP)), 2)
        if new != mult:
            candidate["stop_atr_mult"] = new
            notes.append(f"ATR stop {mult:g}x to {new:g}x (winners barely went against the entry)")
    candidate["bucket_rules"] = compute_bucket_rules(train, shadows, now)
    changed_buckets = sorted(key for key, rule in candidate["bucket_rules"].items()
                             if rule["action"] != current.get("bucket_rules", {}).get(key, {}).get("action", "NORMAL"))
    for key in changed_buckets:
        notes.append(f"Setup {key} to {candidate['bucket_rules'][key]['action'].replace('_', ' ').lower()}")
    return candidate, notes


def diff(old, new):
    out = {}
    for key in ("auto_min_score", "stop_atr_mult"):
        if old[key] != new[key]:
            out[key] = {"from": old[key], "to": new[key]}
    weights = {k: {"from": old["indicator_weights"].get(k), "to": v} for k, v in new["indicator_weights"].items()
               if old["indicator_weights"].get(k) != v}
    if weights:
        out["indicator_weights"] = weights
    buckets = {k: {"from": old.get("bucket_rules", {}).get(k, {}).get("action", "NORMAL"), "to": v["action"]}
               for k, v in new["bucket_rules"].items()
               if old.get("bucket_rules", {}).get(k, {}).get("action", "NORMAL") != v["action"]}
    if buckets:
        out["bucket_rules"] = buckets
    return out


def run_learning_cycle(db, now, *, force=False):
    """One bounded learning pass. Returns a result dict, or None when it is not time yet."""
    if not has_learning(db):
        return None
    with transaction(db):
        current_settings = settings(db, now)
        if not force and not current_settings.get("auto_self_improve_enabled"):
            return None
        ensure_baseline_revision(db, now)
        active = active_revision(db)
        since = db.execute("SELECT count(*) FROM trade_telemetry WHERE closed_ts_ms>? AND realized_r IS NOT NULL",
                           (active["activated_ts_ms"],)).fetchone()[0]
        if not force and since < current_settings["learning_cycle_trades"]:
            return None
        rows = telemetry_rows(db)
        result = {"status": "NO_CHANGE", "trades": len(rows), "trades_since_active": since, "active_revision_id": active["id"]}
        if len(rows) < MIN_TRADES:
            result["reason"] = f"Needs at least {MIN_TRADES} closed trades; have {len(rows)}"
            audit(db, now, "SYSTEM", "LEARNING_CYCLE_NO_CHANGE", "policy", active["id"], result["reason"], validation=result)
            return result
        cut = int(len(rows) * TRAIN_SHARE)
        train, holdout = rows[:cut], rows[cut:]
        rules = indicators(db)
        current = {**current_params(db, now), "bucket_rules": active["params"].get("bucket_rules", {})}
        # Each trade's points were computed with the weights active when it was taken.
        base_weights = {row["id"]: json.loads(row["params_json"])["indicator_weights"]
                        for row in records(db, "SELECT id,params_json FROM policy_revisions")}
        baseline = db.execute("SELECT id FROM policy_revisions WHERE version_number=1").fetchone()
        base_weights[None] = base_weights.get(baseline[0]) if baseline else current["indicator_weights"]
        shadows = shadow_rows(db, train[-1]["closed_ts_ms"])
        candidate, notes = propose(train, current, base_weights, rules, shadows, now)
        changes = diff(current, candidate)
        cur_hold = metrics([row for row in holdout if eligible(row, current, base_weights, rules)])
        cand_hold = metrics([row for row in holdout if eligible(row, candidate, base_weights, rules)])
        validation = {"train_trades": len(train), "holdout_trades": len(holdout),
                      "train_window": [train[0]["closed_ts_ms"], train[-1]["closed_ts_ms"]],
                      "holdout_window": [holdout[0]["closed_ts_ms"], holdout[-1]["closed_ts_ms"]],
                      "current_holdout": cur_hold, "candidate_holdout": cand_hold, "notes": notes}
        accepted = bool(changes) and cand_hold["trades"] >= HOLDOUT_MIN and cand_hold["avg_net_r"] is not None and (
            cur_hold["avg_net_r"] is None or cand_hold["avg_net_r"] >= cur_hold["avg_net_r"] + HOLDOUT_EDGE) and (
            cand_hold["max_consecutive_losses"] <= cur_hold["max_consecutive_losses"] + STREAK_SLACK)
        validation.update(accepted=accepted, evaluation_criteria=EVALUATION_CRITERIA,
                          rollback_criteria=ROLLBACK_CRITERIA)
        result["validation"] = validation
        if not accepted:
            result["reason"] = ("No parameter moved enough to change" if not changes
                                else "The change did not beat the current policy on the newest 30% of trades")
            audit(db, now, "SYSTEM", "LEARNING_CYCLE_NO_CHANGE", "policy", active["id"], result["reason"],
                  validation=validation, proposed_diff=changes)
            return result
        summary = (f"Learned from {len(train)} trades, checked on the newest {len(holdout)}: holdout "
                   f"{cand_hold['avg_net_r']:+.2f}R vs {cur_hold['avg_net_r'] if cur_hold['avg_net_r'] is not None else 0:+.2f}R "
                   f"per trade. " + "; ".join(notes))
        ident = _insert_revision(db, now, status="PROPOSED", origin="LEARNER", parent=active["id"], sample=len(rows),
                                 params=candidate, diff=changes, validation=validation, summary=summary)
        result.update(status="PROPOSED", revision_id=ident, diff=changes, summary=summary)
        if current_settings["learning_apply_mode"] == "AUTO_APPLY":
            _activate(db, ident, now, "SYSTEM")
            result["status"] = "ACTIVATED"
        else:
            audit(db, now, "SYSTEM", "POLICY_PROPOSED", "policy", ident, summary[:300], diff=changes)
        return result


# Activation and rollback -------------------------------------------------------------------------------------------
def _write_params(db, params, now, actor):
    for key, weight in params["indicator_weights"].items():
        if not db.execute("UPDATE signal_indicators SET weight=?,updated_ts_ms=?,updated_by=? WHERE key=?",
                          (weight, now, actor, key)).rowcount and key in CATALOG:
            category, label, description, _, parameters = CATALOG[key]
            db.execute("""
                INSERT INTO signal_indicators(key,category,label,description,enabled,weight,params_json,updated_ts_ms,updated_by)
                VALUES (?,?,?,?,1,?,?,?,?)
            """, (key, category, label, description, weight,
                  json.dumps({name: p[0] for name, p in parameters.items()}), now, actor))
    rules = indicators(db)
    stops = {**rules["atr_volatility_stops"]["params"], "atr_mult": params["stop_atr_mult"]}
    if not db.execute("UPDATE signal_indicators SET params_json=?,updated_ts_ms=?,updated_by=? WHERE key='atr_volatility_stops'",
                      (json.dumps(stops), now, actor)).rowcount:
        category, label, description, weight, _ = CATALOG["atr_volatility_stops"]
        db.execute("""
            INSERT INTO signal_indicators(key,category,label,description,enabled,weight,params_json,updated_ts_ms,updated_by)
            VALUES ('atr_volatility_stops',?,?,?,1,?,?,?,?)
        """, (category, label, description, weight, json.dumps(stops), now, actor))
    db.execute("UPDATE runtime_settings SET value_json=?,updated_ts_ms=?,updated_by=? WHERE key='auto_min_score'",
               (json.dumps(int(params["auto_min_score"])), now, actor))
    write_bucket_rules(db, params.get("bucket_rules", {}), now)


def _activate(db, ident, now, actor, event="POLICY_ACTIVATED"):
    target = revision(db, ident)
    if target["status"] == "ACTIVE":
        raise Conflict("This revision is already active.")
    if target["status"] == "REJECTED":
        raise Conflict("Rejected revisions cannot be activated.")
    if target["origin"] == "LEARNER" and not (
        target["validation"].get("accepted") is True
        and target["validation"].get("evaluation_criteria") == EVALUATION_CRITERIA
        and target["validation"].get("rollback_criteria") == ROLLBACK_CRITERIA
    ):
        raise Conflict("This learned revision needs a fresh learning cycle with recorded evaluation and rollback criteria.")
    previous = active_revision(db)
    if previous:
        db.execute("UPDATE policy_revisions SET status='SUPERSEDED',deactivated_ts_ms=? WHERE id=?", (now, previous["id"]))
    db.execute("UPDATE policy_revisions SET status='ACTIVE',activated_ts_ms=?,deactivated_ts_ms=NULL WHERE id=?", (now, ident))
    _write_params(db, target["params"], now, actor)
    audit(db, now, actor, event, "policy", ident, f"Policy v{target['version_number']} active",
          previous_revision_id=previous["id"] if previous else None, diff=target["diff"])
    return revision(db, ident)


def activate_revision(db, ident, now, actor="USER"):
    with transaction(db):
        ensure_baseline_revision(db, now)
        return _activate(db, ident, now, actor)


def reject_revision(db, ident, now):
    with transaction(db):
        target = revision(db, ident)
        if target["status"] != "PROPOSED":
            raise Conflict("Only proposed revisions can be rejected.")
        db.execute("UPDATE policy_revisions SET status='REJECTED',deactivated_ts_ms=? WHERE id=?", (now, ident))
        audit(db, now, "USER", "POLICY_REJECTED", "policy", ident, f"Policy v{target['version_number']} rejected")
        return revision(db, ident)


def check_policy_rollback(db, now, notify=None):
    """Roll a learned revision back to its parent when it is clearly losing. Caller holds the transaction."""
    if not has_learning(db):
        return None
    active = active_revision(db)
    if not active or active["origin"] != "LEARNER" or active["parent_revision_id"] is None:
        return None
    criteria = active["validation"].get("rollback_criteria", ROLLBACK_CRITERIA)
    minimum, gap, floor = (criteria[key] for key in ("comparison_trades", "mean_shortfall_r", "total_loss_floor_r"))
    mine = telemetry_rows(db, 10**9, revision_id=active["id"])
    total = math.fsum(row["realized_r"] for row in mine)
    if len(mine) < minimum and total >= floor:
        return None
    parent_rows = telemetry_rows(db, 10**9, revision_id=active["parent_revision_id"])
    own_avg = total / len(mine) if mine else None
    parent_avg = mean(row["realized_r"] for row in parent_rows)
    worse = own_avg is not None and parent_avg is not None and len(mine) >= minimum and own_avg < parent_avg - gap
    if not (worse or total < floor):
        return None
    parent = revision(db, active["parent_revision_id"])
    db.execute("UPDATE policy_revisions SET status='ROLLED_BACK',deactivated_ts_ms=? WHERE id=?", (now, active["id"]))
    reason = (f"v{active['version_number']} averaged {own_avg:+.2f}R over {len(mine)} trades vs "
              f"{parent_avg:+.2f}R under v{parent['version_number']}" if worse
              else f"v{active['version_number']} lost {total:+.2f}R in {len(mine)} trades")
    ident = _insert_revision(db, now, status="ACTIVE", origin="ROLLBACK", parent=parent["id"], sample=len(mine),
                             params=parent["params"], diff=diff(active["params"], parent["params"]),
                             validation={"rolled_back_revision_id": active["id"], "trades": len(mine), "total_r": total,
                                         "avg_r": own_avg, "parent_avg_r": parent_avg},
                             summary=f"Automatic rollback to v{parent['version_number']}: {reason}.")
    _write_params(db, parent["params"], now, "SYSTEM")
    audit(db, now, "SYSTEM", "POLICY_ROLLED_BACK", "policy", ident, reason, rolled_back_revision_id=active["id"],
          restored_revision_id=parent["id"])
    if notify is not None:
        notify(f"<b>Sentinel policy rolled back</b>\n{reason}. Restored v{parent['version_number']} settings.")
    return ident


def learning_view(db, now):
    if not has_learning(db):
        return None
    active = active_revision(db)
    revisions = [revision_view(row) for row in records(db, "SELECT * FROM policy_revisions ORDER BY version_number DESC LIMIT 20")]
    buckets = [dict(row) for row in records(db, "SELECT * FROM setup_bucket_rules ORDER BY action<>'SUPPRESSED', action<>'PROBE_HALF', bucket_key")]
    since = db.execute("SELECT count(*) FROM trade_telemetry WHERE closed_ts_ms>? AND realized_r IS NOT NULL",
                       (active["activated_ts_ms"] if active else 0,)).fetchone()[0]
    return {"active_revision": active, "revisions": revisions, "buckets": buckets, "trades_since_cycle": since}
