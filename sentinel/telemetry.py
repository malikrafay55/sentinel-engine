"""Causal trade telemetry: what was true at entry, how the trade travelled, how it ended, and what came after.

Every write happens inside the caller's transaction. Values that were not observable at the time stay NULL.
"""
import json
import math
from datetime import datetime, timezone

from .paper import records

HOUR = 3_600_000
POST_EXIT_WINDOW_MS = 6 * HOUR
STOP_EXITS = ("STOP_LOSS", "TRAILING_STOP")
REVERSAL_MULTIPLE = 1.5
FUNDING_FRESH_MS = 180_000


def has_telemetry(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='trade_telemetry'").fetchone())


def _active_policy(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='policy_revisions'").fetchone():
        return None
    row = db.execute("SELECT id FROM policy_revisions WHERE status='ACTIVE'").fetchone()
    return row[0] if row else None


def _latest_regime(db):
    return next(iter(records(db, """
        SELECT macro_state,vol_state,vix_level,spx_change_pct FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1
    """)), None)


def _contributions(db, proposal_id):
    if proposal_id is None:
        return {}
    row = db.execute("""
        SELECT json_extract(details_json,'$.indicator_breakdown') FROM audit_log
        WHERE entity_type='proposal' AND entity_id=? AND event_type='PROPOSAL_CREATED' ORDER BY id LIMIT 1
    """, (proposal_id,)).fetchone()
    try:
        items = json.loads(row[0]) if row and row[0] else []
        return {item["key"]: item["points"] for item in items if isinstance(item, dict) and "key" in item}
    except (TypeError, ValueError, KeyError):
        return {}


def _trend_label(db, symbol, market, now):
    if market == "equity_sim":
        return None
    from .charts import local_candles, trend

    candles = local_candles(db, symbol, market, "1h", now) or local_candles(db, symbol, market, "15m", now)
    return trend(candles)["trend_label"] if candles else None


def _funding(db, symbol, now):
    """8-hour-equivalent funding and the basis from the latest fresh scan, if any."""
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='perp_funding_snapshots'").fetchone():
        return None, None
    row = db.execute("""
        SELECT funding_rate * 8.0 / funding_interval_hours, basis_bps FROM perp_funding_snapshots
        WHERE symbol=? AND received_ts_ms BETWEEN ? AND ?
    """, (symbol, now - FUNDING_FRESH_MS, now + 5_000)).fetchone()
    return (row[0], row[1]) if row else (None, None)


def capture_entry_telemetry(db, position_id, proposal, quote, meta, now, *, risk_unit, sizing_mode="RISK_PCT",
                            reference=None, season_id=None, realism=None):
    """Freeze the entry context. risk_unit is the fee- and slippage-inclusive loss per unit at the stop."""
    position = records(db, "SELECT * FROM paper_positions WHERE id=?", (position_id,))[0]
    sign = 1 if position["direction"] == "LONG" else -1
    entry, stop, target = position["entry_price"], position["stop_loss"], position["take_profit"]
    planned_1r = position["qty"] * risk_unit
    if not (planned_1r > 0 and math.isfinite(planned_1r)):
        return None
    regime = _latest_regime(db)
    market = position["market_type"]
    funding, basis = _funding(db, position["symbol"], now) if market == "perp" else (None, None)
    when = datetime.fromtimestamp(now / 1000, timezone.utc)
    ai_score = None
    if proposal is not None and proposal["ai_verdict_json"]:
        try:
            ai_score = json.loads(proposal["ai_verdict_json"]).get("materiality_score")
        except (TypeError, ValueError, AttributeError):
            ai_score = None
    ref = reference if reference is not None else (proposal["ref_price"] if proposal is not None else None)
    open_rows = db.execute("SELECT market_type,direction FROM paper_positions WHERE status='OPEN' AND id<>?",
                           (position_id,)).fetchall()
    asset = proposal["asset_class"] if proposal is not None else ("crypto" if market != "equity_sim" else "equity")
    values = {
        "position_id": position_id,
        "season_id": season_id if season_id is not None else position["season_id"],
        "proposal_id": proposal["id"] if proposal is not None else None,
        "symbol": position["symbol"], "asset_class": asset, "market_type": market, "direction": position["direction"],
        "trigger_type": proposal["trigger_type"] if proposal is not None else "STRATEGY",
        "execution_origin": proposal["execution_origin"] if proposal is not None else None,
        "composite_score": proposal["composite_score"] if proposal is not None else None,
        "catalyst_score": proposal["catalyst_score"] if proposal is not None else None,
        "technical_score": proposal["technical_score"] if proposal is not None else None,
        "macro_score": proposal["macro_score"] if proposal is not None else None,
        "gap_pct": proposal["gap_pct"] if proposal is not None else None,
        "event_risk_warning": int(bool(proposal["event_risk_warning"])) if proposal is not None else 0,
        "ai_materiality_score": ai_score,
        "macro_state_entry": regime["macro_state"] if regime else None,
        "vol_state_entry": regime["vol_state"] if regime else None,
        "vix_entry": regime["vix_level"] if regime else None,
        "spx_change_entry": regime["spx_change_pct"] if regime else None,
        "funding_rate_entry": funding, "basis_bps_entry": basis,
        # Open interest and account positioning are cached by the dashboard process, not the engine.
        "oi_change_24h_entry": None, "long_account_pct_entry": None,
        "trend_label_entry": _trend_label(db, position["symbol"], market, now),
        "utc_hour_entry": when.hour, "day_of_week_entry": when.weekday(),
        "entry_spread_bps": getattr(quote, "spread_bps", None),
        "entry_drift_bps": sign * (entry / ref - 1) * 10_000 if ref else None,
        "entry_quote_source": meta.get("quote_source") if meta else None,
        "entry_quote_age_ms": meta.get("quote_age_ms") if meta else None,
        "stop_distance_pct": abs(entry - stop) / entry * 100,
        "planned_rr": abs(target - entry) / abs(entry - stop) if target and entry != stop else None,
        "planned_1r_usd": planned_1r,
        "leverage": position["leverage"], "margin_mode": position["margin_mode"], "sizing_mode": sizing_mode,
        "open_positions_at_entry": len(open_rows),
        "same_dir_crypto_at_entry": sum(1 for m, d in open_rows if m in ("spot", "perp") and d == position["direction"]),
        "policy_revision_id": _active_policy(db),
        "indicator_contributions_json": json.dumps(_contributions(db, proposal["id"] if proposal is not None else None),
                                                   allow_nan=False),
    }
    if realism and any(row[1] == "fill_model" for row in db.execute("PRAGMA table_info(trade_telemetry)")):
        values.update(fill_model=realism.get("fill_model"),
                      simulated_depth_slippage_bps=realism.get("simulated_depth_slippage_bps"),
                      venue_divergence_pct_entry=realism.get("venue_divergence_pct_entry"))
    db.execute(f"INSERT INTO trade_telemetry ({','.join(values)}) VALUES ({','.join('?' * len(values))})",
               tuple(values.values()))
    return values


def update_path_telemetry(db, position, touch, net_unrealized, now):
    """Track the best and worst move, in % and R, and latch a mid-trade regime change."""
    row = db.execute("""
        SELECT planned_1r_usd,mfe_pct,mae_pct,mfe_r,mae_r,peak_unrealized_usd,worst_unrealized_usd,
               macro_state_entry,regime_flipped_during_trade FROM trade_telemetry WHERE position_id=? AND closed_ts_ms IS NULL
    """, (position["id"],)).fetchone()
    if row is None:
        return
    one_r, mfe_pct, mae_pct, mfe_r, mae_r, peak, worst, macro_entry, flipped = row
    sign = 1 if position["direction"] == "LONG" else -1
    entry = position["entry_price"]
    move_pct = sign * (touch - entry) / entry * 100
    move_r = sign * (touch - entry) * position["qty"] / one_r
    updates = {}
    if move_pct > mfe_pct:
        updates.update(mfe_pct=move_pct, mfe_r=max(mfe_r, move_r), mfe_ts_ms=now)
    if move_pct < mae_pct:
        updates.update(mae_pct=move_pct, mae_r=min(mae_r, move_r), mae_ts_ms=now)
    if net_unrealized > peak:
        updates["peak_unrealized_usd"] = net_unrealized
    if net_unrealized < worst:
        updates["worst_unrealized_usd"] = net_unrealized
    if not flipped and macro_entry is not None:
        regime = _latest_regime(db)
        if regime and regime["macro_state"] != macro_entry:
            updates["regime_flipped_during_trade"] = 1
    if updates:
        db.execute(f"UPDATE trade_telemetry SET {', '.join(f'{key}=?' for key in updates)} WHERE position_id=?",
                   (*updates.values(), position["id"]))


def finalize_exit_telemetry(db, position_id, now):
    """Stamp the exit in R from the closed position's totals, which already include every partial trim."""
    found = records(db, "SELECT * FROM paper_positions WHERE id=? AND status='CLOSED'", (position_id,))
    row = db.execute("SELECT planned_1r_usd,mfe_r FROM trade_telemetry WHERE position_id=? AND closed_ts_ms IS NULL",
                     (position_id,)).fetchone()
    if not found or row is None:
        return None
    p, (one_r, mfe_r) = found[0], row
    regime = _latest_regime(db)
    gross, cost, realized = p["gross_pnl_usd"] / one_r, (p["fees_usd"] - p["funding_usd"]) / one_r, p["net_pnl_usd"] / one_r
    efficiency = max(-100.0, min(100.0, realized / mfe_r * 100)) if mfe_r >= .1 else None
    values = {"closed_ts_ms": p["closed_ts_ms"], "exit_reason": p["exit_reason"], "exit_price": p["exit_price"],
              "hold_duration_sec": max(0, (p["closed_ts_ms"] - p["opened_ts_ms"]) // 1000),
              "macro_state_exit": regime["macro_state"] if regime else None,
              "vol_state_exit": regime["vol_state"] if regime else None,
              "gross_r": gross, "cost_r": cost, "realized_r": realized, "exit_efficiency_pct": efficiency}
    db.execute(f"UPDATE trade_telemetry SET {', '.join(f'{key}=?' for key in values)} WHERE position_id=?",
               (*values.values(), position_id))
    return values


def post_exit_due(db, now):
    if not has_telemetry(db):
        return []
    return [dict(row) for row in records(db, """
        SELECT position_id,symbol,market_type,direction,exit_price,exit_reason,closed_ts_ms,stop_distance_pct,
               post_exit_1h_ts_ms FROM trade_telemetry
        WHERE post_exit_4h_ts_ms IS NULL AND closed_ts_ms BETWEEN ? AND ?
    """, (now - POST_EXIT_WINDOW_MS, now))]


def missing_post_exit_perps(db, runtime_quotes, now):
    from .outcomes import observed_prices

    due = {row["symbol"] for row in post_exit_due(db, now) if row["market_type"] == "perp" and _horizon(row, now)}
    if not due:
        return set()
    prices = observed_prices(db, runtime_quotes, now)
    return {symbol for symbol in due if (symbol, "perp") not in prices}


def _horizon(row, now):
    for hours, field in ((1, "post_exit_1h_ts_ms"), (4, None)):
        if (field is None or row[field] is None) and 0 <= now - (row["closed_ts_ms"] + hours * HOUR) <= HOUR:
            return hours
    return None


def evaluate_post_exit(db, runtime_quotes, now, fallback_prices=None):
    """Stamp the move 1h and 4h after exit, in the trade's direction, and flag stops that preceded a reversal."""
    from .outcomes import observed_prices
    from .paper import transaction

    rows = post_exit_due(db, now)
    if not rows:
        return []
    prices = {**(fallback_prices or {}), **observed_prices(db, runtime_quotes, now)}
    stamped = []
    with transaction(db):
        for row in rows:
            sample = prices.get((row["symbol"], row["market_type"]))
            if not sample or not row["exit_price"]:
                continue
            price, observed = sample
            sign = 1 if row["direction"] == "LONG" else -1
            move = sign * (price / row["exit_price"] - 1) * 100
            for hours in (1, 4):
                field = f"post_exit_{hours}h"
                if hours == 1 and row["post_exit_1h_ts_ms"] is not None:
                    continue
                if not 0 <= observed - (row["closed_ts_ms"] + hours * HOUR) <= HOUR:
                    continue
                updates = {field + "_pct": move, field + "_ts_ms": observed}
                if hours == 4 and row["exit_reason"] in STOP_EXITS:
                    updates["stopped_before_reversal"] = int(move >= row["stop_distance_pct"] * REVERSAL_MULTIPLE)
                elif hours == 4:
                    updates["stopped_before_reversal"] = None
                db.execute(f"UPDATE trade_telemetry SET {', '.join(f'{key}=?' for key in updates)} WHERE position_id=?",
                           (*updates.values(), row["position_id"]))
                stamped.append((row["position_id"], hours))
    return stamped
