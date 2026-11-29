"""The 8-point live-capital graduation gate over the active paper season. Read only, nothing fudged.

Every figure comes from closed paper positions, their telemetry and the policy history. A gate that cannot be
measured yet does not pass.
"""
import math

from .paper import active_season, desk_setting, records

DAY_MS = 86_400_000
FLOOR_TRADES = 150
QUARTILE_MIN = 20


def _ratio(a, b):
    return a / b if b else None


def quartiles(trades):
    if len(trades) < QUARTILE_MIN:
        return None
    n = len(trades)
    out = []
    for index in range(4):
        part = trades[round(index * n / 4):round((index + 1) * n / 4)]
        r_values = [row["realized_r"] for row in part if row["realized_r"] is not None]
        net = math.fsum(row["net_pnl_usd"] for row in part)
        out.append({"quartile": f"Q{index + 1}", "trades": len(part),
                    "first_trade": round(index * n / 4) + 1, "last_trade": round((index + 1) * n / 4),
                    "net_pnl_usd": net, "avg_net_r": math.fsum(r_values) / len(r_values) if r_values else None,
                    "profitable": net > 0})
    return out


def gate(key, label, passed, current, target, detail):
    return {"key": key, "label": label, "passed": bool(passed), "current_text": current, "target_text": target,
            "detail": detail}


def evaluate_graduation(db, now, season_id=None):
    season = active_season(db) if season_id is None else next(iter(records(
        db, "SELECT * FROM paper_seasons WHERE id=?", (season_id,))), None)
    if season is None:
        return None
    sid = season["id"]
    target = max(FLOOR_TRADES, desk_setting(db, "graduation_target_trades") or 200)
    has_telemetry = bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='trade_telemetry'").fetchone())
    telemetry_cols = ("t.realized_r, t.macro_state_entry" if has_telemetry else "NULL AS realized_r, NULL AS macro_state_entry")
    join = "LEFT JOIN trade_telemetry t ON t.position_id=p.id" if has_telemetry else ""
    trades = [dict(row) for row in records(db, f"""
        SELECT p.id,p.market_type,p.closed_ts_ms,p.net_pnl_usd,p.gross_pnl_usd,p.fees_usd,p.funding_usd,p.exit_reason,
               p.ref_to_fill_drift_bps,p.entry_quote_source,{telemetry_cols}
        FROM paper_positions p {join} WHERE p.status='CLOSED' AND p.season_id=? ORDER BY p.closed_ts_ms,p.id
    """, (sid,))] if any(row[1] == "ref_to_fill_drift_bps" for row in db.execute("PRAGMA table_info(paper_positions)")) else []
    n = len(trades)
    net = math.fsum(row["net_pnl_usd"] for row in trades)
    r_values = [row["realized_r"] for row in trades if row["realized_r"] is not None]
    avg_r = math.fsum(r_values) / len(r_values) if r_values else None
    wins = math.fsum(row["net_pnl_usd"] for row in trades if row["net_pnl_usd"] > 0)
    losses = -math.fsum(row["net_pnl_usd"] for row in trades if row["net_pnl_usd"] < 0)
    pf = wins / losses if losses > 0 else (math.inf if wins > 0 else None)
    parts = quartiles(trades)
    gates = []

    gates.append(gate("sample_volume", "Enough trades", n >= target, f"{n} trades", f"{target} trades",
                      f"{min(n, target)} of {target} closed paper trades this season" +
                      (" (150 minimum reached)" if n >= FLOOR_TRADES else "")))

    moods = {}
    for row in trades:
        if row["macro_state_entry"]:
            moods[row["macro_state_entry"]] = moods.get(row["macro_state_entry"], 0) + 1
    broad = sorted(mood for mood, count in moods.items() if count >= 10)
    span_days = (trades[-1]["closed_ts_ms"] - trades[0]["closed_ts_ms"]) / DAY_MS if n >= 2 else 0
    gates.append(gate("regime_and_time_breadth", "Tested across markets and time", len(broad) >= 2 and span_days >= 21,
                      f"{len(broad)} market moods with 10+ trades, {span_days:.1f} days",
                      "2+ market moods with 10+ trades each, 21+ days",
                      ", ".join(f"{mood.replace('_', '-').title()} {count}" for mood, count in sorted(moods.items())) or
                      "No market mood recorded yet"))

    gates.append(gate("positive_expectancy", "Makes money per trade", n >= FLOOR_TRADES and net > 0 and avg_r is not None
                      and avg_r >= .10, f"{avg_r:+.2f}R per trade, net ${net:,.2f}" if avg_r is not None else f"net ${net:,.2f}",
                      "150+ trades, net above $0, +0.10R per trade or better",
                      f"R measured on {len(r_values)} of {n} trades with telemetry"))

    gates.append(gate("profit_factor", "Wins outweigh losses", n >= FLOOR_TRADES and pf is not None and pf >= 1.25,
                      "n/a" if pf is None else "no losses" if math.isinf(pf) else f"{pf:.2f}", "1.25 or better over 150+ trades",
                      f"Gross wins ${wins:,.2f} vs gross losses ${losses:,.2f}"))

    profitable = sum(part["profitable"] for part in parts) if parts else 0
    gates.append(gate("quartile_consistency", "Consistent over time", n >= FLOOR_TRADES and profitable >= 3,
                      f"{profitable} of 4 quarters profitable" if parts else f"needs {QUARTILE_MIN}+ trades",
                      "3 of 4 chronological quarters profitable, 150+ trades",
                      "Trades split into four equal blocks in the order they closed"))

    risk = next(iter(records(db, "SELECT max_drawdown_pct,halted_ts_ms FROM paper_risk_state WHERE singleton=1")), None)
    drawdown = risk["max_drawdown_pct"] if risk else None
    halted = risk["halted_ts_ms"] if risk else None
    liquidations = sum(row["exit_reason"] == "LIQUIDATION" for row in trades)
    gates.append(gate("risk_and_drawdown", "Risk stayed contained",
                      drawdown is not None and drawdown < 12 and halted is None and liquidations == 0,
                      f"max drawdown {drawdown or 0:.2f}%, {liquidations} liquidations" + (", breaker latched" if halted else ""),
                      "drawdown under 12%, no latched breaker, no liquidations", "Season-to-date figures"))

    drifts = [row["ref_to_fill_drift_bps"] for row in trades if row["ref_to_fill_drift_bps"] is not None]
    drift = math.fsum(drifts) / len(drifts) if drifts else None
    # Stock fills always use delayed quotes, so the delayed share is measured on crypto fills only.
    crypto = [row for row in trades if row["market_type"] in ("spot", "perp") and row["entry_quote_source"]]
    delayed = _ratio(100 * sum(row["entry_quote_source"] != "live_bbo" for row in crypto), len(crypto))
    gross = math.fsum(row["gross_pnl_usd"] for row in trades)
    drag_cost = math.fsum(row["fees_usd"] - row["funding_usd"] for row in trades)
    drag = 100 * drag_cost / gross if gross > 0 else None
    gates.append(gate("execution_fidelity", "Fills are realistic",
                      drift is not None and drift <= 12 and (delayed is None or delayed < 25) and drag is not None and drag < 25,
                      ("n/a" if drift is None else f"{drift:+.1f} bps drift") + ", "
                      + ("no crypto fills" if delayed is None else f"{delayed:.0f}% delayed crypto fills") + ", "
                      + ("costs n/a (no gross profit)" if drag is None else f"costs {drag:.0f}% of gross profit"),
                      "drift 12 bps or less, under 25% delayed crypto fills, costs under 25% of gross profit",
                      f"Drift measured on {len(drifts)} fills"))

    recent = trades[-30:]
    rollbacks = 0
    if recent and db.execute("SELECT 1 FROM sqlite_schema WHERE name='policy_revisions'").fetchone():
        rollbacks = db.execute("""
            SELECT count(*) FROM policy_revisions WHERE status='ROLLED_BACK' AND deactivated_ts_ms>=?
        """, (recent[0]["closed_ts_ms"],)).fetchone()[0]
    gates.append(gate("learning_stability", "Learning is stable", n > 0 and rollbacks == 0,
                      f"{rollbacks} rollbacks in the last {len(recent)} trades", "no rollbacks in the last 30 trades",
                      "A rollback means a learned change was losing and was undone automatically"))

    passed = sum(item["passed"] for item in gates)
    status = ("READY_FOR_LIVE_REVIEW" if passed == 8 else "PROVING_IN_PROGRESS" if n < target else "FAILED_CRITERIA")
    return {"season_id": sid, "season_name": season["name"], "status": status, "passed_count": passed,
            "target_trades": target, "trades": n, "min_150_reached": n >= FLOOR_TRADES,
            "progress_pct": min(100.0, 100 * n / target), "net_pnl_usd": net, "avg_net_r": avg_r,
            "profit_factor": None if pf is None or math.isinf(pf) else pf, "quartiles": parts, "gates": gates}  # No timestamp here: the snapshot ETag must only change when a figure changes.
