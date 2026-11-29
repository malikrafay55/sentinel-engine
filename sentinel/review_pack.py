"""Weekly desk review as a self-contained Markdown file. Read only."""
import json
import math
from datetime import datetime, timezone

from .journal import SCORE_BUCKETS, bucket, has_journal
from .paper import active_season, desk_account, has_active_desk, records
from .status import trade_stats

DAY_MS = 86_400_000
RISK_EVENTS = ("SOFT_BREAKER_TRIPPED", "SOFT_PAUSE_CLEARED", "FLATTEN_ALL_REQUESTED", "LIQUIDATION_TRIGGERED",
               "PROPOSAL_FAILED", "FUNDING_MISSED", "SEASON_STARTED", "TELEGRAM_COMMAND", "PRICE_ALERT_TRIGGERED")


def review_days(raw):
    if raw in (None, ""):
        return 7
    if not isinstance(raw, str) or not raw.isdigit() or not 1 <= int(raw) <= 90:
        raise ValueError("days must be a whole number from 1 to 90")
    return int(raw)


def stamp(ms):
    return "n/a" if ms is None else datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def cell(value, size=300):
    text = "" if value is None else str(value)[:size]
    return text.replace("\\", "\\\\").replace("|", "\\|").replace("\r", " ").replace("\n", " ").strip() or " "


def usd(value, signed=False):
    if value is None:
        return "n/a"
    sign = "-" if value < 0 else "+" if signed else ""
    return f"{sign}${abs(value):,.2f}"


def pct(value, signed=False, digits=2):
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "n/a"
    return f"{value:+.{digits}f}%" if signed else f"{value:.{digits}f}%"


def table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(cell(value) for value in row) + " |" for row in rows]
    return out


def mean(values):
    values = [value for value in values if value is not None]
    return (math.fsum(values) / len(values), len(values)) if values else (None, 0)


def weekly_review(db, now, days=7, paper_config=None):
    since = now - days * DAY_MS
    season = active_season(db)
    season_id = season["id"] if season else None
    scope, params = ("", ()) if season_id is None else (" AND season_id=?", (season_id,))
    lines = [f"# Sentinel Weekly Desk Review", "",
             f"Window: last {days} day{'s' if days != 1 else ''}, {stamp(since)} to {stamp(now)}. "
             "Paper trading only; every figure comes from the local desk database.", ""]

    # 1. Season overview and window performance.
    account = desk_account(db)
    risk = records(db, "SELECT * FROM paper_risk_state WHERE singleton=1")
    risk = dict(risk[0]) if risk else {}
    start_equity = db.execute(f"""
        SELECT equity_usd FROM paper_equity_ledger WHERE ts_ms<=?{scope} ORDER BY ts_ms DESC,id DESC LIMIT 1
    """, (since, *params)).fetchone() or db.execute(f"""
        SELECT equity_usd FROM paper_equity_ledger WHERE ts_ms>?{scope} ORDER BY ts_ms,id LIMIT 1
    """, (since, *params)).fetchone()
    start_equity = start_equity[0] if start_equity else None
    equity = account.equity if account else None
    stats = trade_stats(db, since, now, season_id)
    fees, funding = db.execute(f"""
        SELECT TOTAL(fees_usd),TOTAL(funding_usd) FROM paper_positions
        WHERE status='CLOSED' AND closed_ts_ms BETWEEN ? AND ?{scope}
    """, (since, now, *params)).fetchone()
    peak = risk.get("peak_equity_usd")
    drawdown = 100 * (peak - equity) / peak if peak and equity is not None else None
    lines += ["## 1. Season overview and performance", ""]
    lines += table(["Measure", "Value"], [
        ["Season", f"{season['name']} (started {stamp(season['started_ts_ms'])})" if season else "Single account"],
        ["Starting balance", usd(season["starting_balance_usd"]) if season else "n/a"],
        ["Equity now", usd(equity)],
        ["Equity change in window", "n/a" if equity is None or start_equity is None else
         f"{usd(equity - start_equity, True)} ({pct(100 * (equity / start_equity - 1), True)})"],
        ["Drawdown now / season max", f"{pct(drawdown)} / {pct(risk.get('max_drawdown_pct'))}"],
        ["Closed trades", stats["trades"]],
        ["Win rate", pct(stats["win_rate_pct"]) if stats["trades"] else "n/a"],
        ["Profit factor", "n/a" if stats["profit_factor"] is None else f"{stats['profit_factor']:.2f}"],
        ["Net P&L", usd(stats["net_pnl_usd"], True)],
        ["Fees / funding received", f"{usd(fees)} / {usd(funding, True)}"],
    ])

    # 2. Execution quality for trades opened in the window.
    lines += ["", "## 2. Execution quality", ""]
    if has_journal(db):
        rows = records(db, f"""
            SELECT approval_to_fill_ms,ref_to_fill_drift_bps,entry_quote_source FROM paper_positions
            WHERE opened_ts_ms BETWEEN ? AND ? AND entry_quote_source IS NOT NULL{scope}
        """, (since, now, *params))
        speed, speed_n = mean(row["approval_to_fill_ms"] for row in rows)
        drift, drift_n = mean(row["ref_to_fill_drift_bps"] for row in rows)
        delayed = 100 * sum(row["entry_quote_source"] != "live_bbo" for row in rows) / len(rows) if rows else None
        lines += table(["Measure", "Value", "Sample"], [
            ["Avg approval to fill", "n/a" if speed is None else f"{speed / 1000:.1f} s", speed_n],
            ["Avg entry drift (simulated, + is adverse)", "n/a" if drift is None else f"{drift:+.1f} bps", drift_n],
            ["Fills from delayed or REST quotes", pct(delayed, digits=1), len(rows)],
        ])
    else:
        lines.append("No execution telemetry in this database.")

    # 3. Signal calibration over the window.
    lines += ["", "## 3. Signal calibration (shadow outcomes)", "",
              "Outcomes of every idea created in the window, whether or not it was traded. Prices are sampled, "
              "so some moves can be missed.", ""]
    ideas = records(db, """
        SELECT trigger_type,composite_score,hypothetical_outcome FROM proposal_outcomes
        WHERE created_ts_ms BETWEEN ? AND ?
    """, (since, now)) if db.execute("SELECT 1 FROM sqlite_schema WHERE name='proposal_outcomes'").fetchone() else []

    def calibrate(label, group):
        resolved = [row for row in group if row["hypothetical_outcome"] != "OPEN"]
        hits = sum(row["hypothetical_outcome"] == "TARGET_HIT" for row in resolved)
        stops = sum(row["hypothetical_outcome"] == "STOP_HIT" for row in resolved)
        rate = (lambda n: pct(100 * n / len(resolved), digits=1)) if len(resolved) >= 10 else (lambda n: "too few")
        return [label, len(group), len(resolved), rate(hits), rate(stops), "low sample" if len(resolved) < 30 else ""]

    headers = ["Group", "Ideas", "Resolved", "Target hit", "Stop hit", "Note"]
    triggers = sorted({row["trigger_type"] for row in ideas})
    if ideas:
        lines += ["By signal type:", ""]
        lines += table(headers, [calibrate(t.title(), [r for r in ideas if r["trigger_type"] == t]) for t in triggers])
        lines += ["", "By score:", ""]
        lines += table(headers, [calibrate(label, [r for r in ideas if bucket(r["composite_score"]) == label])
                                 for label, _, _ in SCORE_BUCKETS])
    else:
        lines.append("No ideas were created in this window.")

    # 4. Auto-trade readiness (advisory).
    lines += ["", "## 4. Auto-trade readiness (advisory)", ""]
    from .web import dashboard_snapshot

    readiness = dashboard_snapshot(db, now, paper_config).get("auto_readiness")
    if readiness:
        lines += table(["Check", "Status", "Detail"], [
            [check["label"], "Pass" if check["passed"] else "Not yet", check["detail"]] for check in readiness["checks"]])
        lines.append("")
        lines.append("Readiness never changes the trading mode. Switching to AUTO stays a manual decision.")
    else:
        lines.append("Readiness checks are not available on this database.")

    # 5. Closed trades and lessons.
    lines += ["", "## 5. Closed trades and lessons", ""]
    journal = has_journal(db)
    trades = records(db, f"""
        SELECT id,symbol,direction,market_type,exit_reason,entry_price,exit_price,net_pnl_usd,closed_ts_ms
               {",journal_tags_json,journal_note" if journal else ""}
        FROM paper_positions WHERE status='CLOSED' AND closed_ts_ms BETWEEN ? AND ?{scope}
        ORDER BY closed_ts_ms,id
    """, (since, now, *params))
    if trades:
        lines += table(["Closed", "Trade", "Side", "Exit", "Entry / exit", "Net P&L", "Tags", "Lesson"], [
            [stamp(row["closed_ts_ms"]), f"#{row['id']} {row['symbol']}", row["direction"], row["exit_reason"],
             f"{row['entry_price']:.10g} / {row['exit_price']:.10g}", usd(row["net_pnl_usd"], True),
             ", ".join(json.loads(row["journal_tags_json"])).replace("_", " ").title() if journal else "",
             row["journal_note"] if journal else ""] for row in trades])
        reviewed = sum(bool(journal and (row["journal_note"] or json.loads(row["journal_tags_json"]))) for row in trades)
        lines += ["", f"{reviewed} of {len(trades)} trades have a saved review."]
    else:
        lines.append("No trades closed in this window.")

    # 6. Risk and system events.
    lines += ["", "## 6. Risk and system events", ""]
    events = records(db, f"""
        SELECT ts_ms,event_type,summary FROM audit_log WHERE ts_ms BETWEEN ? AND ?
          AND event_type IN ({",".join("?" * len(RISK_EVENTS))}) ORDER BY ts_ms,id LIMIT 200
    """, (since, now, *RISK_EVENTS))
    if events:
        lines += table(["Time", "Event", "Summary"], [[stamp(row["ts_ms"]), row["event_type"], row["summary"]]
                                                      for row in events])
    else:
        lines.append("No breaker trips, failed executions, liquidations or other risk events.")
    feeds = records(db, "SELECT adapter_name,status,last_ok_ts_ms,error_count,last_error FROM feed_health "
                        "WHERE status<>'ok' ORDER BY adapter_name")
    lines.append("")
    if feeds:
        lines += ["Data feeds not currently healthy:", ""]
        lines += table(["Adapter", "Status", "Last OK", "Errors", "Last error"], [
            [row["adapter_name"], row["status"], stamp(row["last_ok_ts_ms"]), row["error_count"], row["last_error"]]
            for row in feeds])
    else:
        lines.append("All data feeds reported ok at the time of export.")
    if has_active_desk(db):
        partials = db.execute("SELECT count(*) FROM position_partials WHERE ts_ms BETWEEN ? AND ?", (since, now)).fetchone()[0]
        lines += ["", f"Partial closes in window: {partials}."]
    lines += ["", f"Generated {stamp(now)}.", ""]
    return "\n".join(lines)


# Proving-ground dossier -----------------------------------------------------------------------------------------
def proving_ground(db, now, paper_config=None):
    """Everything needed to judge the paper proving run, as one read-only dict."""
    from .attribution import compute_attribution
    from .graduation import evaluate_graduation
    from .journal import execution_quality

    season = active_season(db)
    if season is None:
        raise ValueError("This database has no paper seasons yet.")
    graduation = evaluate_graduation(db, now)
    attribution = compute_attribution(db, season_id=season["id"])
    learning = {"revisions": [], "rollbacks": [], "buckets": []}
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='policy_revisions'").fetchone():
        for row in records(db, "SELECT * FROM policy_revisions ORDER BY version_number"):
            item = dict(row)
            for key in ("params_json", "diff_json", "validation_json"):
                item[key[:-5]] = json.loads(item.pop(key))
            learning["revisions"].append(item)
        learning["rollbacks"] = [dict(row) for row in records(db, """
            SELECT ts_ms,summary,details_json FROM audit_log WHERE event_type='POLICY_ROLLED_BACK' ORDER BY ts_ms,id
        """)]
        learning["buckets"] = [dict(row) for row in records(db, "SELECT * FROM setup_bucket_rules ORDER BY bucket_key")]
    totals = db.execute("""
        SELECT TOTAL(gross_pnl_usd),TOTAL(fees_usd),TOTAL(funding_usd),TOTAL(net_pnl_usd),count(*) FROM paper_positions
        WHERE status='CLOSED' AND season_id=?
    """, (season["id"],)).fetchone()
    gross, fees, funding, net, count = totals
    execution = {**execution_quality(db, season["starting_balance_usd"], season["id"]),
                 "closed_trades": count, "gross_pnl_usd": gross, "fees_usd": fees, "funding_received_usd": funding,
                 "net_pnl_usd": net, "cost_drag_pct_of_gross": 100 * (fees - funding) / gross if gross > 0 else None}
    return {"generated_ts_ms": now, "season": season, "graduation": graduation, "attribution": attribution,
            "learning": learning, "execution": execution,
            "note": "Paper trading only. Every figure comes from the local Sentinel database."}


def _status_text(status):
    return {"READY_FOR_LIVE_REVIEW": "Ready for live review", "PROVING_IN_PROGRESS": "Proving in progress",
            "FAILED_CRITERIA": "Failed criteria"}.get(status, status)


def proving_ground_markdown(dossier):
    season, grad, attribution, learning, execution = (dossier[key] for key in
                                                       ("season", "graduation", "attribution", "learning", "execution"))
    lines = [f"# Sentinel Proving-Ground Dossier: {season['name']}", "",
             f"Generated {stamp(dossier['generated_ts_ms'])}. {dossier['note']}", "",
             "## 1. Live-capital graduation verdict", "",
             f"**{_status_text(grad['status'])}**: {grad['passed_count']} of 8 gates passed, "
             f"{grad['trades']} of {grad['target_trades']} trades ({grad['progress_pct']:.0f}%).", ""]
    lines += table(["Gate", "Result", "Current", "Target", "Detail"],
                   [[g["label"], "Pass" if g["passed"] else "Not yet", g["current_text"], g["target_text"], g["detail"]]
                    for g in grad["gates"]])
    lines += ["", "Quartile consistency:", ""]
    if grad["quartiles"]:
        lines += table(["Quarter", "Trades", "Net P&L", "Avg R", "Profitable"],
                       [[q["quartile"], f"#{q['first_trade']}–#{q['last_trade']}", usd(q["net_pnl_usd"], True),
                         "n/a" if q["avg_net_r"] is None else f"{q['avg_net_r']:+.2f}R", "Yes" if q["profitable"] else "No"]
                        for q in grad["quartiles"]])
    else:
        lines.append("Needs at least 20 closed trades.")
    lines += ["", "## 2. Factor attribution", ""]
    if attribution and attribution["overall"]["trades"]:
        lines += ["What helped:", ""] + [f"- {item['sentence']}" for item in attribution["top_helped"]] + [""]
        lines += ["What hurt:", ""] + [f"- {item['sentence']}" for item in attribution["top_hurt"]] + [""]
        diag = attribution["diagnostics"]
        lines += [f"Stop-outs followed by a reversal within 4h: {pct(diag['stop_hunt_rate_pct'], digits=1)} of "
                  f"{diag['stop_outs_evaluated']} evaluated. Average exit efficiency: {pct(diag['avg_exit_efficiency_pct'], digits=1)}.", ""]
        for dimension in attribution["factors"].values():
            lines += [f"### {dimension['label']}", ""]
            lines += table(["Bucket", "Trades", "Win rate", "Avg R", "Edge lift", "MFE / MAE", "Confidence"],
                           [[b["bucket"], b["trades"], pct(b["win_rate_pct"], digits=0), f"{b['avg_net_r']:+.2f}R",
                             f"{b['edge_lift_r']:+.2f}R", f"{b['avg_mfe_r']:+.2f} / {b['avg_mae_r']:+.2f}R", b["confidence"].title()]
                            for b in dimension["buckets"]] or [["No trades", "", "", "", "", "", ""]])
            lines.append("")
    else:
        lines += ["No closed trades with telemetry yet.", ""]
    lines += ["## 3. Self-learning audit trail", ""]
    if learning["revisions"]:
        lines += table(["Version", "Source", "Status", "Changes", "Holdout (current vs candidate)", "Summary"],
                       [[f"v{r['version_number']}", r["origin"].title(), r["status"].replace("_", " ").title(),
                         json.dumps(r["diff"], sort_keys=True)[:300],
                         _holdout(r["validation"]), r["summary"]] for r in learning["revisions"]])
    else:
        lines.append("Learning has not recorded a policy yet.")
    if learning["rollbacks"]:
        lines += ["", "Rollbacks:", ""] + [f"- {stamp(r['ts_ms'])}: {r['summary']}" for r in learning["rollbacks"]]
    lines += ["", "Active setup memory:", ""]
    lines += table(["Setup", "Action", "Shrunk R", "Executed / shadow", "Reason"],
                   [[b["bucket_key"], b["action"], f"{b['shrunk_avg_r']:+.2f}R", f"{b['sample_executed']} / {b['sample_shadow']}",
                     b["reason"]] for b in learning["buckets"]]) if learning["buckets"] else ["No learned setups."]
    fill = execution.get("avg_approval_to_fill_ms")
    lines += ["", "## 4. Execution quality and cost drag", ""]
    lines += table(["Measure", "Value"], [
        ["Closed trades", execution["closed_trades"]], ["Gross P&L", usd(execution["gross_pnl_usd"], True)],
        ["Fees", usd(execution["fees_usd"])], ["Funding received", usd(execution["funding_received_usd"], True)],
        ["Net P&L", usd(execution["net_pnl_usd"], True)],
        ["Costs as % of gross profit", pct(execution["cost_drag_pct_of_gross"], digits=1)],
        ["Avg approval to fill", "n/a" if fill is None else f"{fill / 1000:.1f} s"],
        ["Avg entry drift", "n/a" if execution.get("avg_drift_bps") is None else f"{execution['avg_drift_bps']:+.1f} bps"],
    ])
    lines.append("")
    return "\n".join(lines)


def _holdout(validation):
    current, candidate = validation.get("current_holdout"), validation.get("candidate_holdout")
    if not current or not candidate or current.get("avg_net_r") is None or candidate.get("avg_net_r") is None:
        return "n/a"
    return f"{current['avg_net_r']:+.2f}R vs {candidate['avg_net_r']:+.2f}R over {candidate['trades']} trades"
