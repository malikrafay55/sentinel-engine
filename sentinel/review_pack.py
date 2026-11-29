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
