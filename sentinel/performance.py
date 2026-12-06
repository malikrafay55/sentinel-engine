"""Measured paper execution cohorts and their prospective comparison."""
import json
import math
from collections import defaultdict

from .desk import Conflict, audit
from .paper import records, transaction

MIN_TRADES = 30


def summarize(db, end, *, opened_after=None):
    lower = 0 if opened_after is None else opened_after
    rows = records(db, """
        SELECT t.execution_origin, t.trigger_type, t.asset_class, t.direction,
               p.opened_ts_ms, p.closed_ts_ms, p.gross_pnl_usd, p.fees_usd, p.funding_usd,
               p.net_pnl_usd, t.realized_r, t.simulated_depth_slippage_bps
        FROM trade_telemetry t JOIN paper_positions p ON p.id=t.position_id
        WHERE p.status='CLOSED' AND p.opened_ts_ms>? AND p.closed_ts_ms<=?
          AND t.execution_origin IN ('AUTO','MANUAL')
        ORDER BY p.closed_ts_ms,p.id
    """, (lower, end))
    groups = defaultdict(list)
    for row in rows:
        setup = (row["trigger_type"], row["asset_class"], row["direction"])
        groups[(row["execution_origin"], *setup)].append(row)

    segments = []
    for (origin, trigger, asset, direction), trades in sorted(groups.items()):
        n = len(trades)
        segment = {
            "origin": origin, "trigger": trigger, "asset_class": asset, "direction": direction,
            "count": n, "first_open_ms": min(row["opened_ts_ms"] for row in trades),
            "last_close_ms": trades[-1]["closed_ts_ms"], "metrics": None,
        }
        if n >= MIN_TRADES:
            equity = peak = drawdown = 0.0
            for row in trades:
                equity += row["net_pnl_usd"]
                peak = max(peak, equity)
                drawdown = max(drawdown, peak - equity)
            slipped = [row["simulated_depth_slippage_bps"] for row in trades
                       if row["simulated_depth_slippage_bps"] is not None]
            measured_r = [row["realized_r"] for row in trades if row["realized_r"] is not None]
            segment["metrics"] = {
                "gross_usd": math.fsum(row["gross_pnl_usd"] for row in trades),
                "fees_usd": math.fsum(row["fees_usd"] for row in trades),
                "funding_usd": math.fsum(row["funding_usd"] for row in trades),
                "net_usd": math.fsum(row["net_pnl_usd"] for row in trades),
                "closed_trade_drawdown_usd": drawdown,
                "avg_depth_slippage_bps": math.fsum(slipped) / len(slipped) if slipped else None,
                "depth_slippage_count": len(slipped),
                "avg_net_r": math.fsum(measured_r) / len(measured_r) if measured_r else None,
                "measured_r_count": len(measured_r),
            }
        segments.append(segment)
    return {"through_ms": end, "opened_after_ms": opened_after, "segments": segments}


def performance_view(db, now):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='paper_performance_baseline'").fetchone():
        return {"baseline": None, "observed": None, "prospective": None, "min_trades": MIN_TRADES}
    frozen = db.execute("SELECT frozen_ts_ms,report_json FROM paper_performance_baseline").fetchone()
    return {
        "baseline": json.loads(frozen[1]) if frozen else None,
        "observed": None if frozen else summarize(db, now),
        "prospective": summarize(db, now, opened_after=frozen[0]) if frozen else None,
        "min_trades": MIN_TRADES,
    }


def freeze_baseline(db, now, payload):
    if payload != {}:
        raise ValueError("Expected an empty request.")
    with transaction(db):
        if db.execute("SELECT 1 FROM paper_performance_baseline").fetchone():
            raise Conflict("A paper performance baseline is already frozen.")
        report = summarize(db, now)
        if not report["segments"]:
            raise Conflict("At least one closed AUTO or manually approved trade is required.")
        db.execute("INSERT INTO paper_performance_baseline VALUES (1,?,?)",
                   (now, json.dumps(report, allow_nan=False)))
        audit(db, now, "USER", "PAPER_BASELINE_FROZEN", "performance", 1, "Paper performance baseline frozen")
    return performance_view(db, now)
