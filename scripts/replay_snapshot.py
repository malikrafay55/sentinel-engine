"""Emit a private, allowlisted snapshot on stdout. No application imports."""
import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path


def extract(db, first, last, *, paths=True):
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    if not db.in_transaction:
        db.execute("BEGIN")

    def rows(sql, *args):
        return [dict(row) for row in db.execute(sql, args)]

    settings = {r["key"]: json.loads(r["value_json"]) for r in rows("""
        SELECT key,value_json FROM runtime_settings WHERE key IN
        ('execution_mode','venue_mirror_mode','auto_min_score','max_same_direction_crypto',
        'auto_max_daily_trades','daily_loss_limit_pct','weekly_loss_limit_pct','auto_allow_gap_chase')
    """)}
    trades = rows("""
        SELECT p.id,p.symbol,p.direction,p.opened_ts_ms AS start,p.closed_ts_ms AS finish,
        p.venue,p.market_type,p.exit_reason AS outcome,p.net_pnl_usd AS pnl,p.margin_used_usd AS margin,
        p.entry_price AS entry,p.stop_loss AS stop,p.qty,p.fees_usd,p.funding_usd,
        r.execution_origin AS origin,r.composite_score AS score,r.ref_price AS ref
        FROM paper_positions p LEFT JOIN trade_proposals r ON r.position_id=p.id
        ORDER BY start,p.id
    """)
    proposals = rows("""
        SELECT p.id,p.symbol,p.direction,p.created_ts_ms AS start,p.market_type,
        p.composite_score AS score,p.ref_price AS ref,p.stop_loss AS stop,
        p.take_profit AS target,p.suggested_risk_pct AS risk,p.gap_warning,p.event_risk_warning,
        o.hypothetical_outcome AS outcome,o.resolved_ts_ms AS finish,
        o.eval_24h_pct AS expiry_pct,o.eval_24h_ts_ms AS expiry_ts,
        json_extract(a.details_json,'$.mode') AS mode,
        json_extract(a.details_json,'$.components') AS components,
        json_extract(a.details_json,'$.learned_guard') AS guard
        FROM trade_proposals p LEFT JOIN proposal_outcomes o ON o.proposal_id=p.id
        LEFT JOIN audit_log a ON a.event_type='PROPOSAL_CREATED' AND a.entity_id=CAST(p.id AS TEXT)
        WHERE p.id BETWEEN ? AND ? ORDER BY start,p.id
    """, first, last)
    if [p["id"] for p in proposals] != list(range(first, last+1)) or any(
            p["mode"] != "PAUSED" for p in proposals):
        raise ValueError("Expected a contiguous paused proposal window")
    for t in trades:
        if paths and t["finish"] and t["origin"] == "AUTO":
            side = "bid" if t["direction"] == "LONG" else "ask"
            t["path"] = [list(r) for r in db.execute(f"""
                SELECT received_ts_ms,{side} FROM crypto_quotes
                WHERE symbol=? AND venue=? AND market_type=? AND received_ts_ms BETWEEN ? AND ?
                AND is_delayed=0 AND {side}>0 ORDER BY received_ts_ms,id
            """, (t["symbol"], t["venue"], t["market_type"], t["start"], t["finish"]))]
    return dict(settings=settings, trades=trades, proposals=proposals,
                asof=db.execute("SELECT unixepoch()*1000").fetchone()[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("first", type=int)
    parser.add_argument("last", type=int)
    args = parser.parse_args()
    uri = args.database.resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        print(json.dumps(extract(db, args.first, args.last), allow_nan=False))
