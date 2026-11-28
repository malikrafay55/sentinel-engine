import fcntl
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from .paper import account_state, has_active_desk, opening, records


def read_db(path, query):
    """Use a consistent read transaction. Hold a shared lock for stopped snapshots."""
    path = Path(path).resolve(strict=True)
    lock_path = path.parent / ".ingestion.lock"
    try:
        lock = lock_path.open("rb")
    except FileNotFoundError:
        lock = None
    try:
        stopped = False
        if lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                stopped = True
            except BlockingIOError:
                pass
        clean = not any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm"))
        uri = path.as_uri() + ("?mode=ro&immutable=1" if stopped and clean else "?mode=ro")
        with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
            deadline = time.monotonic() + 2
            db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            return query(db)
    finally:
        if lock:
            lock.close()


def snapshot(db, signal_limit=10):
    starting, season = opening(db)
    risk = records(db, "SELECT * FROM paper_risk_state WHERE singleton=1")
    positions = [dict(row) for row in records(db, """
        SELECT id,strategy_name,strategy_version,symbol,market_type,direction,qty,entry_price,
               stop_loss,take_profit,opened_ts_ms,unrealized_pnl_usd,funding_usd
        FROM paper_positions WHERE status='OPEN' ORDER BY id
    """)]
    account = None
    if starting is not None and risk:
        risk = dict(risk[0])
        state = account_state(db, starting, season_id=season)
        balance, equity = state.balance, state.equity
        account = {"starting_balance_usd": starting, "balance_usd": balance, "equity_usd": equity,
                   **risk, "drawdown_pct": max(
                       0.0, 100 * (risk["peak_equity_usd"] - equity) / risk["peak_equity_usd"])}
        account.pop("singleton")
    return {
        "account": account, "open_positions": positions,
        "recent_signals": [dict(row) for row in records(db, """
            SELECT id,ts_ms,strategy_name,strategy_version,symbol,market_type,direction,status,rejection_reason
            FROM signals ORDER BY id DESC LIMIT ?
        """, (signal_limit,))],
        "feed_health": [dict(row) for row in records(db, "SELECT * FROM feed_health ORDER BY adapter_name")],
    }


def trade_stats(db, lower, upper, season_id=None):
    scope, params = ("", ()) if season_id is None else (" AND season_id=?", (season_id,))
    row = db.execute(f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE net_pnl_usd>0),
               COUNT(*) FILTER (WHERE net_pnl_usd<0),
               COALESCE(SUM(net_pnl_usd) FILTER (WHERE net_pnl_usd>0),0),
               COALESCE(-SUM(net_pnl_usd) FILTER (WHERE net_pnl_usd<0),0),
               COALESCE(SUM(net_pnl_usd),0)
        FROM paper_positions WHERE status='CLOSED' AND closed_ts_ms BETWEEN ? AND ?{scope}
    """, (lower, upper, *params)).fetchone()
    count, wins, losses, positive, negative, net = row
    if has_active_desk(db):
        net = db.execute(f"""
            SELECT (SELECT TOTAL(net_pnl_usd-realized_partial_pnl_usd) FROM paper_positions
                    WHERE status='CLOSED' AND closed_ts_ms BETWEEN ? AND ?{scope})
                 + (SELECT TOTAL(x.net_pnl_usd) FROM position_partials x JOIN paper_positions p ON p.id=x.position_id
                    WHERE x.ts_ms BETWEEN ? AND ?{scope.replace("season_id", "p.season_id")})
        """, (lower, upper, *params, lower, upper, *params)).fetchone()[0]
    return {"trades": count, "wins": wins, "losses": losses, "win_rate_pct": 100 * wins / count if count else 0.0,
            "profit_factor": positive / negative if negative else None,
            "has_winners": positive > 0, "net_pnl_usd": net}


def scorecard(db, slot):
    season = opening(db)[1]
    return {"last_24h": trade_stats(db, slot - 86_400_000 + 1, slot, season),
            "cumulative": trade_stats(db, 0, slot, season), **snapshot(db, signal_limit=0)}
