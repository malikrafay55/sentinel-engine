import json
import math
from collections import defaultdict

from .backup import readonly
from .history import DAY_MS
from .paper import records

STEP = 900_000


def drawdown(values):
    peak, drop = 0, 0
    for amount in values:
        peak = max(peak, amount)
        if peak > 0:
            drop = max(drop, (peak - amount) / peak * 100)
    return drop


def trade_metrics(trades):
    net = [item["net_pnl_usd"] for item in trades]
    wins = [value for value in net if value > 0]
    losses = [value for value in net if value < 0]
    count = len(net)
    pnl = math.fsum(net)
    win_total, loss_total = math.fsum(wins), math.fsum(losses)
    streak = maximum = 0
    for value in net:
        streak = streak + 1 if value < 0 else 0
        maximum = max(maximum, streak)
    return {
        "closed_trades": count, "win_rate_pct": 100 * len(wins) / count if count else None,
        "profit_factor": win_total / -loss_total if losses else None,
        "profit_factor_no_losses": bool(wins) and not losses,
        "expectancy_usd": pnl / count if count else None,
        "expectancy_pct": math.fsum(
            100 * item["net_pnl_usd"] / (item["qty"] * item["entry_price"]) for item in trades
        ) / count if count else None,
        "average_win_usd": win_total / len(wins) if wins else None,
        "average_loss_usd": loss_total / len(losses) if losses else None,
        "max_consecutive_losses": maximum, "gross_pnl_usd": math.fsum(t["gross_pnl_usd"] for t in trades),
        "net_pnl_usd": pnl, "fees_usd": math.fsum(t["fees_usd"] for t in trades),
        "funding_usd": math.fsum(t["funding_usd"] for t in trades),
    }


def breakdown(trades, columns):
    groups = defaultdict(list)
    for item in trades:
        groups[tuple(item[key] or "UNRECORDED" for key in columns)].append(item)
    return [{**dict(zip(columns, name, strict=True)), **trade_metrics(group)}
            for name, group in sorted(groups.items())]


def benchmark(db, start, end, interval="15m"):
    cash = {"available": True, "return_pct": 0.0, "max_drawdown_pct": 0.0}
    step = DAY_MS if interval == "1d" else STEP
    series = db.execute("""
        SELECT close_ts_ms,close FROM ohlcv_bars
        WHERE symbol='BTCUSDT' AND venue='binance' AND market_type='spot'
            AND interval=? AND is_closed=1 AND close_ts_ms>=? AND close_ts_ms<?
        ORDER BY open_ts_ms
    """, (interval, max(0, start - step), end if interval == "1d" else end + 1)).fetchall()
    cutoff = start - 1 if interval == "1d" else start
    before = [item for item in series if item[0] <= cutoff]
    selected = before[-1:] + [item for item in series if item[0] > cutoff]
    usable = (bool(before) and bool(selected) and end - selected[-1][0] <= step
              and all(b[0] - a[0] == step for a,b in zip(selected,selected[1:])))
    if usable:
        points = [item[1] for item in selected]
        btc = {"available": True, "start_close_ts_ms": selected[0][0], "end_close_ts_ms": selected[-1][0],
               "return_pct": (points[-1] / points[0] - 1) * 100, "max_drawdown_pct": drawdown(points)}
    else:
        btc = {"available": False, "reason": "No complete BTC spot close series for this window"}
    return {"cash": cash, "btc_spot_buy_hold": btc}


def operational_costs(db, start, end, include_end, replay):
    right = "<=" if include_end else "<"
    sides = records(db, f"""
        SELECT e.event_type,e.note,p.qty,p.direction,p.fees_usd,p.status,
          (SELECT o.note FROM paper_equity_ledger o
            WHERE o.position_id=e.position_id AND o.event_type='OPEN' LIMIT 1) AS entry_note
        FROM paper_equity_ledger e JOIN paper_positions p ON e.position_id=p.id
        WHERE e.ts_ms>=? AND e.ts_ms{right}? AND e.event_type IN ('OPEN','CLOSE','FUNDING')
    """, (start, end))
    fees, funding = [], []
    missing_entry_fees = 0
    for event in sides:
        if event["event_type"] in ("OPEN", "CLOSE"):
            try:
                entry = float(event["entry_note"])
            except (ValueError, TypeError):
                entry = event["fees_usd"] if event["status"] == "OPEN" else 0.0
                missing_entry_fees += event["event_type"] == "CLOSE"
            fees.append(entry if event["event_type"] == "OPEN" else event["fees_usd"] - entry)
        elif not replay and event["note"]:
            fields = dict(field.split("=", 1) for field in event["note"].split() if "=" in field)
            if "mark" in fields and "rate" in fields:
                payment = event["qty"] * float(fields["mark"]) * float(fields["rate"])
                funding.append(-payment if event["direction"] == "LONG" else payment)
    if replay:
        funding = [row[0] for row in db.execute("""
            SELECT payment_usd FROM replay_funding WHERE ts_ms>? AND ts_ms<=?
        """, (start, end))]
    return math.fsum(fees), math.fsum(funding), missing_entry_fees


def period(db, start, end, ledger, all_trades, replay, include_end, benchmark_interval="15m"):
    if replay:
        marks = {time: next(row for row in ledger if row["ts_ms"] == time and row["event_type"] == "MARK")
                 for time in (start, end)}
        first, last = marks[start], marks[end]
        path = [row for row in ledger if first["id"] <= row["id"] <= last["id"]]
    else:
        path = [row for row in ledger if start <= row["ts_ms"] <= end]
        first, last = path[0], path[-1]
    initial, final = first["equity_usd"], last["equity_usd"]
    trades = [item for item in all_trades
              if start <= item["closed_ts_ms"] < end or (include_end and item["closed_ts_ms"] == end)]
    fees, funding, unknown = operational_costs(db, start, end, include_end, replay)
    days = (end - start) / DAY_MS
    change = (final / initial - 1) * 100 if initial > 0 else None
    annualized = None
    if days > 0 and initial > 0 and final > 0:
        exponent = math.log(final / initial) * 365 / days
        annualized = math.expm1(exponent) * 100 if exponent < 700 else None
    max_drop = drawdown(row["equity_usd"] for row in path)
    peak = max(row["equity_usd"] for row in path)
    if not replay:
        persisted = db.execute("SELECT max_drawdown_pct FROM paper_risk_state WHERE singleton=1").fetchone()
        if persisted:
            max_drop = max(max_drop, persisted[0])
    return {
        "start_ms": start, "end_ms": end, "starting_equity_usd": initial, "ending_equity_usd": final,
        "return_pct": change, "annualized_return_pct": annualized,
        "period_end_drawdown_pct": 100 * (1 - final / peak) if peak > 0 else None,
        "max_drawdown_pct": max_drop, "annualized_drawdown_pct": None,
        "trade_metrics": trade_metrics(trades), "fees_paid_usd": fees, "net_funding_usd": funding,
        "fee_funding_drag_pct": (fees - funding) * 100 / initial if initial > 0 else None,
        "closed_without_entry_fee_breakout": unknown, "benchmarks": benchmark(db, start, end, benchmark_interval),
        "by_strategy": breakdown(trades, ("strategy_name", "strategy_version")),
        "by_symbol": breakdown(trades, ("symbol",)),
        "by_exit_reason": breakdown(trades, ("exit_reason",)),
        "by_regime": breakdown(trades, ("macro_state", "vol_state")),
    }


def report(path):
    with readonly(path) as db:
        db.execute("BEGIN")
        metadata = {}
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='replay_metadata'").fetchone():
            metadata = {key: json.loads(value) for key,value in db.execute("SELECT * FROM replay_metadata")}
        ledger = records(db, "SELECT * FROM paper_equity_ledger ORDER BY ts_ms,id")
        if not ledger:
            return {"status": "uninitialized", "metadata": metadata, "periods": {}}
        trades = records(db, """
            SELECT p.*,r.macro_state,r.vol_state
            FROM paper_positions p LEFT JOIN signals s ON s.id=p.signal_id
            LEFT JOIN regime_snapshots r ON r.id=s.regime_snapshot_id
            WHERE p.status='CLOSED' ORDER BY p.closed_ts_ms,p.id
        """)
        start = metadata.get("start_ms", ledger[0]["ts_ms"])
        end = metadata.get("end_ms", ledger[-1]["ts_ms"])
        periods = {"full": period(db, start, end, ledger, trades, bool(metadata), True,
                                  metadata.get("benchmark_interval", "15m"))}
        if "split_ms" in metadata:
            split = metadata["split_ms"]
            periods["diagnostic_60"] = period(db, start, split, ledger, trades, True, False)
            periods["holdout_40"] = period(db, split, end, ledger, trades, True, True)
        return {"status": "ok", "metadata": metadata, "periods": periods}


def summary(result):
    for label, data in result["periods"].items():
        trades = data["trade_metrics"]["closed_trades"]
        total = data["return_pct"]
        performance = f"{total:+.3f}%" if total is not None else "n/a"
        match = "{:14}  USD {:,.2f} → {:,.2f}  {}  max DD {:.3f}%  {} closed"
        print(match.format(label, data["starting_equity_usd"], data["ending_equity_usd"],
                           performance, data["max_drawdown_pct"], trades))
    if not result["periods"]:
        print("Paper account has no ledger observations.")
    print("RESULT=" + json.dumps(result, allow_nan=False))
