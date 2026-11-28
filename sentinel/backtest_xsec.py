"""Isolated daily-data replay for the frozen Phase 9 portfolio."""

import argparse
import asyncio
import json
import math
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import correlation, mean, stdev

from .backtest import fold_boundaries, fold_files, safe_output
from .history import DAY_MS, FLOOR, load_xsec
from .storage import require_disk

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
           "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT")
END = 1_795_392_000_000
START = END - 1460 * DAY_MS
WEEK = 7 * DAY_MS
INITIAL = 10_000.0
WEIGHT, DRIFT, STOP = .25, .05, .15
COST_RATE = .0008
SCHEMA = """
CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE marks (seq INTEGER PRIMARY KEY, ts_ms INTEGER, kind TEXT, prices TEXT) STRICT;
CREATE TABLE orders (seq INTEGER PRIMARY KEY, ts_ms INTEGER, symbol TEXT, side INTEGER, qty_delta REAL,
    mid REAL, notional REAL, cost REAL, reason TEXT) STRICT;
CREATE TABLE funding (seq INTEGER PRIMARY KEY, ts_ms INTEGER, symbol TEXT, side INTEGER, qty REAL,
    mark REAL, rate REAL, payment REAL, UNIQUE(ts_ms,symbol)) STRICT;
CREATE TABLE equity (seq INTEGER PRIMARY KEY, ts_ms INTEGER, kind TEXT, cash REAL,
    long_notional REAL, short_notional REAL, equity REAL, drawdown REAL) STRICT;
CREATE TABLE decisions (ts_ms INTEGER PRIMARY KEY, ranked TEXT, equity_before REAL) STRICT;
CREATE TABLE weekly (ts_ms INTEGER PRIMARY KEY, equity REAL, btc_close REAL) STRICT;
"""


def rank_scores(series, now):
    scores = {}
    for symbol, candles in series.items():
        eligible = [bar for bar in candles if bar.is_closed and bar.close_ts_ms < now][-22:]
        if (len(eligible) != 22 or eligible[-1].close_ts_ms != now - 1
                or any(a.close_ts_ms + 1 != b.open_ts_ms for a, b in zip(eligible, eligible[1:]))):
            raise ValueError(f"{symbol}: missing closed daily ranking window")
        closes = [bar.close for bar in eligible]
        returns = [b / a - 1 for a, b in zip(closes, closes[1:])]
        deviation = stdev(returns)
        if deviation <= 0:
            raise ValueError(f"{symbol}: daily return standard deviation is zero")
        scores[symbol] = (closes[-1] / closes[0] - 1) / deviation
    return sorted(scores.items(), key=lambda item: (-item[1], item[0]))


def target_sides(ranked):
    return {symbol: side for group, side in ((ranked[:2], 1), (ranked[-2:], -1)) for symbol, _ in group}


def monday(ts):
    return ts % DAY_MS == 0 and (ts // DAY_MS + 3) % 7 == 0


class Portfolio:
    def __init__(self, db, prices, start):
        self.db = db
        self.seq = 0
        self.cash = INITIAL
        self.qty = {}
        self.prices = {}
        self.peak = INITIAL
        self.max_dd = 0.0
        self.halted = None
        self.set_prices(start, "INIT", prices)
        self.observe(start, "INIT")

    def record(self, table, *fields):
        self.seq += 1
        values = (self.seq, *fields)
        params = ",".join("?" for _ in values)
        self.db.execute(f"INSERT INTO {table} VALUES ({params})", values)

    def set_prices(self, ts, kind, prices):
        self.prices = prices
        self.record("marks", ts, kind, json.dumps(prices, sort_keys=True))

    def notionals(self):
        values = [qty * self.prices[symbol] for symbol, qty in self.qty.items()]
        return math.fsum(v for v in values if v > 0), -math.fsum(v for v in values if v < 0)

    def equity(self):
        long, short = self.notionals()
        return math.fsum((self.cash, long, -short))

    def trade(self, ts, symbol, side, delta, reason):
        price = self.prices[symbol]
        notional = abs(delta) * price
        cost = notional * COST_RATE
        self.cash = math.fsum((self.cash, -delta * price, -cost))
        self.record("orders", ts, symbol, side, delta, price, notional, cost, reason)

    def rebalance(self, ts, ranked):
        if self.halted is not None:
            return
        before = self.equity()
        self.db.execute("INSERT INTO decisions VALUES (?,?,?)", (ts, json.dumps(ranked), before))
        desired = target_sides(ranked)
        target = before * WEIGHT
        for symbol in sorted(self.qty.keys() | desired.keys()):
            current = self.qty.get(symbol, 0.0)
            side = desired.get(symbol, 0)
            price = self.prices[symbol]
            if current and current * side <= 0:
                self.trade(ts, symbol, 1 if current > 0 else -1, -current, "REBALANCE")
                del self.qty[symbol]
                current = 0.0
            if side and (not current or abs(abs(current) * price - target) > DRIFT * target):
                quantity = side * target / price
                self.trade(ts, symbol, side, quantity - current, "REBALANCE")
                self.qty[symbol] = quantity

    def settle(self, event, proxy):
        qty = self.qty.get(event.symbol, 0)
        if qty:
            payment = -qty * proxy * event.rate
            self.cash = math.fsum((self.cash, payment))
            self.record("funding", event.ts_ms, event.symbol, 1 if qty > 0 else -1,
                        qty, proxy, event.rate, payment)

    def flatten(self, ts, reason):
        for symbol, qty in sorted(self.qty.items()):
            self.trade(ts, symbol, 1 if qty > 0 else -1, -qty, reason)
        self.qty.clear()

    def observe(self, ts, kind):
        long, short = self.notionals()
        equity = math.fsum((self.cash, long, -short))
        self.peak = max(self.peak, equity)
        dd = (self.peak - equity) / self.peak
        self.max_dd = max(self.max_dd, dd)
        self.record("equity", ts, kind, self.cash, long, short, equity, dd)
        if self.halted is None and dd >= STOP:
            self.halted = ts
            self.flatten(ts, "BREAKER")
            self.observe(ts, "BREAKER_FLAT")


def weekly_returns(rows):
    return [(b[1] / a[1] - 1, b[2] / a[2] - 1)
            for a, b in zip(rows, rows[1:]) if b[0] - a[0] == WEEK]


def weekly_stats(returns):
    if len(returns) < 2:
        return {"weekly_samples": len(returns), "sharpe": None, "btc_correlation": None}
    portfolio, btc = zip(*returns)
    deviation, btc_deviation = stdev(portfolio), stdev(btc)
    return {"weekly_samples": len(returns),
            "sharpe": mean(portfolio) / deviation * math.sqrt(52) if deviation else None,
            "btc_correlation": correlation(portfolio, btc) if deviation and btc_deviation else None}


def attribution(db):
    rows = defaultdict(lambda: defaultdict(list))
    for symbol, side, qty, mark, notional, cost in db.execute(
            "SELECT symbol,side,qty_delta,mid,notional,cost FROM orders ORDER BY seq"):
        bucket = rows[symbol, side]
        bucket["price_pnl"].append(-qty * mark)
        bucket["turnover_usd"].append(notional)
        bucket["cost_usd"].append(cost)
    for symbol, side, payment in db.execute("SELECT symbol,side,payment FROM funding ORDER BY seq"):
        rows[symbol, side]["funding_usd"].append(payment)
    result = []
    for (symbol, side), bucket in sorted(rows.items()):
        values = {k: math.fsum(bucket[k]) for k in ("price_pnl", "turnover_usd", "cost_usd", "funding_usd")}
        net = math.fsum((values["price_pnl"], -values["cost_usd"], values["funding_usd"]))
        result.append({"symbol": symbol, "side": "LONG" if side > 0 else "SHORT", "net_pnl": net, **values})
    return result


def replay_fold(db, candles, funding, start, end):
    series = {symbol: rows for (symbol, market), rows in candles.items() if market == "perp"}
    bar_index = {symbol: {bar.open_ts_ms: bar for bar in rows} for symbol, rows in series.items()}
    spot = {bar.open_ts_ms: bar.close for bar in candles["BTCUSDT", "spot"]}
    preceding = start - start % DAY_MS - DAY_MS
    proxies = {symbol: rows[preceding].close for symbol, rows in bar_index.items()}
    funding_by_time = defaultdict(list)
    for symbol in series:
        for event in funding[symbol]:
            if start <= event.ts_ms <= end:
                funding_by_time[event.ts_ms].append(event)
    day_marks = set(range(start - start % DAY_MS + DAY_MS, end + 1, DAY_MS))
    market = Portfolio(db, proxies, start)
    for ts in sorted(day_marks | funding_by_time.keys() | {start, end}):
        if ts in day_marks:
            proxies = {symbol: rows[ts - DAY_MS].close for symbol, rows in bar_index.items()}
            market.set_prices(ts, "DAILY_CLOSE", proxies)
            market.observe(ts, "DAILY_CLOSE")
        if ts in funding_by_time:
            for event in funding_by_time[ts]:
                market.settle(event, proxies[event.symbol])
            market.observe(ts, "FUNDING")
        if monday(ts):
            db.execute("INSERT INTO weekly VALUES (?,?,?)", (ts, market.equity(), spot[ts - DAY_MS]))
            if ts < end and market.halted is None:
                market.set_prices(ts, "REBALANCE_OPEN", {symbol: rows[ts].open for symbol, rows in bar_index.items()})
                market.observe(ts, "REBALANCE_OPEN")
                if market.halted is None:
                    market.rebalance(ts, rank_scores(series, ts))
                    market.observe(ts, "REBALANCE")
                # Funding keeps its previous-close proxy until the next daily close.
    if market.qty and market.prices != proxies:
        market.set_prices(end, "TERMINAL_PROXY", proxies)
        market.observe(end, "TERMINAL_PROXY")
    market.flatten(end, "FOLD_END")
    market.observe(end, "FOLD_END")
    legs = attribution(db)
    net = math.fsum(row["net_pnl"] for row in legs)
    if abs(INITIAL + net - market.cash) > 1e-6:
        raise RuntimeError("terminal equity and contribution ledger do not reconcile")
    end_spot = spot[end - end % DAY_MS - DAY_MS]
    week = weekly_returns(db.execute("SELECT * FROM weekly ORDER BY ts_ms").fetchall())
    return {"start_ms": start, "end_ms": end, "starting_equity": INITIAL, "ending_equity": market.cash,
            "return_pct": 100 * (market.cash / INITIAL - 1), "max_drawdown_pct": 100 * market.max_dd,
            "halted_ts_ms": market.halted, "rebalances": db.execute("SELECT count(*) FROM decisions").fetchone()[0],
            "cash_return_pct": 0.0, "btc_return_pct": 100 * (end_spot / spot[preceding] - 1),
            "legs": legs, "weekly_returns": week, **weekly_stats(week)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--prepare", action="store_true", help="fetch and record the fixed universe coverage only")
    modes.add_argument("--run", action="store_true", help="replay the prequalified cache without network access")
    args = parser.parse_args()
    directory = Path("data/backtests").absolute()
    if directory.resolve() != directory or not directory.is_dir():
        raise ValueError("expected the real data/backtests directory in the project")
    evidence = directory / "p9_v4_coverage.json"
    files = fold_files(directory / "p9_v4.db", 8)
    if args.run:
        prior = json.loads(evidence.read_text(encoding="utf-8"))
        for _, db, report in files:
            safe_output(directory, db)
            if report.exists() or report.is_symlink():
                raise FileExistsError(report)
    candles, funding, coverage = asyncio.run(load_xsec(directory, SYMBOLS, START, END, fetch=args.prepare))
    gaps = any(row["gaps"] for kind in ("bars", "funding") for row in coverage[kind].values())
    if args.prepare:
        with evidence.open("x", encoding="utf-8") as out:
            json.dump(coverage, out, indent=2, allow_nan=False)
            out.write("\n")
        print("COVERAGE=" + json.dumps(coverage), flush=True)
    if gaps:
        raise RuntimeError("fixed Phase 9 universe has coverage gaps; see p9_v4_coverage.json")
    if args.prepare:
        return
    if coverage["data_sha256"] != prior["data_sha256"] or coverage["provider_pages"]:
        raise RuntimeError("history does not match the qualified offline snapshot")
    for (name, db_path, report), (start, end) in zip(files, fold_boundaries(START, END, 8), strict=True):
        require_disk(directory, FLOOR)
        with db_path.open("xb"):
            pass
        with closing(sqlite3.connect(db_path)) as db:
            db.executescript(SCHEMA)
            with db:
                result = replay_fold(db, candles, funding, start, end)
                metadata = {"strategy": "xsec_ls_v4", "version": "v4.0.0", "fold": name,
                            "history_sha256": coverage["data_sha256"], "universe": SYMBOLS,
                            "start_ms": start, "end_ms": end}
                db.executemany("INSERT INTO metadata VALUES (?,?)",
                               ((k, json.dumps(v)) for k, v in metadata.items()))
            if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError(f"{name} failed SQLite integrity check")
        with report.open("x", encoding="utf-8") as out:
            json.dump({"metadata": metadata, **result}, out, indent=2, allow_nan=False)
            out.write("\n")
        print(f"{name}: return={result['return_pct']:+.6f}% max_dd={result['max_drawdown_pct']:.6f}% "
              f"rebalances={result['rebalances']}", flush=True)


if __name__ == "__main__":
    main()
