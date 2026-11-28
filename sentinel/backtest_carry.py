"""Isolated spot/perpetual cash-and-carry replay for Phase 10."""

import argparse
import asyncio
import json
import math
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from .backtest import fold_boundaries, fold_files, safe_output
from .history import DAY_MS, FLOOR, load_daily_portfolio
from .storage import require_disk

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
END = 1_795_392_000_000
START = END - 1460 * DAY_MS
INITIAL = 10_000.0
WEEK = 7 * DAY_MS
SPOT_COST, PERP_COST = .0013, .0008
MARGIN_STRESS = .80
SCHEMA = """
CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE pairs (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, qty REAL NOT NULL, margin REAL NOT NULL,
    signal_rate REAL NOT NULL, opened_ms INTEGER NOT NULL, spot_entry REAL NOT NULL, perp_entry REAL NOT NULL,
    entry_fees REAL NOT NULL, closed_ms INTEGER, reason TEXT, spot_exit REAL, perp_exit REAL,
    exit_fees REAL, spot_pnl REAL, perp_pnl REAL) STRICT;
CREATE TABLE funding (seq INTEGER PRIMARY KEY, pair_id INTEGER NOT NULL REFERENCES pairs(id),
    ts_ms INTEGER NOT NULL, rate REAL NOT NULL, mark REAL NOT NULL, payment REAL NOT NULL,
    UNIQUE(pair_id,ts_ms)) STRICT;
CREATE TABLE marks (seq INTEGER PRIMARY KEY, ts_ms INTEGER NOT NULL, kind TEXT NOT NULL, prices TEXT NOT NULL) STRICT;
CREATE TABLE equity (seq INTEGER PRIMARY KEY, ts_ms INTEGER NOT NULL, kind TEXT NOT NULL,
    pair_id INTEGER REFERENCES pairs(id), spot_cash REAL NOT NULL, perp_cash REAL NOT NULL,
    spot_value REAL NOT NULL, perp_unrealized REAL NOT NULL, allocated_margin REAL NOT NULL,
    equity REAL NOT NULL, drawdown REAL NOT NULL) STRICT;
"""


class FundingSeries:
    def __init__(self, events):
        self.events = events
        self.times = [event.ts_ms for event in events]

    def signal(self, now, *, variable):
        end = bisect_right(self.times, now)
        left = bisect_right(self.times, now - WEEK) if variable else end - 21
        if end < 21 or end - left < 3:
            raise ValueError("insufficient closed funding history")
        rates = [event.rate for event in self.events[left:end]]
        return math.fsum(rates) * (365 / 7), rates[-3:]


@dataclass(frozen=True)
class Pair:
    id: int
    qty: float
    margin: float
    spot_entry: float
    perp_entry: float


class Carry:
    def __init__(self, db, now, prices):
        self.db = db
        self.seq = 0
        self.spot_cash = self.perp_cash = INITIAL / 2
        self.peak = INITIAL
        self.max_dd = 0.0
        self.positions = {}
        self.cooldowns = {}
        self.set_prices(now, "INIT", prices)
        self.observe(now, "INIT")

    def record(self, table, *fields):
        self.seq += 1
        values = (self.seq, *fields)
        placeholders = ",".join("?" for _ in values)
        self.db.execute(f"INSERT INTO {table} VALUES ({placeholders})", values)

    def set_prices(self, now, kind, prices):
        self.prices = prices
        self.record("marks", now, kind, json.dumps(prices, sort_keys=True))

    def totals(self):
        spot = math.fsum(p.qty * self.prices[s][0] for s, p in self.positions.items())
        perp = math.fsum(p.qty * self.prices[s][1] for s, p in self.positions.items())
        margin = math.fsum(p.margin for p in self.positions.values())
        perp_unrealized = margin - perp
        equity = math.fsum((self.spot_cash, self.perp_cash, spot, perp_unrealized))
        return spot, perp, margin, perp_unrealized, equity

    def observe(self, now, kind, pair_id=None):
        spot, _, margin, unrealized, equity = self.totals()
        self.peak = max(self.peak, equity)
        dd = (self.peak - equity) / self.peak
        self.max_dd = max(self.max_dd, dd)
        self.record("equity", now, kind, pair_id, self.spot_cash, self.perp_cash,
                    spot, unrealized, margin, equity, dd)

    def open(self, now, symbol, rate):
        if symbol in self.positions or now < self.cooldowns.get(symbol, 0):
            return False
        spot, perp, margin, _, equity = self.totals()
        spot_price, perp_price = self.prices[symbol]
        spot_unit, perp_unit = spot_price * (1 + SPOT_COST), perp_price * (1 + PERP_COST)
        fee_unit = spot_price * SPOT_COST + perp_price * PERP_COST
        half = equity / 2
        qty = min(equity / (6 * max(spot_unit, perp_unit)), self.spot_cash / spot_unit,
                  (self.perp_cash - margin) / perp_unit,
                  (half - spot) / (spot_price + fee_unit / 2),
                  (half - perp) / (perp_price + fee_unit / 2))
        if qty <= 0:
            return False
        self.spot_cash -= qty * spot_unit
        self.perp_cash -= qty * perp_price * PERP_COST
        reserve = qty * perp_price
        row = self.db.execute("""
            INSERT INTO pairs(symbol,qty,margin,signal_rate,opened_ms,spot_entry,perp_entry,entry_fees)
            VALUES (?,?,?,?,?,?,?,?)
        """, (symbol, qty, reserve, rate, now, spot_price, perp_price, qty * fee_unit))
        self.positions[symbol] = Pair(row.lastrowid, qty, reserve, spot_price, perp_price)
        self.observe(now, "OPEN", row.lastrowid)
        return True

    def close(self, now, symbol, reason):
        p = self.positions.pop(symbol)
        spot, perp = self.prices[symbol]
        spot_pnl = p.qty * (spot - p.spot_entry)
        perp_pnl = p.qty * (p.perp_entry - perp)
        self.spot_cash += p.qty * spot * (1 - SPOT_COST)
        self.perp_cash += perp_pnl - p.qty * perp * PERP_COST
        fees = p.qty * (spot * SPOT_COST + perp * PERP_COST)
        self.db.execute("""
            UPDATE pairs SET closed_ms=?,reason=?,spot_exit=?,perp_exit=?,exit_fees=?,spot_pnl=?,perp_pnl=?
            WHERE id=?
        """, (now, reason, spot, perp, fees, spot_pnl, perp_pnl, p.id))
        self.cooldowns[symbol] = now + WEEK
        self.observe(now, reason, p.id)

    def settle(self, event, mark):
        p = self.positions.get(event.symbol)
        if p:
            payment = p.qty * mark * event.rate
            self.perp_cash += payment
            self.record("funding", p.id, event.ts_ms, event.rate, mark, payment)
            self.observe(event.ts_ms, "FUNDING", p.id)

    def check_margin(self, now):
        for symbol, p in tuple(self.positions.items()):
            if p.qty * (self.prices[symbol][1] - p.perp_entry) > MARGIN_STRESS * p.margin:
                self.close(now, symbol, "MARGIN_STRESS")


def deployed_duration(intervals):
    total, right = 0, 0
    for start, end in sorted(intervals):
        total += max(0, end - max(start, right))
        right = max(right, end)
    return total


def attribution(db, symbols):
    out = []
    for symbol in symbols:
        entries, stress, spot, perp, fees = db.execute("""
            SELECT count(*),coalesce(sum(reason='MARGIN_STRESS'),0),
              coalesce(sum(spot_pnl),0),coalesce(sum(perp_pnl),0),coalesce(sum(entry_fees+exit_fees),0)
            FROM pairs WHERE symbol=?
        """, (symbol,)).fetchone()
        payments = [value for value, in db.execute("""
            SELECT f.payment FROM funding f JOIN pairs p ON p.id=f.pair_id WHERE p.symbol=?
        """, (symbol,))]
        gross = math.fsum(v for v in payments if v > 0)
        debited = -math.fsum(v for v in payments if v < 0)
        basis = math.fsum((spot, perp))
        out.append({"symbol": symbol, "entries": entries, "stress_events": stress, "spot_pnl": spot,
                    "perp_pnl": perp, "basis_pnl": basis, "fees": fees, "gross_funding": gross,
                    "funding_debits": debited, "net_funding": gross - debited,
                    "net_pnl": math.fsum((basis, -fees, gross, -debited))})
    return out


def replay_fold(db, candles, funding, start, end):
    symbols = tuple(funding)
    index = {key: {bar.open_ts_ms: bar for bar in rows} for key, rows in candles.items()}

    def prices_at(day, field):
        return {symbol: tuple(getattr(index[symbol, market][day], field) for market in ("spot", "perp"))
                for symbol in symbols}

    histories = {s: FundingSeries(events) for s, events in funding.items()}
    settlements = defaultdict(list)
    for events in funding.values():
        for event in events:
            if start <= event.ts_ms <= end:
                settlements[event.ts_ms].append(event)
    closes = set(range(start - start % DAY_MS + DAY_MS, end + 1, DAY_MS))
    proxies = prices_at(start - start % DAY_MS - DAY_MS, "close")
    book = Carry(db, start, proxies)
    for now in sorted(closes | settlements.keys() | {start, end}):
        if now in closes:
            proxies = prices_at(now - DAY_MS, "close")
            book.set_prices(now, "DAILY_CLOSE", proxies)
            book.observe(now, "DAILY_CLOSE")
        for event in settlements.get(now, ()):
            book.settle(event, proxies[event.symbol][1])
        if now in closes:
            book.check_margin(now)
        if now % DAY_MS or now == end:
            continue
        book.set_prices(now, "DAILY_OPEN", prices_at(now, "open"))
        book.observe(now, "DAILY_OPEN")
        book.check_margin(now)
        signals = {s: series.signal(now, variable=s == "SOLUSDT") for s, series in histories.items()}
        for symbol in symbols:
            rate, last = signals[symbol]
            if symbol in book.positions and (rate <= .02 or all(value < 0 for value in last)):
                book.close(now, symbol, "FUNDING_EXIT")
        for symbol in symbols:
            rate, last = signals[symbol]
            if rate >= .12 and all(value > 0 for value in last):
                book.open(now, symbol, rate)
    if book.positions and book.prices != proxies:
        book.set_prices(end, "TERMINAL_PROXY", proxies)
        book.observe(end, "TERMINAL_PROXY")
        book.check_margin(end)
    for symbol in tuple(book.positions):
        book.close(end, symbol, "FOLD_END")
    book.observe(end, "FOLD_END")
    by_coin = attribution(db, symbols)
    equity = math.fsum((book.spot_cash, book.perp_cash))
    if abs(equity - INITIAL - math.fsum(item["net_pnl"] for item in by_coin)) > 1e-6:
        raise RuntimeError("carry equity and attribution failed reconciliation")
    intervals = db.execute("SELECT opened_ms,closed_ms FROM pairs").fetchall()
    duration = end - start
    return {"start_ms": start, "end_ms": end, "starting_equity": INITIAL, "ending_equity": equity,
            "return_pct": (equity / INITIAL - 1) * 100,
            "annualized_pct": ((equity / INITIAL) ** (365 * DAY_MS / duration) - 1) * 100,
            "max_drawdown_pct": book.max_dd * 100, "deployed_pct": 100 * deployed_duration(intervals) / duration,
            "entries": len(intervals), "attribution": by_coin}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--prepare", action="store_true", help="qualify the fixed history without executing a strategy")
    modes.add_argument("--run", action="store_true", help="replay the qualified history without network access")
    args = parser.parse_args()
    directory = Path("data/backtests").absolute()
    if directory.resolve() != directory or not directory.is_dir():
        raise ValueError("expected the real data/backtests directory in the project")
    evidence = directory / "p10_v5_coverage.json"
    files = [(name, db, db.with_suffix(".json")) for name, db, _ in fold_files(directory / "p10_v5.db", 8)]
    if args.run:
        prior = json.loads(evidence.read_text(encoding="utf-8"))
        for _, db, output in files:
            safe_output(directory, db)
            if output.exists() or output.is_symlink():
                raise FileExistsError(output)
    candles, funding, cover = asyncio.run(load_daily_portfolio(
        directory, SYMBOLS, START, END, spot_symbols=SYMBOLS, spot_lead_days=60, fetch=args.prepare))
    if args.prepare:
        with evidence.open("x", encoding="utf-8") as out:
            json.dump(cover, out, indent=2, allow_nan=False)
            out.write("\n")
        print("COVERAGE=" + json.dumps(cover), flush=True)
    if any(row["gaps"] for kind in ("bars", "funding") for row in cover[kind].values()):
        raise RuntimeError("carry history has gaps; see p10_v5_coverage.json")
    if args.prepare:
        return
    if cover["data_sha256"] != prior["data_sha256"] or cover["provider_pages"]:
        raise RuntimeError("history does not match the qualified offline snapshot")
    for (name, db_path, output), (start, end) in zip(files, fold_boundaries(START, END, 8), strict=True):
        require_disk(directory, FLOOR)
        with db_path.open("xb"):
            pass
        with closing(sqlite3.connect(db_path)) as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.executescript(SCHEMA)
            with db:
                result = replay_fold(db, candles, funding, start, end)
                metadata = {"strategy": "carry_dn_v5", "version": "v5.0.0", "fold": name, "universe": SYMBOLS,
                            "history_sha256": cover["data_sha256"], "start_ms": start, "end_ms": end}
                db.executemany("INSERT INTO metadata VALUES (?,?)",
                               ((k, json.dumps(v)) for k, v in metadata.items()))
            if db.execute("PRAGMA integrity_check").fetchone() != ("ok",) or db.execute(
                    "PRAGMA foreign_key_check").fetchone():
                raise RuntimeError(f"{name} failed SQLite verification")
        with output.open("x", encoding="utf-8") as out:
            json.dump({"metadata": metadata, **result}, out, indent=2, allow_nan=False)
            out.write("\n")
        print(f"{name}: return={result['return_pct']:+.6f}% max_dd={result['max_drawdown_pct']:.6f}% "
              f"entries={result['entries']}", flush=True)


if __name__ == "__main__":
    main()
