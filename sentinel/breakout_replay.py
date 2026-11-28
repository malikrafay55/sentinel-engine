import json
import math
from dataclasses import astuple, replace

from .backtest import (EXTRA_SCHEMA, ReplayPaper, Series, historical_context, intrabar_touch,
                       replay_quote, select_strategies)
from .history import DAY_MS, INTERVALS
from .indicators import atr
from .paper import records, transaction
from .regime import Regime

STEP = INTERVALS["4h"]


def prepare_schema(db):
    # These tables are rebuilt only in a new replay file. The live migrations
    # retain their original bracket and interval constraints.
    tables = ("ohlcv_bars", "signals", "paper_positions", "paper_equity_ledger")
    changes = {
        "ohlcv_bars": ("'15m', '1h'", "'15m', '1h', '4h', '1d'"),
        "signals": ("take_profit REAL NOT NULL", "take_profit REAL"),
        "paper_positions": ("take_profit REAL NOT NULL", "take_profit REAL"),
    }
    with transaction(db):
        definitions = {}
        for table in tables:
            if db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                raise ValueError("breakout replay requires an empty database")
            definitions[table] = [row[0] for row in db.execute("""
                SELECT sql FROM sqlite_schema WHERE tbl_name=? AND sql IS NOT NULL AND type IN ('table','index')
                ORDER BY type DESC, name
            """, (table,))]
            if table in changes:
                old, new = changes[table]
                if definitions[table][0].count(old) != 1:
                    raise RuntimeError(f"unexpected replay table definition: {table}")
                definitions[table][0] = definitions[table][0].replace(old, new)
        for table in reversed(tables):
            db.execute(f"DROP TABLE {table}")
        for table in tables:
            for statement in definitions[table]:
                db.execute(statement)
    db.executescript(EXTRA_SCHEMA + """
        CREATE TABLE replay_trailing (
            position_id INTEGER PRIMARY KEY REFERENCES paper_positions(id),
            atr_mult REAL NOT NULL CHECK (atr_mult > 0)
        ) STRICT;
        CREATE TABLE replay_stop_updates (
            position_id INTEGER NOT NULL REFERENCES replay_trailing(position_id),
            decision_ms INTEGER NOT NULL,
            old_stop REAL NOT NULL, new_stop REAL NOT NULL, daily_atr REAL NOT NULL,
            PRIMARY KEY (position_id,decision_ms)
        ) STRICT, WITHOUT ROWID;
    """)


def ratchet(direction, stop, bar, width, multiplier):
    if direction == "LONG":
        return max(stop, bar.high - multiplier * width)
    return min(stop, bar.low + multiplier * width)


class BreakoutPaper(ReplayPaper):
    def __init__(self, store, config, now, max_same_direction):
        super().__init__(store, config, now)
        self.max_same_direction = max_same_direction

    def allocation(self, quote, idea, now):
        # Reuse the established fee-inclusive sizing and portfolio constraints.
        # Only the legacy target validation sees a stand-in for the absent target.
        priced = replace(idea, target=math.inf if idea.direction == "LONG" else 0.0)
        order, reason = super().allocation(quote, priced, now)
        if reason is None:
            count, = self.db.execute("""
                SELECT count(*) FROM paper_positions WHERE status='OPEN' AND direction=?
            """, (idea.direction,)).fetchone()
            if count >= self.max_same_direction:
                return None, "MAX_SAME_DIRECTION"
        return order, reason

    def submit_ranked(self, now, candidates):
        for strategy, context, idea in sorted(candidates, key=lambda item: (-item[2].strength, item[1].quote.symbol)):
            if self.submit(now, strategy, context, idea) == "EXECUTED":
                self.db.execute("""
                    INSERT INTO replay_trailing SELECT id, ? FROM paper_positions
                    WHERE symbol=? AND status='OPEN'
                """, (idea.trailing_stop_atr_mult, context.quote.symbol))
                self.db.commit()

    def mark_bars(self, now, series, half_spread):
        closed = []
        with transaction(self.db):
            for position in records(self.db, """
                SELECT p.*,s.stop_loss AS initial_stop FROM paper_positions p
                JOIN signals s ON s.id=p.signal_id WHERE p.status='OPEN' ORDER BY p.id
            """):
                bar = series[position["symbol"], "perp", "4h"].opens[now - STEP]
                touch, reason = intrabar_touch(bar, position["direction"], position["stop_loss"], None, half_spread)
                sign = 1 if position["direction"] == "LONG" else -1
                price = touch * (1 - sign * self.slip)
                gross = sign * (price - position["entry_price"]) * position["qty"]
                fees = position["fees_usd"] + price * position["qty"] * self.fee("perp")
                net = math.fsum((gross, position["funding_usd"], -fees))
                if reason:
                    reason = "TRAILING_STOP" if position["stop_loss"] != position["initial_stop"] else reason
                    self.db.execute("""
                        UPDATE paper_positions SET status='CLOSED',closed_ts_ms=?,exit_price=?,exit_reason=?,
                            gross_pnl_usd=?,fees_usd=?,net_pnl_usd=?,unrealized_pnl_usd=0 WHERE id=?
                    """, (now - 1, price, reason, gross, fees, net, position["id"]))
                    closed.append((position["id"], reason))
                else:
                    self.db.execute("UPDATE paper_positions SET unrealized_pnl_usd=? WHERE id=?",
                                    (net, position["id"]))
            for position_id, reason in closed:
                self.ledger(now - 1, "CLOSE", position_id, reason)

    def advance_daily_stops(self, now, series):
        with transaction(self.db):
            for position in records(self.db, """
                SELECT p.id,p.symbol,p.direction,p.stop_loss,t.atr_mult FROM paper_positions p
                JOIN replay_trailing t ON t.position_id=p.id WHERE p.status='OPEN'
            """):
                daily = series[position["symbol"], "perp", "1d"].closed(now)
                if not daily or daily[-1].close_ts_ms != now - 1:
                    raise ValueError("missing newly closed daily bar for stop update")
                width = atr(daily, 14)
                old = position["stop_loss"]
                new = ratchet(position["direction"], old, daily[-1], width, position["atr_mult"])
                if new != old:
                    self.db.execute("UPDATE paper_positions SET stop_loss=? WHERE id=?", (new, position["id"]))
                    self.db.execute("INSERT INTO replay_stop_updates VALUES (?,?,?,?,?)",
                                    (position["id"], now, old, new, width))


def replay_breakout(store, bars, funding, config, symbols, start, end, half_spread_bps,
                    segment, max_same_direction, strategies=None):
    db = store.db
    prepare_schema(db)
    series = {key: Series(values) for key, values in bars.items()}
    with db:
        db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                       (astuple(bar) for values in bars.values() for bar in values))
    paper = BreakoutPaper(store, config["paper"], start, max_same_direction)
    algorithms = strategies if strategies is not None else select_strategies(config, "breakout_1d_v3")
    settlements = iter(sorted((event for events in funding.values() for event in events),
                              key=lambda event: (event.ts_ms, event.symbol)))
    next_funding = next(settlements, None)
    checks = 0

    def apply_funding(limit):
        nonlocal next_funding
        while next_funding is not None and next_funding.ts_ms <= limit:
            event = next_funding
            next_funding = next(settlements, None)
            if event.ts_ms >= start:
                mark, = series[event.symbol, "perp", "4h"].closed(event.ts_ms, 1)
                paper.settle(event, mark.close)

    half_spread = half_spread_bps / 10_000
    for now in range(start, end + 1, STEP):
        apply_funding(now - 1)
        if now > start:
            paper.mark_bars(now, series, half_spread)
        apply_funding(now)
        paper.mark_account(now)
        if now == end:
            break
        if now % DAY_MS:
            continue
        paper.advance_daily_stops(now, series)
        with db:
            regime_id = db.execute("""
                INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,recent_macro_news_count,details_json)
                VALUES (?,'NEUTRAL','NORMAL',0,'{"historical_context":false}')
            """, (now,)).lastrowid
        regime = Regime(regime_id, now, "NEUTRAL", "NORMAL", None)
        candidates = []
        for algorithm in algorithms:
            for symbol in symbols:
                bar = series[symbol, "perp", "4h"].opens[now]
                quote = replay_quote(symbol, "perp", bar.open, now, half_spread)
                context = historical_context(algorithm, series, symbol, now, quote, regime, [])
                if context:
                    checks += 1
                    if idea := algorithm.evaluate(context):
                        candidates.append((algorithm, context, idea))
        paper.submit_ranked(now, candidates)

    metadata = {
        "start_ms": start, "end_ms": end, "strategy_set": "breakout_1d_v3", "segment": segment,
        "split": "independent account and breaker state, no cross-segment exposure",
        "half_spread_bps": half_spread_bps, "symbols": list(symbols), "strategy_evaluations": checks,
        "risk_per_trade_pct": config["paper"]["max_risk_pct"], "max_same_direction": max_same_direction,
        "strategies": [{"name": item.name, "version": item.version} for item in algorithms],
        "entry": "next 4h open at 00:00 UTC after the closed daily signal",
        "exit": "4h adverse touch, gap-aware, booked at bar end; daily ratchets affect subsequent bars",
        "funding": "actual rate and timestamp, latest available 4h close as mark",
        "benchmark_interval": "1d", "macro": "NEUTRAL; historical macro, VIX and news absent",
        "book_depth": "unavailable; simulated unlimited top-of-book size",
    }
    with db:
        db.executemany("INSERT INTO replay_metadata VALUES (?,?)",
                       ((name, json.dumps(value)) for name, value in metadata.items()))
    return metadata
