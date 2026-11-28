import asyncio
import json
import logging
import math
import os
from bisect import bisect_left, bisect_right
from contextlib import closing
from dataclasses import astuple

from .history import DAY_MS, FUNDING_LEAD_DAYS, INTERVALS, download
from .indicators import atr
from .models import Quote, utc_ms
from .paper import FUNDING_INTERVAL, Paper, records, transaction
from .regime import Regime
from .storage import Storage, open_db
from .strategies import STRATEGIES
from .strategies.base import Context

STEP = INTERVALS["15m"]
HOUR = INTERVALS["1h"]
LOG = logging.getLogger(__name__)
V2_SETS = {"v2", "trend_v2_solo"}
EXTRA_SCHEMA = """
CREATE TABLE replay_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE replay_funding (
    position_id INTEGER NOT NULL REFERENCES paper_positions(id), ts_ms INTEGER NOT NULL,
    rate REAL NOT NULL, mark_proxy REAL NOT NULL, payment_usd REAL NOT NULL,
    PRIMARY KEY(position_id,ts_ms)
) STRICT, WITHOUT ROWID;
"""


def replay_quote(symbol, market, price, now, half_spread, funding=None, executable=None):
    bid, ask = price * (1 - half_spread), price * (1 + half_spread)
    if executable is not None:
        side, touch = executable
        if side == "LONG":
            bid, ask = touch, touch * (1 + half_spread) / (1 - half_spread)
        else:
            bid, ask = touch * (1 - half_spread) / (1 + half_spread), touch
    return Quote(symbol, "binance", market, bid, ask, 1e12, 1e12, half_spread * 20_000,
                 funding, None, now if market == "perp" else None, now, 0)


def intrabar_touch(bar, direction, stop, target, half_spread):
    sign = 1 if direction == "LONG" else -1
    multiplier = 1 - sign * half_spread
    adverse, favorable = (bar.low, bar.high) if sign > 0 else (bar.high, bar.low)
    opening_touch = bar.open * multiplier
    if sign * (adverse * multiplier - stop) <= 0:
        # Stop first when both brackets cross, even if the candle opened beyond target.
        return (min(opening_touch, stop) if sign > 0 else max(opening_touch, stop)), "STOP_LOSS"
    if target is not None and sign * (favorable * multiplier - target) >= 0:
        return target, "TAKE_PROFIT"
    return bar.close * multiplier, None


class Series:
    def __init__(self, values):
        self.values = values
        self.closes = [bar.close_ts_ms for bar in values]
        self.opens = {bar.open_ts_ms: bar for bar in values}

    def closed(self, now, limit=200):
        index = bisect_left(self.closes, now)
        return self.values[max(0, index - limit):index]


class ReplayPaper(Paper):
    DESK_GUARDS = False

    def fund(self, now):
        # The historical settlement feed supplies the schedule and actual timestamps.
        return

    def settle(self, event, mark):
        with transaction(self.db):
            for position in records(self.db, """
                SELECT id, qty, direction FROM paper_positions WHERE symbol=? AND venue='binance'
                  AND market_type='perp' AND status='OPEN' AND opened_ts_ms<? AND NOT EXISTS (
                    SELECT 1 FROM replay_funding WHERE position_id=paper_positions.id AND ts_ms=?
                  )
            """, (event.symbol, event.ts_ms, event.ts_ms)):
                payment = -position["qty"] * mark * event.rate * (1 if position["direction"] == "LONG" else -1)
                position_id = position["id"]
                self.db.execute("INSERT INTO replay_funding VALUES (?,?,?,?,?)",
                                (position_id, event.ts_ms, event.rate, mark, payment))
                self.db.execute("""
                    UPDATE paper_positions SET funding_usd=funding_usd+?,
                        unrealized_pnl_usd=unrealized_pnl_usd+? WHERE id=?
                """, (payment, payment, position_id))
                nominal = event.ts_ms - event.ts_ms % FUNDING_INTERVAL
                note = f"historical_funding rate={event.rate} mark_proxy={mark} actual_ts={event.ts_ms}"
                if event.ts_ms - nominal <= 60_000 and not self.db.execute("""
                    SELECT 1 FROM paper_equity_ledger WHERE position_id=? AND funding_boundary_ms=?
                """, (position_id, nominal)).fetchone():
                    self.ledger(event.ts_ms, "FUNDING", position_id, note, nominal)
                else:
                    # Migration 002 permits only 8h boundary keys. The auxiliary row
                    # records nonstandard settlements exactly while this MARK reconciles equity.
                    self.ledger(event.ts_ms, "MARK", position_id, note)


def context_for(strategy, series, symbol, now, quote, regime):
    short = series[symbol, strategy.market, "15m"].closed(now)
    hourly = series[symbol, strategy.market, "1h"].closed(now)
    trigger = hourly if strategy.interval == "1h" else short
    if not trigger or trigger[-1].close_ts_ms != now - 1:
        return None
    return Context(quote, regime, short, hourly, trigger[-1].close_ts_ms)


def historical_context(strategy, series, symbol, now, quote, regime, settlements):
    from .strategies.historical_v2 import HistoricalContext

    candles = series[symbol, strategy.market, strategy.interval].closed(now)
    if not candles or candles[-1].close_ts_ms != now - 1:
        return None
    return HistoricalContext(quote, regime, candles, settlements, candles[-1].close_ts_ms)


def neutral_regime(db, now, series, symbols, config):
    values = []
    for symbol in symbols:
        hourly = series[symbol, "perp", "1h"].closed(now)
        width = atr(hourly, config["atr_period"])
        if width is not None:
            values.append(100 * width / hourly[-1].close)
    average = sum(values) / len(values) if values else None
    volatility = "LOW" if average is not None and average < config["atr_low_pct"] else (
        "HIGH" if average is not None and average >= config["atr_high_pct"] else "NORMAL")
    details = json.dumps({"macro_news_absent": True, "macro_vix_absent": True, "mean_atr_pct": average})
    with db:
        inserted = db.execute("""
            INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,recent_macro_news_count,details_json)
            VALUES (?,'NEUTRAL',?,0,?)
        """, (now, volatility, details))
    return Regime(inserted.lastrowid, now, "NEUTRAL", volatility, None)


def select_strategies(config, strategy_set):
    if strategy_set == "breakout_1d_v3":
        from .strategies.breakout_1d_v3 import Breakout1dV3

        return [Breakout1dV3()]
    if strategy_set in V2_SETS:
        from .strategies.trend_4h_v2 import Trend4hV2

        if strategy_set == "trend_v2_solo":
            return [Trend4hV2()]
        from .strategies.funding_zscore_v2 import FundingZScoreV2

        return [Trend4hV2(), FundingZScoreV2()]
    return [strategy(config["strategies"][strategy.name]) for strategy in STRATEGIES]


def offline_config(config, risk):
    if risk is None:
        return config
    if not math.isfinite(risk) or not 0 < risk <= 100:
        raise ValueError("offline risk percent must be in (0, 100]")
    return {**config, "paper": {**config["paper"], "max_risk_pct": risk}}


def replay(store, bars, funding, config, symbols, start, end, half_spread_bps, strategies=None,
           *, strategy_set="v1", segment=None):
    db = store.db
    width = half_spread_bps / 10_000
    spread = {key: Series(values) for key, values in bars.items()}
    db.executescript(EXTRA_SCHEMA)
    with db:
        db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                       (astuple(bar) for series in bars.values() for bar in series if bar.interval != "4h"))
    paper = ReplayPaper(store, config["paper"], start)
    algorithms = strategies if strategies is not None else select_strategies(config, strategy_set)
    settlement_times = {symbol: [event.ts_ms for event in events] for symbol, events in funding.items()}
    all_funding = sorted((event for events in funding.values() for event in events),
                         key=lambda event: (event.ts_ms, event.symbol))
    last_rate = {}
    cursor = 0
    checks = 0
    regime = None
    split = start + ((end - start) // STEP * 3 // 5) * STEP

    def apply_funding(t, inclusive):
        nonlocal cursor
        while cursor < len(all_funding):
            event = all_funding[cursor]
            if event.ts_ms > t or (not inclusive and event.ts_ms == t):
                break
            last_rate[event.symbol] = event.rate
            if event.ts_ms >= start:
                preceding = spread[event.symbol, "perp", "15m"].closed(event.ts_ms, 1)
                if preceding:
                    paper.settle(event, preceding[0].close)
            cursor += 1

    for now in range(start, end + 1, STEP):
        if now > start:
            # Within a candle the trigger time is unobservable. Book known
            # settlements first, then realize any bracket resolution at close.
            apply_funding(now, False)
            for position in records(db, """
                SELECT symbol,market_type,direction,stop_loss,take_profit
                FROM paper_positions WHERE status='OPEN' ORDER BY id
            """):
                symbol, market, direction, stop, target = position
                bar = spread[symbol, market, "15m"].opens[now - STEP]
                observed, _ = intrabar_touch(bar, direction, stop, target, width)
                paper.on_quote(replay_quote(symbol, market, bar.close, now - 1, width,
                                            executable=(direction, observed)))
        apply_funding(now, True)
        paper.mark_account(now)
        if now == end:
            break
        if regime is None or now % HOUR == 0:
            regime = neutral_regime(db, now, spread, symbols, config["regime"])
        for algorithm in algorithms:
            if now % INTERVALS[algorithm.interval]:
                continue
            for symbol in symbols:
                bar = spread[symbol, algorithm.market, "15m"].opens[now]
                if strategy_set in V2_SETS:
                    index = bisect_right(settlement_times.get(symbol, []), now - 1)
                    known = funding.get(symbol, [])[max(0, index - 90):index]
                    quote = replay_quote(symbol, algorithm.market, bar.open, now, width,
                                         known[-1].rate if known else None)
                    ctx = historical_context(algorithm, spread, symbol, now, quote, regime, known)
                else:
                    quote = replay_quote(symbol, algorithm.market, bar.open, now, width,
                                         last_rate.get(symbol) if algorithm.market == "perp" else None)
                    ctx = context_for(algorithm, spread, symbol, now, quote, regime)
                if ctx:
                    checks += 1
                    if idea := algorithm.evaluate(ctx):
                        paper.submit(now, algorithm, ctx, idea)
    metadata = {
        "start_ms": start, "end_ms": end, "strategy_set": strategy_set,
        "half_spread_bps": half_spread_bps, "symbols": list(symbols), "strategy_evaluations": checks,
        "risk_per_trade_pct": config["paper"]["max_risk_pct"],
        "strategies": [{"name": item.name, "version": item.version} for item in algorithms],
        "entry": "next 15m bar open with modeled BBO",
        "intrabar_tie": "stop first; exits booked at candle end",
        "funding": "actual historical timestamp and rate, latest available 15m close as mark",
        "macro": "NEUTRAL; historical macro, VIX and news absent",
        "book_depth": "unavailable; simulated unlimited top-of-book size",
    }
    if segment is None:
        metadata.update(split_ms=split, split="continuous, frozen parameters; trade attribution by close time")
    else:
        metadata.update(segment=segment, split="independent account and breaker state, no cross-segment exposure")
    with db:
        db.executemany("INSERT INTO replay_metadata VALUES (?,?)",
                       ((name, json.dumps(value)) for name, value in metadata.items()))
    return metadata


def safe_output(directory, out):
    directory = directory.resolve()
    resolved = out.resolve()
    if (not resolved.is_relative_to(directory) or resolved == directory
            or resolved.suffix != ".db" or resolved.name == "history_cache.db"):
        raise ValueError("backtest outputs must be .db files under data/backtests")
    if out.exists() or out.is_symlink():
        raise FileExistsError(out)
    return resolved


def replay_file(out, bars, funding, quality, config, symbols, start, end, half_spread_bps,
                *, strategy_set="v1", segment=None, strategies=None, max_same_direction=None):
    fd = os.open(out, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    with closing(open_db(out)) as db:
        store = Storage(db, out, config["retention"])
        if strategy_set == "breakout_1d_v3":
            from .breakout_replay import replay_breakout

            metadata = replay_breakout(store, bars, funding, config, symbols, start, end, half_spread_bps,
                                       segment, max_same_direction, strategies)
        else:
            metadata = replay(store, bars, funding, config, symbols, start, end, half_spread_bps,
                              strategies, strategy_set=strategy_set, segment=segment)
        with db:
            db.execute("INSERT INTO replay_metadata VALUES ('history_quality',?)", (json.dumps(quality),))
        if db.execute("PRAGMA integrity_check").fetchone() != ("ok",) or db.execute(
                "PRAGMA foreign_key_check").fetchone() is not None:
            raise RuntimeError("run database failed integrity verification")
        if db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            raise RuntimeError("run database checkpoint busy")
    print("REPLAY=" + json.dumps(metadata), flush=True)
    return out


def split_files(out):
    return [(segment, out.with_name(f"{out.stem}_{segment}.db"),
             out.with_name(f"{out.stem}_{segment}_report.json")) for segment in ("diagnostic", "holdout")]


def fold_files(out, count):
    return [(name, out.with_name(f"{out.stem}_{name}.db"),
             out.with_name(f"{out.stem}_{name}_report.json")) for index in range(1, count + 1)
            for name in (f"fold{index}",)]


def fold_boundaries(start, end, count):
    length = end - start
    if count < 1 or length <= 0 or length % (count * STEP):
        raise ValueError("folds must divide the replay window into equal 15m-aligned intervals")
    width = length // count
    return [(left, left + width) for left in range(start, end, width)]


def segment_history(bars, funding, start, end, strategy_set):
    candles = {}
    for key, series in bars.items():
        period = INTERVALS[key[2]]
        earliest = start - start % period - 200 * period
        candles[key] = [bar for bar in series if earliest <= bar.open_ts_ms and bar.close_ts_ms < end]
    lead = FUNDING_LEAD_DAYS if strategy_set in V2_SETS else 1
    settlements = {symbol: [event for event in events if start - lead * DAY_MS <= event.ts_ms <= end]
                   for symbol, events in funding.items()}
    return candles, settlements


def run_split(files, bars, funding, quality, config, symbols, start, end, spread,
              *, strategy_set, strategy_factory=None):
    midpoint = start + ((end - start) // STEP * 3 // 5) * STEP
    run_windows(files, ((start, midpoint), (midpoint, end)), bars, funding, quality, config, symbols, spread,
                strategy_set=strategy_set, strategy_factory=strategy_factory)


def run_windows(files, windows, bars, funding, quality, config, symbols, spread,
                *, strategy_set, strategy_factory=None, max_same_direction=None):
    from .analytics import report
    from .backup import readonly
    from .overlap import correlation

    for (segment, database, result), (left, right) in zip(files, windows, strict=True):
        candles, settlements = segment_history(bars, funding, left, right, strategy_set)
        replay_file(database, candles, settlements, quality, config, symbols, left, right, spread,
                    strategy_set=strategy_set, segment=segment,
                    strategies=strategy_factory() if strategy_factory else None,
                    max_same_direction=max_same_direction)
        outcome = report(database)
        with readonly(database) as db:
            reasons = ("STOP_LOSS", "TRAILING_STOP") if strategy_set == "breakout_1d_v3" else ("STOP_LOSS",)
            outcome["correlation"] = correlation(db, left, right, reasons)
        with result.open("x", encoding="utf-8") as stream:
            json.dump(outcome, stream, indent=2, allow_nan=False)
            stream.write("\n")
        metrics = outcome["periods"]["full"]
        ledger = metrics["trade_metrics"]
        print(f"{segment}: return={metrics['return_pct']:.6f}% closed={ledger['closed_trades']} "
              f"max_dd={metrics['max_drawdown_pct']:.6f}% report={result}", flush=True)


def run_backtest(directory, out, days, symbols, config, half_spread_bps,
                 *, strategy_set="v1", split_reset=False, folds=None, risk=None, end_ms=None,
                 max_same_direction=None):
    out = safe_output(directory, out)
    daily = strategy_set == "breakout_1d_v3"
    max_days = 1460 if daily else 730
    if not 1 <= days <= max_days or not 0 <= half_spread_bps < 1000:
        raise ValueError(f"days must be 1–{max_days} and half-spread must be in [0,1000) bps")
    if folds is not None and split_reset:
        raise ValueError("use --folds or --split-reset")
    if max_same_direction is not None and (not daily or max_same_direction < 1):
        raise ValueError("--max-same-direction requires breakout_1d_v3 and a positive integer")
    if daily and not folds:
        raise ValueError("breakout_1d_v3 requires independent --folds")
    if daily and max_same_direction is None:
        max_same_direction = 1
    config = offline_config(config, risk)
    step = INTERVALS["4h"] if daily else STEP
    latest = utc_ms() // step * step
    end = latest if end_ms is None else end_ms
    if not 0 < end <= latest or end % step:
        raise ValueError("replay end must align to the execution bar's UTC boundary")
    start = end - days * DAY_MS
    windows = fold_boundaries(start, end, folds) if folds is not None else None
    if daily and any(left % step or right % step for left, right in windows):
        raise ValueError("daily breakout fold boundaries must align to 4h UTC bars")
    files = fold_files(out, folds) if windows else split_files(out) if split_reset else []
    for _, database, result in files:
        safe_output(directory, database)
        if result.exists() or result.is_symlink():
            raise FileExistsError(result)
    bars, funding, quality = asyncio.run(download(directory, symbols, start, end,
        four_hour=strategy_set in V2_SETS, perp_only=daily or strategy_set == "trend_v2_solo", daily=daily))
    print("HISTORY=" + json.dumps(quality), flush=True)
    if any(series["gaps"] for series in quality["bars"].values()):
        raise RuntimeError("candle gaps prevent replay; see HISTORY diagnostics")
    if (daily or strategy_set == "trend_v2_solo") and any(series["gaps"] for series in quality["funding"].values()):
        raise RuntimeError("funding gaps prevent solo replay; see HISTORY diagnostics")
    if windows:
        run_windows(files, windows, bars, funding, quality, config, symbols, half_spread_bps,
                    strategy_set=strategy_set, max_same_direction=max_same_direction)
        return [database for _, database, _ in files]
    if split_reset:
        run_split(files, bars, funding, quality, config, symbols, start, end, half_spread_bps, strategy_set=strategy_set)
        return [database for _, database, _ in files]
    return replay_file(out, bars, funding, quality, config, symbols, start, end, half_spread_bps,
                       strategy_set=strategy_set)
