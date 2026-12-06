import asyncio
import json
import sqlite3
from contextlib import closing
from dataclasses import astuple, replace
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from sentinel.bars import Bar, normalize_bars
from sentinel.crypto import Mark, normalize_quote
from sentinel.models import MacroQuote
from sentinel.paper import FUNDING_INTERVAL, Paper, records
from sentinel.phase2 import PaperRuntime
from sentinel.polling import news_feed
from sentinel.regime import Regime, classify, market_open
from sentinel.storage import MIGRATIONS, Storage, open_db
from sentinel.strategies import FundingSnapback, MacroTrend
from sentinel.strategies.base import Context, Idea

CONFIG = yaml.safe_load((Path(__file__).resolve().parents[1] / "config.yaml").read_text())
BOUNDARY = 62000 * FUNDING_INTERVAL
NOW = BOUNDARY - 100_000


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr("sentinel.storage.require_disk", lambda *args: None)
    path = tmp_path / "test.db"
    with closing(open_db(path)) as db:
        yield Storage(db, path, CONFIG["retention"])


@pytest.fixture
def regime(store):
    return classify(store, NOW, CONFIG["regime"], [])


def quote(symbol, now, market="perp", bid=99.98, ask=100.0, rate=None):
    data = {"s": symbol, "b": str(bid), "a": str(ask), "B": 1_000_000,
            "A": 1_000_000, "E": now - 15}
    mark = Mark(rate, 101, now - 20) if rate is not None else None
    return normalize_quote(data, market, now, mark)


def submit(paper, regime, symbol="BTCUSDT", now=NOW, side="LONG",
           market="perp", stop=None, target=None, trigger=None):
    strategy = FundingSnapback(CONFIG["strategies"]["funding_snapback_v1"]) if market == "perp" else (
        MacroTrend(CONFIG["strategies"]["macro_trend_v1"]))
    q = quote(symbol, now, market)
    entry = q.ask if side == "LONG" else q.bid
    sign = 1 if side == "LONG" else -1
    context = Context(q, regime, [], [], trigger if trigger is not None else now - 1000)
    idea = Idea(side, entry, stop if stop is not None else entry - 5 * sign,
                target if target is not None else entry + 10 * sign, 0.6, "synthetic fixture")
    return paper.submit(now, strategy, context, idea)


def reconciliation(paper):
    db = paper.db
    realized = [r[0] for r in db.execute("SELECT net_pnl_usd FROM paper_positions WHERE status='CLOSED'")]
    unrealized = [r[0] for r in db.execute("SELECT unrealized_pnl_usd FROM paper_positions WHERE status='OPEN'")]
    expected = paper.starting + sum(realized) + sum(unrealized)
    account = paper.account()
    assert abs(account.equity - expected) <= 1e-6
    assert abs(account.balance - (paper.starting + sum(realized))) <= 1e-6
    return expected


def test_upgrade_preserves_phase1_and_enforces_foreign_keys(tmp_path):
    old = tmp_path / "migrations"
    old.mkdir()
    first = "001_init_ingestion.sql"
    (old / first).write_bytes((MIGRATIONS / first).read_bytes())
    path = tmp_path / "live_shape.db"
    with closing(open_db(path, old)) as db, db:
        db.execute("INSERT INTO feed_health(adapter_name,status) VALUES ('preserved','ok')")
    with closing(open_db(path)) as db:
        assert db.execute("SELECT version FROM schema_migrations ORDER BY version").fetchall() == [(1,), (2,), (3,), (4,), (5,), (6,), (7,), (8,), (9,), (10,), (11,), (12,), (13,), (14,), (15,), (16,), (17,), (18,), (19,), (20,), (21,), (22,)]
        assert db.execute("SELECT adapter_name FROM feed_health").fetchall() == [("preserved",)]
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("""
                INSERT INTO signals VALUES (1, 100, 's','v','BTCUSDT','binance','spot',
                    'LONG','EMITTED',100,90,120,0.6,'fixture',999,NULL,90)
            """)
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("""
                INSERT INTO paper_positions (signal_id,strategy_name,strategy_version,symbol,venue,
                    market_type,direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,
                    fees_usd,unrealized_pnl_usd)
                VALUES (999,'s','v','BTCUSDT','binance','spot','LONG','OPEN',1,100,90,120,100,1,-1)
            """)
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("""
                INSERT INTO paper_equity_ledger
                  (ts_ms,event_type,balance_usd,equity_usd,open_positions_count,drawdown_pct,position_id)
                VALUES (100,'OPEN',10000,10000,1,0,999)
            """)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_news_skip_preserves_success_and_warns_separately(store, monkeypatch, caplog):
    body = b"""<rss version="2.0"><channel><title>test</title>
        <item><title>Fed news</title><link>https://test.invalid/one</link>
        <pubDate>Mon, 23 Nov 2026 01:00:00 GMT</pubDate></item>
        <item><title>undated</title><link>https://test.invalid/two</link></item>
        </channel></rss>"""
    current = int(datetime.fromisoformat("2026-11-23T02:00:00+00:00").timestamp() * 1000)

    async def response(*args, **kwargs):
        return body, current

    monkeypatch.setattr("sentinel.polling.read_body", response)
    rows, errors = asyncio.run(news_feed(None, "source", "https://test.invalid", 120))
    assert len(rows) == 1 and errors == [] and "skipped 1" in caplog.text
    assert store.poll("news", current, rows, errors, complete=True) == 1
    assert store.db.execute("SELECT status,last_ok_ts_ms,error_count FROM feed_health").fetchone() == (
        "ok", current, 0)
    assert store.poll("news", current + 1, rows, ["another source failed"], complete=True) == 0
    assert store.db.execute("SELECT status,last_ok_ts_ms,error_count FROM feed_health").fetchone() == (
        "degraded", current + 1, 1)


def ms(value):
    return int(datetime.fromisoformat(value).timestamp() * 1000)


@pytest.mark.parametrize(("now", "spx_age", "expected"), [
    ("2026-11-23T16:00:00+00:00", 300, "RISK_ON"),
    ("2026-11-23T16:00:00+00:00", 40000, "NEUTRAL"),
    ("2026-11-22T18:00:00+00:00", 180000, "MARKET_CLOSED"),
    ("2026-11-26T17:00:00+00:00", 80000, "MARKET_CLOSED"),
])
def test_regime_classifies_us_hours_weekend_and_holiday(store, now, spx_age, expected):
    at = ms(now)
    rows = [MacroQuote(symbol, "index", "fixture", price, change, at - spx_age * 1000,
                       at, 1, spx_age) for symbol, price, change in (
        ("^GSPC", 6000, 1.2), ("CL=F", 80, 0.3), ("^VIX", 17, 0), ("DX-Y.NYB", 100, 0.1))]
    store.poll("macro", at, rows, [], True)
    db = store.db
    with db:
        for i, (publication, receipt, tags) in enumerate(((at - 1, at, '["fed","oil"]'),
                     (at - 1, at + 1, '["macro"]'), (at - 22_000_000, at, '["oil"]'),
                     (at - 1, at, '["crypto"]'))):
            db.execute("""INSERT INTO news_items VALUES (NULL,?, 'test','title','https://test.invalid',
                           ?,?,?,'')""", (f"{i:064x}", publication, receipt, tags))
    outcome = classify(store, at, CONFIG["regime"], [])
    assert outcome.macro_state == expected
    assert db.execute("SELECT spx_change_pct,recent_macro_news_count FROM regime_snapshots").fetchone() == (1.2, 1)


def test_nyse_early_close_and_dst():
    config = CONFIG["regime"]
    assert market_open(ms("2026-07-10T13:35:00+00:00"), config["holidays"], config["early_closes"])
    assert market_open(ms("2026-11-27T17:59:00+00:00"), config["holidays"], config["early_closes"])
    assert not market_open(ms("2026-11-27T18:01:00+00:00"), config["holidays"], config["early_closes"])


def sequence(closes, market, interval, cutoff):
    period = 900_000 if interval == "15m" else 3_600_000
    return [Bar("BTCUSDT", "binance", market, interval, cutoff - (len(closes)-i)*period + 1,
                cutoff - (len(closes)-i-1)*period, close, close + 0.4, close - 0.4,
                close, 100) for i, close in enumerate(closes)]


def test_closed_bar_normalization_no_future_bar():
    beginning = BOUNDARY
    raw = [beginning, "100", "101", "99", "100", "50", beginning + 900_000 - 1]
    later = [beginning + 900_000, *raw[1:6], beginning + 1_800_000 - 1]
    bars = normalize_bars([raw, later], "BTCUSDT", "spot", "15m", beginning + 900_000)
    assert len(bars) == 1 and bars[0].is_closed == 1 and bars[0].close_ts_ms < later[0]


def strategy_context(strategy, side="SHORT"):
    cutoff = BOUNDARY - 1
    if strategy.market == "spot":
        hourly = list(range(100, 135)) + [134 - i * 1.4 for i in range(1, 7)] + [130.6]
        fast = list(range(100, 134))
        rate = None
    else:
        hourly = list(range(100, 133))
        fast = list(range(100, 131)) + [129]
        if side == "LONG":
            fast = [250 - x for x in fast]
        rate = 0.001 if side == "SHORT" else -0.001
    return Context(quote("BTCUSDT", cutoff + 30, strategy.market, rate=rate),
                   Regime(1, cutoff + 15, "MARKET_CLOSED", "NORMAL", 32),
                   sequence(fast, strategy.market, "15m", cutoff),
                   sequence(hourly, strategy.market, "1h", cutoff), cutoff)


def test_macro_trend_is_deterministic_and_crypto_continues_on_weekend():
    strategy = MacroTrend(CONFIG["strategies"]["macro_trend_v1"])
    context = strategy_context(strategy)
    first = strategy.evaluate(context)
    assert first is not None and first.direction == "LONG"
    assert first == strategy.evaluate(context)
    assert first.target - first.entry == pytest.approx(2 * (first.entry - first.stop))
    risk_off = replace(context.regime, macro_state="RISK_OFF")
    assert strategy.evaluate(replace(context, regime=risk_off)) is None
    future = replace(context.bars_15m[-1], close_ts_ms=context.trigger_close + 1)
    assert strategy.evaluate(replace(context, bars_15m=[*context.bars_15m, future])) is None


@pytest.mark.parametrize("side", ["LONG", "SHORT"])
def test_funding_snapback_threshold_exhaustion_and_no_lookahead(side):
    strategy = FundingSnapback(CONFIG["strategies"]["funding_snapback_v1"])
    context = strategy_context(strategy, side)
    result = strategy.evaluate(context)
    assert result is not None and result.direction == side and result == strategy.evaluate(context)
    assert abs(result.target - result.entry) == pytest.approx(1.5 * abs(result.entry - result.stop))
    future = replace(context.bars_15m[-1], close_ts_ms=context.trigger_close + 1)
    assert strategy.evaluate(replace(context, bars_15m=context.bars_15m + [future])) is None
    assert strategy.evaluate(replace(context, bars_15m=[*context.bars_15m[:-1],
                                                        replace(context.bars_15m[-1], is_closed=0)])) is None
    quiet = replace(context.quote, funding_rate=0.00049)
    assert strategy.evaluate(replace(context, quote=quiet)) is None


def test_runtime_only_evaluates_post_start_closes_with_live_quotes(store):
    settings = {**CONFIG, "auto_execute_v1": True, "crypto": {**CONFIG["crypto"], "symbols": ["BTCUSDT"]}}
    runtime = PaperRuntime(None, store, settings, BOUNDARY + 1)
    now = BOUNDARY + 30
    runtime.regime = classify(store, now, CONFIG["regime"], [])
    runtime.on_quote(quote("BTCUSDT", now, "spot"))
    runtime.on_quote(quote("BTCUSDT", now, "perp", rate=0.001))
    runtime.bars.warmed.update(runtime.bars.series)
    for strategy in runtime.strategies:
        context = strategy_context(strategy)
        with store.db:
            store.db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                 map(astuple, context.bars_15m + context.bars_1h))
    runtime.evaluate(now)
    assert runtime.evaluations == 0
    assert store.db.execute("SELECT count(*) FROM signals").fetchone() == (0,)
    runtime.startup = BOUNDARY - 10
    runtime.evaluate(now)
    assert runtime.evaluations == 2
    assert store.db.execute("SELECT count(*) FROM signals WHERE status='EXECUTED'").fetchone() == (1,)


def test_per_strategy_symbol_cooldown_and_same_bar_survive_restart(store, regime):
    p = Paper(store, CONFIG["paper"], NOW)
    assert submit(p, regime, stop=99, target=99.99) == "REJECTED_RISK"
    assert submit(p, regime, now=NOW + 10_000, stop=99, target=99.99) is None
    second = Paper(store, CONFIG["paper"], NOW + 30 * 60_000)
    assert submit(second, regime, now=NOW + 30 * 60_000, trigger=NOW - 1000) is None
    assert submit(second, regime, now=NOW + 30 * 60_000) == "EXECUTED"
    assert second.account().count == 1


@pytest.mark.parametrize(("side","market","exit_bid","exit_ask","reason"), [
    ("LONG","spot",94.50,94.75,"STOP_LOSS"),
    ("LONG","perp",111.00,111.15,"TAKE_PROFIT"),
    ("SHORT","perp",106.00,106.50,"STOP_LOSS"),
    ("SHORT","perp",88.00,89.00,"TAKE_PROFIT"),
])
def test_touch_fills_slippage_fees_brackets_and_reconciliation(store, regime, side, market,
                                                             exit_bid, exit_ask, reason):
    p = Paper(store, CONFIG["paper"], NOW)
    assert submit(p, regime, side=side, market=market) == "EXECUTED"
    row = records(store.db, "SELECT * FROM paper_positions")[0]
    qty, entry = row["qty"], row["entry_price"]
    sign = 1 if side == "LONG" else -1
    assert entry == pytest.approx((100 if sign == 1 else 99.98) * (1 + sign * p.slip))
    estimated_stop = row["stop_loss"] * (1 - sign * p.slip)
    assert qty * (sign*(entry-estimated_stop) + p.fee(market)*(entry+estimated_stop)) <= 100.000001
    assert qty * entry <= 10000.000001
    assert abs(p.mark_account(NOW + 1).equity - reconciliation(p)) <= 1e-6
    p.on_quote(quote("BTCUSDT", NOW + 50, market, bid=99.90, ask=99.95))
    assert p.account().count == 1
    reconciliation(p)
    p.on_quote(quote("BTCUSDT", NOW + 100, market, bid=exit_bid, ask=exit_ask))
    closed = records(store.db, "SELECT * FROM paper_positions")[0]
    expected_exit = (exit_bid if sign == 1 else exit_ask) * (1 - sign * p.slip)
    fees = p.fee(market) * qty * (entry + expected_exit)
    expected_pnl = sign * qty * (expected_exit - entry) - fees
    assert (closed["status"], closed["exit_reason"]) == ("CLOSED", reason)
    assert closed["exit_price"] == pytest.approx(expected_exit)
    assert closed["fees_usd"] == pytest.approx(fees)
    assert closed["net_pnl_usd"] == pytest.approx(expected_pnl)
    assert abs(reconciliation(p) - (10000 + expected_pnl)) <= 1e-6
    assert store.db.execute("SELECT event_type FROM paper_equity_ledger ORDER BY id DESC LIMIT 1").fetchone() == ("CLOSE",)


def test_position_and_portfolio_risk_caps_and_global_dd_latch(store, regime):
    p = Paper(store, {**CONFIG["paper"], "max_open_positions": 1}, NOW)
    assert submit(p, regime, stop=99.96) == "EXECUTED"
    qty, entry, fees = store.db.execute("SELECT qty,entry_price,fees_usd FROM paper_positions").fetchone()
    assert qty*entry <= 10000.000001
    assert qty*entry + fees <= p.account().equity + 1e-6
    assert submit(p, regime, symbol="ETHUSDT") == "REJECTED_RISK"
    assert store.db.execute("SELECT rejection_reason FROM signals WHERE symbol='ETHUSDT'").fetchone() == (
        "MAX_OPEN_POSITIONS",)
    p.on_quote(quote("BTCUSDT", NOW + 1000, bid=50, ask=50.1))
    assert p.account().count == 0
    resumed = Paper(store, CONFIG["paper"], NOW + 1001)
    assert submit(resumed, regime, symbol="SOLUSDT", now=NOW + 1001) == "REJECTED_RISK"
    assert store.db.execute("SELECT rejection_reason FROM signals WHERE symbol='SOLUSDT'").fetchone() == (
        "DRAWDOWN_CIRCUIT_BREAKER",)
    reconciliation(resumed)


def test_max_one_position_per_symbol_across_markets(store, regime):
    p = Paper(store, CONFIG["paper"], NOW)
    assert submit(p, regime) == "EXECUTED"
    assert submit(p, regime, now=NOW + 1, market="spot") == "REJECTED_RISK"
    assert store.db.execute("SELECT rejection_reason FROM signals WHERE status='REJECTED_RISK'").fetchone() == (
        "SYMBOL_ALREADY_OPEN",)


def test_8h_funding_uses_pre_boundary_rate_both_signs_and_reconciles(store, regime):
    p = Paper(store, CONFIG["paper"], NOW)
    assert submit(p, regime) == "EXECUTED"
    assert submit(p, regime, symbol="ETHUSDT", side="SHORT") == "EXECUTED"
    for symbol in ("BTCUSDT", "ETHUSDT"):
        p.on_mark(symbol, Mark(0.001, 105, BOUNDARY - 50), BOUNDARY - 45)
    p.fund(BOUNDARY - 1)
    assert store.db.execute("SELECT count(*) FROM paper_equity_ledger WHERE event_type='FUNDING'").fetchone() == (0,)
    p.on_mark("BTCUSDT", Mark(0.5, 200, BOUNDARY + 1), BOUNDARY + 2)
    p.fund(BOUNDARY + 100)
    for direction, amount, qty in store.db.execute("SELECT direction,funding_usd,qty FROM paper_positions"):
        assert amount == pytest.approx(qty * 105 * 0.001 * (-1 if direction == "LONG" else 1))
    resumed = Paper(store, CONFIG["paper"], BOUNDARY + 200)
    resumed.fund(BOUNDARY + 201)
    events = store.db.execute("SELECT funding_boundary_ms FROM paper_equity_ledger WHERE event_type='FUNDING'").fetchall()
    assert events == [(BOUNDARY,), (BOUNDARY,)]
    reconciliation(resumed)
    resumed.on_quote(quote("BTCUSDT", BOUNDARY + 400, bid=112, ask=112.10))
    net, gross, fees, funding = store.db.execute("""
        SELECT net_pnl_usd,gross_pnl_usd,fees_usd,funding_usd FROM paper_positions WHERE symbol='BTCUSDT'
    """).fetchone()
    assert net == pytest.approx(gross - fees + funding)
    reconciliation(resumed)


def test_stale_perp_or_pre_close_quote_cannot_fill_or_trigger_stop(store, regime):
    p = Paper(store, CONFIG["paper"], NOW)
    s = FundingSnapback(CONFIG["strategies"]["funding_snapback_v1"])
    q = replace(quote("BTCUSDT", NOW), source_ts_ms=NOW - 2000)
    idea = Idea("LONG", 100, 95, 110, 0.6, "fixture")
    assert p.submit(NOW, s, Context(q, regime, [], [], NOW - 1000), idea) == "EXPIRED"
    assert submit(p, regime, symbol="ETHUSDT") == "EXECUTED"
    old = replace(quote("ETHUSDT", NOW + 50, bid=90, ask=91), source_ts_ms=NOW - 4000)
    p.on_quote(old)
    assert p.account().count == 1
    p.on_quote(quote("ETHUSDT", NOW + 100, bid=90, ask=91))
    assert p.account().count == 0
    reconciliation(p)


def test_regime_reports_atr_volatility(store):
    now = BOUNDARY + 10
    flat = sequence([100] * 30, "perp", "1h", BOUNDARY - 1)
    volatile = [replace(bar, low=97, high=103) for bar in flat]
    with store.db:
        store.db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                             map(astuple, volatile))
    snapshot = classify(store, now, CONFIG["regime"], ["BTCUSDT"])
    assert snapshot.vol_state == "HIGH"
    details = store.db.execute("SELECT details_json FROM regime_snapshots").fetchone()[0]
    assert json.loads(details)["mean_atr_pct"] == 6.0


def test_funding_does_not_invent_rates_or_charge_new_boundary_positions(store, regime):
    p = Paper(store, CONFIG["paper"], NOW)
    assert submit(p, regime) == "EXECUTED"
    assert submit(p, regime, symbol="SOLUSDT", now=BOUNDARY) == "EXECUTED"
    p.on_mark("SOLUSDT", Mark(0.001, 120, BOUNDARY - 1), BOUNDARY)
    p.on_mark("BTCUSDT", Mark(0.001, 120, BOUNDARY + 1), BOUNDARY + 2)
    assert store.db.execute("SELECT count(*) FROM paper_equity_ledger WHERE event_type='FUNDING'").fetchone() == (0,)
    reconciliation(p)


@pytest.mark.parametrize("source_delta,receipt_delta,settles", [
    (-500, -530, True), (5, -25, False), (-10, 20, False), (-100, -700, False),
])
def test_funding_requires_both_clocks_before_boundary(store, regime, source_delta, receipt_delta, settles):
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime) == "EXECUTED"
    paper.on_mark("BTCUSDT", Mark(.001, 105, BOUNDARY + source_delta), BOUNDARY + receipt_delta)
    paper.fund(BOUNDARY + 100)
    events = store.db.execute("SELECT funding_boundary_ms FROM paper_equity_ledger WHERE event_type='FUNDING'").fetchall()
    assert events == ([(BOUNDARY,)] if settles else [])
    reconciliation(paper)


@pytest.mark.parametrize("skew,closes", [(50, True), (5000, False)])
def test_perp_stop_tolerates_only_bounded_future_skew(store, regime, skew, closes):
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime) == "EXECUTED"
    received = NOW+50
    q = replace(quote("BTCUSDT", received, bid=90, ask=91), source_ts_ms=received+skew)
    assert paper.on_quote(q) == ("STOP_LOSS" if closes else None)


@pytest.mark.parametrize("skew,result", [(50, "EXECUTED"), (5000, "EXPIRED")])
def test_perp_entry_tolerates_only_bounded_future_skew(store, regime, skew, result):
    paper = Paper(store, CONFIG["paper"], NOW)
    q = replace(quote("BTCUSDT", NOW), source_ts_ms=NOW+skew)
    strategy = FundingSnapback(CONFIG["strategies"]["funding_snapback_v1"])
    assert paper.submit(NOW, strategy, Context(q, regime, [], [], NOW-1000),
                        Idea("LONG", 100, 95, 110, .6, "fixture")) == result
