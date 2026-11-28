import sqlite3
from dataclasses import replace
from statistics import stdev

import pytest

from sentinel.backtest_xsec import SCHEMA, Portfolio, attribution, monday, rank_scores, weekly_returns
from sentinel.bars import Bar
from sentinel.history import DAY_MS, Funding

MONDAY = 1_700_784_000_000 + 3 * DAY_MS
RANKED = [("A", 4), ("B", 2), ("C", 1), ("D", -1)]


@pytest.fixture
def account():
    with sqlite3.connect(":memory:") as db:
        db.executescript(SCHEMA)
        yield Portfolio(db, {symbol: 100.0 for symbol, _ in RANKED}, MONDAY)


def test_rank_uses_only_twenty_one_completed_daily_returns():
    assert monday(MONDAY)
    values = [100 + i + i % 3 for i in range(22)]
    bars = []
    for i, close in enumerate(values):
        t = MONDAY - (22 - i) * DAY_MS
        bars.append(Bar("A", "binance", "perp", "1d", t, t + DAY_MS - 1, close, close, close, close, 1))
    expected = (values[-1] / values[0] - 1) / stdev([b/a - 1 for a,b in zip(values, values[1:])])
    future = replace(bars[-1], open_ts_ms=MONDAY, close_ts_ms=MONDAY+DAY_MS-1, close=1e9)
    assert rank_scores({"A": [*bars, future]}, MONDAY) == [("A", pytest.approx(expected))]
    with pytest.raises(ValueError, match="missing closed"):
        rank_scores({"A": [*bars[:-1], replace(bars[-1], is_closed=0), future]}, MONDAY)


def test_portfolio_targets_half_equity_per_side(account):
    account.rebalance(MONDAY, RANKED)
    assert account.notionals() == (5000, 5000)
    assert account.qty == {"A": 25, "B": 25, "C": -25, "D": -25}
    assert account.equity() == pytest.approx(9992)


def test_same_constituents_trade_only_the_delta_outside_drift_band(account):
    account.rebalance(MONDAY, RANKED)
    account.set_prices(MONDAY + 7*DAY_MS, "TEST", {**account.prices, "A": 101.0})
    account.rebalance(MONDAY + 7*DAY_MS, RANKED)
    assert account.db.execute("SELECT count(*) FROM orders").fetchone() == (4,)
    account.set_prices(MONDAY + 14*DAY_MS, "TEST", {**account.prices, "A": 108.0})
    account.rebalance(MONDAY + 14*DAY_MS, RANKED)
    delta, notional, cost = account.db.execute("""
        SELECT qty_delta,notional,cost FROM orders WHERE ts_ms=? AND symbol='A'
    """, (MONDAY + 14*DAY_MS,)).fetchone()
    assert -25 < delta < 0
    assert notional == pytest.approx(-delta*108)
    assert cost == pytest.approx(notional*.0008)
    assert account.db.execute("SELECT count(*) FROM orders").fetchone() == (5,)


def test_signed_funding_and_equity_reconcile_after_liquidation(account):
    account.rebalance(MONDAY, RANKED)
    at = MONDAY + DAY_MS // 3
    for symbol in ("A", "C"):
        account.settle(Funding(symbol, at, .002), 102)
    assert account.db.execute("SELECT side,payment FROM funding ORDER BY seq").fetchall() == [
        (1, pytest.approx(-5.1)), (-1, pytest.approx(5.1)),
    ]
    account.set_prices(at, "TEST", {**account.prices, "B": 115.0, "D": 120.0})
    account.flatten(at, "FOLD_END")
    account.observe(at, "FOLD_END")
    net = sum(row["net_pnl"] for row in attribution(account.db))
    assert not account.qty
    assert account.equity() == pytest.approx(10_000 + net, abs=1e-6)
    assert account.equity() == pytest.approx(10_000 - 125 - 8 - (10_875*.0008), abs=1e-6)


def test_breaker_flattens_every_leg_and_latches(account):
    account.rebalance(MONDAY, RANKED)
    account.observe(MONDAY, "REBALANCE")
    ts = MONDAY + DAY_MS
    account.set_prices(ts, "DAILY_CLOSE", {**account.prices, "A": 60.0, "B": 80.0})
    account.observe(ts, "DAILY_CLOSE")
    assert account.halted == ts and not account.qty and account.max_dd >= .15
    assert account.db.execute("SELECT count(*) FROM orders WHERE reason='BREAKER'").fetchone() == (4,)
    account.rebalance(MONDAY + 7*DAY_MS, RANKED)
    assert not account.qty
    assert account.db.execute("SELECT count(*) FROM orders").fetchone() == (8,)
    assert account.db.execute("SELECT kind,long_notional,short_notional FROM equity ORDER BY seq DESC LIMIT 1"
                              ).fetchone() == ("BREAKER_FLAT", 0, 0)


def test_weekly_statistics_exclude_missing_weeks():
    week = DAY_MS*7
    rows = [(MONDAY, 100, 200), (MONDAY+week, 110, 220), (MONDAY+3*week, 90, 180)]
    assert weekly_returns(rows) == [(pytest.approx(.1), pytest.approx(.1))]
