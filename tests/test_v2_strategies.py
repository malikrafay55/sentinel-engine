import json
import math
from dataclasses import replace

import pytest

from sentinel.backtest import (
    HOUR, STEP, fold_boundaries, fold_files, offline_config, replay_quote, run_split,
    run_windows, select_strategies, split_files,
)
from sentinel.backup import readonly
from sentinel.bars import Bar
from sentinel.history import Funding, INTERVALS, parse_bars
from sentinel.paper import Paper
from sentinel.overlap import overlap
from sentinel.regime import Regime, classify
from sentinel.strategies.funding_zscore_v2 import FundingZScoreV2, funding_zscore
from sentinel.strategies.historical_v2 import HistoricalContext, HistoricalV2
from sentinel.strategies.trend_4h_v2 import Trend4hV2
from test_backtest_analytics import START, SYMBOL, candle
from test_paper import CONFIG, store  # noqa: F401


def bars_for(closes, interval, trigger):
    period = INTERVALS[interval]
    first = trigger + 1 - len(closes) * period
    return [
        Bar(SYMBOL, "binance", "perp", interval, first + i * period, first + (i + 1) * period - 1,
            prior, max(prior, close) + 1, min(prior, close) - 1, close, 1)
        for i, close in enumerate(closes) for prior in (closes[max(0, i - 1)],)
    ]


def context(strategy, closes, rates=()):
    close = START - 1
    bars = bars_for(closes, strategy.interval, close)
    funding = [Funding(SYMBOL, close - (len(rates)-1-index) * HOUR * 8, rate)
               for index, rate in enumerate(rates)]
    return HistoricalContext(replay_quote(SYMBOL, "perp", closes[-1], close+1, .0001),
                             Regime(1, close, "NEUTRAL", "NORMAL", None), bars, funding, close)


@pytest.mark.parametrize("side", ["LONG", "SHORT"])
def test_trend_triggers_both_sides_and_rejects_future_candles(side):
    algorithm = Trend4hV2()
    value = 100
    closes = [value]
    for i in range(63):
        value += 1.6 if i % 2 == 0 else -1
        closes.append(value)
    if side == "SHORT":
        closes = [250 - value for value in closes]
    fixture = context(algorithm, closes)
    idea = algorithm.evaluate(fixture)
    assert idea and idea.direction == side and algorithm.evaluate(fixture) == idea
    assert abs(idea.target-idea.entry) == pytest.approx(2.5*abs(idea.stop-idea.entry))
    assert algorithm.evaluate(replace(fixture, candles=[*fixture.candles,
             replace(fixture.candles[-1], close_ts_ms=fixture.trigger_close+1)])) is None
    assert algorithm.evaluate(replace(fixture, candles=[*fixture.candles[:-1],
             replace(fixture.candles[-1], is_closed=0)])) is None


@pytest.mark.parametrize("side", ["LONG", "SHORT"])
def test_funding_reversal_triggers_both_sides_and_hides_future_settlement(side):
    algorithm = FundingZScoreV2()
    closes = list(range(100, 126)) + [123]
    if side == "LONG":
        closes = [250 - value for value in closes]
    rates = [.00002 if i % 2 else -.00002 for i in range(89)] + [.0002 if side == "SHORT" else -.0002]
    fixture = context(algorithm, closes, rates)
    idea = algorithm.evaluate(fixture)
    assert idea and idea.direction == side and algorithm.evaluate(fixture) == idea
    assert abs(idea.target-idea.entry) == pytest.approx(2*abs(idea.stop-idea.entry))
    assert algorithm.evaluate(replace(fixture, settlements=[*fixture.settlements,
             Funding(SYMBOL, fixture.trigger_close + 1, .5)])) is None


def test_funding_zscore_uses_sample_scale_and_inclusive_latest():
    rates = [float(n) / 10000 for n in range(100)]
    selected = rates[-90:]
    mean = sum(selected) / 90
    expected = (selected[-1] - mean) / math.sqrt(sum((n-mean)**2 for n in selected)/89)
    assert funding_zscore(rates) == pytest.approx(expected)
    assert funding_zscore([.0001] * 90) is None
    assert funding_zscore([.0001] * 29) is None
    assert funding_zscore([1e-12 * n for n in range(90)]) is None


@pytest.mark.parametrize("algorithm,wait", [(Trend4hV2(), 86_400), (FundingZScoreV2(), 43_200)])
def test_strategy_cooldown_exact_boundary(store, algorithm, wait):
    regime = classify(store, START, CONFIG["regime"], [])
    p = Paper(store, CONFIG["paper"], START)
    fixture = context(algorithm, [100] * 55)
    # Rejected signals also persist and count toward cooldown in the shared engine.
    invalid = algorithm.bracket(fixture, "LONG", .001, .1, .6, "synthetic")
    assert invalid
    def submit(at):
        ctx = replace(fixture, quote=replay_quote(SYMBOL, "perp", 100, at, .0001),
                      regime=regime, trigger_close=at-1)
        return p.submit(at, algorithm, ctx, invalid)
    assert submit(START) == "REJECTED_RISK"
    assert submit(START + wait*1000 - 1) is None
    assert submit(START + wait*1000) == "REJECTED_RISK"


def test_offline_4h_parser_skips_open_candles():
    period = INTERVALS["4h"]
    start = START // period * period
    body = [[t,"100","103","98","101","45",t+period-1] for t in (start,start+period)]
    bars = parse_bars(body,SYMBOL,"perp","4h",start+period)
    assert len(bars) == 1 and bars[0].close_ts_ms == start+period-1


class OnlyFirst(HistoricalV2):
    name, interval, cooldown_sec = "fixture_reset", "15m", 0

    def __init__(self):
        super().__init__()
        self.seen = False

    def decide(self, context):
        if self.seen:
            return None
        self.seen = True
        return self.bracket(context, "LONG", 5, 2, .60, "split-reset fixture")


def test_split_reset_isolates_holdout_after_diagnostic_breaker(tmp_path):
    end = START + 5*STEP
    bars = {}
    for market in ("perp", "spot"):
        bars[SYMBOL,market,"1h"] = [candle(t,HOUR,market=market)
                                    for t in range(START-2*HOUR, end-HOUR+1,HOUR)]
        bars[SYMBOL,market,"15m"] = [
            candle(t, high=120 if t == START+3*STEP else 101, market=market)
            if t != START+STEP else Bar(SYMBOL,"binance",market,"15m",t,t+STEP-1,10,101,9,100,1)
            for t in range(START-2*HOUR,end,STEP)
        ]
    files = split_files(tmp_path/"fixture.db")
    run_split(files,bars,{}, {},CONFIG,(SYMBOL,),START,end,1,
              strategy_set="v2",strategy_factory=lambda: [OnlyFirst()])
    diagnostic, holdout = [json.loads(report.read_text())["periods"]["full"] for _,_,report in files]
    assert diagnostic["ending_equity_usd"] < 8500
    assert holdout["starting_equity_usd"] == 10000 and holdout["trade_metrics"]["closed_trades"] == 1
    assert holdout["ending_equity_usd"] > 10000
    with readonly(files[0][1]) as db:
        assert db.execute("SELECT halted_ts_ms FROM paper_risk_state").fetchone()[0] is not None
    with readonly(files[1][1]) as db:
        assert db.execute("SELECT halted_ts_ms FROM paper_risk_state").fetchone()[0] is None
        assert db.execute("SELECT MIN(opened_ts_ms) FROM paper_positions").fetchone() == (START+3*STEP,)


def test_solo_selects_only_frozen_trend():
    assert [s.name for s in select_strategies(CONFIG, "trend_v2_solo")] == ["trend_4h_v2"]
    assert [s.name for s in select_strategies(CONFIG, "v2")] == ["trend_4h_v2", "funding_zscore_v2"]


def test_four_equal_folds_replay_with_no_position_or_account_leakage(tmp_path):
    end = START + 8*STEP
    windows = fold_boundaries(START, end, 4)
    assert windows == [(START+i*2*STEP, START+(i+1)*2*STEP) for i in range(4)]
    with pytest.raises(ValueError, match="equal"):
        fold_boundaries(START, end, 3)
    bars = {}
    for market in ("spot", "perp"):
        bars[SYMBOL,market,"1h"] = [candle(t,HOUR,market=market)
                                    for t in range(START-2*HOUR,end,HOUR)]
        bars[SYMBOL,market,"15m"] = [candle(t,high=120 if (t-START) % (2*STEP)==0 else 101,
                                            market=market)
                                     for t in range(START-2*HOUR,end,STEP)]
    files = fold_files(tmp_path/"phase7.db", 4)
    run_windows(files, windows, bars, {}, {}, CONFIG, (SYMBOL,), 1,
                strategy_set="trend_v2_solo", strategy_factory=lambda: [OnlyFirst()])
    for (_,database,report),(start,stop) in zip(files,windows,strict=True):
        result = json.loads(report.read_text())
        assert result["periods"]["full"]["starting_equity_usd"] == 10000
        with readonly(database) as db:
            assert db.execute("SELECT opened_ts_ms FROM paper_positions").fetchall() == [(start,)]
            assert db.execute("SELECT ts_ms FROM paper_equity_ledger WHERE event_type='INIT'").fetchall() == [(start,)]
            assert db.execute("SELECT MAX(close_ts_ms) FROM ohlcv_bars").fetchone()[0] < stop
            assert db.execute("SELECT halted_ts_ms FROM paper_risk_state").fetchone()[0] is None


def test_half_risk_halves_uncapped_quantity_preserving_strategy_signal(store):
    base = offline_config(CONFIG, 1.0)
    smaller = offline_config(CONFIG, .5)
    assert CONFIG["paper"]["max_risk_pct"] == 1.0
    first = select_strategies(base, "trend_v2_solo")[0]
    second = select_strategies(smaller, "trend_v2_solo")[0]
    moves = [1.6 if i % 2 == 0 else -1 for i in range(63)]
    closes = [100 + sum(moves[:i]) for i in range(64)]
    fixture = context(first, closes)
    idea = first.evaluate(fixture)
    assert idea is not None and idea == second.evaluate(fixture)
    baseline = Paper(store, base["paper"], START)
    capped = Paper(store, smaller["paper"], START)
    with store.db:
        a, rejected_a = baseline.allocation(fixture.quote, idea, START)
        b, rejected_b = capped.allocation(fixture.quote, idea, START)
    assert rejected_a is None and rejected_b is None
    assert b[0] == pytest.approx(a[0]/2)
    assert b[1] == a[1]


def test_overlap_counts_distinct_symbols_and_inclusive_stop_clusters():
    stands = [
        ("BTC",0,5,"STOP_LOSS"), ("ETH",1,6,"STOP_LOSS"), ("SOL",2,3,"TAKE_PROFIT"),
        ("BTC",6,12,"STOP_LOSS"), ("ETH",12,16,"STOP_LOSS"), ("SOL",21,22,"STOP_LOSS"),
    ]
    result = overlap([(s,a*HOUR,b*HOUR,r) for s,a,b,r in stands],0,24*HOUR)
    assert result["duration_ms_by_symbol_count"]["2"] == 3*HOUR
    assert result["duration_ms_by_symbol_count"]["3"] == HOUR
    assert result["episodes_by_symbol_count"] == {"1": 3, "2": 2, "3": 1}
    assert result["stop_losses"] == 5 and result["clustered_stop_losses"] == 4
    assert result["clustered_stop_pct"] == 80
